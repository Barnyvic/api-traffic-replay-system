package collector

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
)

const (
	DefaultMaxBodyBytes          = 1 << 20
	DefaultResponseHeaderTimeout = 30 * time.Second

	CaptureIDHeader  = "X-Capture-Id"
	requestIDHeader  = "X-Request-Id"
	statusClientGone = 499
)

type Sink interface {
	Submit(capture.Exchange) bool
}

type Config struct {
	Upstream    *url.URL
	Sink        Sink
	ServiceName string
	Environment string

	MaxBodyBytes          int64
	ResponseHeaderTimeout time.Duration
	ExposeCaptureID       bool
	Logger                *slog.Logger

	Now   func() time.Time
	NewID func() string
}

type Handler struct {
	cfg   Config
	proxy *httputil.ReverseProxy
}

type exchangeState struct {
	ex      capture.Exchange
	reqBody *recorder
	resp    *recorder
	respHdr http.Header
	status  int
}

type stateKey struct{}

func New(cfg Config) (*Handler, error) {
	if cfg.Upstream == nil || (cfg.Upstream.Scheme != "http" && cfg.Upstream.Scheme != "https") || cfg.Upstream.Host == "" {
		return nil, errors.New("collector needs an absolute http(s) upstream URL")
	}
	if cfg.Sink == nil {
		return nil, errors.New("collector needs a capture sink")
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = DefaultMaxBodyBytes
	}
	if cfg.ResponseHeaderTimeout <= 0 {
		cfg.ResponseHeaderTimeout = DefaultResponseHeaderTimeout
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.NewID == nil {
		cfg.NewID = capture.NewID
	}

	h := &Handler{cfg: cfg}
	h.proxy = &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(cfg.Upstream)
			pr.Out.Host = cfg.Upstream.Host
			pr.SetXForwarded()
		},
		Transport: &http.Transport{
			Proxy:                 nil,
			DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			ResponseHeaderTimeout: cfg.ResponseHeaderTimeout,
			MaxIdleConnsPerHost:   64,
			IdleConnTimeout:       60 * time.Second,
			DisableCompression:    true,
		},
		ModifyResponse: h.modifyResponse,
		ErrorHandler:   h.errorHandler,
	}
	return h, nil
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := h.cfg.Now()
	id := h.cfg.NewID()

	requestID := r.Header.Get(requestIDHeader)
	if requestID == "" {
		requestID = id
		r.Header.Set(requestIDHeader, requestID)
	}

	st := &exchangeState{
		ex: capture.Exchange{
			ServiceName:    h.cfg.ServiceName,
			Environment:    h.cfg.Environment,
			Method:         r.Method,
			URL:            r.URL.RequestURI(),
			RequestID:      requestID,
			CaptureID:      id,
			RequestHeaders: r.Header.Clone(),
			StartedAt:      start,
		},
	}
	if r.Body != nil && r.Body != http.NoBody {
		st.reqBody = newRecorder(r.Body, h.cfg.MaxBodyBytes)
		r.Body = st.reqBody
	}

	defer func() {
		h.finish(st, start)
	}()

	ctx := context.WithValue(r.Context(), stateKey{}, st)
	h.proxy.ServeHTTP(w, r.WithContext(ctx))
}

func (h *Handler) modifyResponse(resp *http.Response) error {
	st, _ := resp.Request.Context().Value(stateKey{}).(*exchangeState)
	if st == nil {
		return nil
	}
	st.status = resp.StatusCode
	st.respHdr = resp.Header.Clone()
	if h.cfg.ExposeCaptureID {
		resp.Header.Set(CaptureIDHeader, st.ex.CaptureID)
	}
	if resp.StatusCode == http.StatusSwitchingProtocols {
		return nil
	}
	st.resp = newRecorder(resp.Body, h.cfg.MaxBodyBytes)
	resp.Body = st.resp
	return nil
}

func (h *Handler) errorHandler(w http.ResponseWriter, r *http.Request, err error) {
	st, _ := r.Context().Value(stateKey{}).(*exchangeState)

	status := http.StatusBadGateway
	var netErr net.Error
	switch {
	case errors.Is(err, context.Canceled):
		status = statusClientGone
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
		status = http.StatusGatewayTimeout
	}
	if st != nil {
		st.status = status
		st.respHdr = http.Header{}
	}
	h.cfg.Logger.Warn("upstream request failed", "method", r.Method, "path", r.URL.Path, "status", status, "error", err)

	if status == statusClientGone {
		return
	}
	if h.cfg.ExposeCaptureID && st != nil {
		w.Header().Set(CaptureIDHeader, st.ex.CaptureID)
	}
	w.WriteHeader(status)
}

func (h *Handler) finish(st *exchangeState, start time.Time) {
	ex := st.ex
	ex.Duration = h.cfg.Now().Sub(start)
	ex.ResponseStatus = st.status
	ex.ResponseHeaders = st.respHdr
	if ex.ResponseHeaders == nil {
		ex.ResponseHeaders = http.Header{}
	}
	if st.reqBody != nil {
		ex.RequestBody = st.reqBody.bytes()
		ex.RequestBodyTruncated = st.reqBody.truncated
	}
	if st.resp != nil {
		ex.ResponseBody = st.resp.bytes()
		ex.ResponseBodyTruncated = st.resp.truncated
		ex.ResponseBodyIncomplete = !st.resp.sawEOF && !st.resp.truncated
	}

	if !h.cfg.Sink.Submit(ex) {
		h.cfg.Logger.Warn("capture dropped", "captureId", ex.CaptureID, "method", ex.Method)
	}
}

type recorder struct {
	src       io.ReadCloser
	limit     int64
	mu        sync.Mutex
	buf       []byte
	truncated bool
	sawEOF    bool
}

func newRecorder(src io.ReadCloser, limit int64) *recorder {
	return &recorder{src: src, limit: limit}
}

func (r *recorder) Read(p []byte) (int, error) {
	n, err := r.src.Read(p)
	r.mu.Lock()
	if n > 0 && !r.truncated {
		room := int(r.limit) - len(r.buf)
		if n <= room {
			r.buf = append(r.buf, p[:n]...)
		} else {
			if room > 0 {
				r.buf = append(r.buf, p[:room]...)
			}
			r.truncated = true
		}
	}
	if errors.Is(err, io.EOF) {
		r.sawEOF = true
	}
	r.mu.Unlock()
	return n, err
}

func (r *recorder) Close() error { return r.src.Close() }

func (r *recorder) bytes() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]byte(nil), r.buf...)
}
