package collector

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
)

type sink struct {
	mu     sync.Mutex
	got    []capture.Exchange
	accept bool
	ch     chan capture.Exchange
}

func newSink() *sink { return &sink{accept: true, ch: make(chan capture.Exchange, 64)} }

func (s *sink) Submit(ex capture.Exchange) bool {
	s.mu.Lock()
	s.got = append(s.got, ex)
	accept := s.accept
	s.mu.Unlock()
	if accept {
		s.ch <- ex
	}
	return accept
}

func (s *sink) next(t *testing.T) capture.Exchange {
	t.Helper()
	select {
	case ex := <-s.ch:
		return ex
	case <-time.After(3 * time.Second):
		t.Fatal("no exchange was submitted")
		return capture.Exchange{}
	}
}

func (s *sink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.got)
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func setup(t *testing.T, upstream http.Handler, mutate func(*Config)) (*httptest.Server, *sink) {
	t.Helper()
	up := httptest.NewServer(upstream)
	t.Cleanup(up.Close)
	u, _ := url.Parse(up.URL)

	s := newSink()
	cfg := Config{Upstream: u, Sink: s, ServiceName: "payments", Environment: "production", Logger: quiet()}
	if mutate != nil {
		mutate(&cfg)
	}
	h, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewServer(h)
	t.Cleanup(front.Close)
	return front, s
}

func do(t *testing.T, method, url string, body io.Reader, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, b
}

func jsonEcho() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Upstream", "yes")
		w.Header().Set("X-Seen-Auth", r.Header.Get("Authorization"))
		w.Header().Set("X-Seen-Request-Id", r.Header.Get("X-Request-Id"))
		w.Header().Set("X-Seen-Path", r.URL.RequestURI())
		w.Header().Set("X-Seen-Host", r.Host)
		w.Header().Set("X-Seen-XFF", r.Header.Get("X-Forwarded-For"))
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(append([]byte(`{"echo":`), append(bytes.TrimSpace(body), '}')...))
	})
}

func TestForwardsTheRequestAndReturnsTheResponseUnchanged(t *testing.T) {
	front, s := setup(t, jsonEcho(), nil)

	resp, body := do(t, "POST", front.URL+"/payments?page=2&sort=x", strings.NewReader(`{"amount":5}`),
		map[string]string{"Content-Type": "application/json", "Authorization": "Bearer REAL-TOKEN", "X-Request-Id": "req-9"})

	if resp.StatusCode != 201 || string(body) != `{"echo":{"amount":5}}` {
		t.Fatalf("response = %d %s", resp.StatusCode, body)
	}
	if resp.Header.Get("X-Upstream") != "yes" || resp.Header.Get("Content-Type") != "application/json" {
		t.Errorf("upstream response headers not preserved: %v", resp.Header)
	}
	if resp.Header.Get("X-Seen-Auth") != "Bearer REAL-TOKEN" {
		t.Error("the Authorization header must reach the upstream untouched (only the stored copy is redacted)")
	}
	if resp.Header.Get("X-Seen-Path") != "/payments?page=2&sort=x" {
		t.Errorf("path/query = %q", resp.Header.Get("X-Seen-Path"))
	}
	if resp.Header.Get("X-Seen-Request-Id") != "req-9" {
		t.Errorf("request id = %q", resp.Header.Get("X-Seen-Request-Id"))
	}
	if resp.Header.Get("X-Seen-XFF") == "" {
		t.Error("X-Forwarded-For should be set for the upstream")
	}
	if resp.Header.Get(CaptureIDHeader) != "" {
		t.Error("the capture id header must be off by default so responses are not altered")
	}
	_ = s.next(t)
}

func TestCapturesTheExchange(t *testing.T) {
	front, s := setup(t, jsonEcho(), nil)

	do(t, "POST", front.URL+"/payments?page=2", strings.NewReader(`{"amount":5}`),
		map[string]string{"Content-Type": "application/json", "X-Request-Id": "req-9"})
	ex := s.next(t)

	if ex.Method != "POST" || ex.URL != "/payments?page=2" || ex.ServiceName != "payments" || ex.Environment != "production" {
		t.Errorf("request metadata = %+v", ex)
	}
	if ex.RequestID != "req-9" || ex.CaptureID == "" {
		t.Errorf("ids = %q / %q", ex.RequestID, ex.CaptureID)
	}
	if string(ex.RequestBody) != `{"amount":5}` || ex.RequestBodyTruncated {
		t.Errorf("request body = %q truncated=%v", ex.RequestBody, ex.RequestBodyTruncated)
	}
	if ex.ResponseStatus != 201 || string(ex.ResponseBody) != `{"echo":{"amount":5}}` || ex.ResponseBodyIncomplete || ex.ResponseBodyTruncated {
		t.Errorf("response = %d %q incomplete=%v truncated=%v", ex.ResponseStatus, ex.ResponseBody, ex.ResponseBodyIncomplete, ex.ResponseBodyTruncated)
	}
	if ex.ResponseHeaders.Get("X-Upstream") != "yes" {
		t.Errorf("response headers = %v", ex.ResponseHeaders)
	}
	if ex.RequestHeaders.Get("Content-Type") != "application/json" {
		t.Errorf("request headers = %v", ex.RequestHeaders)
	}
	if ex.Duration <= 0 || ex.StartedAt.IsZero() {
		t.Errorf("timing = %v / %v", ex.Duration, ex.StartedAt)
	}
}

func TestAGeneratedRequestIDIsForwardedAndCaptured(t *testing.T) {
	front, s := setup(t, jsonEcho(), nil)

	resp, _ := do(t, "GET", front.URL+"/x", nil, nil)
	ex := s.next(t)

	if ex.RequestID == "" || resp.Header.Get("X-Seen-Request-Id") != ex.RequestID {
		t.Fatalf("captured %q, upstream saw %q", ex.RequestID, resp.Header.Get("X-Seen-Request-Id"))
	}
}

func TestCaptureIDCanBeExposedToClients(t *testing.T) {
	front, s := setup(t, jsonEcho(), func(c *Config) { c.ExposeCaptureID = true })

	resp, _ := do(t, "GET", front.URL+"/x", nil, nil)
	ex := s.next(t)

	if got := resp.Header.Get(CaptureIDHeader); got == "" || got != ex.CaptureID {
		t.Fatalf("header %q, captured id %q", got, ex.CaptureID)
	}
}

func TestLargeRequestBodyIsForwardedInFullButCaptureIsMarkedTruncated(t *testing.T) {
	var got int
	front, s := setup(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, _ := io.Copy(io.Discard, r.Body)
		got = int(n)
		w.WriteHeader(204)
	}), func(c *Config) { c.MaxBodyBytes = 1024 })

	payload := bytes.Repeat([]byte("a"), 100_000)
	resp, _ := do(t, "POST", front.URL+"/upload", bytes.NewReader(payload), map[string]string{"Content-Type": "application/json"})
	ex := s.next(t)

	if resp.StatusCode != 204 || got != len(payload) {
		t.Fatalf("upstream received %d of %d bytes (status %d)", got, len(payload), resp.StatusCode)
	}
	if !ex.RequestBodyTruncated || len(ex.RequestBody) > 1024 {
		t.Fatalf("truncated=%v captured=%d bytes", ex.RequestBodyTruncated, len(ex.RequestBody))
	}
}

func TestLargeResponseBodyIsReturnedInFullButCaptureIsMarkedTruncated(t *testing.T) {
	big := bytes.Repeat([]byte("b"), 200_000)
	front, s := setup(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(big)
	}), func(c *Config) { c.MaxBodyBytes = 2048 })

	_, body := do(t, "GET", front.URL+"/big", nil, nil)
	ex := s.next(t)

	if !bytes.Equal(body, big) {
		t.Fatalf("client received %d of %d bytes", len(body), len(big))
	}
	if !ex.ResponseBodyTruncated || len(ex.ResponseBody) > 2048 || ex.ResponseBodyIncomplete {
		t.Fatalf("truncated=%v incomplete=%v captured=%d", ex.ResponseBodyTruncated, ex.ResponseBodyIncomplete, len(ex.ResponseBody))
	}
}

func TestUpstreamDownGives502AndIsCaptured(t *testing.T) {
	up := httptest.NewServer(http.NotFoundHandler())
	u, _ := url.Parse(up.URL)
	up.Close()

	s := newSink()
	h, _ := New(Config{Upstream: u, Sink: s, Logger: quiet()})
	front := httptest.NewServer(h)
	defer front.Close()

	resp, _ := do(t, "GET", front.URL+"/x", nil, nil)
	ex := s.next(t)

	if resp.StatusCode != 502 || ex.ResponseStatus != 502 {
		t.Fatalf("client got %d, captured %d", resp.StatusCode, ex.ResponseStatus)
	}
	if len(ex.ResponseBody) != 0 || ex.ResponseBodyIncomplete {
		t.Fatalf("no upstream body exists: %q incomplete=%v", ex.ResponseBody, ex.ResponseBodyIncomplete)
	}
}

func TestSlowUpstreamGives504AndIsCaptured(t *testing.T) {
	front, s := setup(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second):
		case <-r.Context().Done():
		}
	}), func(c *Config) { c.ResponseHeaderTimeout = 100 * time.Millisecond })

	start := time.Now()
	resp, _ := do(t, "GET", front.URL+"/slow", nil, nil)
	ex := s.next(t)

	if resp.StatusCode != 504 || ex.ResponseStatus != 504 {
		t.Fatalf("client got %d, captured %d", resp.StatusCode, ex.ResponseStatus)
	}
	if time.Since(start) > time.Second {
		t.Fatal("the collector kept waiting past its upstream timeout")
	}
}

func TestACaptureSinkThatRejectsNeverAffectsTheClient(t *testing.T) {
	front, s := setup(t, jsonEcho(), nil)
	s.mu.Lock()
	s.accept = false
	s.mu.Unlock()

	resp, body := do(t, "POST", front.URL+"/payments", strings.NewReader(`{"a":1}`), map[string]string{"Content-Type": "application/json"})

	if resp.StatusCode != 201 || string(body) != `{"echo":{"a":1}}` {
		t.Fatalf("fail-open broken: %d %s", resp.StatusCode, body)
	}
	if s.count() != 1 {
		t.Fatalf("sink was offered %d exchanges", s.count())
	}
}

func TestClientDisconnectMidResponseMarksTheCaptureIncomplete(t *testing.T) {
	sent := make(chan struct{})
	front, s := setup(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"partial":`))
		w.(http.Flusher).Flush()
		close(sent)
		<-r.Context().Done()
	}), nil)

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "GET", front.URL+"/stream", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	<-sent
	buf := make([]byte, 4)
	_, _ = resp.Body.Read(buf)
	cancel()
	resp.Body.Close()

	ex := s.next(t)
	if !ex.ResponseBodyIncomplete {
		t.Fatalf("a response cut short must not be stored as if complete (captured %q)", ex.ResponseBody)
	}
}

func TestStreamingIsNotBuffered(t *testing.T) {
	release := make(chan struct{})
	front, s := setup(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("first\n"))
		w.(http.Flusher).Flush()
		<-release
		_, _ = w.Write([]byte("second\n"))
	}), nil)

	resp, err := http.Get(front.URL + "/events")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	line := make(chan string, 1)
	go func() {
		b := make([]byte, 6)
		_, _ = io.ReadFull(resp.Body, b)
		line <- string(b)
	}()
	select {
	case got := <-line:
		if got != "first\n" {
			t.Fatalf("got %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the first chunk was held back until the upstream finished: streaming is broken")
	}
	close(release)
	_, _ = io.Copy(io.Discard, resp.Body)
	s.next(t)
}

func TestBodylessResponsesAreCapturedAsComplete(t *testing.T) {
	front, s := setup(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Length", "10")
		w.WriteHeader(200)
	}), nil)

	for _, m := range []string{"GET", "HEAD"} {
		do(t, m, front.URL+"/x", nil, nil)
		ex := s.next(t)
		if ex.ResponseBodyIncomplete || len(ex.ResponseBody) != 0 {
			t.Errorf("%s: incomplete=%v body=%q", m, ex.ResponseBodyIncomplete, ex.ResponseBody)
		}
	}
}

func TestRequestsWithoutABody(t *testing.T) {
	front, s := setup(t, jsonEcho(), nil)
	do(t, "GET", front.URL+"/x", nil, nil)
	ex := s.next(t)
	if len(ex.RequestBody) != 0 || ex.RequestBodyTruncated {
		t.Fatalf("body = %q truncated=%v", ex.RequestBody, ex.RequestBodyTruncated)
	}
}

func TestHopByHopHeadersAreNotForwarded(t *testing.T) {
	var seen http.Header
	front, s := setup(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = r.Header.Clone()
	}), nil)

	do(t, "GET", front.URL+"/x", nil, map[string]string{"Connection": "X-Drop-Me", "X-Drop-Me": "1", "Keep-Alive": "timeout=5", "X-Keep": "1"})
	s.next(t)

	if seen.Get("X-Drop-Me") != "" || seen.Get("Keep-Alive") != "" {
		t.Errorf("hop-by-hop headers leaked upstream: %v", seen)
	}
	if seen.Get("X-Keep") != "1" {
		t.Errorf("end-to-end headers must pass: %v", seen)
	}
}

func TestEveryMethodPasses(t *testing.T) {
	front, s := setup(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Method", r.Method)
	}), nil)

	for _, m := range []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"} {
		resp, _ := do(t, m, front.URL+"/x", nil, nil)
		s.next(t)
		if resp.Header.Get("X-Method") != m {
			t.Errorf("%s arrived upstream as %q", m, resp.Header.Get("X-Method"))
		}
	}
}

func TestConcurrentTraffic(t *testing.T) {
	front, s := setup(t, jsonEcho(), nil)

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, body := do(t, "POST", front.URL+"/p", strings.NewReader(`{"i":1}`), map[string]string{"Content-Type": "application/json"})
			if resp.StatusCode != 201 || string(body) != `{"echo":{"i":1}}` {
				t.Errorf("got %d %s", resp.StatusCode, body)
			}
		}()
	}
	wg.Wait()

	seen := map[string]bool{}
	for i := 0; i < 50; i++ {
		seen[s.next(t).CaptureID] = true
	}
	if len(seen) != 50 {
		t.Fatalf("expected 50 distinct captures, got %d", len(seen))
	}
}

func TestConfigValidation(t *testing.T) {
	good, _ := url.Parse("http://localhost:9000")
	bad := []Config{
		{Sink: newSink()},
		{Upstream: good},
		{Upstream: &url.URL{Scheme: "ftp", Host: "x"}, Sink: newSink()},
		{Upstream: &url.URL{Scheme: "http"}, Sink: newSink()},
		{Upstream: &url.URL{Path: "/relative"}, Sink: newSink()},
	}
	for i, cfg := range bad {
		if _, err := New(cfg); err == nil {
			t.Errorf("config %d should be rejected", i)
		}
	}
	if _, err := New(Config{Upstream: good, Sink: newSink()}); err != nil {
		t.Errorf("valid config rejected: %v", err)
	}
}

func TestUpstreamBasePathIsHonoured(t *testing.T) {
	var path string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { path = r.URL.Path }))
	defer up.Close()
	u, _ := url.Parse(up.URL + "/api")

	s := newSink()
	h, _ := New(Config{Upstream: u, Sink: s, Logger: quiet()})
	front := httptest.NewServer(h)
	defer front.Close()

	do(t, "GET", front.URL+"/users/1", nil, nil)
	s.next(t)
	if path != "/api/users/1" {
		t.Fatalf("upstream path = %q", path)
	}
}
