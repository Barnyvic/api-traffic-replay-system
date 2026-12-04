package replay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/environment"
	"github.com/Barnyvic/api-traffic-replay-system/internal/sanitization"
)

const DefaultMaxResponseBytes = 1 << 20

type Outcome struct {
	Status      ResultStatus
	StatusCode  int
	Headers     map[string][]string
	Body        json.RawMessage
	BodyOmitted string
	DurationMs  int64
	Error       string
	StartedAt   time.Time
	CompletedAt time.Time
}

type Engine struct {
	Policy           *sanitization.Policy
	MaxResponseBytes int64
	Guard            func(env environment.Environment) environment.Guard
	Now              func() time.Time
}

func NewEngine(policy *sanitization.Policy, maxResponseBytes int64) *Engine {
	if maxResponseBytes <= 0 {
		maxResponseBytes = DefaultMaxResponseBytes
	}
	return &Engine{Policy: policy, MaxResponseBytes: maxResponseBytes, Now: time.Now}
}

func (e *Engine) Execute(ctx context.Context, env environment.Environment, p Prepared, o Options) Outcome {
	now := e.Now
	if now == nil {
		now = time.Now
	}
	out := Outcome{StartedAt: now().UTC()}
	finish := func(o Outcome) Outcome {
		o.CompletedAt = now().UTC()
		o.DurationMs = o.CompletedAt.Sub(o.StartedAt).Milliseconds()
		return o
	}

	timeout := o.Timeout()
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var body io.Reader
	if p.Body != nil {
		body = bytes.NewReader(p.Body)
	}
	req, err := http.NewRequestWithContext(reqCtx, p.Method, p.URL, body)
	if err != nil {
		out.Status, out.Error = ResultFailed, "the replay request could not be built"
		return finish(out)
	}
	req.Header = p.Header.Clone()

	guard := environment.Guard{AllowInternal: env.AllowInternal}
	if e.Guard != nil {
		guard = e.Guard(env)
	}
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           guard.DialContext,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: timeout,
		DisableKeepAlives:     true,
	}
	defer transport.CloseIdleConnections()

	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(next *http.Request, via []*http.Request) error {
			if !o.FollowRedirects {
				return http.ErrUseLastResponse
			}
			if len(via) > MaxRedirects {
				return errors.New("stopped after too many redirects")
			}
			if via[0].URL.Scheme == "https" && next.URL.Scheme != "https" {
				return errors.New("refusing to follow a redirect from https to http")
			}
			return nil
		},
	}

	resp, err := client.Do(req)
	if err != nil {
		out.Status, out.Error = classify(ctx, reqCtx, err)
		return finish(out)
	}
	defer resp.Body.Close()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, e.MaxResponseBytes+1))
	truncated := int64(len(raw)) > e.MaxResponseBytes
	if truncated {
		raw = raw[:e.MaxResponseBytes]
	}
	incomplete := readErr != nil && !truncated
	if readErr != nil && errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
		out.Status, out.Error = ResultTimedOut, fmt.Sprintf("timed out after %s while reading the response", timeout)
		return finish(out)
	}

	out.Status = ResultSucceeded
	out.StatusCode = resp.StatusCode
	out.Headers, _ = e.Policy.RedactHeaders(resp.Header)
	out.Body, out.BodyOmitted, _ = capture.SanitizeBody(e.Policy, resp.Header, raw, truncated, incomplete)
	return finish(out)
}

func classify(parent, reqCtx context.Context, err error) (ResultStatus, string) {
	switch {
	case errors.Is(parent.Err(), context.Canceled):
		return ResultFailed, "cancelled"
	case errors.Is(reqCtx.Err(), context.DeadlineExceeded), errors.Is(err, context.DeadlineExceeded):
		return ResultTimedOut, "the target did not respond in time"
	case errors.Is(err, environment.ErrBlockedDestination):
		return ResultFailed, "blocked: " + innermost(err)
	}
	return ResultFailed, "request failed: " + innermost(err)
}

func innermost(err error) string {
	var ue *url.Error
	if errors.As(err, &ue) {
		return ue.Err.Error()
	}
	return err.Error()
}
