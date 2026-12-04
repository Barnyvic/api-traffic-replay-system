package replay

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/environment"
)

func localEnv(baseURL string) environment.Environment {
	return environment.Environment{ID: "env-1", Name: "local", BaseURL: baseURL, Enabled: true, AllowInternal: true,
		AllowedMethods: []string{"GET", "HEAD", "OPTIONS", "POST", "PUT", "PATCH", "DELETE"}}
}

func prepared(method, url string, body string) Prepared {
	h := http_Header()
	var b []byte
	if body != "" {
		b = []byte(body)
		h.Set("Content-Type", "application/json")
	}
	return Prepared{Method: method, URL: url, TargetURL: url, Header: h, Body: b}
}

func http_Header() http.Header { return http.Header{} }

func engine() *Engine { return NewEngine(policy, 4096) }

func TestExecuteReturnsTheTargetResponse(t *testing.T) {
	var seenMethod, seenCT, seenReplay string
	var seenBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenMethod, seenCT, seenReplay = r.Method, r.Header.Get("Content-Type"), r.Header.Get("X-Replayflow-Replay")
		seenBody, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Set-Cookie", "session=SECRET-COOKIE")
		w.WriteHeader(201)
		_, _ = w.Write([]byte(`{"id":"pay_9","accessToken":"SECRET-TOKEN"}`))
	}))
	defer srv.Close()

	p := prepared("POST", srv.URL+"/payments", `{"amount":5}`)
	p.Header.Set("X-Replayflow-Replay", "true")
	out := engine().Execute(context.Background(), localEnv(srv.URL), p, Options{})

	if out.Status != ResultSucceeded || out.StatusCode != 201 {
		t.Fatalf("outcome = %+v", out)
	}
	if seenMethod != "POST" || seenCT != "application/json" || string(seenBody) != `{"amount":5}` || seenReplay != "true" {
		t.Errorf("target saw %s %q %q %q", seenMethod, seenCT, seenBody, seenReplay)
	}
	if string(out.Body) != `{"accessToken":"[REDACTED]","id":"pay_9"}` {
		t.Errorf("stored body must be sanitised: %s", out.Body)
	}
	if out.Headers["Set-Cookie"][0] != "[REDACTED]" {
		t.Errorf("stored headers must be sanitised: %v", out.Headers)
	}
	if out.DurationMs < 0 || out.StartedAt.IsZero() || out.CompletedAt.Before(out.StartedAt) {
		t.Errorf("timing = %+v", out)
	}
}

func TestExecuteReportsErrorStatusesAsSucceededResponses(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(500)
		_, _ = w.Write([]byte(`{"error":"boom"}`))
	}))
	defer srv.Close()

	out := engine().Execute(context.Background(), localEnv(srv.URL), prepared("GET", srv.URL, ""), Options{})
	if out.Status != ResultSucceeded || out.StatusCode != 500 || string(out.Body) != `{"error":"boom"}` {
		t.Fatalf("a 500 from the target is a valid replay result (the comparison decides what it means): %+v", out)
	}
}

func TestExecuteTimesOut(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(3 * time.Second):
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()

	start := time.Now()
	out := engine().Execute(context.Background(), localEnv(srv.URL), prepared("GET", srv.URL, ""), Options{TimeoutMs: 150})

	if out.Status != ResultTimedOut || time.Since(start) > time.Second {
		t.Fatalf("outcome = %+v after %v", out, time.Since(start))
	}
}

func TestExecuteTimesOutWhileReadingASlowBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"a":`))
		w.(http.Flusher).Flush()
		select {
		case <-time.After(3 * time.Second):
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()

	out := engine().Execute(context.Background(), localEnv(srv.URL), prepared("GET", srv.URL, ""), Options{TimeoutMs: 200})
	if out.Status != ResultTimedOut {
		t.Fatalf("outcome = %+v", out)
	}
}

func TestExecuteHonoursCancellation(t *testing.T) {
	started := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	go func() { <-started; cancel() }()

	start := time.Now()
	out := engine().Execute(ctx, localEnv(srv.URL), prepared("GET", srv.URL, ""), Options{TimeoutMs: 30000})

	if out.Status != ResultFailed || out.Error != "cancelled" || time.Since(start) > 2*time.Second {
		t.Fatalf("outcome = %+v after %v", out, time.Since(start))
	}
}

func TestExecuteReportsConnectionFailures(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()

	out := engine().Execute(context.Background(), localEnv(url), prepared("GET", url, ""), Options{})
	if out.Status != ResultFailed || !strings.HasPrefix(out.Error, "request failed:") {
		t.Fatalf("outcome = %+v", out)
	}
}

func TestExecuteErrorsNeverContainTheURLOrItsSecrets(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()

	out := engine().Execute(context.Background(), localEnv(url), prepared("GET", url+"/x?api_key=SUPER-SECRET-KEY", ""), Options{})
	if strings.Contains(out.Error, "SUPER-SECRET-KEY") || strings.Contains(out.Error, "api_key") {
		t.Fatalf("error leaked the query string: %q", out.Error)
	}
}

func TestExecuteBlocksInternalTargetsUnlessTheEnvironmentAllowsThem(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1) }))
	defer srv.Close()

	strict := localEnv(srv.URL)
	strict.AllowInternal = false
	out := engine().Execute(context.Background(), strict, prepared("GET", srv.URL, ""), Options{})

	if out.Status != ResultFailed || !strings.HasPrefix(out.Error, "blocked:") {
		t.Fatalf("outcome = %+v", out)
	}
	if hits.Load() != 0 {
		t.Fatal("the request must never reach a blocked destination")
	}
}

func TestExecuteBlocksMetadataEvenForLocalEnvironments(t *testing.T) {
	out := engine().Execute(context.Background(), localEnv("http://169.254.169.254"),
		prepared("GET", "http://169.254.169.254/latest/meta-data/", ""), Options{TimeoutMs: 2000})
	if out.Status != ResultFailed || !strings.HasPrefix(out.Error, "blocked:") {
		t.Fatalf("outcome = %+v", out)
	}
}

func TestExecuteDoesNotFollowRedirectsByDefault(t *testing.T) {
	var followed atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/next" {
			followed.Add(1)
			return
		}
		http.Redirect(w, r, "/next", http.StatusFound)
	}))
	defer srv.Close()

	out := engine().Execute(context.Background(), localEnv(srv.URL), prepared("GET", srv.URL+"/start", ""), Options{})
	if out.Status != ResultSucceeded || out.StatusCode != 302 || out.Headers["Location"][0] != "/next" || followed.Load() != 0 {
		t.Fatalf("outcome = %+v followed=%d", out, followed.Load())
	}
}

func TestExecuteFollowsRedirectsWhenAsked(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/next" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"arrived":true}`))
			return
		}
		http.Redirect(w, r, "/next", http.StatusFound)
	}))
	defer srv.Close()

	out := engine().Execute(context.Background(), localEnv(srv.URL), prepared("GET", srv.URL+"/start", ""), Options{FollowRedirects: true})
	if out.StatusCode != 200 || string(out.Body) != `{"arrived":true}` {
		t.Fatalf("outcome = %+v", out)
	}
}

func TestExecuteRedirectsCannotReachForbiddenAddresses(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
	}))
	defer srv.Close()

	out := engine().Execute(context.Background(), localEnv(srv.URL), prepared("GET", srv.URL, ""), Options{FollowRedirects: true, TimeoutMs: 2000})
	if out.Status != ResultFailed || !strings.HasPrefix(out.Error, "blocked:") {
		t.Fatalf("a redirect must go through the same guard: %+v", out)
	}
}

func TestExecuteStopsRedirectLoops(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, fmt.Sprintf("%s?n=%s", r.URL.Path, r.URL.Query().Get("n")+"x"), http.StatusFound)
	}))
	defer srv.Close()

	out := engine().Execute(context.Background(), localEnv(srv.URL), prepared("GET", srv.URL, ""), Options{FollowRedirects: true})
	if out.Status != ResultFailed || !strings.Contains(out.Error, "too many redirects") {
		t.Fatalf("outcome = %+v", out)
	}
}

func TestExecuteBoundsTheResponseBody(t *testing.T) {
	big := bytes.Repeat([]byte("x"), 50_000)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(big)
	}))
	defer srv.Close()

	out := engine().Execute(context.Background(), localEnv(srv.URL), prepared("GET", srv.URL, ""), Options{})
	if out.Status != ResultSucceeded || out.BodyOmitted != "too_large" || out.Body != nil {
		t.Fatalf("outcome = %+v", out)
	}
}

func TestExecuteOmitsNonJSONResponses(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte("<html>hi</html>"))
	}))
	defer srv.Close()

	out := engine().Execute(context.Background(), localEnv(srv.URL), prepared("GET", srv.URL, ""), Options{})
	if out.BodyOmitted != "unsupported_content_type" || out.Body != nil {
		t.Fatalf("outcome = %+v", out)
	}
}

func TestExecuteReadsGzipResponsesTransparently(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Encoding", "gzip")
		gz := gzip.NewWriter(w)
		_, _ = gz.Write([]byte(`{"compressed":true}`))
		_ = gz.Close()
	}))
	defer srv.Close()

	out := engine().Execute(context.Background(), localEnv(srv.URL), prepared("GET", srv.URL, ""), Options{})
	if string(out.Body) != `{"compressed":true}` {
		t.Fatalf("outcome = %+v", out)
	}
}

func TestExecuteEmptyResponseBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	defer srv.Close()

	out := engine().Execute(context.Background(), localEnv(srv.URL), prepared("DELETE", srv.URL+"/x", ""), Options{})
	if out.Status != ResultSucceeded || out.StatusCode != 204 || out.Body != nil || out.BodyOmitted != "" {
		t.Fatalf("outcome = %+v", out)
	}
}

func TestExecuteBadPreparedRequest(t *testing.T) {
	out := engine().Execute(context.Background(), localEnv("http://127.0.0.1"), Prepared{Method: "NOT A METHOD", URL: "http://127.0.0.1/", Header: http_Header()}, Options{})
	if out.Status != ResultFailed {
		t.Fatalf("outcome = %+v", out)
	}
}

func TestExecuteIgnoresProxyEnvironmentVariables(t *testing.T) {
	var proxied atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { proxied.Add(1) }))
	defer proxy.Close()
	t.Setenv("HTTP_PROXY", proxy.URL)
	t.Setenv("http_proxy", proxy.URL)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer srv.Close()

	out := engine().Execute(context.Background(), localEnv(srv.URL), prepared("GET", srv.URL, ""), Options{})
	if out.StatusCode != 200 || proxied.Load() != 0 {
		t.Fatalf("a proxy would bypass the destination guard: %+v proxied=%d", out, proxied.Load())
	}
}
