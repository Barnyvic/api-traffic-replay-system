package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Barnyvic/api-traffic-replay-system/internal/admin"
	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/collection"
	"github.com/Barnyvic/api-traffic-replay-system/internal/collector"
	"github.com/Barnyvic/api-traffic-replay-system/internal/comparator"
	"github.com/Barnyvic/api-traffic-replay-system/internal/environment"
	"github.com/Barnyvic/api-traffic-replay-system/internal/replay"
	"github.com/Barnyvic/api-traffic-replay-system/internal/sanitization"
	"github.com/Barnyvic/api-traffic-replay-system/internal/storage"
)

const adminToken = "integration-test-admin-token"

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type stack struct {
	t        *testing.T
	pool     *pgxpool.Pool
	pipeline *capture.Pipeline
	front    *httptest.Server
	admin    *httptest.Server
	upstream *httptest.Server
}

type opts struct {
	upstream     http.Handler
	maxBody      int64
	queue        int
	workers      int
	upstreamWait time.Duration
	slowStore    time.Duration
	closePool    bool
	ignorePaths  []string
}

type slowStore struct {
	capture.Store
	delay time.Duration
}

func (s slowStore) Save(ctx context.Context, c capture.Capture) error {
	time.Sleep(s.delay)
	return s.Store.Save(ctx, c)
}

func newStack(t *testing.T, o opts) *stack {
	t.Helper()
	dbURL := os.Getenv("REPLAYFLOW_TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("REPLAYFLOW_TEST_DATABASE_URL not set")
	}
	if err := storage.Migrate(dbURL); err != nil {
		t.Fatal(err)
	}
	pool, err := storage.Open(context.Background(), dbURL)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), `TRUNCATE captures, environments, replay_jobs, collections CASCADE`); err != nil {
		t.Fatal(err)
	}

	repo := storage.NewCaptureRepo(pool)
	var store capture.Store = repo
	if o.slowStore > 0 {
		store = slowStore{Store: repo, delay: o.slowStore}
	}
	if o.queue == 0 {
		o.queue = 100
	}
	if o.workers == 0 {
		o.workers = 2
	}
	pipeline, err := capture.NewPipeline(capture.Options{Store: store, Policy: sanitization.Default(), Logger: quiet, QueueSize: o.queue, Workers: o.workers})
	if err != nil {
		t.Fatal(err)
	}

	up := httptest.NewServer(o.upstream)
	upURL, _ := url.Parse(up.URL)
	proxy, err := collector.New(collector.Config{
		Upstream: upURL, Sink: pipeline, ServiceName: "payments", Environment: "production",
		MaxBodyBytes: o.maxBody, ResponseHeaderTimeout: o.upstreamWait, ExposeCaptureID: true, Logger: quiet,
	})
	if err != nil {
		t.Fatal(err)
	}
	envRepo := storage.NewEnvironmentRepo(pool)
	collections := collection.NewService(storage.NewCollectionRepo(pool), capture.NewID)
	ignore, err := comparator.ParsePaths(o.ignorePaths)
	if err != nil {
		t.Fatal(err)
	}
	replays, err := replay.NewService(replay.ServiceConfig{
		IgnorePaths: ignore, Collections: collections,
		Repo: storage.NewReplayRepo(pool), Envs: envRepo, Captures: repo, Policy: sanitization.Default(),
		Engine: replay.NewEngine(sanitization.Default(), 0), Logger: quiet, Workers: 2, QueueSize: 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	adm, err := admin.New(admin.Config{
		Captures: repo, Environments: environment.NewService(envRepo, false, capture.NewID), Replays: replays,
		Collections: collections, Token: adminToken, Logger: quiet,
	})
	if err != nil {
		t.Fatal(err)
	}

	s := &stack{t: t, pool: pool, pipeline: pipeline, upstream: up,
		front: httptest.NewServer(proxy), admin: httptest.NewServer(adm)}

	if o.closePool {
		pool.Close()
	}
	t.Cleanup(func() {
		s.front.Close()
		s.admin.Close()
		s.upstream.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = pipeline.Close(ctx)
		_ = replays.Close(ctx)
		if !o.closePool {
			pool.Close()
		}
	})
	return s
}

func (s *stack) flush() {
	s.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st := s.pipeline.Stats()
		if st.Stored+st.Failed >= st.Submitted && st.QueueDepth == 0 {
			time.Sleep(20 * time.Millisecond)
			if st2 := s.pipeline.Stats(); st2.Stored+st2.Failed >= st2.Submitted {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	s.t.Fatalf("pipeline never drained: %+v", s.pipeline.Stats())
}

func (s *stack) adminGet(path string) (int, map[string]any) {
	s.t.Helper()
	req, _ := http.NewRequest("GET", s.admin.URL+path, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		s.t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func paymentsUpstream() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Set-Cookie", "session=SESSION-SECRET-VALUE")
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, `{"id":"pay_1","accessToken":"RESPONSE-TOKEN-VALUE","received":%s}`, bytes.TrimSpace(body))
	})
}

func post(t *testing.T, url string, body string, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	req, _ := http.NewRequest("POST", url, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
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

func TestARequestIsForwardedCapturedSanitisedAndRetrievable(t *testing.T) {
	s := newStack(t, opts{upstream: paymentsUpstream()})

	resp, body := post(t, s.front.URL+"/payments?access_token=URL-SECRET-VALUE&page=1",
		`{"accountId":"acc_1","amount":2500,"pin":"PIN-SECRET-1234","card":{"cvv":"CVV-SECRET-999"}}`,
		map[string]string{"Authorization": "Bearer HEADER-SECRET-VALUE", "Cookie": "sid=COOKIE-SECRET-VALUE", "X-Request-Id": "req-int-1"})

	if resp.StatusCode != 201 || !strings.Contains(string(body), `"id":"pay_1"`) || !strings.Contains(string(body), "PIN-SECRET-1234") {
		t.Fatalf("the client must get the real, unredacted response: %d %s", resp.StatusCode, body)
	}
	captureID := resp.Header.Get(collector.CaptureIDHeader)
	if captureID == "" {
		t.Fatal("no capture id was exposed")
	}
	s.flush()

	status, detail := s.adminGet("/admin/v1/captures/" + admin.IDPrefix + captureID)
	if status != 200 || detail["serviceName"] != "payments" || detail["path"] != "/payments" ||
		detail["requestId"] != "req-int-1" || detail["responseStatus"] != float64(201) || detail["redacted"] != true ||
		detail["redactionVersion"] != sanitization.DefaultVersion {
		t.Fatalf("detail = %d %v", status, detail)
	}

	_, req := s.adminGet("/admin/v1/captures/" + captureID + "/request")
	reqBody := req["body"].(map[string]any)
	if reqBody["pin"] != "[REDACTED]" || reqBody["card"].(map[string]any)["cvv"] != "[REDACTED]" || reqBody["amount"] != float64(2500) {
		t.Errorf("stored request body = %v", reqBody)
	}
	if req["headers"].(map[string]any)["Authorization"].([]any)[0] != "[REDACTED]" {
		t.Errorf("stored headers = %v", req["headers"])
	}

	_, resp2 := s.adminGet("/admin/v1/captures/" + captureID + "/response")
	if resp2["body"].(map[string]any)["accessToken"] != "[REDACTED]" || resp2["body"].(map[string]any)["id"] != "pay_1" {
		t.Errorf("stored response body = %v", resp2["body"])
	}

	var dump string
	if err := s.pool.QueryRow(context.Background(), `SELECT captures::text FROM captures WHERE id = $1`, captureID).Scan(&dump); err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"URL-SECRET-VALUE", "PIN-SECRET-1234", "CVV-SECRET-999", "HEADER-SECRET-VALUE", "COOKIE-SECRET-VALUE", "SESSION-SECRET-VALUE", "RESPONSE-TOKEN-VALUE"} {
		if strings.Contains(dump, secret) {
			t.Errorf("secret %q is present in the stored row: %s", secret, dump)
		}
	}
}

func TestTrafficKeepsFlowingWhenStorageIsDown(t *testing.T) {
	s := newStack(t, opts{upstream: paymentsUpstream(), closePool: true})

	for i := 0; i < 5; i++ {
		resp, body := post(t, s.front.URL+"/payments", `{"amount":1}`, nil)
		if resp.StatusCode != 201 || !strings.Contains(string(body), "pay_1") {
			t.Fatalf("request %d broke while storage was down: %d %s", i, resp.StatusCode, body)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for s.pipeline.Stats().Failed < 5 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if st := s.pipeline.Stats(); st.Failed != 5 || st.Stored != 0 {
		t.Fatalf("failures must be counted, not hidden: %+v", st)
	}
}

func TestOverloadDropsCapturesNotRequests(t *testing.T) {
	s := newStack(t, opts{upstream: paymentsUpstream(), queue: 2, workers: 1, slowStore: 150 * time.Millisecond})

	const requests = 40
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, _ := post(t, s.front.URL+"/payments", `{"amount":1}`, nil)
			if resp.StatusCode != 201 {
				t.Errorf("a client request failed under capture overload: %d", resp.StatusCode)
			}
		}()
	}
	wg.Wait()
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("requests were slowed down to storage speed (%v)", elapsed)
	}

	st := s.pipeline.Stats()
	if st.Dropped == 0 || st.Submitted+st.Dropped != requests {
		t.Fatalf("expected drops and full accounting, got %+v", st)
	}
	s.flush()
}

func TestLargePayloadsPassThroughAndAreMarkedTruncated(t *testing.T) {
	big := strings.Repeat("x", 300_000)
	s := newStack(t, opts{maxBody: 4096, upstream: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, _ := io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"received":%d,"echo":"%s"}`, n, big)
	})})

	resp, body := post(t, s.front.URL+"/upload", `{"data":"`+big+`"}`, nil)
	id := resp.Header.Get(collector.CaptureIDHeader)

	if !strings.Contains(string(body), fmt.Sprintf(`"received":%d`, len(big)+11)) || len(body) < 300_000 {
		t.Fatalf("payload was not passed through in full (%d bytes back)", len(body))
	}
	s.flush()

	_, detail := s.adminGet("/admin/v1/captures/" + id)
	if detail["bodyTruncated"] != true {
		t.Errorf("detail = %v", detail)
	}
	_, req := s.adminGet("/admin/v1/captures/" + id + "/request")
	if req["bodyOmitted"] != capture.OmittedTooLarge || req["body"] != nil {
		t.Errorf("request = %v", req)
	}
	_, res := s.adminGet("/admin/v1/captures/" + id + "/response")
	if res["bodyOmitted"] != capture.OmittedTooLarge {
		t.Errorf("response = %v", res)
	}
}

func TestUpstreamFailuresAreCapturedWithTheStatusTheClientSaw(t *testing.T) {
	s := newStack(t, opts{upstreamWait: 150 * time.Millisecond, upstream: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/boom":
			w.WriteHeader(500)
			_, _ = w.Write([]byte(`{"error":"upstream exploded"}`))
		case "/hang":
			time.Sleep(2 * time.Second)
		}
	})})

	for path, want := range map[string]int{"/boom": 500, "/hang": 504} {
		resp, _ := post(t, s.front.URL+path, `{}`, nil)
		if resp.StatusCode != want {
			t.Fatalf("%s: client got %d, want %d", path, resp.StatusCode, want)
		}
	}
	s.flush()

	for status, want := range map[string]int{"500": 1, "504": 1} {
		code, page := s.adminGet("/admin/v1/captures?status=" + status)
		if code != 200 || len(page["items"].([]any)) != want {
			t.Errorf("status %s: %d %v", status, code, page)
		}
	}
}

func TestMalformedAndNonJSONBodiesNeverBreakCapture(t *testing.T) {
	s := newStack(t, opts{upstream: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte("<html>ok</html>"))
	})})

	resp, body := post(t, s.front.URL+"/form", `{"truncated":`, nil)
	id := resp.Header.Get(collector.CaptureIDHeader)
	if resp.StatusCode != 200 || string(body) != "<html>ok</html>" {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	s.flush()

	_, req := s.adminGet("/admin/v1/captures/" + id + "/request")
	_, res := s.adminGet("/admin/v1/captures/" + id + "/response")
	if req["bodyOmitted"] != capture.OmittedNotJSON || res["bodyOmitted"] != capture.OmittedUnsupportedType {
		t.Errorf("request=%v response=%v", req, res)
	}
}

func TestFilteringAndPagingOverRealTraffic(t *testing.T) {
	s := newStack(t, opts{upstream: paymentsUpstream()})

	for i := 0; i < 12; i++ {
		post(t, s.front.URL+fmt.Sprintf("/payments/%d", i%3), `{"a":1}`, nil)
	}
	s.flush()

	seen := map[string]bool{}
	cursor := ""
	for page := 0; page < 10; page++ {
		path := "/admin/v1/captures?limit=5&method=POST"
		if cursor != "" {
			path += "&cursor=" + cursor
		}
		_, body := s.adminGet(path)
		for _, it := range body["items"].([]any) {
			id := it.(map[string]any)["id"].(string)
			if seen[id] {
				t.Fatalf("duplicate %s across pages", id)
			}
			seen[id] = true
		}
		next, _ := body["nextCursor"].(string)
		if next == "" {
			break
		}
		cursor = next
	}
	if len(seen) != 12 {
		t.Fatalf("paged through %d of 12 captures", len(seen))
	}

	_, body := s.adminGet("/admin/v1/captures?path=/payments/1")
	if n := len(body["items"].([]any)); n != 4 {
		t.Fatalf("path filter returned %d, want 4", n)
	}
}

func TestDeletedCapturesAreGone(t *testing.T) {
	s := newStack(t, opts{upstream: paymentsUpstream()})
	resp, _ := post(t, s.front.URL+"/payments", `{"a":1}`, nil)
	id := resp.Header.Get(collector.CaptureIDHeader)
	s.flush()

	req, _ := http.NewRequest("DELETE", s.admin.URL+"/admin/v1/captures/"+admin.IDPrefix+id, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)
	del, err := http.DefaultClient.Do(req)
	if err != nil || del.StatusCode != 204 {
		t.Fatalf("delete: %v %v", err, del)
	}
	if code, _ := s.adminGet("/admin/v1/captures/" + id); code != 404 {
		t.Fatalf("after delete: %d", code)
	}
}
