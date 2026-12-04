package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/admin"
	"github.com/Barnyvic/api-traffic-replay-system/internal/collector"
)

func (s *stack) adminDo(method, path string, body any) (int, map[string]any) {
	s.t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, s.admin.URL+path, rd)
	req.Header.Set("Authorization", "Bearer "+adminToken)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		s.t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

type target struct {
	*httptest.Server
	mu   sync.Mutex
	reqs []seenRequest
}

type seenRequest struct {
	Method, URL string
	Header      http.Header
	Body        string
}

func newTarget(t *testing.T, handler func(w http.ResponseWriter, r *http.Request)) *target {
	t.Helper()
	tg := &target{}
	tg.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		tg.mu.Lock()
		tg.reqs = append(tg.reqs, seenRequest{r.Method, r.URL.String(), r.Header.Clone(), string(b)})
		tg.mu.Unlock()
		if handler != nil {
			handler(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(201)
		_, _ = w.Write([]byte(`{"id":"pay_replayed","status":"PENDING_REVIEW","accessToken":"TARGET-SECRET"}`))
	}))
	t.Cleanup(tg.Close)
	return tg
}

func (tg *target) seen() []seenRequest {
	tg.mu.Lock()
	defer tg.mu.Unlock()
	return append([]seenRequest(nil), tg.reqs...)
}

func (s *stack) captureAPayment() string {
	s.t.Helper()
	resp, _ := post(s.t, s.front.URL+"/payments?access_token=ORIGINAL-QUERY-SECRET&page=1",
		`{"accountId":"acc_1","amount":2500,"pin":"ORIGINAL-PIN-1234"}`,
		map[string]string{"Authorization": "Bearer ORIGINAL-PROD-TOKEN", "Cookie": "sid=ORIGINAL-COOKIE", "X-Forwarded-For": "203.0.113.9"})
	id := resp.Header.Get(collector.CaptureIDHeader)
	if id == "" {
		s.t.Fatal("no capture id")
	}
	s.flush()
	return id
}

func (s *stack) createEnvironment(body map[string]any) string {
	s.t.Helper()
	status, out := s.adminDo("POST", "/admin/v1/environments", body)
	if status != 201 {
		s.t.Fatalf("create environment = %d %v", status, out)
	}
	return out["id"].(string)
}

func (s *stack) waitReplay(id string) map[string]any {
	s.t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		_, job := s.adminDo("GET", "/admin/v1/replays/"+id, nil)
		switch job["status"] {
		case "QUEUED", "RUNNING":
			time.Sleep(20 * time.Millisecond)
		default:
			return job
		}
	}
	s.t.Fatalf("replay %s never finished", id)
	return nil
}

func localEnvBody(name, url string, extra map[string]any) map[string]any {
	b := map[string]any{"name": name, "baseUrl": url, "enabled": true, "allowInternal": true, "allowedMethods": []string{"GET", "POST"}}
	for k, v := range extra {
		b[k] = v
	}
	return b
}

func TestACapturedRequestCanBeReplayedToALocalTarget(t *testing.T) {
	t.Setenv("RF_TEST_TARGET_TOKEN", "Bearer TARGET-TEST-CREDENTIAL")
	s := newStack(t, opts{upstream: paymentsUpstream()})
	tg := newTarget(t, nil)

	captureID := s.captureAPayment()
	envID := s.createEnvironment(localEnvBody("local", tg.URL, map[string]any{"credentialRef": "env:RF_TEST_TARGET_TOKEN"}))

	status, job := s.adminDo("POST", "/admin/v1/replays", map[string]any{
		"captureId": "cap_" + captureID, "environmentId": envID,
		"options": map[string]any{
			"confirmMutating": true, "timeoutMs": 5000,
			"queryOverrides":  map[string]any{"access_token": "test-token"},
			"bodyOverrides":   map[string]any{"pin": "0000"},
			"headerOverrides": map[string]string{"X-Replay-Run": "true"},
		},
	})
	if status != 202 || job["status"] != "QUEUED" || job["captureId"] != "cap_"+captureID {
		t.Fatalf("create replay = %d %v", status, job)
	}
	done := s.waitReplay(job["id"].(string))
	if done["status"] != "COMPLETED" || done["completedRequests"] != float64(1) {
		t.Fatalf("job = %v", done)
	}

	reqs := tg.seen()
	if len(reqs) != 1 {
		t.Fatalf("the target received %d requests", len(reqs))
	}
	got := reqs[0]
	if got.Method != "POST" || !strings.HasPrefix(got.URL, "/payments?") || !strings.Contains(got.URL, "access_token=test-token") || !strings.Contains(got.URL, "page=1") {
		t.Errorf("target saw %s %s", got.Method, got.URL)
	}
	if !strings.Contains(got.Body, `"pin":"0000"`) || !strings.Contains(got.Body, `"accountId":"acc_1"`) || strings.Contains(got.Body, "REDACTED") || strings.Contains(got.Body, "ORIGINAL-PIN") {
		t.Errorf("target body = %s", got.Body)
	}
	if got.Header.Get("Authorization") != "Bearer TARGET-TEST-CREDENTIAL" {
		t.Errorf("only the environment credential may be sent: %q", got.Header.Get("Authorization"))
	}
	for _, h := range []string{"Cookie", "X-Forwarded-For"} {
		if got.Header.Get(h) != "" {
			t.Errorf("%s from the original request must not be replayed: %q", h, got.Header.Get(h))
		}
	}
	if got.Header.Get("X-Replay-Run") != "true" || got.Header.Get("X-Replayflow-Replay") != "true" || got.Header.Get("X-Replayflow-Capture-Id") != captureID {
		t.Errorf("headers = %v", got.Header)
	}

	_, results := s.adminDo("GET", "/admin/v1/replays/"+job["id"].(string)+"/results", nil)
	res := results["items"].([]any)[0].(map[string]any)
	if res["status"] != "SUCCEEDED" || res["statusCode"] != float64(201) || res["captureId"] != "cap_"+captureID || res["attemptCount"] != float64(1) {
		t.Fatalf("result = %v", res)
	}
	body := res["responseBody"].(map[string]any)
	if body["id"] != "pay_replayed" || body["accessToken"] != "[REDACTED]" {
		t.Errorf("stored response = %v", body)
	}
	if strings.Contains(res["targetUrl"].(string), "test-token") {
		t.Errorf("targetUrl = %v", res["targetUrl"])
	}

	var dump string
	err := s.pool.QueryRow(context.Background(),
		`SELECT (SELECT coalesce(string_agg(j::text, ' '), '') FROM replay_jobs j) || ' ' ||
		        (SELECT coalesce(string_agg(r::text, ' '), '') FROM replay_results r) || ' ' ||
		        (SELECT coalesce(string_agg(e::text, ' '), '') FROM environments e)`).Scan(&dump)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"TARGET-TEST-CREDENTIAL", "test-token", "0000", "TARGET-SECRET", "ORIGINAL-PIN", "ORIGINAL-PROD-TOKEN", "ORIGINAL-QUERY-SECRET"} {
		if strings.Contains(dump, secret) {
			t.Errorf("secret %q reached the replay tables", secret)
		}
	}
}

func TestReplayIsSkippedWhileRedactedValuesAreUnresolved(t *testing.T) {
	s := newStack(t, opts{upstream: paymentsUpstream()})
	tg := newTarget(t, nil)
	captureID := s.captureAPayment()
	envID := s.createEnvironment(localEnvBody("local", tg.URL, nil))

	_, job := s.adminDo("POST", "/admin/v1/replays", map[string]any{
		"captureId": captureID, "environmentId": envID, "options": map[string]any{"confirmMutating": true},
	})
	done := s.waitReplay(job["id"].(string))

	_, results := s.adminDo("GET", "/admin/v1/replays/"+job["id"].(string)+"/results", nil)
	res := results["items"].([]any)[0].(map[string]any)
	if done["status"] != "FAILED" || res["status"] != "SKIPPED" || !strings.Contains(res["errorMessage"].(string), "body:$.pin") {
		t.Fatalf("job=%v result=%v", done, res)
	}
	if len(tg.seen()) != 0 {
		t.Fatal("nothing may reach the target while redacted placeholders are unresolved")
	}
}

func TestEnvironmentPolicyIsEnforced(t *testing.T) {
	s := newStack(t, opts{upstream: paymentsUpstream()})
	tg := newTarget(t, nil)
	captureID := s.captureAPayment()
	opts := map[string]any{"confirmMutating": true, "queryOverrides": map[string]any{"access_token": "t"}, "bodyOverrides": map[string]any{"pin": "0"}}

	readOnly := s.createEnvironment(localEnvBody("read-only", tg.URL, map[string]any{"allowedMethods": []string{"GET"}}))
	status, out := s.adminDo("POST", "/admin/v1/replays", map[string]any{"captureId": captureID, "environmentId": readOnly, "options": opts})
	if status != 422 || out["error"].(map[string]any)["code"] != "policy_violation" {
		t.Errorf("POST on a read-only environment = %d %v", status, out)
	}

	writable := s.createEnvironment(localEnvBody("writable", tg.URL, nil))
	unconfirmed := map[string]any{"queryOverrides": map[string]any{"access_token": "t"}, "bodyOverrides": map[string]any{"pin": "0"}}
	status, out = s.adminDo("POST", "/admin/v1/replays", map[string]any{"captureId": captureID, "environmentId": writable, "options": unconfirmed})
	if status != 422 || !strings.Contains(out["error"].(map[string]any)["message"].(string), "confirmMutating") {
		t.Errorf("an unconfirmed POST = %d %v", status, out)
	}

	disabled := s.createEnvironment(localEnvBody("disabled", tg.URL, map[string]any{"enabled": false}))
	status, out = s.adminDo("POST", "/admin/v1/replays", map[string]any{"captureId": captureID, "environmentId": disabled, "options": opts})
	if status != 409 || out["error"].(map[string]any)["code"] != "environment_disabled" {
		t.Errorf("a disabled environment = %d %v", status, out)
	}
	if len(tg.seen()) != 0 {
		t.Fatal("rejected replays must never reach the target")
	}
}

func TestDangerousEnvironmentsCannotBeRegistered(t *testing.T) {
	s := newStack(t, opts{upstream: paymentsUpstream()})

	for name, body := range map[string]map[string]any{
		"metadata service":         {"name": "m1", "baseUrl": "http://169.254.169.254/latest/meta-data", "allowInternal": true},
		"loopback without opt-in":  {"name": "m2", "baseUrl": "http://127.0.0.1:9001"},
		"localhost without opt-in": {"name": "m3", "baseUrl": "http://localhost:9001"},
		"private range w/o opt-in": {"name": "m4", "baseUrl": "http://10.0.0.5"},
		"credentials in the URL":   {"name": "m5", "baseUrl": "https://user:pass@staging.example.com"},
		"not http":                 {"name": "m6", "baseUrl": "file:///etc/passwd"},
		"a pasted secret as ref":   {"name": "m7", "baseUrl": "https://staging.example.com", "credentialRef": "Bearer sk_live_PASTED"},
		"unsupported method":       {"name": "m8", "baseUrl": "https://staging.example.com", "allowedMethods": []string{"TRACE"}},
	} {
		status, out := s.adminDo("POST", "/admin/v1/environments", body)
		if status != 400 {
			t.Errorf("%s: %d %v", name, status, out)
		}
		if strings.Contains(string(mustJSON(out)), "sk_live_PASTED") {
			t.Errorf("%s: the response echoed the pasted secret", name)
		}
	}
	_, list := s.adminDo("GET", "/admin/v1/environments", nil)
	if len(list["items"].([]any)) != 0 {
		t.Fatal("rejected environments must not be stored")
	}
}

func mustJSON(v any) []byte { b, _ := json.Marshal(v); return b }

func TestProductionCannotBeEnabledAsAReplayTarget(t *testing.T) {
	s := newStack(t, opts{upstream: paymentsUpstream()})

	status, out := s.adminDo("POST", "/admin/v1/environments", map[string]any{
		"name": "production", "baseUrl": "https://api.example.com", "production": true, "enabled": true})
	if status != 403 {
		t.Fatalf("enabling production = %d %v", status, out)
	}
	id := s.createEnvironment(map[string]any{"name": "production", "baseUrl": "https://api.example.com", "production": true})
	status, _ = s.adminDo("PATCH", "/admin/v1/environments/"+id, map[string]any{"enabled": true})
	if status != 403 {
		t.Fatalf("enabling it afterwards = %d", status)
	}
	_, env := s.adminDo("GET", "/admin/v1/environments/"+id, nil)
	if env["enabled"] != false || env["production"] != true {
		t.Fatalf("environment = %v", env)
	}
}

func TestReplayCannotBeRedirectedIntoTheMetadataService(t *testing.T) {
	s := newStack(t, opts{upstream: paymentsUpstream()})
	tg := newTarget(t, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
	})
	id := s.captureAGet()
	envID := s.createEnvironment(localEnvBody("redirector", tg.URL, nil))

	_, job := s.adminDo("POST", "/admin/v1/replays", map[string]any{
		"captureId": id, "environmentId": envID, "options": map[string]any{"followRedirects": true, "timeoutMs": 3000}})
	done := s.waitReplay(job["id"].(string))

	_, results := s.adminDo("GET", "/admin/v1/replays/"+job["id"].(string)+"/results", nil)
	res := results["items"].([]any)[0].(map[string]any)
	if done["status"] != "FAILED" || res["status"] != "FAILED" || !strings.HasPrefix(res["errorMessage"].(string), "blocked:") {
		t.Fatalf("job=%v result=%v", done, res)
	}
}

func (s *stack) captureAGet() string {
	s.t.Helper()
	req, _ := http.NewRequest("GET", s.front.URL+"/users/42", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		s.t.Fatal(err)
	}
	resp.Body.Close()
	s.flush()
	return resp.Header.Get(collector.CaptureIDHeader)
}

func TestACancelledReplayStops(t *testing.T) {
	s := newStack(t, opts{upstream: paymentsUpstream()})
	started := make(chan struct{}, 1)
	tg := newTarget(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-r.Context().Done()
	})
	id := s.captureAGet()
	envID := s.createEnvironment(localEnvBody("slow", tg.URL, nil))

	_, job := s.adminDo("POST", "/admin/v1/replays", map[string]any{
		"captureId": id, "environmentId": envID, "options": map[string]any{"timeoutMs": 30000}})
	<-started

	begin := time.Now()
	status, _ := s.adminDo("POST", "/admin/v1/replays/"+job["id"].(string)+"/cancel", nil)
	if status != 202 {
		t.Fatalf("cancel = %d", status)
	}
	done := s.waitReplay(job["id"].(string))
	if done["status"] != "CANCELLED" || time.Since(begin) > 3*time.Second {
		t.Fatalf("job = %v after %v", done, time.Since(begin))
	}
	if status, _ := s.adminDo("POST", "/admin/v1/replays/"+job["id"].(string)+"/cancel", nil); status != 409 {
		t.Fatalf("cancelling a finished job = %d, want 409", status)
	}
}

func TestATargetThatNeverAnswersTimesOutCleanly(t *testing.T) {
	s := newStack(t, opts{upstream: paymentsUpstream()})
	tg := newTarget(t, func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	id := s.captureAGet()
	envID := s.createEnvironment(localEnvBody("hung", tg.URL, nil))

	_, job := s.adminDo("POST", "/admin/v1/replays", map[string]any{
		"captureId": id, "environmentId": envID, "options": map[string]any{"timeoutMs": 200}})
	s.waitReplay(job["id"].(string))

	_, results := s.adminDo("GET", "/admin/v1/replays/"+job["id"].(string)+"/results", nil)
	if res := results["items"].([]any)[0].(map[string]any); res["status"] != "TIMED_OUT" {
		t.Fatalf("result = %v", res)
	}
}

func TestEnvironmentManagement(t *testing.T) {
	s := newStack(t, opts{upstream: paymentsUpstream()})
	tg := newTarget(t, nil)
	id := s.createEnvironment(localEnvBody("staging", tg.URL, nil))

	if status, _ := s.adminDo("POST", "/admin/v1/environments", localEnvBody("STAGING", tg.URL, nil)); status != 409 {
		t.Errorf("duplicate name = %d", status)
	}
	status, env := s.adminDo("PATCH", "/admin/v1/environments/"+id, map[string]any{"enabled": false, "allowedMethods": []string{"get"}})
	if status != 200 || env["enabled"] != false || env["allowedMethods"].([]any)[0] != "GET" {
		t.Errorf("patch = %d %v", status, env)
	}
	if status, _ := s.adminDo("PATCH", "/admin/v1/environments/"+id, map[string]any{"baseUrl": "http://169.254.169.254"}); status != 400 {
		t.Errorf("patching to a metadata address = %d", status)
	}

	captureID := s.captureAGet()
	s.adminDo("PATCH", "/admin/v1/environments/"+id, map[string]any{"enabled": true})
	_, job := s.adminDo("POST", "/admin/v1/replays", map[string]any{"captureId": captureID, "environmentId": id})
	s.waitReplay(job["id"].(string))

	if status, _ := s.adminDo("DELETE", "/admin/v1/environments/"+id, nil); status != 409 {
		t.Errorf("deleting an environment with history = %d, want 409", status)
	}
	unused := s.createEnvironment(localEnvBody("unused", tg.URL, nil))
	if status, _ := s.adminDo("DELETE", "/admin/v1/environments/"+unused, nil); status != 204 {
		t.Errorf("deleting an unused environment = %d", status)
	}
	if status, _ := s.adminDo("GET", "/admin/v1/environments/"+unused, nil); status != 404 {
		t.Errorf("get after delete = %d", status)
	}
}

func TestReplayListingAndUnknownResources(t *testing.T) {
	s := newStack(t, opts{upstream: paymentsUpstream()})
	tg := newTarget(t, nil)
	captureID := s.captureAGet()
	envID := s.createEnvironment(localEnvBody("local", tg.URL, nil))

	var ids []string
	for i := 0; i < 3; i++ {
		_, job := s.adminDo("POST", "/admin/v1/replays", map[string]any{"captureId": captureID, "environmentId": envID})
		ids = append(ids, job["id"].(string))
	}
	for _, id := range ids {
		s.waitReplay(id)
	}

	_, page := s.adminDo("GET", "/admin/v1/replays?status=COMPLETED&limit=2", nil)
	if len(page["items"].([]any)) != 2 || page["nextCursor"] == "" {
		t.Fatalf("page = %v", page)
	}
	_, rest := s.adminDo("GET", "/admin/v1/replays?status=COMPLETED&limit=2&cursor="+page["nextCursor"].(string), nil)
	if len(rest["items"].([]any)) != 1 {
		t.Fatalf("second page = %v", rest)
	}

	for _, ep := range [][2]string{{"GET", "/admin/v1/replays/rpl_" + captureUUID}, {"GET", "/admin/v1/replays/nope"}, {"GET", "/admin/v1/replays/nope/results"}, {"POST", "/admin/v1/replays/nope/cancel"}} {
		if status, _ := s.adminDo(ep[0], ep[1], nil); status != 404 {
			t.Errorf("%s %s = %d, want 404", ep[0], ep[1], status)
		}
	}
	status, _ := s.adminDo("POST", "/admin/v1/replays", map[string]any{"captureId": "cap_" + captureUUID, "environmentId": envID})
	if status != 404 {
		t.Errorf("replaying an unknown capture = %d", status)
	}
	if code, _ := s.adminGet("/admin/v1/replays"); code != 200 {
		t.Errorf("list = %d", code)
	}
	_ = admin.IDPrefix
}

const captureUUID = "0a1b2c3d-1111-4222-8333-444455556666"
