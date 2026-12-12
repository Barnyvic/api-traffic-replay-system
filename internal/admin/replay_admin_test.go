package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/environment"
	"github.com/Barnyvic/api-traffic-replay-system/internal/replay"
)

const (
	envUUID = "11111111-aaaa-4bbb-8ccc-222222222222"
	jobUUID = "33333333-aaaa-4bbb-8ccc-444444444444"
	capUUID = "0a1b2c3d-1111-4222-8333-444455556666"
)

type fakeEnvs struct {
	created   environment.Input
	patched   environment.Patch
	patchedID string
	deletedID string
	env       environment.Environment
	list      []environment.Environment
	err       error
}

func (f *fakeEnvs) Create(_ context.Context, in environment.Input) (environment.Environment, error) {
	f.created = in
	return f.env, f.err
}
func (f *fakeEnvs) Update(_ context.Context, id string, p environment.Patch) (environment.Environment, error) {
	f.patchedID, f.patched = id, p
	return f.env, f.err
}
func (f *fakeEnvs) Get(context.Context, string) (environment.Environment, error) { return f.env, f.err }
func (f *fakeEnvs) List(context.Context) ([]environment.Environment, error)      { return f.list, f.err }
func (f *fakeEnvs) Delete(_ context.Context, id string) error                    { f.deletedID = id; return f.err }

type fakeReplays struct {
	in      replay.CreateInput
	job     replay.Job
	page    replay.JobPage
	results []replay.Result
	filter  replay.JobFilter
	gotID   string
	err     error
}

func (f *fakeReplays) Create(_ context.Context, in replay.CreateInput) (replay.Job, error) {
	f.in = in
	return f.job, f.err
}
func (f *fakeReplays) Get(_ context.Context, id string) (replay.Job, error) {
	f.gotID = id
	return f.job, f.err
}
func (f *fakeReplays) List(_ context.Context, fl replay.JobFilter) (replay.JobPage, error) {
	f.filter = fl
	return f.page, f.err
}
func (f *fakeReplays) Results(_ context.Context, id string) ([]replay.Result, error) {
	f.gotID = id
	return f.results, f.err
}
func (f *fakeReplays) Recompare(_ context.Context, id string) ([]replay.Result, error) {
	f.gotID = id
	return f.results, f.err
}
func (f *fakeReplays) Cancel(_ context.Context, id string) (replay.Job, error) {
	f.gotID = id
	return f.job, f.err
}

func sampleEnv() environment.Environment {
	return environment.Environment{ID: envUUID, Name: "staging", BaseURL: "https://staging.example.com", CredentialRef: "env:STG",
		Enabled: true, AllowedMethods: []string{"GET", "POST"}, CreatedAt: time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC), UpdatedAt: time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)}
}

func sampleJob() replay.Job {
	return replay.Job{ID: jobUUID, EnvironmentID: envUUID, Status: replay.JobQueued, Concurrency: 1, Total: 1,
		Options: json.RawMessage(`{"timeoutMs":5000}`), CreatedAt: time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)}
}

func fullAPI(t *testing.T) (http.Handler, *fakeEnvs, *fakeReplays) {
	t.Helper()
	fe := &fakeEnvs{env: sampleEnv(), list: []environment.Environment{sampleEnv()}}
	fr := &fakeReplays{job: sampleJob()}
	h, err := New(Config{Captures: &fakeReader{byID: map[string]capture.Capture{}}, Environments: fe, Replays: fr, Token: token,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	return h, fe, fr
}

func send(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
	req.Header.Set("Authorization", "Bearer "+token)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func errBody(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	return decode(t, rec)["error"].(map[string]any)
}

func TestRoutesExistOnlyWhenTheirServicesAreConfigured(t *testing.T) {
	h, _ := newAPI(t)
	for _, path := range []string{"/admin/v1/environments", "/admin/v1/replays"} {
		if rec := call(h, "GET", path, nil); rec.Code != 404 {
			t.Errorf("%s = %d without its service", path, rec.Code)
		}
	}
	full, _, _ := fullAPI(t)
	for _, path := range []string{"/admin/v1/environments", "/admin/v1/replays"} {
		if rec := send(full, "GET", path, ""); rec.Code != 200 {
			t.Errorf("%s = %d", path, rec.Code)
		}
	}
}

func TestNewEndpointsRequireAuthentication(t *testing.T) {
	h, fe, fr := fullAPI(t)
	for _, ep := range [][2]string{
		{"POST", "/admin/v1/environments"}, {"GET", "/admin/v1/environments"}, {"GET", "/admin/v1/environments/" + envUUID},
		{"PATCH", "/admin/v1/environments/" + envUUID}, {"DELETE", "/admin/v1/environments/" + envUUID},
		{"POST", "/admin/v1/replays"}, {"GET", "/admin/v1/replays"}, {"GET", "/admin/v1/replays/" + jobUUID},
		{"POST", "/admin/v1/replays/" + jobUUID + "/cancel"}, {"GET", "/admin/v1/replays/" + jobUUID + "/results"},
		{"GET", "/admin/v1/replays/" + jobUUID + "/comparison"}, {"POST", "/admin/v1/replays/" + jobUUID + "/comparison"},
	} {
		req := httptest.NewRequest(ep[0], ep[1], strings.NewReader(`{}`))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 401 {
			t.Errorf("%s %s without a token = %d", ep[0], ep[1], rec.Code)
		}
	}
	if fe.created.Name != "" || fe.deletedID != "" || fr.in.CaptureID != "" || fr.gotID != "" {
		t.Fatal("unauthenticated requests must not reach the services")
	}
}

func TestCreateEnvironment(t *testing.T) {
	h, fe, _ := fullAPI(t)
	rec := send(h, "POST", "/admin/v1/environments", `{"name":"staging","baseUrl":"https://staging.example.com","credentialRef":"env:STG","enabled":true,"allowedMethods":["get","post"]}`)

	if rec.Code != 201 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if fe.created.Name != "staging" || fe.created.BaseURL != "https://staging.example.com" || fe.created.CredentialRef != "env:STG" ||
		!fe.created.Enabled || len(fe.created.AllowedMethods) != 2 {
		t.Errorf("input = %+v", fe.created)
	}
	body := decode(t, rec)
	if body["id"] != EnvironmentIDPrefix+envUUID || body["name"] != "staging" || body["credentialRef"] != "env:STG" || body["production"] != false {
		t.Errorf("body = %v", body)
	}
}

func TestEnvironmentErrorsMapToTheRightStatus(t *testing.T) {
	h, fe, _ := fullAPI(t)
	cases := []struct {
		err    error
		status int
		code   string
	}{
		{&environment.ValidationError{Problems: []string{"name must be 1 to 100 characters", "baseUrl: is required"}}, 400, "invalid_request"},
		{environment.ErrNotFound, 404, "not_found"},
		{environment.ErrDuplicate, 409, "conflict"},
		{environment.ErrInUse, 409, "conflict"},
		{environment.ErrProductionBlocked, 403, "forbidden"},
		{errors.New(`pq: password authentication failed for user "replayflow"`), 500, "internal"},
	}
	for _, c := range cases {
		fe.err = c.err
		for _, ep := range [][3]string{{"POST", "/admin/v1/environments", `{"name":"x"}`}, {"GET", "/admin/v1/environments/" + envUUID, ""}, {"PATCH", "/admin/v1/environments/" + envUUID, `{"name":"y"}`}, {"DELETE", "/admin/v1/environments/" + envUUID, ""}} {
			rec := send(h, ep[0], ep[1], ep[2])
			if rec.Code != c.status || errBody(t, rec)["code"] != c.code {
				t.Errorf("%v on %s %s: got %d %s", c.err, ep[0], ep[1], rec.Code, rec.Body)
			}
			if strings.Contains(rec.Body.String(), "password authentication") {
				t.Errorf("internal details leaked: %s", rec.Body)
			}
		}
	}
	fe.err = &environment.ValidationError{Problems: []string{"a", "b"}}
	rec := send(h, "POST", "/admin/v1/environments", `{}`)
	if d := errBody(t, rec)["details"].([]any); len(d) != 2 {
		t.Errorf("validation problems must be listed: %v", d)
	}
}

func TestEnvironmentRequestBodiesAreStrict(t *testing.T) {
	h, fe, _ := fullAPI(t)
	for name, body := range map[string]string{
		"unknown field": `{"name":"x","baseUrl":"https://x.example.com","apiKey":"sk_live_leak"}`,
		"malformed":     `{"name":`,
		"wrong type":    `{"name":123}`,
		"two objects":   `{"name":"a"}{"name":"b"}`,
		"empty":         ``,
		"array":         `[]`,
	} {
		rec := send(h, "POST", "/admin/v1/environments", body)
		if rec.Code != 400 || errBody(t, rec)["code"] != "invalid_request" {
			t.Errorf("%s: %d %s", name, rec.Code, rec.Body)
		}
		if strings.Contains(rec.Body.String(), "sk_live_leak") {
			t.Errorf("%s: the response echoed the submitted secret", name)
		}
	}
	if fe.created.Name != "" {
		t.Fatal("a rejected body must not reach the service")
	}
	big := `{"name":"` + strings.Repeat("a", 2<<20) + `"}`
	if rec := send(h, "POST", "/admin/v1/environments", big); rec.Code != 413 {
		t.Errorf("oversized body = %d", rec.Code)
	}
}

func TestUpdateEnvironmentIsAPartialPatch(t *testing.T) {
	h, fe, _ := fullAPI(t)
	rec := send(h, "PATCH", "/admin/v1/environments/"+EnvironmentIDPrefix+envUUID, `{"enabled":false,"allowedMethods":["GET"]}`)

	if rec.Code != 200 || fe.patchedID != envUUID {
		t.Fatalf("%d id=%q", rec.Code, fe.patchedID)
	}
	p := fe.patched
	if p.Enabled == nil || *p.Enabled || p.AllowedMethods == nil || len(*p.AllowedMethods) != 1 {
		t.Errorf("patch = %+v", p)
	}
	if p.Name != nil || p.BaseURL != nil || p.CredentialRef != nil || p.AllowInternal != nil || p.Production != nil {
		t.Errorf("untouched fields must stay nil: %+v", p)
	}
}

func TestListGetAndDeleteEnvironments(t *testing.T) {
	h, fe, _ := fullAPI(t)

	body := decode(t, send(h, "GET", "/admin/v1/environments", ""))
	if items := body["items"].([]any); len(items) != 1 || items[0].(map[string]any)["id"] != EnvironmentIDPrefix+envUUID {
		t.Errorf("list = %v", body)
	}
	fe.list = nil
	if rec := send(h, "GET", "/admin/v1/environments", ""); !strings.Contains(rec.Body.String(), `"items":[]`) {
		t.Errorf("an empty list is []: %s", rec.Body)
	}
	if rec := send(h, "GET", "/admin/v1/environments/"+EnvironmentIDPrefix+envUUID, ""); rec.Code != 200 {
		t.Errorf("get = %d", rec.Code)
	}
	if rec := send(h, "DELETE", "/admin/v1/environments/"+envUUID, ""); rec.Code != 204 || fe.deletedID != envUUID {
		t.Errorf("delete = %d id=%q", rec.Code, fe.deletedID)
	}
}

func TestCreateReplayAcceptsPrefixedIDsAndReturns202(t *testing.T) {
	h, _, fr := fullAPI(t)
	body := `{"captureId":"cap_` + capUUID + `","environmentId":"env_` + envUUID + `","options":{"timeoutMs":5000,"followRedirects":false,
		"headerOverrides":{"X-Replay-Run":"true"},"bodyOverrides":{"pin":"0000"},"confirmMutating":true,"compareResponse":true}}`
	rec := send(h, "POST", "/admin/v1/replays", body)

	if rec.Code != 202 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if fr.in.CaptureID != capUUID || fr.in.EnvironmentID != envUUID {
		t.Errorf("ids = %q / %q (prefixes must be stripped)", fr.in.CaptureID, fr.in.EnvironmentID)
	}
	o := fr.in.Options
	if o.TimeoutMs != 5000 || o.HeaderOverrides["X-Replay-Run"] != "true" || o.BodyOverrides["pin"] != "0000" || !o.ConfirmMutating || !o.CompareResponse {
		t.Errorf("options = %+v", o)
	}
	view := decode(t, rec)
	if view["id"] != ReplayIDPrefix+jobUUID || view["captureId"] != IDPrefix+capUUID || view["environmentId"] != EnvironmentIDPrefix+envUUID || view["status"] != "QUEUED" {
		t.Errorf("view = %v", view)
	}
}

func TestCreateReplayValidatesTheBody(t *testing.T) {
	h, _, fr := fullAPI(t)
	for name, body := range map[string]string{
		"no ids":         `{}`,
		"no environment": `{"captureId":"cap_x"}`,
		"unknown field":  `{"captureId":"c","environmentId":"e","target":"http://evil"}`,
		"unknown option": `{"captureId":"c","environmentId":"e","options":{"url":"http://evil"}}`,
		"malformed":      `{`,
	} {
		if rec := send(h, "POST", "/admin/v1/replays", body); rec.Code != 400 {
			t.Errorf("%s: %d %s", name, rec.Code, rec.Body)
		}
	}
	if fr.in.CaptureID != "" {
		t.Fatal("invalid requests must not reach the service")
	}
}

func TestReplayErrorsMapToTheRightStatus(t *testing.T) {
	h, _, fr := fullAPI(t)
	cases := []struct {
		err    error
		status int
		code   string
	}{
		{&replay.OptionsError{Problems: []string{"timeoutMs must be between 100 and 60000"}}, 400, "invalid_request"},
		{&replay.PolicyError{Reason: "POST is not allowed on environment \"x\""}, 422, "policy_violation"},
		{capture.ErrNotFound, 404, "not_found"},
		{environment.ErrNotFound, 404, "not_found"},
		{replay.ErrJobNotFound, 404, "not_found"},
		{replay.ErrEnvironmentDisabled, 409, "environment_disabled"},
		{replay.ErrCredentialMissing, 422, "credential_unavailable"},
		{replay.ErrAlreadyFinished, 409, "conflict"},
		{replay.ErrQueueFull, 429, "queue_full"},
		{replay.ErrClosed, 503, "shutting_down"},
		{errors.New("boom: secret detail"), 500, "internal"},
	}
	create := `{"captureId":"c","environmentId":"e"}`
	for _, c := range cases {
		fr.err = c.err
		rec := send(h, "POST", "/admin/v1/replays", create)
		if rec.Code != c.status || errBody(t, rec)["code"] != c.code {
			t.Errorf("%v: got %d %s", c.err, rec.Code, rec.Body)
		}
		if strings.Contains(rec.Body.String(), "secret detail") {
			t.Errorf("internal details leaked: %s", rec.Body)
		}
	}
	fr.err = replay.ErrQueueFull
	if rec := send(h, "POST", "/admin/v1/replays", create); rec.Header().Get("Retry-After") == "" {
		t.Error("a full queue must tell the client when to retry")
	}
}

func TestListGetCancelAndResults(t *testing.T) {
	h, _, fr := fullAPI(t)
	fr.page = replay.JobPage{Items: []replay.Job{sampleJob()}, NextCursor: "next"}

	rec := send(h, "GET", "/admin/v1/replays?status=QUEUED&environmentId=env_"+envUUID+"&limit=10&cursor=abc", "")
	if rec.Code != 200 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if fr.filter.Status != replay.JobQueued || fr.filter.EnvironmentID != envUUID || fr.filter.Limit != 10 || fr.filter.Cursor != "abc" {
		t.Errorf("filter = %+v", fr.filter)
	}
	list := decode(t, rec)
	if list["nextCursor"] != "next" || list["items"].([]any)[0].(map[string]any)["id"] != ReplayIDPrefix+jobUUID {
		t.Errorf("list = %v", list)
	}

	if rec := send(h, "GET", "/admin/v1/replays/"+ReplayIDPrefix+jobUUID, ""); rec.Code != 200 || fr.gotID != jobUUID {
		t.Errorf("get = %d id=%q", rec.Code, fr.gotID)
	}
	fr.job.Status = replay.JobCancelled
	rec = send(h, "POST", "/admin/v1/replays/"+jobUUID+"/cancel", "")
	if rec.Code != 202 || decode(t, rec)["status"] != "CANCELLED" {
		t.Errorf("cancel = %d %s", rec.Code, rec.Body)
	}

	code := 201
	fr.results = []replay.Result{{ID: "r1", JobID: jobUUID, CaptureID: capUUID, Status: replay.ResultSucceeded, StatusCode: code,
		ResponseBody: json.RawMessage(`{"id":"pay_1"}`), AttemptCount: 1}}
	body := decode(t, send(h, "GET", "/admin/v1/replays/"+jobUUID+"/results", ""))
	item := body["items"].([]any)[0].(map[string]any)
	if item["id"] != ResultIDPrefix+"r1" || item["replayId"] != ReplayIDPrefix+jobUUID || item["captureId"] != IDPrefix+capUUID ||
		item["statusCode"] != float64(201) || item["responseBody"].(map[string]any)["id"] != "pay_1" {
		t.Errorf("result = %v", item)
	}
	fr.results = nil
	if rec := send(h, "GET", "/admin/v1/replays/"+jobUUID+"/results", ""); !strings.Contains(rec.Body.String(), `"items":[]`) {
		t.Errorf("no results is []: %s", rec.Body)
	}
}

func TestListReplaysRejectsBadParameters(t *testing.T) {
	h, _, fr := fullAPI(t)
	for _, q := range []string{"status=DONE", "status=queued", "limit=0", "limit=201", "limit=abc"} {
		if rec := send(h, "GET", "/admin/v1/replays?"+q, ""); rec.Code != 400 {
			t.Errorf("%s: %d", q, rec.Code)
		}
	}
	fr.err = capture.ErrInvalidCursor
	if rec := send(h, "GET", "/admin/v1/replays?cursor=zzz", ""); rec.Code != 400 {
		t.Errorf("bad cursor: %d", rec.Code)
	}
}

func TestReplayViewsExposeNoRawIDsOrSecrets(t *testing.T) {
	h, _, fr := fullAPI(t)
	fr.job.Options = json.RawMessage(`{"bodyOverrides":{"pin":"[REDACTED]"}}`)
	rec := send(h, "GET", "/admin/v1/replays/"+jobUUID, "")

	body := rec.Body.String()
	if strings.Contains(body, `"id":"`+jobUUID) || !strings.Contains(body, `[REDACTED]`) {
		t.Fatalf("body = %s", body)
	}
}

func TestComparisonReport(t *testing.T) {
	h, _, fr := fullAPI(t)
	fr.results = []replay.Result{
		{ID: "r1", JobID: jobUUID, CaptureID: capUUID, Status: replay.ResultSucceeded, ComparisonStatus: "MISMATCH",
			Comparison: json.RawMessage(`{"status":"MISMATCH","differences":[{"path":"$.id","kind":"changed"}]}`)},
		{ID: "r2", JobID: jobUUID, CaptureID: capUUID, Status: replay.ResultSucceeded, ComparisonStatus: "MATCH"},
		{ID: "r3", JobID: jobUUID, CaptureID: capUUID, Status: replay.ResultSucceeded},
	}
	for _, method := range []string{"GET", "POST"} {
		rec := send(h, method, "/admin/v1/replays/"+ReplayIDPrefix+jobUUID+"/comparison", "")
		if rec.Code != 200 || fr.gotID != jobUUID {
			t.Fatalf("%s = %d id=%q %s", method, rec.Code, fr.gotID, rec.Body)
		}
		body := decode(t, rec)
		sum := body["summary"].(map[string]any)
		if body["replayId"] != ReplayIDPrefix+jobUUID || sum["MISMATCH"] != float64(1) || sum["MATCH"] != float64(1) || sum["NOT_COMPARED"] != float64(1) {
			t.Errorf("%s body = %v", method, body)
		}
		first := body["results"].([]any)[0].(map[string]any)
		if first["resultId"] != ResultIDPrefix+"r1" || first["comparison"].(map[string]any)["status"] != "MISMATCH" {
			t.Errorf("%s first = %v", method, first)
		}
	}

	fr.err = replay.ErrNotFinished
	if rec := send(h, "POST", "/admin/v1/replays/"+jobUUID+"/comparison", ""); rec.Code != 409 {
		t.Errorf("unfinished = %d", rec.Code)
	}
	fr.err = replay.ErrJobNotFound
	if rec := send(h, "GET", "/admin/v1/replays/"+jobUUID+"/comparison", ""); rec.Code != 404 {
		t.Errorf("unknown = %d", rec.Code)
	}
}
