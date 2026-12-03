package admin

import (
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
)

const token = "a-sufficiently-long-test-token"

type fakeReader struct {
	byID      map[string]capture.Capture
	lastList  capture.ListFilter
	listPage  capture.Page
	listErr   error
	getErr    error
	deleteErr error
	deleted   []string
}

func (f *fakeReader) Get(_ context.Context, id string) (capture.Capture, error) {
	if f.getErr != nil {
		return capture.Capture{}, f.getErr
	}
	c, ok := f.byID[id]
	if !ok {
		return capture.Capture{}, capture.ErrNotFound
	}
	return c, nil
}

func (f *fakeReader) List(_ context.Context, fl capture.ListFilter) (capture.Page, error) {
	f.lastList = fl
	return f.listPage, f.listErr
}

func (f *fakeReader) Delete(_ context.Context, id string) error {
	if f.deleteErr != nil {
		return f.deleteErr
	}
	if _, ok := f.byID[id]; !ok {
		return capture.ErrNotFound
	}
	delete(f.byID, id)
	f.deleted = append(f.deleted, id)
	return nil
}

const sampleID = "0a1b2c3d-1111-4222-8333-444455556666"

func sampleCapture() capture.Capture {
	return capture.Capture{
		ID: sampleID, ServiceName: "payments", Environment: "production", Method: "POST",
		URL: "/payments?page=1", Path: "/payments", RequestID: "req-1",
		RequestHeaders:  map[string][]string{"Authorization": {"[REDACTED]"}},
		RequestBody:     json.RawMessage(`{"amount":10}`),
		ResponseStatus:  201,
		ResponseHeaders: map[string][]string{"Content-Type": {"application/json"}},
		ResponseBody:    json.RawMessage(`{"id":"pay_1"}`),
		DurationMs:      42, RedactionVersion: "v1", Redacted: true, BodyTruncated: false,
		CreatedAt: time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC),
	}
}

func newAPI(t *testing.T) (http.Handler, *fakeReader) {
	t.Helper()
	fr := &fakeReader{byID: map[string]capture.Capture{sampleID: sampleCapture()}}
	h, err := New(Config{Captures: fr, Token: token, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	return h, fr
}

func call(h http.Handler, method, path string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, nil)
	if headers == nil {
		headers = map[string]string{"Authorization": "Bearer " + token}
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decode(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("body is not JSON: %q", rec.Body.String())
	}
	return out
}

func errCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	return decode(t, rec)["error"].(map[string]any)["code"].(string)
}

func TestNewValidatesItsConfig(t *testing.T) {
	if _, err := New(Config{Token: token}); err == nil {
		t.Error("a reader is required")
	}
	for _, weak := range []string{"", "short", strings.Repeat("a", MinTokenLength-1)} {
		if _, err := New(Config{Captures: &fakeReader{}, Token: weak}); err == nil {
			t.Errorf("token %q should be rejected", weak)
		}
	}
	if _, err := New(Config{Captures: &fakeReader{}, Token: strings.Repeat("a", MinTokenLength)}); err != nil {
		t.Errorf("a token of exactly the minimum length is fine: %v", err)
	}
}

func TestEveryEndpointRequiresAuthentication(t *testing.T) {
	h, fr := newAPI(t)
	endpoints := [][2]string{
		{"GET", "/admin/v1/captures"},
		{"GET", "/admin/v1/captures/" + IDPrefix + sampleID},
		{"GET", "/admin/v1/captures/" + IDPrefix + sampleID + "/request"},
		{"GET", "/admin/v1/captures/" + IDPrefix + sampleID + "/response"},
		{"DELETE", "/admin/v1/captures/" + IDPrefix + sampleID},
	}
	bad := map[string]map[string]string{
		"no header":      {},
		"wrong token":    {"Authorization": "Bearer nope-nope-nope-nope"},
		"empty bearer":   {"Authorization": "Bearer "},
		"basic scheme":   {"Authorization": "Basic " + token},
		"raw token":      {"Authorization": token},
		"token as query": {"X-Api-Key": token},
	}
	for _, ep := range endpoints {
		for name, hdr := range bad {
			rec := call(h, ep[0], ep[1], hdr)
			if rec.Code != 401 || errCode(t, rec) != "unauthorized" || !strings.HasPrefix(rec.Header().Get("WWW-Authenticate"), "Bearer") {
				t.Errorf("%s %s with %s: got %d", ep[0], ep[1], name, rec.Code)
			}
		}
	}
	if len(fr.deleted) != 0 || fr.lastList.Limit != 0 {
		t.Fatal("unauthenticated requests must not reach the data layer")
	}
}

func TestBearerSchemeIsCaseInsensitive(t *testing.T) {
	h, _ := newAPI(t)
	for _, scheme := range []string{"Bearer", "bearer", "BEARER"} {
		if rec := call(h, "GET", "/admin/v1/captures", map[string]string{"Authorization": scheme + " " + token}); rec.Code != 200 {
			t.Errorf("%s: got %d", scheme, rec.Code)
		}
	}
}

func TestResponsesAreNeverCached(t *testing.T) {
	h, _ := newAPI(t)
	for _, rec := range []*httptest.ResponseRecorder{
		call(h, "GET", "/admin/v1/captures", nil),
		call(h, "GET", "/admin/v1/captures", map[string]string{}),
	} {
		if rec.Header().Get("Cache-Control") != "no-store" || rec.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Errorf("headers = %v", rec.Header())
		}
	}
}

func TestGetCaptureAcceptsPrefixedAndBareIDs(t *testing.T) {
	h, _ := newAPI(t)
	for _, id := range []string{IDPrefix + sampleID, sampleID} {
		rec := call(h, "GET", "/admin/v1/captures/"+id, nil)
		if rec.Code != 200 {
			t.Fatalf("%s: %d %s", id, rec.Code, rec.Body)
		}
		body := decode(t, rec)
		if body["id"] != IDPrefix+sampleID || body["serviceName"] != "payments" || body["path"] != "/payments" ||
			body["redactionVersion"] != "v1" || body["responseStatus"] != float64(201) || body["redacted"] != true {
			t.Errorf("detail = %v", body)
		}
		if _, leaked := body["requestBody"]; leaked {
			t.Error("the detail view must not inline bodies")
		}
	}
}

func TestGetCaptureNotFound(t *testing.T) {
	h, _ := newAPI(t)
	for _, id := range []string{"cap_0a1b2c3d-1111-4222-8333-000000000000", "cap_garbage", "unknown"} {
		rec := call(h, "GET", "/admin/v1/captures/"+id, nil)
		if rec.Code != 404 || errCode(t, rec) != "not_found" {
			t.Errorf("%s: %d", id, rec.Code)
		}
	}
}

func TestRequestAndResponseViews(t *testing.T) {
	h, _ := newAPI(t)

	req := decode(t, call(h, "GET", "/admin/v1/captures/"+IDPrefix+sampleID+"/request", nil))
	if req["method"] != "POST" || req["url"] != "/payments?page=1" || req["body"].(map[string]any)["amount"] != float64(10) {
		t.Errorf("request view = %v", req)
	}
	if req["headers"].(map[string]any)["Authorization"].([]any)[0] != "[REDACTED]" {
		t.Errorf("request headers = %v", req["headers"])
	}

	resp := decode(t, call(h, "GET", "/admin/v1/captures/"+IDPrefix+sampleID+"/response", nil))
	if resp["status"] != float64(201) || resp["body"].(map[string]any)["id"] != "pay_1" || resp["durationMs"] != float64(42) {
		t.Errorf("response view = %v", resp)
	}
}

func TestViewsReportOmittedBodies(t *testing.T) {
	h, fr := newAPI(t)
	c := sampleCapture()
	c.RequestBody, c.ResponseBody = nil, nil
	c.RequestBodyOmitted, c.ResponseBodyOmitted = capture.OmittedTooLarge, capture.OmittedUnsupportedType
	fr.byID[sampleID] = c

	req := decode(t, call(h, "GET", "/admin/v1/captures/"+sampleID+"/request", nil))
	resp := decode(t, call(h, "GET", "/admin/v1/captures/"+sampleID+"/response", nil))

	if _, has := req["body"]; has || req["bodyOmitted"] != "too_large" {
		t.Errorf("request = %v", req)
	}
	if _, has := resp["body"]; has || resp["bodyOmitted"] != "unsupported_content_type" {
		t.Errorf("response = %v", resp)
	}
}

func TestDelete(t *testing.T) {
	h, fr := newAPI(t)

	if rec := call(h, "DELETE", "/admin/v1/captures/"+IDPrefix+sampleID, nil); rec.Code != 204 || rec.Body.Len() != 0 {
		t.Fatalf("delete = %d %q", rec.Code, rec.Body)
	}
	if len(fr.deleted) != 1 || fr.deleted[0] != sampleID {
		t.Fatalf("deleted = %v (the prefix must be stripped)", fr.deleted)
	}
	if rec := call(h, "DELETE", "/admin/v1/captures/"+IDPrefix+sampleID, nil); rec.Code != 404 {
		t.Fatalf("second delete = %d", rec.Code)
	}
}

func TestListPassesFiltersThrough(t *testing.T) {
	h, fr := newAPI(t)
	q := "?service=payments&environment=staging&method=post&path=/payments*&status=404&requestId=req-9" +
		"&from=2026-12-01T00:00:00Z&to=2026-12-03T00:00:00%2B01:00&limit=25&cursor=abc"
	rec := call(h, "GET", "/admin/v1/captures"+q, nil)

	if rec.Code != 200 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	f := fr.lastList
	if f.ServiceName != "payments" || f.Environment != "staging" || f.Method != "post" || f.Path != "/payments*" ||
		f.Status != 404 || f.RequestID != "req-9" || f.Limit != 25 || f.Cursor != "abc" {
		t.Errorf("filter = %+v", f)
	}
	if !f.From.Equal(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)) || !f.To.Equal(time.Date(2026, 12, 2, 23, 0, 0, 0, time.UTC)) {
		t.Errorf("from/to = %v / %v", f.From, f.To)
	}
}

func TestListResponseShape(t *testing.T) {
	h, fr := newAPI(t)
	fr.listPage = capture.Page{Items: []capture.Capture{sampleCapture()}, NextCursor: "next-1"}

	body := decode(t, call(h, "GET", "/admin/v1/captures", nil))

	items := body["items"].([]any)
	if len(items) != 1 || body["nextCursor"] != "next-1" {
		t.Fatalf("body = %v", body)
	}
	item := items[0].(map[string]any)
	if item["id"] != IDPrefix+sampleID || item["responseStatus"] != float64(201) {
		t.Errorf("item = %v", item)
	}
	for _, heavy := range []string{"requestBody", "responseBody", "requestHeaders", "responseHeaders"} {
		if _, ok := item[heavy]; ok {
			t.Errorf("list items must stay light, found %q", heavy)
		}
	}
}

func TestEmptyListIsAnEmptyArrayNotNull(t *testing.T) {
	h, _ := newAPI(t)
	rec := call(h, "GET", "/admin/v1/captures", nil)
	if !strings.Contains(rec.Body.String(), `"items":[]`) {
		t.Fatalf("body = %s", rec.Body)
	}
}

func TestListRejectsBadParameters(t *testing.T) {
	h, fr := newAPI(t)
	for _, q := range []string{
		"status=abc", "status=99", "status=600", "limit=0", "limit=201", "limit=-1", "limit=x",
		"from=yesterday", "to=2026-13-45", "from=2026-12-03T00:00:00Z&to=2026-12-01T00:00:00Z",
	} {
		rec := call(h, "GET", "/admin/v1/captures?"+q, nil)
		if rec.Code != 400 || errCode(t, rec) != "invalid_request" {
			t.Errorf("%s: %d", q, rec.Code)
		}
	}
	if fr.lastList.Limit != 0 || fr.lastList.ServiceName != "" {
		t.Error("invalid requests must not reach the data layer")
	}
}

func TestListBadCursorIs400(t *testing.T) {
	h, fr := newAPI(t)
	fr.listErr = capture.ErrInvalidCursor
	if rec := call(h, "GET", "/admin/v1/captures?cursor=zzz", nil); rec.Code != 400 {
		t.Fatalf("got %d", rec.Code)
	}
}

func TestInternalErrorsDoNotLeakDetails(t *testing.T) {
	h, fr := newAPI(t)
	secret := errors.New(`pq: password authentication failed for user "replayflow" at 10.0.0.5`)
	fr.listErr, fr.getErr, fr.deleteErr = secret, secret, secret

	for _, ep := range [][2]string{{"GET", "/admin/v1/captures"}, {"GET", "/admin/v1/captures/" + sampleID}, {"DELETE", "/admin/v1/captures/" + sampleID}} {
		rec := call(h, ep[0], ep[1], nil)
		if rec.Code != 500 || errCode(t, rec) != "internal" {
			t.Errorf("%s %s: %d", ep[0], ep[1], rec.Code)
		}
		if strings.Contains(rec.Body.String(), "password") || strings.Contains(rec.Body.String(), "10.0.0.5") {
			t.Errorf("internal error details leaked: %s", rec.Body)
		}
	}
}

func TestUnknownRoutesAndMethods(t *testing.T) {
	h, _ := newAPI(t)
	if rec := call(h, "POST", "/admin/v1/captures", nil); rec.Code != 405 {
		t.Errorf("POST captures = %d", rec.Code)
	}
	if rec := call(h, "GET", "/admin/v1/nothing", nil); rec.Code != 404 {
		t.Errorf("unknown route = %d", rec.Code)
	}
}

func TestParseID(t *testing.T) {
	for in, want := range map[string]string{"cap_abc": "abc", "abc": "abc", "": "", "cap_cap_x": "cap_x"} {
		if got := ParseID(in); got != want {
			t.Errorf("ParseID(%q) = %q, want %q", in, got, want)
		}
	}
}
