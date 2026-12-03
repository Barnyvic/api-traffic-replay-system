package capture

import (
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/sanitization"
)

var fixedNow = time.Date(2026, 12, 3, 10, 0, 0, 0, time.FixedZone("WAT", 3600))

func jsonHeaders() http.Header { return http.Header{"Content-Type": {"application/json"}} }

func baseExchange() Exchange {
	return Exchange{
		ServiceName:     "payments",
		Environment:     "production",
		Method:          "POST",
		URL:             "/payments?access_token=SECRET&page=1",
		RequestID:       "req-7",
		RequestHeaders:  http.Header{"Content-Type": {"application/json"}, "Authorization": {"Bearer SECRET"}},
		RequestBody:     []byte(`{"accountId":"a1","amount":10,"pin":"1234"}`),
		ResponseStatus:  201,
		ResponseHeaders: http.Header{"Content-Type": {"application/json; charset=utf-8"}, "Set-Cookie": {"s=SECRET"}},
		ResponseBody:    []byte(`{"id":"pay_1","token":"SECRET"}`),
		Duration:        1500 * time.Millisecond,
	}
}

func TestBuildSanitisesEverything(t *testing.T) {
	c := Build(baseExchange(), sanitization.Default(), "id-1", fixedNow)

	if c.URL != "/payments?access_token=%5BREDACTED%5D&page=1" || c.Path != "/payments" {
		t.Errorf("url/path = %q / %q", c.URL, c.Path)
	}
	if c.RequestHeaders["Authorization"][0] != sanitization.Redacted || c.ResponseHeaders["Set-Cookie"][0] != sanitization.Redacted {
		t.Errorf("headers not redacted: %v %v", c.RequestHeaders, c.ResponseHeaders)
	}
	if string(c.RequestBody) != `{"accountId":"a1","amount":10,"pin":"[REDACTED]"}` {
		t.Errorf("request body = %s", c.RequestBody)
	}
	if string(c.ResponseBody) != `{"id":"pay_1","token":"[REDACTED]"}` {
		t.Errorf("response body = %s", c.ResponseBody)
	}
	if !c.Redacted || c.RedactionVersion != sanitization.DefaultVersion {
		t.Errorf("redacted=%v version=%q", c.Redacted, c.RedactionVersion)
	}
}

func TestBuildCopiesMetadata(t *testing.T) {
	c := Build(baseExchange(), sanitization.Default(), "id-1", fixedNow)

	if c.ID != "id-1" || c.ServiceName != "payments" || c.Environment != "production" || c.Method != "POST" ||
		c.RequestID != "req-7" || c.ResponseStatus != 201 || c.DurationMs != 1500 {
		t.Errorf("unexpected metadata: %+v", c)
	}
	if !c.CreatedAt.Equal(fixedNow) || c.CreatedAt.Location() != time.UTC {
		t.Errorf("createdAt = %v (want %v in UTC)", c.CreatedAt, fixedNow)
	}
	if c.BodyTruncated || c.RequestBodyOmitted != "" || c.ResponseBodyOmitted != "" {
		t.Errorf("nothing should be omitted: %+v", c)
	}
}

func TestBuildNoSecretAnywhere(t *testing.T) {
	c := Build(baseExchange(), sanitization.Default(), "id-1", fixedNow)
	all := c.URL + string(c.RequestBody) + string(c.ResponseBody)
	for _, v := range c.RequestHeaders {
		all += strings.Join(v, ",")
	}
	for _, v := range c.ResponseHeaders {
		all += strings.Join(v, ",")
	}
	if strings.Contains(all, "SECRET") || strings.Contains(all, "1234") {
		t.Fatalf("secret leaked into the capture: %s", all)
	}
}

func TestBuildRedactedFlagOnlyWhenSomethingWasRedacted(t *testing.T) {
	ex := Exchange{
		Method: "GET", URL: "/users/1",
		RequestHeaders:  http.Header{"Accept": {"application/json"}},
		ResponseStatus:  200,
		ResponseHeaders: jsonHeaders(),
		ResponseBody:    []byte(`{"id":1}`),
	}
	c := Build(ex, sanitization.Default(), "id", fixedNow)
	if c.Redacted {
		t.Fatal("nothing sensitive was present, Redacted must be false")
	}
	if c.RedactionVersion == "" {
		t.Fatal("the policy version is recorded even when nothing was redacted")
	}
}

func TestBuildOmitsBodiesItCannotSafelyStore(t *testing.T) {
	cases := []struct {
		name        string
		headers     http.Header
		body        []byte
		truncated   bool
		incomplete  bool
		wantReason  string
		wantTrunc   bool
		wantBodyNil bool
	}{
		{"too large", jsonHeaders(), []byte(`{"a":`), true, false, OmittedTooLarge, true, true},
		{"incomplete", jsonHeaders(), []byte(`{"a":1}`), false, true, OmittedIncomplete, false, true},
		{"not json despite header", jsonHeaders(), []byte(`<html>`), false, false, OmittedNotJSON, false, true},
		{"xml", http.Header{"Content-Type": {"application/xml"}}, []byte(`<a/>`), false, false, OmittedUnsupportedType, false, true},
		{"plain text", http.Header{"Content-Type": {"text/plain"}}, []byte(`hello`), false, false, OmittedUnsupportedType, false, true},
		{"no content type", http.Header{}, []byte(`{"a":1}`), false, false, OmittedUnsupportedType, false, true},
		{"garbage content type", http.Header{"Content-Type": {";;;"}}, []byte(`{"a":1}`), false, false, OmittedUnsupportedType, false, true},
		{"empty body", jsonHeaders(), nil, false, false, "", false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ex := Exchange{Method: "POST", URL: "/x", ResponseStatus: 200, ResponseHeaders: tc.headers, ResponseBody: tc.body,
				ResponseBodyTruncated: tc.truncated, ResponseBodyIncomplete: tc.incomplete}
			c := Build(ex, sanitization.Default(), "id", fixedNow)

			if c.ResponseBodyOmitted != tc.wantReason || c.BodyTruncated != tc.wantTrunc || (c.ResponseBody == nil) != tc.wantBodyNil {
				t.Fatalf("omitted=%q truncated=%v body=%s", c.ResponseBodyOmitted, c.BodyTruncated, c.ResponseBody)
			}
		})
	}
}

func TestBuildAcceptsJSONContentTypeVariants(t *testing.T) {
	for _, ct := range []string{"application/json", "application/json; charset=utf-8", "APPLICATION/JSON", "application/problem+json", "application/vnd.api+json"} {
		ex := Exchange{Method: "GET", URL: "/x", ResponseHeaders: http.Header{"Content-Type": {ct}}, ResponseBody: []byte(`{"a":1}`)}
		if c := Build(ex, sanitization.Default(), "id", fixedNow); c.ResponseBodyOmitted != "" || string(c.ResponseBody) != `{"a":1}` {
			t.Errorf("%q should be stored as JSON, got omitted=%q", ct, c.ResponseBodyOmitted)
		}
	}
}

func TestBuildRequestAndResponseOmissionAreIndependent(t *testing.T) {
	ex := baseExchange()
	ex.RequestBodyTruncated = true
	c := Build(ex, sanitization.Default(), "id", fixedNow)

	if c.RequestBodyOmitted != OmittedTooLarge || c.RequestBody != nil {
		t.Errorf("request body should be omitted: %q %s", c.RequestBodyOmitted, c.RequestBody)
	}
	if c.ResponseBodyOmitted != "" || c.ResponseBody == nil {
		t.Errorf("response body should still be stored: %q %s", c.ResponseBodyOmitted, c.ResponseBody)
	}
}

func TestBuildDoesNotMutateTheExchange(t *testing.T) {
	ex := baseExchange()
	Build(ex, sanitization.Default(), "id", fixedNow)

	if ex.RequestHeaders.Get("Authorization") != "Bearer SECRET" || !strings.Contains(string(ex.RequestBody), `"1234"`) || !strings.Contains(ex.URL, "SECRET") {
		t.Fatal("Build must not modify the exchange it was given")
	}
}

func TestPathOf(t *testing.T) {
	cases := map[string]string{
		"/users/42":                       "/users/42",
		"/users/42?x=1":                   "/users/42",
		"/users/42#frag":                  "/users/42",
		"/":                               "/",
		"https://svc.example.com/a/b?q=1": "/a/b",
		"https://svc.example.com":         "/",
		"":                                "",
	}
	for in, want := range cases {
		if got := pathOf(in); got != want {
			t.Errorf("pathOf(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestNewID(t *testing.T) {
	uuidV4 := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	seen := map[string]bool{}
	for i := 0; i < 1000; i++ {
		id := NewID()
		if !uuidV4.MatchString(id) {
			t.Fatalf("%q is not a UUIDv4", id)
		}
		if seen[id] {
			t.Fatalf("duplicate id %q", id)
		}
		seen[id] = true
	}
}

func TestBuildOmitsEncodedBodies(t *testing.T) {
	for _, enc := range []string{"gzip", "br", "deflate", "GZIP"} {
		ex := Exchange{Method: "GET", URL: "/x", ResponseHeaders: http.Header{"Content-Type": {"application/json"}, "Content-Encoding": {enc}}, ResponseBody: []byte{0x1f, 0x8b, 0x08}}
		c := Build(ex, sanitization.Default(), "id", fixedNow)
		if c.ResponseBodyOmitted != OmittedUnsupportedType || c.ResponseBody != nil {
			t.Errorf("%s: omitted=%q body=%v", enc, c.ResponseBodyOmitted, c.ResponseBody)
		}
	}
	ex := Exchange{Method: "GET", URL: "/x", ResponseHeaders: http.Header{"Content-Type": {"application/json"}, "Content-Encoding": {"identity"}}, ResponseBody: []byte(`{"a":1}`)}
	if c := Build(ex, sanitization.Default(), "id", fixedNow); string(c.ResponseBody) != `{"a":1}` {
		t.Errorf("identity encoding should be stored, got %q", c.ResponseBodyOmitted)
	}
}
