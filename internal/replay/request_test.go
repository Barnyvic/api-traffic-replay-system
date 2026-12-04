package replay

import (
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"testing"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/environment"
	"github.com/Barnyvic/api-traffic-replay-system/internal/sanitization"
)

var policy = sanitization.Default()

func env(methods ...string) environment.Environment {
	if len(methods) == 0 {
		methods = []string{"GET", "HEAD", "OPTIONS", "POST", "PUT", "PATCH", "DELETE"}
	}
	return environment.Environment{ID: "env-1", Name: "staging", BaseURL: "https://staging.example.com", Enabled: true, AllowedMethods: methods}
}

func sampleCapture() capture.Capture {
	return capture.Capture{
		ID: "cap-1", Method: "POST", URL: "/payments?page=2&access_token=%5BREDACTED%5D", Path: "/payments",
		RequestHeaders: map[string][]string{
			"Content-Type":    {"application/json"},
			"Accept":          {"application/json"},
			"Authorization":   {"[REDACTED]"},
			"Cookie":          {"[REDACTED]"},
			"Host":            {"api.prod.example.com"},
			"X-Forwarded-For": {"203.0.113.9"},
			"X-Request-Id":    {"orig-1"},
			"Content-Length":  {"99"},
		},
		RequestBody: json.RawMessage(`{"accountId":"a1","amount":10,"pin":"[REDACTED]"}`),
	}
}

func str(s string) *string { return &s }

func fullOptions() Options {
	return Options{
		ConfirmMutating: true,
		QueryOverrides:  map[string]*string{"access_token": str("test-token")},
		BodyOverrides:   map[string]any{"pin": "0000"},
	}
}

func prepare(t *testing.T, c capture.Capture, e environment.Environment, o Options) Prepared {
	t.Helper()
	p, err := Prepare(c, e, o, "", "rpl-1", policy)
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	return p
}

func skipReason(t *testing.T, c capture.Capture, e environment.Environment, o Options) string {
	t.Helper()
	_, err := Prepare(c, e, o, "", "rpl-1", policy)
	var skip *SkipError
	if !errors.As(err, &skip) {
		t.Fatalf("expected a SkipError, got %v", err)
	}
	return skip.Reason
}

func TestPrepareBuildsTheTargetRequest(t *testing.T) {
	p := prepare(t, sampleCapture(), env(), fullOptions())

	if p.Method != "POST" {
		t.Errorf("method = %s", p.Method)
	}
	u, _ := url.Parse(p.URL)
	if u.Scheme+"://"+u.Host != "https://staging.example.com" || u.Path != "/payments" {
		t.Errorf("url = %s", p.URL)
	}
	if u.Query().Get("page") != "2" || u.Query().Get("access_token") != "test-token" {
		t.Errorf("query = %v", u.Query())
	}
	if string(p.Body) != `{"accountId":"a1","amount":10,"pin":"0000"}` && !strings.Contains(string(p.Body), `"pin":"0000"`) {
		t.Errorf("body = %s", p.Body)
	}
	if strings.Contains(p.TargetURL, "test-token") || !strings.Contains(p.TargetURL, "access_token=%5BREDACTED%5D") {
		t.Errorf("the stored/displayed target URL must be sanitised: %s", p.TargetURL)
	}
}

func TestPrepareNeverCopiesCredentialOrRoutingHeaders(t *testing.T) {
	p := prepare(t, sampleCapture(), env(), fullOptions())

	for _, h := range []string{"Authorization", "Cookie", "Host", "X-Forwarded-For", "X-Request-Id", "Content-Length"} {
		if v := p.Header.Get(h); v != "" {
			t.Errorf("%s = %q must not be replayed", h, v)
		}
	}
	if p.Header.Get("Content-Type") != "application/json" || p.Header.Get("Accept") != "application/json" {
		t.Errorf("safe headers should be kept: %v", p.Header)
	}
	if p.Header.Get("X-Replayflow-Replay") != "true" || p.Header.Get("X-Replayflow-Replay-Id") != "rpl-1" ||
		p.Header.Get("X-Replayflow-Capture-Id") != "cap-1" || p.Header.Get("User-Agent") != UserAgent {
		t.Errorf("replay markers missing: %v", p.Header)
	}
}

func TestPrepareAddsTheEnvironmentCredentialOnly(t *testing.T) {
	p, err := Prepare(sampleCapture(), env(), fullOptions(), "Bearer staging-token", "rpl-1", policy)
	if err != nil {
		t.Fatal(err)
	}
	if p.Header.Get("Authorization") != "Bearer staging-token" {
		t.Errorf("Authorization = %q", p.Header.Get("Authorization"))
	}
}

func TestPrepareSkipsUnresolvedRedactions(t *testing.T) {
	reason := skipReason(t, sampleCapture(), env(), Options{ConfirmMutating: true})
	for _, want := range []string{"query:access_token", "body:$.pin", "bodyOverrides"} {
		if !strings.Contains(reason, want) {
			t.Errorf("reason %q should mention %q", reason, want)
		}
	}

	onlyQuery := Options{ConfirmMutating: true, QueryOverrides: map[string]*string{"access_token": str("t")}}
	if r := skipReason(t, sampleCapture(), env(), onlyQuery); !strings.Contains(r, "body:$.pin") || strings.Contains(r, "query:") {
		t.Errorf("only the unresolved body field should be reported: %s", r)
	}
}

func TestPrepareCanSendPlaceholdersWhenExplicitlyAllowed(t *testing.T) {
	o := Options{ConfirmMutating: true, AllowRedactedPlaceholders: true}
	p := prepare(t, sampleCapture(), env(), o)
	if !strings.Contains(string(p.Body), "[REDACTED]") {
		t.Fatalf("body = %s", p.Body)
	}
}

func TestPrepareFindsPlaceholdersAtAnyDepth(t *testing.T) {
	c := sampleCapture()
	c.URL, c.RequestBody = "/x", json.RawMessage(`{"a":{"b":[{"token":"[REDACTED]"}]},"ok":"fine"}`)
	if r := skipReason(t, c, env(), Options{ConfirmMutating: true}); !strings.Contains(r, "body:$.a.b[0].token") {
		t.Fatalf("reason = %s", r)
	}
}

func TestPrepareEnforcesMethodPolicy(t *testing.T) {
	if r := skipReason(t, sampleCapture(), env("GET"), fullOptions()); !strings.Contains(r, "not allowed") {
		t.Errorf("POST on a GET-only environment: %s", r)
	}
	o := fullOptions()
	o.ConfirmMutating = false
	if r := skipReason(t, sampleCapture(), env(), o); !strings.Contains(r, "confirmMutating") {
		t.Errorf("an unconfirmed POST: %s", r)
	}

	get := sampleCapture()
	get.Method, get.RequestBody, get.URL = "GET", nil, "/users/1"
	if _, err := Prepare(get, env("GET"), Options{}, "", "r", policy); err != nil {
		t.Errorf("a GET on a read-only environment needs no confirmation: %v", err)
	}
}

func TestPrepareMethodOverrideIsSubjectToThePolicyToo(t *testing.T) {
	get := sampleCapture()
	get.Method, get.RequestBody, get.URL = "GET", nil, "/users/1"

	if r := skipReason(t, get, env("GET", "DELETE"), Options{MethodOverride: "delete"}); !strings.Contains(r, "confirmMutating") {
		t.Errorf("turning a GET into a DELETE still needs confirmation: %s", r)
	}
	if r := skipReason(t, get, env("GET"), Options{MethodOverride: "DELETE", ConfirmMutating: true}); !strings.Contains(r, "not allowed") {
		t.Errorf("and the environment must allow it: %s", r)
	}
}

func TestPrepareDropsTheBodyForReadMethods(t *testing.T) {
	c := sampleCapture()
	p := prepare(t, c, env(), Options{MethodOverride: "GET", QueryOverrides: map[string]*string{"access_token": str("t")}})
	if p.Method != "GET" || p.Body != nil {
		t.Fatalf("method=%s body=%s", p.Method, p.Body)
	}
}

func TestPrepareBodyOverridesAreAMergePatch(t *testing.T) {
	c := sampleCapture()
	c.URL = "/x"
	c.RequestBody = json.RawMessage(`{"a":1,"nested":{"x":1,"y":2},"gone":true,"pin":"[REDACTED]"}`)
	o := Options{ConfirmMutating: true, BodyOverrides: map[string]any{
		"pin": "0000", "a": 2, "nested": map[string]any{"y": 3, "z": 4}, "gone": nil, "added": []any{1, 2},
	}}
	p := prepare(t, c, env(), o)

	var got map[string]any
	if err := json.Unmarshal(p.Body, &got); err != nil {
		t.Fatal(err)
	}
	nested := got["nested"].(map[string]any)
	if got["a"] != float64(2) || got["pin"] != "0000" || nested["x"] != float64(1) || nested["y"] != float64(3) || nested["z"] != float64(4) {
		t.Errorf("merged body = %s", p.Body)
	}
	if _, has := got["gone"]; has {
		t.Errorf("null must delete the key: %s", p.Body)
	}
	if len(got["added"].([]any)) != 2 {
		t.Errorf("added = %v", got["added"])
	}
}

func TestPrepareBodyOverridesDoNotMutateTheCaller(t *testing.T) {
	c := sampleCapture()
	c.URL = "/x"
	nested := map[string]any{"k": "v"}
	o := Options{ConfirmMutating: true, BodyOverrides: map[string]any{"pin": "0000", "n": nested}}
	prepare(t, c, env(), o)
	prepare(t, c, env(), o)
	if len(nested) != 1 || string(c.RequestBody) != `{"accountId":"a1","amount":10,"pin":"[REDACTED]"}` {
		t.Fatal("inputs were modified")
	}
}

func TestPrepareBodyOverridesNeedAnObjectBody(t *testing.T) {
	c := sampleCapture()
	c.URL, c.RequestBody = "/x", json.RawMessage(`[1,2,3]`)
	if r := skipReason(t, c, env(), Options{ConfirmMutating: true, BodyOverrides: map[string]any{"a": 1}}); !strings.Contains(r, "JSON object") {
		t.Errorf("reason = %s", r)
	}
}

func TestPrepareBodyOverridesCanCreateABody(t *testing.T) {
	c := sampleCapture()
	c.URL, c.RequestBody, c.RequestHeaders = "/x", nil, map[string][]string{}
	p := prepare(t, c, env(), Options{ConfirmMutating: true, BodyOverrides: map[string]any{"amount": 5}})
	if string(p.Body) != `{"amount":5}` || p.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("body=%s headers=%v", p.Body, p.Header)
	}
}

func TestPrepareSkipsWhenTheBodyWasNeverCaptured(t *testing.T) {
	c := sampleCapture()
	c.URL, c.RequestBody, c.RequestBodyOmitted = "/x", nil, capture.OmittedTooLarge
	if r := skipReason(t, c, env(), Options{ConfirmMutating: true}); !strings.Contains(r, "too_large") {
		t.Errorf("reason = %s", r)
	}
	if _, err := Prepare(c, env(), Options{ConfirmMutating: true, BodyOverrides: map[string]any{"a": 1}}, "", "r", policy); err != nil {
		t.Errorf("an override supplies the missing body: %v", err)
	}
}

func TestPrepareQueryOverridesCanRemoveParameters(t *testing.T) {
	c := sampleCapture()
	c.RequestBody, c.Method = nil, "GET"
	o := Options{QueryOverrides: map[string]*string{"access_token": nil, "page": str("9"), "extra": str("a b&c")}}
	p := prepare(t, c, env(), o)
	u, _ := url.Parse(p.URL)
	if u.Query().Has("access_token") || u.Query().Get("page") != "9" || u.Query().Get("extra") != "a b&c" {
		t.Errorf("query = %v (%s)", u.Query(), u.RawQuery)
	}
}

func TestPreparePathHandling(t *testing.T) {
	c := sampleCapture()
	c.Method, c.RequestBody, c.URL = "GET", nil, "/x"
	e := env()
	e.BaseURL = "https://staging.example.com/api/v2/"

	c.Path = "/users/42"
	if p := prepare(t, c, e, Options{}); !strings.HasPrefix(p.URL, "https://staging.example.com/api/v2/users/42") {
		t.Errorf("a base path must be kept and joined once: %s", p.URL)
	}
	if p := prepare(t, c, e, Options{PathOverride: "/health"}); !strings.HasPrefix(p.URL, "https://staging.example.com/api/v2/health") {
		t.Errorf("override: %s", p.URL)
	}
	c.Path = ""
	if p := prepare(t, c, env(), Options{}); !strings.HasSuffix(p.URL, "staging.example.com/") {
		t.Errorf("an empty path becomes /: %s", p.URL)
	}
	c.Path = "/files/a%2Fb"
	if p := prepare(t, c, env(), Options{}); !strings.Contains(p.URL, "/files/a%2Fb") {
		t.Errorf("encoded characters must survive unchanged: %s", p.URL)
	}
}

func TestPrepareCannotBeSteeredToAnotherHost(t *testing.T) {
	c := sampleCapture()
	c.Method, c.RequestBody, c.URL = "GET", nil, "/x"
	for _, path := range []string{"//evil.example.com/x", "@evil.example.com/", "http://evil.example.com/", "/..//evil.example.com", "evil.example.com/x", "\\\\evil"} {
		c.Path = path
		p, err := Prepare(c, env(), Options{}, "", "r", policy)
		if err != nil {
			continue
		}
		u, perr := url.Parse(p.URL)
		if perr != nil || u.Host != "staging.example.com" || u.Scheme != "https" {
			t.Errorf("path %q escaped to %s", path, p.URL)
		}
	}
}

func TestPrepareRejectsAnInvalidCapturedPath(t *testing.T) {
	c := sampleCapture()
	c.Method, c.RequestBody = "GET", nil
	for _, path := range []string{"no-slash", "//double", "/has space", "/q?x=1"} {
		c.Path = path
		if r := skipReason(t, c, env(), Options{}); !strings.Contains(r, "path") {
			t.Errorf("%q: %s", path, r)
		}
	}
}

func TestPrepareHeaderOverrides(t *testing.T) {
	c := sampleCapture()
	c.Method, c.RequestBody, c.URL = "GET", nil, "/x"
	o := Options{HeaderOverrides: map[string]string{"X-Run": "42", "Accept": "text/plain", "User-Agent": "custom"}}
	p := prepare(t, c, env(), o)
	if p.Header.Get("X-Run") != "42" || p.Header.Get("Accept") != "text/plain" || p.Header.Get("User-Agent") != "custom" {
		t.Errorf("headers = %v", p.Header)
	}
}

func TestPrepareRejectsAnUnusableEnvironmentURL(t *testing.T) {
	e := env()
	e.BaseURL = "http://169.254.169.254"
	c := sampleCapture()
	c.Method, c.RequestBody, c.URL = "GET", nil, "/x"
	if r := skipReason(t, c, e, Options{}); !strings.Contains(r, "baseUrl") {
		t.Errorf("reason = %s", r)
	}
}

func TestOptionsValidate(t *testing.T) {
	good := Options{TimeoutMs: 5000, MethodOverride: "get", PathOverride: "/x/y", HeaderOverrides: map[string]string{"X-Run": "1"},
		QueryOverrides: map[string]*string{"a": str("b")}, BodyOverrides: map[string]any{"a": 1}}
	if err := good.Validate(policy); err != nil {
		t.Fatalf("valid options rejected: %v", err)
	}
	if err := (Options{}).Validate(policy); err != nil {
		t.Fatalf("zero options are valid: %v", err)
	}

	long := strings.Repeat("x", 3000)
	bad := map[string]Options{
		"timeout too small":  {TimeoutMs: 10},
		"timeout too large":  {TimeoutMs: 600000},
		"unknown method":     {MethodOverride: "TRACE"},
		"path without slash": {PathOverride: "x"},
		"protocol relative":  {PathOverride: "//evil.example.com"},
		"path with query":    {PathOverride: "/x?y=1"},
		"path with space":    {PathOverride: "/x y"},
		"empty query name":   {QueryOverrides: map[string]*string{"": str("x")}},
		"huge query value":   {QueryOverrides: map[string]*string{"a": &long}},
		"bad header name":    {HeaderOverrides: map[string]string{"X Bad": "1"}},
		"host override":      {HeaderOverrides: map[string]string{"Host": "evil.example.com"}},
		"content-length":     {HeaderOverrides: map[string]string{"Content-Length": "5"}},
		"transfer-encoding":  {HeaderOverrides: map[string]string{"transfer-encoding": "chunked"}},
		"authorization":      {HeaderOverrides: map[string]string{"Authorization": "Bearer live-secret"}},
		"cookie":             {HeaderOverrides: map[string]string{"Cookie": "s=1"}},
		"api key header":     {HeaderOverrides: map[string]string{"X-Api-Key": "k"}},
		"header injection":   {HeaderOverrides: map[string]string{"X-Run": "1\r\nX-Evil: 1"}},
		"huge header":        {HeaderOverrides: map[string]string{"X-Run": long}},
	}
	for name, o := range bad {
		var oe *OptionsError
		if err := o.Validate(policy); !errors.As(err, &oe) {
			t.Errorf("%s should be rejected, got %v", name, err)
		}
	}
}

func TestOptionsValidateReportsAllProblemsAndNeverEchoesSecrets(t *testing.T) {
	o := Options{TimeoutMs: 1, HeaderOverrides: map[string]string{"Authorization": "Bearer SUPER-SECRET"}, PathOverride: "x"}
	err := o.Validate(policy)
	if err == nil || strings.Contains(err.Error(), "SUPER-SECRET") {
		t.Fatalf("err = %v", err)
	}
	for _, want := range []string{"timeoutMs", "Authorization", "pathOverride"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("missing %q in %v", want, err)
		}
	}
}

func TestTooManyOverrides(t *testing.T) {
	h := map[string]string{}
	q := map[string]*string{}
	for i := 0; i < 60; i++ {
		h["X-H"+strings.Repeat("a", i+1)] = "v"
		q["q"+strings.Repeat("a", i+1)] = str("v")
	}
	if (Options{HeaderOverrides: h}).Validate(policy) == nil || (Options{QueryOverrides: q}).Validate(policy) == nil {
		t.Fatal("overrides must be bounded")
	}
}

func TestTimeoutDefaults(t *testing.T) {
	if (Options{}).Timeout() != DefaultTimeout || (Options{TimeoutMs: 1500}).Timeout().Milliseconds() != 1500 {
		t.Fatal("Timeout()")
	}
}
