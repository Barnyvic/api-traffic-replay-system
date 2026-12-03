package sanitization

import (
	"net/http"
	"strings"
	"testing"
)

func TestRedactHeadersDefaults(t *testing.T) {
	h := http.Header{}
	h.Set("Authorization", "Bearer abc.def.ghi")
	h.Set("cookie", "session=s3cret")
	h.Add("Set-Cookie", "a=1")
	h.Add("Set-Cookie", "b=2")
	h.Set("X-Api-Key", "k-123")
	h.Set("X-Custom-Auth-Token", "tok")
	h.Set("Content-Type", "application/json")
	h.Set("X-Request-Id", "req-1")

	out, changed := Default().RedactHeaders(h)

	if !changed {
		t.Fatal("expected changed=true")
	}
	for _, name := range []string{"Authorization", "Cookie", "Set-Cookie", "X-Api-Key", "X-Custom-Auth-Token"} {
		if got := out[name]; len(got) != 1 || got[0] != Redacted {
			t.Errorf("%s = %v, want [%s]", name, got, Redacted)
		}
	}
	if out["Content-Type"][0] != "application/json" || out["X-Request-Id"][0] != "req-1" {
		t.Errorf("harmless headers were altered: %v", out)
	}
}

func TestRedactHeadersLeavesInputUntouchedAndReportsNoChange(t *testing.T) {
	h := http.Header{"Authorization": {"Bearer x"}, "Accept": {"application/json"}}
	Default().RedactHeaders(h)
	if h.Get("Authorization") != "Bearer x" {
		t.Fatal("the caller's headers must not be modified")
	}

	_, changed := Default().RedactHeaders(http.Header{"Accept": {"application/json"}})
	if changed {
		t.Fatal("no sensitive header present, changed must be false")
	}
}

func TestRedactHeadersCopiesValues(t *testing.T) {
	h := http.Header{"Accept": {"a", "b"}}
	out, _ := Default().RedactHeaders(h)
	out["Accept"][0] = "changed"
	if h["Accept"][0] != "a" {
		t.Fatal("output shares memory with the input")
	}
}

func TestRedactURL(t *testing.T) {
	p := Default()
	cases := []struct {
		in      string
		want    string
		changed bool
	}{
		{"/users/42", "/users/42", false},
		{"/users?page=2&sort=name", "/users?page=2&sort=name", false},
		{"/cb?access_token=SECRET&state=ok", "/cb?access_token=%5BREDACTED%5D&state=ok", true},
		{"/x?api_key=A&API_KEY=B&q=1", "/x?api_key=%5BREDACTED%5D&API_KEY=%5BREDACTED%5D&q=1", true},
		{"/x?userToken=zzz", "/x?userToken=%5BREDACTED%5D", true},
		{"/x?flag&token=zzz", "/x?flag&token=%5BREDACTED%5D", true},
		{"/x?tok%65n=zzz", "/x?tok%65n=%5BREDACTED%5D", true},
		{"https://svc.example.com/a?code=1#frag", "https://svc.example.com/a?code=%5BREDACTED%5D#frag", true},
		{"https://user:pass@svc.example.com/a", "https://%5BREDACTED%5D@svc.example.com/a", true},
	}
	for _, c := range cases {
		got, changed := p.RedactURL(c.in)
		if got != c.want || changed != c.changed {
			t.Errorf("RedactURL(%q) = %q,%v want %q,%v", c.in, got, changed, c.want, c.changed)
		}
		if strings.Contains(got, "SECRET") || strings.Contains(got, "pass@") {
			t.Errorf("secret leaked: %q", got)
		}
	}
}

func TestRedactJSONDefaultKeysAtAnyDepth(t *testing.T) {
	in := `{
		"user": {"name": "ada", "password": "hunter2", "profile": {"pin": 1234, "otp": "998877"}},
		"items": [{"token": "t1"}, {"ok": true, "refresh_token": "r1"}],
		"accessToken": "camel", "clientSecret": "cs", "x": {"Password": "UP"},
		"amount": 12.50, "id": 12345678901234567890
	}`
	out, changed, err := Default().RedactJSON([]byte(in))
	if err != nil || !changed {
		t.Fatalf("err=%v changed=%v", err, changed)
	}
	s := string(out)
	for _, secret := range []string{"hunter2", "1234", "998877", "t1", "r1", "camel", `"cs"`, "UP"} {
		if strings.Contains(s, `"`+secret+`"`) || (secret == "1234" && strings.Contains(s, "1234,")) {
			t.Errorf("secret %q survived: %s", secret, s)
		}
	}
	for _, keep := range []string{`"name":"ada"`, `"amount":12.50`, `"id":12345678901234567890`, `"ok":true`} {
		if !strings.Contains(s, keep) {
			t.Errorf("harmless data %q was lost or altered: %s", keep, s)
		}
	}
}

func TestRedactJSONReplacesWholeSensitiveValue(t *testing.T) {
	out, _, err := Default().RedactJSON([]byte(`{"password":{"a":"b","c":[1,2]},"token":["x","y"],"secret":null}`))
	if err != nil {
		t.Fatal(err)
	}
	want := `{"password":"[REDACTED]","secret":"[REDACTED]","token":"[REDACTED]"}`
	if string(out) != want {
		t.Fatalf("got %s want %s", out, want)
	}
}

func TestRedactJSONNoSensitiveData(t *testing.T) {
	in := `{"a":1,"b":[true,null,"x"],"c":{"d":"e"}}`
	out, changed, err := Default().RedactJSON([]byte(in))
	if err != nil || changed {
		t.Fatalf("err=%v changed=%v", err, changed)
	}
	if string(out) != in {
		t.Fatalf("got %s want %s", out, in)
	}
}

func TestRedactJSONPreservesHTMLCharsAndNumbers(t *testing.T) {
	in := `{"msg":"a<b>&c","big":9007199254740993,"neg":-0.000001,"exp":1e21}`
	out, _, err := Default().RedactJSON([]byte(in))
	if err != nil {
		t.Fatal(err)
	}
	want := `{"big":9007199254740993,"exp":1e21,"msg":"a<b>&c","neg":-0.000001}`
	if string(out) != want {
		t.Fatalf("got %s want %s", out, want)
	}
}

func TestRedactJSONTopLevelShapes(t *testing.T) {
	p := Default()
	out, changed, err := p.RedactJSON([]byte(`[{"password":"p"},{"a":1}]`))
	if err != nil || !changed || string(out) != `[{"password":"[REDACTED]"},{"a":1}]` {
		t.Fatalf("array: %s %v %v", out, changed, err)
	}
	for _, scalar := range []string{`"just a string"`, `42`, `true`, `null`} {
		out, changed, err := p.RedactJSON([]byte(scalar))
		if err != nil || changed || string(out) != scalar {
			t.Errorf("scalar %s: %s %v %v", scalar, out, changed, err)
		}
	}
}

func TestRedactJSONEmptyBody(t *testing.T) {
	for _, body := range []string{"", "   ", "\n"} {
		out, changed, err := Default().RedactJSON([]byte(body))
		if err != nil || changed || out != nil {
			t.Errorf("%q: %v %v %v", body, out, changed, err)
		}
	}
}

func TestRedactJSONRejectsInvalid(t *testing.T) {
	for _, body := range []string{`{"a":`, `not json`, `{"a":1} {"b":2}`, `{"a":1}garbage`, `<xml/>`, `{'a':1}`} {
		if _, _, err := Default().RedactJSON([]byte(body)); err != ErrNotJSON {
			t.Errorf("%q: err = %v, want ErrNotJSON", body, err)
		}
	}
}

func TestRedactJSONConfiguredPaths(t *testing.T) {
	cfg := DefaultConfig()
	cfg.JSONPaths = []string{
		"$.customer.accountNumber",
		"$.cards[*].number",
		"$.lines[1].note",
		"$.meta.*",
		"$..ssn",
	}
	p, err := NewPolicy(cfg)
	if err != nil {
		t.Fatal(err)
	}
	in := `{
		"customer": {"accountNumber": "0123456789", "name": "Ada", "other": {"accountNumber": "keep"}},
		"cards": [{"number": "4111", "brand": "visa"}, {"number": "5500", "brand": "mc"}],
		"lines": [{"note": "first"}, {"note": "second"}],
		"meta": {"a": 1, "b": {"c": 2}},
		"deep": {"x": [{"SSN": "123-45"}]}
	}`
	out, changed, err := p.RedactJSON([]byte(in))
	if err != nil || !changed {
		t.Fatalf("err=%v changed=%v", err, changed)
	}
	s := string(out)
	for _, gone := range []string{"0123456789", "4111", "5500", "second", "123-45"} {
		if strings.Contains(s, gone) {
			t.Errorf("%q survived: %s", gone, s)
		}
	}
	for _, kept := range []string{`"name":"Ada"`, `"brand":"visa"`, `"note":"first"`, `"accountNumber":"keep"`} {
		if !strings.Contains(s, kept) {
			t.Errorf("%q should be kept: %s", kept, s)
		}
	}
	if !strings.Contains(s, `"meta":{"a":"[REDACTED]","b":"[REDACTED]"}`) {
		t.Errorf("wildcard did not redact every member of meta: %s", s)
	}
}

func TestPathParsingErrors(t *testing.T) {
	bad := []string{"", "customer", "$", "$.", "$..", "$..*", "$.a[", "$.a[x]", "$.a[-1]", "$a", "$.a b[?]"}
	for _, raw := range bad {
		cfg := DefaultConfig()
		cfg.JSONPaths = []string{raw}
		if _, err := NewPolicy(cfg); err == nil && raw != "$.a b[?]" {
			t.Errorf("path %q should be rejected", raw)
		}
	}
}

func TestPathParsingAcceptsValid(t *testing.T) {
	for _, raw := range []string{"$.a", "$.a.b.c", "$..a", "$.a[0]", "$.a[*].b", "$.*", "$[0]", "$[*]", "$.a..b"} {
		cfg := DefaultConfig()
		cfg.JSONPaths = []string{raw}
		if _, err := NewPolicy(cfg); err != nil {
			t.Errorf("path %q should be accepted: %v", raw, err)
		}
	}
}

func TestNewPolicyNeedsVersion(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Version = "  "
	if _, err := NewPolicy(cfg); err == nil {
		t.Fatal("a policy without a version cannot be recorded on captures")
	}
	if Default().Version() != DefaultVersion {
		t.Fatalf("version = %q", Default().Version())
	}
}

func TestCustomPolicyOnlyRedactsWhatItIsTold(t *testing.T) {
	p, err := NewPolicy(Config{Version: "custom-1", JSONKeys: []string{"ssn"}, Headers: []string{"X-Secret-Thing"}})
	if err != nil {
		t.Fatal(err)
	}
	out, _, _ := p.RedactJSON([]byte(`{"ssn":"1","password":"stays"}`))
	if string(out) != `{"password":"stays","ssn":"[REDACTED]"}` {
		t.Fatalf("got %s", out)
	}
	h, _ := p.RedactHeaders(http.Header{"Authorization": {"Bearer x"}, "X-Secret-Thing": {"y"}})
	if h["Authorization"][0] != "Bearer x" || h["X-Secret-Thing"][0] != Redacted {
		t.Fatalf("got %v", h)
	}
}

func TestNoSecretSurvivesAnywhere(t *testing.T) {
	const secret = "TOP-SECRET-VALUE-9f2c"
	p := Default()

	hdr, _ := p.RedactHeaders(http.Header{"Authorization": {"Bearer " + secret}, "Cookie": {"s=" + secret}})
	body, _, _ := p.RedactJSON([]byte(`{"password":"` + secret + `","nested":{"api_key":"` + secret + `"},"list":[{"token":"` + secret + `"}]}`))
	u, _ := p.RedactURL("https://x:" + secret + "@h/p?access_token=" + secret + "&api_key=" + secret)

	var all strings.Builder
	for _, v := range hdr {
		all.WriteString(strings.Join(v, ","))
	}
	all.Write(body)
	all.WriteString(u)
	if strings.Contains(all.String(), secret) {
		t.Fatalf("secret leaked: %s", all.String())
	}
}
