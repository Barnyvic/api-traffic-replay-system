package environment

import (
	"strings"
	"testing"
)

func TestValidateBaseURL(t *testing.T) {
	good := []struct {
		url   string
		local bool
	}{
		{"https://staging.example.com", false},
		{"https://staging.example.com/api/v1", false},
		{"http://staging.example.com:8080", false},
		{"https://8.8.8.8", false},
		{"http://localhost:9001", true},
		{"http://127.0.0.1:9001", true},
		{"http://replay-target:9001", true},
		{"http://[::1]:9001", true},
		{"http://10.0.0.5", true},
	}
	for _, c := range good {
		if _, err := ValidateBaseURL(c.url, c.local); err != nil {
			t.Errorf("%q (allowInternal=%v) should be accepted: %v", c.url, c.local, err)
		}
	}

	bad := []struct {
		url   string
		local bool
	}{
		{"", false}, {"staging.example.com", false}, {"ftp://x.example.com", false}, {"file:///etc/passwd", false},
		{"javascript:alert(1)", false}, {"http://", false}, {"https:///path", false},
		{"https://user:pass@example.com", false}, {"https://example.com?x=1", false}, {"https://example.com#frag", false},
		{"http://localhost:9001", false}, {"http://api.localhost", false}, {"http://LOCALHOST", false},
		{"http://127.0.0.1", false}, {"http://[::1]", false}, {"http://10.0.0.5", false}, {"http://192.168.1.1", false},
		{"http://169.254.169.254/latest/meta-data", false}, {"http://169.254.169.254", true},
		{"http://0.0.0.0", true}, {"http://[fe80::1]", true}, {"http://100.100.100.200", true},
		{"https://" + strings.Repeat("a", 3000) + ".com", false},
	}
	for _, c := range bad {
		if _, err := ValidateBaseURL(c.url, c.local); err == nil {
			t.Errorf("%q (allowInternal=%v) should be rejected", c.url, c.local)
		}
	}
}

func TestNormalizeMethods(t *testing.T) {
	got, err := NormalizeMethods([]string{" get ", "POST", "get", "delete"})
	if err != nil || strings.Join(got, ",") != "DELETE,GET,POST" {
		t.Fatalf("got %v %v", got, err)
	}
	for _, bad := range [][]string{nil, {}, {"TRACE"}, {"CONNECT"}, {"get", "FETCH"}, {""}} {
		if _, err := NormalizeMethods(bad); err == nil {
			t.Errorf("%v should be rejected", bad)
		}
	}
}

func TestMethodClassification(t *testing.T) {
	for _, m := range []string{"post", "PUT", "Patch", "DELETE"} {
		if !IsMutating(m) {
			t.Errorf("%s mutates", m)
		}
	}
	for _, m := range []string{"GET", "head", "OPTIONS", "TRACE", ""} {
		if IsMutating(m) {
			t.Errorf("%s does not mutate", m)
		}
	}
	if !IsValidMethod("get") || IsValidMethod("TRACE") || IsValidMethod("") {
		t.Error("IsValidMethod")
	}
}

func TestValidateCredentialRef(t *testing.T) {
	for _, ok := range []string{"", "env:STAGING_TOKEN", "env:A", "env:API_KEY_2"} {
		if err := ValidateCredentialRef(ok); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	for _, bad := range []string{"env:", "env:lower", "env:1ABC", "STAGING_TOKEN", "file:/etc/passwd", "env:A B", "vault:secret/x", "Bearer abc123", "env:" + strings.Repeat("A", 65)} {
		if err := ValidateCredentialRef(bad); err == nil {
			t.Errorf("%q should be rejected (a raw secret must never be accepted as a reference)", bad)
		}
	}
}

func TestEnvCredentials(t *testing.T) {
	r := EnvCredentials{Lookup: func(k string) (string, bool) {
		return map[string]string{"STAGING_TOKEN": "  Bearer abc  ", "EMPTY": "  "}[k], k == "STAGING_TOKEN" || k == "EMPTY"
	}}
	if v, err := r.Resolve("env:STAGING_TOKEN"); err != nil || v != "Bearer abc" {
		t.Fatalf("got %q %v", v, err)
	}
	if v, err := r.Resolve(""); err != nil || v != "" {
		t.Fatalf("no ref means no credential: %q %v", v, err)
	}
	for _, ref := range []string{"env:MISSING", "env:EMPTY", "nonsense"} {
		if _, err := r.Resolve(ref); err == nil {
			t.Errorf("%q should fail", ref)
		}
	}
	if _, err := (EnvCredentials{}).Resolve("env:SURELY_NOT_SET_REPLAYFLOW_X"); err == nil {
		t.Error("the default lookup reads the process environment")
	}
}
