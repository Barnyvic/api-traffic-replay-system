package sanitization

import (
	"fmt"
	"strings"
)

const (
	DefaultVersion = "v1"
	Redacted       = "[REDACTED]"
)

type Config struct {
	Version string

	Headers          []string
	HeaderSubstrings []string

	QueryParams          []string
	QueryParamSubstrings []string

	JSONKeys          []string
	JSONKeySubstrings []string
	JSONPaths         []string
}

func DefaultConfig() Config {
	return Config{
		Version: DefaultVersion,
		Headers: []string{
			"Authorization", "Proxy-Authorization", "Cookie", "Set-Cookie",
			"X-Api-Key", "Api-Key", "X-Auth-Token", "X-Access-Token",
			"X-Csrf-Token", "X-Xsrf-Token", "X-Amz-Security-Token",
		},
		HeaderSubstrings: []string{"token", "secret", "password", "apikey", "api-key", "credential"},

		QueryParams: []string{
			"access_token", "refresh_token", "id_token", "token", "api_key", "apikey", "key",
			"secret", "client_secret", "password", "signature", "sig", "code", "otp", "pin", "auth",
		},
		QueryParamSubstrings: []string{"token", "secret", "password", "apikey", "api_key", "credential"},

		JSONKeys: []string{
			"password", "passwd", "pin", "otp", "token", "access_token", "refresh_token", "id_token",
			"secret", "client_secret", "api_key", "apikey", "cvv", "cvc", "card_number", "cardnumber",
			"authorization",
		},
		JSONKeySubstrings: []string{"password", "secret", "token", "apikey", "api_key", "credential"},
	}
}

type Policy struct {
	version string

	headers          map[string]struct{}
	headerSubstrings []string

	queryParams          map[string]struct{}
	queryParamSubstrings []string

	jsonKeys          map[string]struct{}
	jsonKeySubstrings []string
	jsonPaths         []path
}

func NewPolicy(cfg Config) (*Policy, error) {
	if strings.TrimSpace(cfg.Version) == "" {
		return nil, fmt.Errorf("sanitization policy needs a version")
	}
	p := &Policy{
		version:              cfg.Version,
		headers:              lowerSet(cfg.Headers),
		headerSubstrings:     lowerList(cfg.HeaderSubstrings),
		queryParams:          lowerSet(cfg.QueryParams),
		queryParamSubstrings: lowerList(cfg.QueryParamSubstrings),
		jsonKeys:             lowerSet(cfg.JSONKeys),
		jsonKeySubstrings:    lowerList(cfg.JSONKeySubstrings),
	}
	for _, raw := range cfg.JSONPaths {
		parsed, err := parsePath(raw)
		if err != nil {
			return nil, fmt.Errorf("json path %q: %w", raw, err)
		}
		p.jsonPaths = append(p.jsonPaths, parsed)
	}
	return p, nil
}

func Default() *Policy {
	p, err := NewPolicy(DefaultConfig())
	if err != nil {
		panic(err)
	}
	return p
}

func (p *Policy) Version() string { return p.version }

func (p *Policy) isSensitiveHeader(name string) bool {
	return matches(name, p.headers, p.headerSubstrings)
}

func (p *Policy) isSensitiveQueryParam(name string) bool {
	return matches(name, p.queryParams, p.queryParamSubstrings)
}

func (p *Policy) isSensitiveJSONKey(name string) bool {
	return matches(name, p.jsonKeys, p.jsonKeySubstrings)
}

func matches(name string, exact map[string]struct{}, substrings []string) bool {
	n := strings.ToLower(name)
	if _, ok := exact[n]; ok {
		return true
	}
	for _, s := range substrings {
		if strings.Contains(n, s) {
			return true
		}
	}
	return false
}

func lowerSet(in []string) map[string]struct{} {
	out := make(map[string]struct{}, len(in))
	for _, s := range in {
		if s = strings.ToLower(strings.TrimSpace(s)); s != "" {
			out[s] = struct{}{}
		}
	}
	return out
}

func lowerList(in []string) []string {
	out := make([]string, 0, len(in))
	for _, s := range in {
		if s = strings.ToLower(strings.TrimSpace(s)); s != "" {
			out = append(out, s)
		}
	}
	return out
}
