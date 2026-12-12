package replay

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/environment"
	"github.com/Barnyvic/api-traffic-replay-system/internal/sanitization"
)

const (
	DefaultTimeout   = 10 * time.Second
	MinTimeout       = 100 * time.Millisecond
	MaxTimeout       = 60 * time.Second
	MaxRedirects     = 5
	maxOverrideItems = 50
	maxValueLength   = 2048
	maxBodyOverrides = 256 << 10
)

var (
	headerName = regexp.MustCompile("^[!#$%&'*+\\-.^_`|~0-9A-Za-z]+$")

	forbiddenOverrideHeaders = map[string]bool{
		"host": true, "content-length": true, "transfer-encoding": true, "connection": true,
		"keep-alive": true, "upgrade": true, "te": true, "trailer": true, "expect": true,
		"proxy-authorization": true, "proxy-connection": true, "proxy-authenticate": true,
	}
)

type Options struct {
	TimeoutMs                 int                `json:"timeoutMs,omitempty"`
	FollowRedirects           bool               `json:"followRedirects"`
	MethodOverride            string             `json:"methodOverride,omitempty"`
	PathOverride              string             `json:"pathOverride,omitempty"`
	QueryOverrides            map[string]*string `json:"queryOverrides,omitempty"`
	HeaderOverrides           map[string]string  `json:"headerOverrides,omitempty"`
	BodyOverrides             map[string]any     `json:"bodyOverrides,omitempty"`
	CompareResponse           bool               `json:"compareResponse"`
	StopOnFailure             bool               `json:"stopOnFailure"`
	ConfirmMutating           bool               `json:"confirmMutating"`
	AllowRedactedPlaceholders bool               `json:"allowRedactedPlaceholders"`
}

func (o Options) Timeout() time.Duration {
	if o.TimeoutMs <= 0 {
		return DefaultTimeout
	}
	return time.Duration(o.TimeoutMs) * time.Millisecond
}

type OptionsError struct{ Problems []string }

func (e *OptionsError) Error() string {
	return "invalid replay options: " + strings.Join(e.Problems, "; ")
}

func (o Options) Validate(policy *sanitization.Policy) error {
	var problems []string
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }

	if o.TimeoutMs != 0 {
		if d := time.Duration(o.TimeoutMs) * time.Millisecond; d < MinTimeout || d > MaxTimeout {
			add("timeoutMs must be between %d and %d", MinTimeout.Milliseconds(), MaxTimeout.Milliseconds())
		}
	}
	if o.MethodOverride != "" && !environment.IsValidMethod(o.MethodOverride) {
		add("methodOverride %q is not a supported method", o.MethodOverride)
	}
	if o.PathOverride != "" {
		if msg := checkPath(o.PathOverride); msg != "" {
			add("pathOverride %s", msg)
		}
	}
	if len(o.QueryOverrides) > maxOverrideItems {
		add("at most %d query overrides are allowed", maxOverrideItems)
	}
	for k, v := range o.QueryOverrides {
		if k == "" {
			add("queryOverrides has an empty name")
		}
		if v != nil && len(*v) > maxValueLength {
			add("queryOverrides[%s] is too long", k)
		}
	}
	if len(o.HeaderOverrides) > maxOverrideItems {
		add("at most %d header overrides are allowed", maxOverrideItems)
	}
	for name, value := range o.HeaderOverrides {
		lower := strings.ToLower(name)
		switch {
		case !headerName.MatchString(name):
			add("headerOverrides: %q is not a valid header name", name)
		case forbiddenOverrideHeaders[lower]:
			add("headerOverrides: %s cannot be overridden", name)
		case policy.IsSensitiveHeader(name):
			add("headerOverrides: %s carries credentials; put them behind the environment's credentialRef instead", name)
		case strings.ContainsAny(value, "\r\n\x00") || len(value) > maxValueLength:
			add("headerOverrides[%s] has an invalid value", name)
		}
	}
	if len(o.BodyOverrides) > 0 {
		if b, err := json.Marshal(o.BodyOverrides); err != nil || len(b) > maxBodyOverrides {
			add("bodyOverrides is too large or not valid JSON")
		}
	}
	if len(problems) > 0 {
		return &OptionsError{Problems: problems}
	}
	return nil
}

func checkPath(p string) string {
	switch {
	case !strings.HasPrefix(p, "/"):
		return "must start with /"
	case strings.HasPrefix(p, "//"):
		return "must not start with //"
	case strings.ContainsAny(p, "?#"):
		return "must not contain ? or # (use queryOverrides)"
	case strings.ContainsAny(p, " \t\r\n\x00") || len(p) > maxValueLength:
		return "contains invalid characters or is too long"
	}
	return ""
}

func CheckMethodPolicy(method string, env environment.Environment, o Options) error {
	m := strings.ToUpper(method)
	if !env.Allows(m) {
		return &PolicyError{Reason: fmt.Sprintf("%s is not allowed on environment %q (allowed: %s)", m, env.Name, strings.Join(env.AllowedMethods, ", "))}
	}
	if environment.IsMutating(m) && !o.ConfirmMutating {
		return &PolicyError{Reason: fmt.Sprintf("%s can change data on the target; set confirmMutating to replay it", m)}
	}
	return nil
}

type PolicyError struct{ Reason string }

func (e *PolicyError) Error() string { return e.Reason }
