package replay

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/environment"
	"github.com/Barnyvic/api-traffic-replay-system/internal/sanitization"
)

const UserAgent = "ReplayFlow/1.0"

var replayableHeaders = []string{"Content-Type", "Accept", "Accept-Language"}

type SkipError struct{ Reason string }

func (e *SkipError) Error() string { return e.Reason }

type Prepared struct {
	Method    string
	URL       string
	TargetURL string
	Header    http.Header
	Body      []byte
	Notes     []string
}

func Prepare(c capture.Capture, env environment.Environment, o Options, authHeader, replayID string, policy *sanitization.Policy) (Prepared, error) {
	method := strings.ToUpper(c.Method)
	if o.MethodOverride != "" {
		method = strings.ToUpper(o.MethodOverride)
	}
	if err := CheckMethodPolicy(method, env, o); err != nil {
		return Prepared{}, &SkipError{Reason: err.Error()}
	}

	path := c.Path
	if path == "" {
		path = "/"
	}
	if o.PathOverride != "" {
		path = o.PathOverride
	}
	if msg := checkPath(path); msg != "" {
		return Prepared{}, &SkipError{Reason: "the captured path cannot be replayed: it " + msg}
	}

	query := captureQuery(c.URL)
	for name, v := range o.QueryOverrides {
		if v == nil {
			query.Del(name)
		} else {
			query.Set(name, *v)
		}
	}

	body, err := buildBody(c, method, o)
	if err != nil {
		return Prepared{}, err
	}

	if !o.AllowRedactedPlaceholders {
		var unresolved []string
		for name, vals := range query {
			for _, v := range vals {
				if v == sanitization.Redacted {
					unresolved = append(unresolved, "query:"+name)
					break
				}
			}
		}
		if body != nil {
			unresolved = append(unresolved, findPlaceholders(body)...)
		}
		if len(unresolved) > 0 {
			sort.Strings(unresolved)
			return Prepared{}, &SkipError{Reason: "the capture holds redacted values that need a safe replacement (" +
				strings.Join(unresolved, ", ") + "): supply queryOverrides or bodyOverrides, or set allowRedactedPlaceholders"}
		}
	}

	target, err := targetURL(env, path, query.Encode())
	if err != nil {
		return Prepared{}, &SkipError{Reason: err.Error()}
	}

	header := http.Header{}
	for _, name := range replayableHeaders {
		if vals := c.RequestHeaders[name]; len(vals) > 0 && vals[0] != sanitization.Redacted {
			header.Set(name, vals[0])
		}
	}
	for name, value := range o.HeaderOverrides {
		header.Set(name, value)
	}
	if body != nil && header.Get("Content-Type") == "" {
		header.Set("Content-Type", "application/json")
	}
	if header.Get("User-Agent") == "" {
		header.Set("User-Agent", UserAgent)
	}
	header.Set("X-Replayflow-Replay", "true")
	header.Set("X-Replayflow-Replay-Id", replayID)
	header.Set("X-Replayflow-Capture-Id", c.ID)
	if authHeader != "" {
		header.Set("Authorization", authHeader)
	}

	redactedURL, _ := policy.RedactURL(target)
	return Prepared{Method: method, URL: target, TargetURL: redactedURL, Header: header, Body: body}, nil
}

func captureQuery(rawURL string) url.Values {
	_, q, ok := strings.Cut(rawURL, "?")
	if !ok {
		return url.Values{}
	}
	q, _, _ = strings.Cut(q, "#")
	vals, _ := url.ParseQuery(q)
	if vals == nil {
		vals = url.Values{}
	}
	return vals
}

func targetURL(env environment.Environment, path, query string) (string, error) {
	base, err := environment.ValidateBaseURL(env.BaseURL, env.AllowInternal)
	if err != nil {
		return "", fmt.Errorf("the environment's baseUrl is not usable: %w", err)
	}
	target := base.Scheme + "://" + base.Host + strings.TrimRight(base.EscapedPath(), "/") + path
	if query != "" {
		target += "?" + query
	}
	u, err := url.Parse(target)
	if err != nil || u.Host != base.Host || u.Scheme != base.Scheme || u.User != nil {
		return "", errors.New("the replay URL could not be built safely")
	}
	return target, nil
}

func buildBody(c capture.Capture, method string, o Options) ([]byte, error) {
	if !bodyMethods[method] {
		return nil, nil
	}

	var doc any
	hasBody := len(c.RequestBody) > 0
	if hasBody {
		dec := json.NewDecoder(bytes.NewReader(c.RequestBody))
		dec.UseNumber()
		if err := dec.Decode(&doc); err != nil {
			return nil, &SkipError{Reason: "the captured request body is not valid JSON"}
		}
	} else if c.RequestBodyOmitted != "" && len(o.BodyOverrides) == 0 && bodyMethods[strings.ToUpper(c.Method)] {
		return nil, &SkipError{Reason: "the request body was not captured (" + c.RequestBodyOmitted + "); supply bodyOverrides to replay it"}
	}

	if len(o.BodyOverrides) > 0 {
		switch d := doc.(type) {
		case nil:
			doc = cloneMap(o.BodyOverrides)
		case map[string]any:
			doc = mergePatch(d, o.BodyOverrides)
		default:
			return nil, &SkipError{Reason: "bodyOverrides can only be applied to a JSON object body"}
		}
	}
	if doc == nil {
		return nil, nil
	}

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(doc); err != nil {
		return nil, &SkipError{Reason: "the request body could not be encoded"}
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

var bodyMethods = map[string]bool{"POST": true, "PUT": true, "PATCH": true, "DELETE": true}

func mergePatch(target map[string]any, patch map[string]any) map[string]any {
	for k, v := range patch {
		if v == nil {
			delete(target, k)
			continue
		}
		if pm, ok := v.(map[string]any); ok {
			if tm, ok := target[k].(map[string]any); ok {
				target[k] = mergePatch(tm, pm)
				continue
			}
			target[k] = cloneMap(pm)
			continue
		}
		target[k] = v
	}
	return target
}

func cloneMap(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		if sub, ok := v.(map[string]any); ok {
			out[k] = cloneMap(sub)
		} else {
			out[k] = v
		}
	}
	return out
}

func findPlaceholders(body []byte) []string {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return nil
	}
	var found []string
	var walk func(node any, path string)
	walk = func(node any, path string) {
		switch n := node.(type) {
		case string:
			if n == sanitization.Redacted {
				found = append(found, "body:"+path)
			}
		case map[string]any:
			for k, v := range n {
				walk(v, path+"."+k)
			}
		case []any:
			for i, v := range n {
				walk(v, fmt.Sprintf("%s[%d]", path, i))
			}
		}
	}
	walk(doc, "$")
	return found
}
