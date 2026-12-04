package sanitization

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
)

func (p *Policy) IsSensitiveHeader(name string) bool { return p.isSensitiveHeader(name) }

func (p *Policy) IsSensitiveQueryParam(name string) bool { return p.isSensitiveQueryParam(name) }

var ErrNotJSON = errors.New("body is not valid JSON")

func (p *Policy) RedactHeaders(h http.Header) (map[string][]string, bool) {
	out := make(map[string][]string, len(h))
	changed := false
	for name, values := range h {
		key := http.CanonicalHeaderKey(name)
		if p.isSensitiveHeader(name) {
			out[key] = []string{Redacted}
			changed = true
			continue
		}
		out[key] = append([]string(nil), values...)
	}
	return out, changed
}

func (p *Policy) RedactURL(raw string) (string, bool) {
	changed := false

	base, query, hasQuery := strings.Cut(raw, "?")
	fragment := ""
	if hasQuery {
		query, fragment, _ = strings.Cut(query, "#")
	} else {
		base, fragment, _ = strings.Cut(base, "#")
	}

	if u, err := url.Parse(base); err == nil && u.User != nil {
		u.User = url.User(Redacted)
		base = u.String()
		changed = true
	}

	if hasQuery && query != "" {
		pairs := strings.Split(query, "&")
		for i, pair := range pairs {
			k, _, hasValue := strings.Cut(pair, "=")
			name, err := url.QueryUnescape(k)
			if err != nil {
				name = k
			}
			if hasValue && p.isSensitiveQueryParam(name) {
				pairs[i] = k + "=" + url.QueryEscape(Redacted)
				changed = true
			}
		}
		query = strings.Join(pairs, "&")
	}

	out := base
	if hasQuery {
		out += "?" + query
	}
	if fragment != "" {
		out += "#" + fragment
	}
	return out, changed
}

func (p *Policy) RedactJSON(body []byte) ([]byte, bool, error) {
	if len(bytes.TrimSpace(body)) == 0 {
		return nil, false, nil
	}

	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return nil, false, ErrNotJSON
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, false, ErrNotJSON
	}

	changed := p.redactKeys(&doc)
	for _, jp := range p.jsonPaths {
		var c bool
		doc, c = applyPath(doc, jp)
		changed = changed || c
	}

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(doc); err != nil {
		return nil, false, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), changed, nil
}

func (p *Policy) redactKeys(node *any) bool {
	changed := false
	switch n := (*node).(type) {
	case map[string]any:
		for k, v := range n {
			if p.isSensitiveJSONKey(k) {
				n[k] = Redacted
				changed = true
				continue
			}
			if p.redactKeys(&v) {
				n[k] = v
				changed = true
			}
		}
	case []any:
		for i := range n {
			if p.redactKeys(&n[i]) {
				changed = true
			}
		}
	}
	return changed
}
