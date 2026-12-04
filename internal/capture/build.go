package capture

import (
	"encoding/json"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/sanitization"
)

func Build(ex Exchange, policy *sanitization.Policy, id string, now time.Time) Capture {
	url, urlRedacted := policy.RedactURL(ex.URL)
	reqHeaders, reqHeadersRedacted := policy.RedactHeaders(ex.RequestHeaders)
	respHeaders, respHeadersRedacted := policy.RedactHeaders(ex.ResponseHeaders)

	reqBody, reqOmitted, reqRedacted := SanitizeBody(policy, ex.RequestHeaders, ex.RequestBody, ex.RequestBodyTruncated, false)
	respBody, respOmitted, respRedacted := SanitizeBody(policy, ex.ResponseHeaders, ex.ResponseBody, ex.ResponseBodyTruncated, ex.ResponseBodyIncomplete)

	return Capture{
		ID:          id,
		ServiceName: ex.ServiceName,
		Environment: ex.Environment,
		Method:      ex.Method,
		URL:         url,
		Path:        pathOf(url),
		RequestID:   ex.RequestID,

		RequestHeaders:      reqHeaders,
		RequestBody:         reqBody,
		RequestBodyOmitted:  reqOmitted,
		ResponseStatus:      ex.ResponseStatus,
		ResponseHeaders:     respHeaders,
		ResponseBody:        respBody,
		ResponseBodyOmitted: respOmitted,

		DurationMs:       ex.Duration.Milliseconds(),
		RedactionVersion: policy.Version(),
		Redacted:         urlRedacted || reqHeadersRedacted || respHeadersRedacted || reqRedacted || respRedacted,
		BodyTruncated:    ex.RequestBodyTruncated || ex.ResponseBodyTruncated,
		CreatedAt:        now.UTC(),
	}
}

// SanitizeBody turns a raw HTTP body into something safe to store: redacted JSON, or nothing plus the reason it was left out.
func SanitizeBody(policy *sanitization.Policy, headers http.Header, body []byte, truncated, incomplete bool) (json.RawMessage, string, bool) {
	if truncated {
		return nil, OmittedTooLarge, false
	}
	if incomplete {
		return nil, OmittedIncomplete, false
	}
	if len(body) == 0 {
		return nil, "", false
	}
	if enc := strings.ToLower(strings.TrimSpace(headers.Get("Content-Encoding"))); enc != "" && enc != "identity" {
		return nil, OmittedUnsupportedType, false
	}
	if !isJSON(headers.Get("Content-Type")) {
		return nil, OmittedUnsupportedType, false
	}
	out, changed, err := policy.RedactJSON(body)
	if err != nil {
		return nil, OmittedNotJSON, false
	}
	return out, "", changed
}

func isJSON(contentType string) bool {
	mt, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return false
	}
	return mt == "application/json" || strings.HasSuffix(mt, "+json")
}

func pathOf(url string) string {
	end := len(url)
	if i := strings.IndexAny(url, "?#"); i >= 0 {
		end = i
	}
	p := url[:end]
	if i := strings.Index(p, "://"); i >= 0 {
		rest := p[i+3:]
		if j := strings.Index(rest, "/"); j >= 0 {
			return rest[j:]
		}
		return "/"
	}
	return p
}
