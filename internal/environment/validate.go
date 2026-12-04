package environment

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"sort"
	"strings"
)

var (
	DefaultAllowedMethods = []string{"GET", "HEAD", "OPTIONS"}
	validMethods          = map[string]bool{"GET": true, "HEAD": true, "OPTIONS": true, "POST": true, "PUT": true, "PATCH": true, "DELETE": true}
	mutatingMethods       = map[string]bool{"POST": true, "PUT": true, "PATCH": true, "DELETE": true}
	credentialRefPattern  = regexp.MustCompile(`^env:[A-Z][A-Z0-9_]{0,63}$`)
)

const maxURLLength = 2048

func IsMutating(method string) bool { return mutatingMethods[strings.ToUpper(method)] }

func IsValidMethod(method string) bool { return validMethods[strings.ToUpper(method)] }

func NormalizeMethods(in []string) ([]string, error) {
	if len(in) == 0 {
		return nil, errors.New("at least one method is required")
	}
	seen := map[string]bool{}
	for _, m := range in {
		m = strings.ToUpper(strings.TrimSpace(m))
		if !validMethods[m] {
			return nil, fmt.Errorf("%q is not a supported method", m)
		}
		seen[m] = true
	}
	out := make([]string, 0, len(seen))
	for m := range seen {
		out = append(out, m)
	}
	sort.Strings(out)
	return out, nil
}

func ValidateBaseURL(raw string, allowInternal bool) (*url.URL, error) {
	if raw == "" {
		return nil, errors.New("is required")
	}
	if len(raw) > maxURLLength {
		return nil, errors.New("is too long")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, errors.New("is not a valid URL")
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, errors.New("must start with http:// or https://")
	}
	host := u.Hostname()
	if host == "" {
		return nil, errors.New("needs a host")
	}
	if u.User != nil {
		return nil, errors.New("must not contain credentials; use credentialRef")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("must not contain a query string or fragment")
	}
	if !allowInternal && isLocalName(host) {
		return nil, errors.New("points at the local machine; enable allowInternal for a controlled local setup")
	}
	if ip := net.ParseIP(host); ip != nil {
		if err := (Guard{AllowInternal: allowInternal}).CheckIP(ip); err != nil {
			return nil, err
		}
	}
	return u, nil
}

func isLocalName(host string) bool {
	h := strings.ToLower(strings.TrimSuffix(host, "."))
	return h == "localhost" || strings.HasSuffix(h, ".localhost")
}

func ValidateCredentialRef(ref string) error {
	if ref == "" || credentialRefPattern.MatchString(ref) {
		return nil
	}
	return errors.New(`must look like env:NAME (NAME in capitals, digits and underscores)`)
}
