package sanitization

import (
	"fmt"
	"strconv"
	"strings"
)

type segKind int

const (
	segChild segKind = iota
	segWildcard
	segIndex
	segDescendant
)

type segment struct {
	kind  segKind
	name  string
	index int
}

type path []segment

func parsePath(raw string) (path, error) {
	s := strings.TrimSpace(raw)
	if !strings.HasPrefix(s, "$") {
		return nil, fmt.Errorf("must start with $")
	}
	s = s[1:]
	if s == "" {
		return nil, fmt.Errorf("must select something below the root")
	}

	var out path
	for len(s) > 0 {
		switch {
		case strings.HasPrefix(s, ".."):
			s = s[2:]
			name, rest := readName(s)
			if name == "" || name == "*" {
				return nil, fmt.Errorf("'..' must be followed by a field name")
			}
			out = append(out, segment{kind: segDescendant, name: name})
			s = rest
		case strings.HasPrefix(s, "."):
			s = s[1:]
			name, rest := readName(s)
			if name == "" {
				return nil, fmt.Errorf("empty field name")
			}
			if name == "*" {
				out = append(out, segment{kind: segWildcard})
			} else {
				out = append(out, segment{kind: segChild, name: name})
			}
			s = rest
		case strings.HasPrefix(s, "["):
			end := strings.Index(s, "]")
			if end < 0 {
				return nil, fmt.Errorf("unclosed '['")
			}
			inner := s[1:end]
			if inner == "*" {
				out = append(out, segment{kind: segWildcard})
			} else {
				n, err := strconv.Atoi(inner)
				if err != nil || n < 0 {
					return nil, fmt.Errorf("bad index %q", inner)
				}
				out = append(out, segment{kind: segIndex, index: n})
			}
			s = s[end+1:]
		default:
			return nil, fmt.Errorf("unexpected %q", s)
		}
	}
	return out, nil
}

func readName(s string) (name, rest string) {
	end := strings.IndexAny(s, ".[")
	if end < 0 {
		return s, ""
	}
	return s[:end], s[end:]
}

func applyPath(node any, segs path) (any, bool) {
	if len(segs) == 0 {
		return Redacted, true
	}
	seg, rest := segs[0], segs[1:]

	switch seg.kind {
	case segChild:
		if m, ok := node.(map[string]any); ok {
			changed := false
			for k, v := range m {
				if strings.EqualFold(k, seg.name) {
					nv, c := applyPath(v, rest)
					m[k] = nv
					changed = changed || c
				}
			}
			return m, changed
		}
	case segWildcard:
		switch n := node.(type) {
		case map[string]any:
			changed := false
			for k, v := range n {
				nv, c := applyPath(v, rest)
				n[k] = nv
				changed = changed || c
			}
			return n, changed
		case []any:
			changed := false
			for i, v := range n {
				nv, c := applyPath(v, rest)
				n[i] = nv
				changed = changed || c
			}
			return n, changed
		}
	case segIndex:
		if a, ok := node.([]any); ok && seg.index < len(a) {
			nv, c := applyPath(a[seg.index], rest)
			a[seg.index] = nv
			return a, c
		}
	case segDescendant:
		return applyDescendant(node, seg.name, rest)
	}
	return node, false
}

func applyDescendant(node any, name string, rest path) (any, bool) {
	changed := false
	switch n := node.(type) {
	case map[string]any:
		for k, v := range n {
			if strings.EqualFold(k, name) {
				nv, c := applyPath(v, rest)
				n[k] = nv
				changed = changed || c
				continue
			}
			nv, c := applyDescendant(v, name, rest)
			n[k] = nv
			changed = changed || c
		}
	case []any:
		for i, v := range n {
			nv, c := applyDescendant(v, name, rest)
			n[i] = nv
			changed = changed || c
		}
	}
	return node, changed
}
