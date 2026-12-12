package comparator

import (
	"fmt"
	"strconv"
	"strings"
)

// Path is a parsed ignore path such as `$.createdAt`, `$.items[*].id`, `$.meta.*` or `$['odd.key']`.
// Ignoring a path ignores everything below it too.
type Path struct {
	raw   string
	steps []pstep
}

func (p Path) String() string { return p.raw }

type pstep struct {
	key   string
	index int
	kind  int // 0 key, 1 index, 2 any
}

const (
	pKey = iota
	pIndex
	pAny
)

// step is one position in the walked document.
type step struct {
	key     string
	index   int
	isIndex bool
}

func extend(p []step, s step) []step {
	out := make([]step, len(p)+1)
	copy(out, p)
	out[len(p)] = s
	return out
}

func render(p []step) string {
	var b strings.Builder
	b.WriteString("$")
	for _, s := range p {
		switch {
		case s.isIndex:
			b.WriteString("[" + strconv.Itoa(s.index) + "]")
		case isPlainKey(s.key):
			b.WriteString("." + s.key)
		default:
			b.WriteString("['" + strings.ReplaceAll(s.key, "'", `\'`) + "']")
		}
	}
	return b.String()
}

func isPlainKey(k string) bool {
	if k == "" {
		return false
	}
	for _, c := range k {
		if !(c == '_' || c == '-' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z') {
			return false
		}
	}
	return true
}

// matchesPrefixOf reports whether p matches the document position or one of its ancestors.
func (p Path) matchesPrefixOf(pos []step) bool {
	if len(p.steps) > len(pos) {
		return false
	}
	for i, ps := range p.steps {
		s := pos[i]
		switch ps.kind {
		case pAny:
		case pIndex:
			if !s.isIndex || s.index != ps.index {
				return false
			}
		default:
			if s.isIndex || s.key != ps.key {
				return false
			}
		}
	}
	return true
}

// ParsePath parses one ignore path.
func ParsePath(raw string) (Path, error) {
	s := strings.TrimSpace(raw)
	if !strings.HasPrefix(s, "$") {
		return Path{}, fmt.Errorf("ignore path %q must start with $", raw)
	}
	p := Path{raw: s}
	rest := s[1:]
	for rest != "" {
		switch rest[0] {
		case '.':
			rest = rest[1:]
			end := strings.IndexAny(rest, ".[")
			if end < 0 {
				end = len(rest)
			}
			name := rest[:end]
			if name == "" {
				return Path{}, fmt.Errorf("ignore path %q has an empty segment", raw)
			}
			if name == "*" {
				p.steps = append(p.steps, pstep{kind: pAny})
			} else {
				p.steps = append(p.steps, pstep{key: name})
			}
			rest = rest[end:]
		case '[':
			end := strings.Index(rest, "]")
			if end < 0 {
				return Path{}, fmt.Errorf("ignore path %q has an unclosed [", raw)
			}
			inner := rest[1:end]
			switch {
			case inner == "*":
				p.steps = append(p.steps, pstep{kind: pAny})
			case len(inner) >= 2 && inner[0] == '\'' && inner[len(inner)-1] == '\'':
				p.steps = append(p.steps, pstep{key: strings.ReplaceAll(inner[1:len(inner)-1], `\'`, "'")})
			default:
				n, err := strconv.Atoi(inner)
				if err != nil || n < 0 {
					return Path{}, fmt.Errorf("ignore path %q has an invalid index %q", raw, inner)
				}
				p.steps = append(p.steps, pstep{kind: pIndex, index: n})
			}
			rest = rest[end+1:]
		default:
			return Path{}, fmt.Errorf("ignore path %q is not valid near %q", raw, rest)
		}
	}
	if len(p.steps) == 0 {
		return Path{}, fmt.Errorf("ignore path %q would ignore the whole body", raw)
	}
	return p, nil
}

// ParsePaths parses a list, skipping blank entries.
func ParsePaths(raw []string) ([]Path, error) {
	var out []Path
	for _, r := range raw {
		if strings.TrimSpace(r) == "" {
			continue
		}
		p, err := ParsePath(r)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, nil
}
