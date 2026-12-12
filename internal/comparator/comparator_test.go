package comparator

import (
	"encoding/json"
	"strings"
	"testing"
)

func resp(status int, body string) Response {
	r := Response{StatusCode: status}
	if body != "" {
		r.Body = json.RawMessage(body)
	}
	return r
}

func paths(t *testing.T, raw ...string) []Path {
	t.Helper()
	p, err := ParsePaths(raw)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func summary(r Report) []string {
	var out []string
	for _, d := range r.Differences {
		out = append(out, string(d.Kind)+" "+d.Path)
	}
	return out
}

func TestCompare(t *testing.T) {
	tests := []struct {
		name     string
		orig     Response
		replayed Response
		ignore   []string
		status   Status
		diffs    []string
	}{
		{"identical", resp(200, `{"a":1,"b":[1,2]}`), resp(200, `{"b":[1,2],"a":1}`), nil, Match, nil},
		{"number formatting", resp(200, `{"a":1}`), resp(200, `{"a":1.0}`), nil, Match, nil},
		{"status differs", resp(200, `{"a":1}`), resp(500, `{"a":1}`), nil, Mismatch, []string{"status_code status"}},
		{"value changed", resp(200, `{"a":{"b":1}}`), resp(200, `{"a":{"b":2}}`), nil, Mismatch, []string{"changed $.a.b"}},
		{"type changed", resp(200, `{"a":"1"}`), resp(200, `{"a":1}`), nil, Mismatch, []string{"type_changed $.a"}},
		{"null vs value", resp(200, `{"a":null}`), resp(200, `{"a":1}`), nil, Mismatch, []string{"type_changed $.a"}},
		{"missing and added", resp(200, `{"a":1,"b":2}`), resp(200, `{"a":1,"c":3}`), nil, Mismatch, []string{"missing $.b", "added $.c"}},
		{"array length", resp(200, `[1,2,3]`), resp(200, `[1,2]`), nil, Mismatch, []string{"missing $[2]"}},
		{"array element", resp(200, `{"x":[{"id":1},{"id":2}]}`), resp(200, `{"x":[{"id":1},{"id":9}]}`), nil, Mismatch, []string{"changed $.x[1].id"}},
		{"odd key", resp(200, `{"a.b":1}`), resp(200, `{"a.b":2}`), nil, Mismatch, []string{"changed $['a.b']"}},
		{"ignore field", resp(200, `{"id":"x","n":1}`), resp(200, `{"id":"y","n":1}`), []string{"$.id"}, Match, nil},
		{"ignore subtree", resp(200, `{"m":{"a":1}}`), resp(200, `{"m":{"a":2,"b":3}}`), []string{"$.m"}, Match, nil},
		{"ignore wildcard", resp(200, `{"i":[{"id":1,"v":1},{"id":2,"v":1}]}`), resp(200, `{"i":[{"id":8,"v":1},{"id":9,"v":1}]}`), []string{"$.i[*].id"}, Match, nil},
		{"ignore missing key", resp(200, `{"t":1,"a":1}`), resp(200, `{"a":1}`), []string{"$.t"}, Match, nil},
		{"ignore does not hide others", resp(200, `{"id":1,"n":1}`), resp(200, `{"id":2,"n":2}`), []string{"$.id"}, Mismatch, []string{"changed $.n"}},
		{"ignore index", resp(200, `[1,2]`), resp(200, `[9,2]`), []string{"$[0]"}, Match, nil},
		{"no bodies", resp(204, ""), resp(204, ""), nil, Match, nil},
		{"body disappeared", resp(200, `{"a":1}`), resp(200, ""), nil, Mismatch, []string{"missing $"}},
		{"body appeared", resp(200, ""), resp(200, `{"a":1}`), nil, Mismatch, []string{"added $"}},
		{"invalid json", resp(200, `{"a":`), resp(200, `{"a":1}`), nil, Error, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rep := Compare(tc.orig, tc.replayed, Options{IgnorePaths: paths(t, tc.ignore...)})
			if rep.Status != tc.status {
				t.Fatalf("status = %s (%s), want %s; diffs %v", rep.Status, rep.Reason, tc.status, summary(rep))
			}
			got := strings.Join(summary(rep), ",")
			if want := strings.Join(tc.diffs, ","); got != want {
				t.Fatalf("differences = %q, want %q", got, want)
			}
			if rep.Differences == nil {
				t.Fatal("differences must be an empty list, not null")
			}
		})
	}
}

func TestOmittedBodies(t *testing.T) {
	omitted := Response{StatusCode: 200, BodyOmitted: "too_large"}

	rep := Compare(omitted, resp(200, `{"a":1}`), Options{})
	if rep.Status != NotComparable || !strings.Contains(rep.Reason, "too_large") {
		t.Fatalf("got %s %q", rep.Status, rep.Reason)
	}
	rep = Compare(resp(200, `{"a":1}`), omitted, Options{})
	if rep.Status != NotComparable {
		t.Fatalf("got %s", rep.Status)
	}
	rep = Compare(omitted, omitted, Options{})
	if rep.Status != NotComparable {
		t.Fatalf("both omitted: got %s", rep.Status)
	}
	// a status difference is still reported even when the body cannot be compared
	rep = Compare(omitted, Response{StatusCode: 500, BodyOmitted: "too_large"}, Options{})
	if rep.Status != Mismatch {
		t.Fatalf("got %s", rep.Status)
	}
}

func TestLatencyIsInformational(t *testing.T) {
	o, r := resp(200, `{"a":1}`), resp(200, `{"a":1}`)
	o.DurationMs, r.DurationMs = 10, 5000
	rep := Compare(o, r, Options{})
	if rep.Status != Match {
		t.Fatalf("latency changed the status: %s", rep.Status)
	}
	if rep.Latency.DeltaMs != 4990 || rep.Latency.OriginalMs != 10 || rep.Latency.ReplayedMs != 5000 {
		t.Fatalf("latency = %+v", rep.Latency)
	}
}

func TestDifferencesAreCapped(t *testing.T) {
	var o, r strings.Builder
	o.WriteString("[")
	r.WriteString("[")
	for i := 0; i < 50; i++ {
		if i > 0 {
			o.WriteString(",")
			r.WriteString(",")
		}
		o.WriteString("1")
		r.WriteString("2")
	}
	o.WriteString("]")
	r.WriteString("]")
	rep := Compare(resp(200, o.String()), resp(200, r.String()), Options{MaxDifferences: 10})
	if rep.Status != Mismatch || len(rep.Differences) != 10 || !rep.Truncated {
		t.Fatalf("status %s, %d diffs, truncated=%v", rep.Status, len(rep.Differences), rep.Truncated)
	}
}

func TestLargeValuesArePreviewed(t *testing.T) {
	big := `{"k":"` + strings.Repeat("x", 5000) + `"}`
	rep := Compare(resp(200, big), resp(200, `{}`), Options{})
	if len(rep.Differences) != 1 {
		t.Fatalf("diffs = %v", summary(rep))
	}
	if s, ok := rep.Differences[0].Original.(string); !ok || !strings.HasPrefix(s, "<value omitted") {
		t.Fatalf("large value was not shortened: %v", rep.Differences[0].Original)
	}
}

func TestReportJSON(t *testing.T) {
	rep := Compare(resp(200, `{"a":1}`), resp(404, `{"a":2}`), Options{})
	raw, err := json.Marshal(rep)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"status":"MISMATCH"`, `"kind":"status_code"`, `"path":"$.a"`, `"latency"`} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("report %s lacks %s", raw, want)
		}
	}
}

func TestParsePath(t *testing.T) {
	for _, ok := range []string{"$.a", "$.a.b", "$.a[0]", "$.a[*].b", "$.*", "$['a.b']", "$.a-b_c"} {
		if _, err := ParsePath(ok); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "a", "$", "$.", "$..a", "$.a[", "$.a[x]", "$.a[-1]", "$a"} {
		if _, err := ParsePath(bad); err == nil {
			t.Errorf("%q should not parse", bad)
		}
	}
	if ps, err := ParsePaths([]string{" ", "", "$.a"}); err != nil || len(ps) != 1 {
		t.Errorf("blank entries should be skipped: %v %v", ps, err)
	}
}
