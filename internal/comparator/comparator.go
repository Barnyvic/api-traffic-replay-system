// Package comparator compares an original (captured) response with a replayed one.
//
// It is pure: no HTTP, no storage. Given two stored responses and the ignored paths it always produces the same
// report, so a comparison can be recomputed later with different ignore rules.
//
// Both bodies are stored after redaction with the same policy, so a redacted field holds the same placeholder on
// both sides and never shows up as a difference.
package comparator

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
)

type Status string

const (
	Match         Status = "MATCH"
	Mismatch      Status = "MISMATCH"
	NotComparable Status = "NOT_COMPARABLE"
	Error         Status = "ERROR"
)

type Kind string

const (
	KindStatus      Kind = "status_code"
	KindChanged     Kind = "changed"
	KindTypeChanged Kind = "type_changed"
	KindMissing     Kind = "missing" // present in the original, absent in the replay
	KindAdded       Kind = "added"   // absent in the original, present in the replay
)

const (
	// DefaultMaxDifferences caps the report so one wildly different body cannot produce an unbounded record.
	DefaultMaxDifferences = 100
	maxValueBytes         = 1024
)

// Response is one side of a comparison, as stored.
type Response struct {
	StatusCode  int
	Body        json.RawMessage
	BodyOmitted string // why there is no body, when there is none worth comparing
	DurationMs  int64
}

type Options struct {
	IgnorePaths    []Path
	MaxDifferences int
}

type Difference struct {
	Path     string `json:"path"`
	Kind     Kind   `json:"kind"`
	Original any    `json:"original,omitempty"`
	Replayed any    `json:"replayed,omitempty"`
}

// Latency is informational only: timing variance is never a payload mismatch.
type Latency struct {
	OriginalMs int64 `json:"originalMs"`
	ReplayedMs int64 `json:"replayedMs"`
	DeltaMs    int64 `json:"deltaMs"`
}

type Report struct {
	Status      Status       `json:"status"`
	Reason      string       `json:"reason,omitempty"`
	Differences []Difference `json:"differences"`
	Truncated   bool         `json:"truncated,omitempty"`
	Latency     Latency      `json:"latency"`
}

// Skipped builds the report for a replay that has nothing to compare (it failed, timed out or was skipped).
func Skipped(reason string) Report {
	return Report{Status: NotComparable, Reason: reason, Differences: []Difference{}}
}

func Compare(original, replayed Response, opts Options) Report {
	max := opts.MaxDifferences
	if max < 1 {
		max = DefaultMaxDifferences
	}
	rep := Report{
		Differences: []Difference{},
		Latency: Latency{
			OriginalMs: original.DurationMs, ReplayedMs: replayed.DurationMs, DeltaMs: replayed.DurationMs - original.DurationMs,
		},
	}
	w := &walker{opts: opts, max: max, rep: &rep}

	if original.StatusCode != replayed.StatusCode {
		w.add(Difference{Path: "status", Kind: KindStatus, Original: original.StatusCode, Replayed: replayed.StatusCode})
	}

	var notComparable string
	oHas, rHas := len(original.Body) > 0, len(replayed.Body) > 0
	switch {
	case oHas && rHas:
		var o, r any
		if err := decode(original.Body, &o); err != nil {
			return failed(rep, "the original body is not valid JSON")
		}
		if err := decode(replayed.Body, &r); err != nil {
			return failed(rep, "the replayed body is not valid JSON")
		}
		w.walk(nil, o, r)
	case oHas || rHas:
		// One side has a body. If the other side only lacks one because it was not stored, we cannot say anything.
		switch {
		case !oHas && original.BodyOmitted != "":
			notComparable = "the original body was not stored (" + original.BodyOmitted + ")"
		case !rHas && replayed.BodyOmitted != "":
			notComparable = "the replayed body was not stored (" + replayed.BodyOmitted + ")"
		case oHas:
			w.add(Difference{Path: "$", Kind: KindMissing, Original: preview(original.Body)})
		default:
			w.add(Difference{Path: "$", Kind: KindAdded, Replayed: preview(replayed.Body)})
		}
	default:
		switch {
		case original.BodyOmitted != "":
			notComparable = "the original body was not stored (" + original.BodyOmitted + ")"
		case replayed.BodyOmitted != "":
			notComparable = "the replayed body was not stored (" + replayed.BodyOmitted + ")"
		}
	}

	switch {
	case len(rep.Differences) > 0:
		rep.Status = Mismatch
	case notComparable != "":
		rep.Status, rep.Reason = NotComparable, notComparable
	default:
		rep.Status = Match
	}
	return rep
}

func failed(rep Report, reason string) Report {
	rep.Status, rep.Reason = Error, reason
	return rep
}

func decode(raw []byte, v *any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.More() {
		return fmt.Errorf("trailing data")
	}
	return nil
}

type walker struct {
	opts Options
	max  int
	rep  *Report
}

func (w *walker) add(d Difference) {
	if len(w.rep.Differences) >= w.max {
		w.rep.Truncated = true
		return
	}
	w.rep.Differences = append(w.rep.Differences, d)
}

func (w *walker) ignored(p []step) bool {
	for _, ip := range w.opts.IgnorePaths {
		if ip.matchesPrefixOf(p) {
			return true
		}
	}
	return false
}

func (w *walker) walk(path []step, o, r any) {
	if w.ignored(path) {
		return
	}
	switch ov := o.(type) {
	case map[string]any:
		rv, ok := r.(map[string]any)
		if !ok {
			w.typeChanged(path, o, r)
			return
		}
		keys := make([]string, 0, len(ov)+len(rv))
		for k := range ov {
			keys = append(keys, k)
		}
		for k := range rv {
			if _, dup := ov[k]; !dup {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			child := extend(path, step{key: k})
			oc, inO := ov[k]
			rc, inR := rv[k]
			switch {
			case inO && inR:
				w.walk(child, oc, rc)
			case w.ignored(child):
			case inO:
				w.add(Difference{Path: render(child), Kind: KindMissing, Original: preview(oc)})
			default:
				w.add(Difference{Path: render(child), Kind: KindAdded, Replayed: preview(rc)})
			}
		}
	case []any:
		rv, ok := r.([]any)
		if !ok {
			w.typeChanged(path, o, r)
			return
		}
		n := len(ov)
		if len(rv) > n {
			n = len(rv)
		}
		for i := 0; i < n; i++ {
			child := extend(path, step{index: i, isIndex: true})
			switch {
			case i < len(ov) && i < len(rv):
				w.walk(child, ov[i], rv[i])
			case w.ignored(child):
			case i < len(ov):
				w.add(Difference{Path: render(child), Kind: KindMissing, Original: preview(ov[i])})
			default:
				w.add(Difference{Path: render(child), Kind: KindAdded, Replayed: preview(rv[i])})
			}
		}
	default:
		if kindOf(o) != kindOf(r) {
			w.typeChanged(path, o, r)
			return
		}
		if !scalarEqual(o, r) {
			w.add(Difference{Path: render(path), Kind: KindChanged, Original: preview(o), Replayed: preview(r)})
		}
	}
}

func (w *walker) typeChanged(path []step, o, r any) {
	w.add(Difference{Path: render(path), Kind: KindTypeChanged, Original: preview(o), Replayed: preview(r)})
}

func kindOf(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case json.Number:
		return "number"
	case string:
		return "string"
	case []any:
		return "array"
	default:
		return "object"
	}
}

func scalarEqual(a, b any) bool {
	an, aok := a.(json.Number)
	bn, bok := b.(json.Number)
	if aok && bok {
		if an == bn {
			return true
		}
		af, aerr := strconv.ParseFloat(string(an), 64)
		bf, berr := strconv.ParseFloat(string(bn), 64)
		return aerr == nil && berr == nil && !math.IsInf(af, 0) && af == bf
	}
	return a == b
}

// preview keeps a difference small: large values are replaced by a note about their size.
func preview(v any) any {
	raw, ok := v.(json.RawMessage)
	if !ok {
		var err error
		if raw, err = json.Marshal(v); err != nil {
			return "<value omitted>"
		}
	}
	if len(raw) > maxValueBytes {
		return fmt.Sprintf("<value omitted: %d bytes>", len(raw))
	}
	return json.RawMessage(raw)
}
