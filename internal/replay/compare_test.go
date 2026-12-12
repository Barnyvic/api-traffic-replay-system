package replay

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/comparator"
)

// withOriginal gives the capture an original response; the default target answers 201 {"id":"pay_replayed","token":...}.
func withOriginal(status int, body string) func(*capture.Capture) {
	return func(c *capture.Capture) {
		c.ResponseStatus = status
		c.ResponseBody = json.RawMessage(body)
		c.DurationMs = 12
	}
}

func compareOptions() Options {
	o := okOptions()
	o.CompareResponse = true
	return o
}

func report(t *testing.T, res Result) comparator.Report {
	t.Helper()
	var rep comparator.Report
	if err := json.Unmarshal(res.Comparison, &rep); err != nil {
		t.Fatalf("comparison %q: %v", res.Comparison, err)
	}
	return rep
}

func TestInlineComparisonReportsDifferences(t *testing.T) {
	r := newRig(t, rigOpts{capture: withOriginal(200, `{"id":"pay_original","token":"[REDACTED]"}`)})
	job := r.create(t, compareOptions())
	r.wait(t, job.ID)

	res := r.results(t, job.ID)[0]
	if res.ComparisonStatus != "MISMATCH" {
		t.Fatalf("comparison status = %q (%s)", res.ComparisonStatus, res.Comparison)
	}
	rep := report(t, res)
	var paths []string
	for _, d := range rep.Differences {
		paths = append(paths, string(d.Kind)+" "+d.Path)
	}
	if got := strings.Join(paths, ","); got != "status_code status,changed $.id" {
		t.Errorf("differences = %s", got)
	}
	if rep.Latency.OriginalMs != 12 {
		t.Errorf("latency = %+v", rep.Latency)
	}
	if strings.Contains(string(res.Comparison), "RESPONSE-SECRET") {
		t.Error("a comparison report must never hold a secret")
	}
}

func TestIgnoredPathsAreLeftOut(t *testing.T) {
	ignore, err := comparator.ParsePaths([]string{"$.id"})
	if err != nil {
		t.Fatal(err)
	}
	r := newRig(t, rigOpts{capture: withOriginal(201, `{"id":"pay_original","token":"[REDACTED]"}`), ignore: ignore})
	job := r.create(t, compareOptions())
	r.wait(t, job.ID)

	if res := r.results(t, job.ID)[0]; res.ComparisonStatus != "MATCH" {
		t.Fatalf("comparison status = %q (%s)", res.ComparisonStatus, res.Comparison)
	}
}

func TestNoComparisonUnlessRequested(t *testing.T) {
	r := newRig(t, rigOpts{capture: withOriginal(200, `{}`)})
	job := r.create(t, okOptions())
	r.wait(t, job.ID)

	if res := r.results(t, job.ID)[0]; res.ComparisonStatus != "" || res.Comparison != nil {
		t.Fatalf("unexpected comparison: %q %s", res.ComparisonStatus, res.Comparison)
	}
}

func TestAReplayWithoutAResponseIsNotComparable(t *testing.T) {
	r := newRig(t, rigOpts{capture: withOriginal(200, `{}`), handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		select {
		case <-time.After(3 * time.Second):
		case <-req.Context().Done():
		}
	})})
	o := compareOptions()
	o.TimeoutMs = 150
	job := r.create(t, o)
	r.wait(t, job.ID)

	res := r.results(t, job.ID)[0]
	if res.Status != ResultTimedOut || res.ComparisonStatus != "NOT_COMPARABLE" {
		t.Fatalf("status=%s comparison=%q", res.Status, res.ComparisonStatus)
	}
}

func TestRecompareUsesTheCurrentIgnorePaths(t *testing.T) {
	r := newRig(t, rigOpts{capture: withOriginal(201, `{"id":"pay_original","token":"[REDACTED]"}`)})
	job := r.create(t, okOptions()) // compared nothing at replay time
	r.wait(t, job.ID)

	results, err := r.svc.Recompare(context.Background(), job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if results[0].ComparisonStatus != "MISMATCH" {
		t.Fatalf("first recompare = %q", results[0].ComparisonStatus)
	}
	if stored := r.results(t, job.ID)[0]; stored.ComparisonStatus != "MISMATCH" || stored.Comparison == nil {
		t.Fatalf("the recomputed comparison must be persisted: %+v", stored)
	}

	ignore, _ := comparator.ParsePaths([]string{"$.id"})
	r.svc.cfg.IgnorePaths = ignore
	results, err = r.svc.Recompare(context.Background(), job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if results[0].ComparisonStatus != "MATCH" || r.results(t, job.ID)[0].ComparisonStatus != "MATCH" {
		t.Fatalf("after ignoring $.id: %q", results[0].ComparisonStatus)
	}
}

func TestRecompareErrors(t *testing.T) {
	r := newRig(t, rigOpts{capture: withOriginal(201, `{}`)})

	if _, err := r.svc.Recompare(context.Background(), "missing"); !errors.Is(err, ErrJobNotFound) {
		t.Errorf("unknown job: %v", err)
	}

	queued := Job{ID: "queued", EnvironmentID: "env-1", Status: JobQueued, CreatedAt: time.Now()}
	if err := r.repo.CreateJob(context.Background(), queued, []Result{{ID: "q-res", JobID: "queued", CaptureID: "cap-1", Status: ResultPending}}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.svc.Recompare(context.Background(), "queued"); !errors.Is(err, ErrNotFinished) {
		t.Errorf("unfinished job: %v", err)
	}

	job := r.create(t, okOptions())
	r.wait(t, job.ID)
	delete(r.caps.m, "cap-1")
	results, err := r.svc.Recompare(context.Background(), job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if results[0].ComparisonStatus != "ERROR" {
		t.Errorf("deleted capture: %q", results[0].ComparisonStatus)
	}
}
