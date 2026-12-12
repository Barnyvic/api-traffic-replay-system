package replay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/collection"
)

type memCollections struct{ ids map[string][]string }

func (m memCollections) CaptureIDs(_ context.Context, id string) ([]string, error) {
	v, ok := m.ids[id]
	if !ok {
		return nil, collection.ErrNotFound
	}
	return v, nil
}

// withCollection stores n GET captures (/step/1 ... /step/n) and a collection "col-1" that lists them in order.
func (r *rig) withCollection(n int) []string {
	ids := make([]string, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("step-%02d", i+1)
		path := fmt.Sprintf("/step/%d", i+1)
		r.caps.m[id] = capture.Capture{ID: id, Method: "GET", URL: path, Path: path, RequestHeaders: map[string][]string{}}
		ids[i] = id
	}
	r.svc.cfg.Collections = memCollections{ids: map[string][]string{"col-1": ids}}
	return ids
}

func (r *rig) createCollection(t *testing.T, in CreateInput) (Job, error) {
	t.Helper()
	in.CollectionID, in.EnvironmentID = "col-1", "env-1"
	return r.svc.Create(context.Background(), in)
}

func (r *rig) mustCreateCollection(t *testing.T, in CreateInput) Job {
	t.Helper()
	j, err := r.createCollection(t, in)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	return j
}

// recorder answers every request and remembers the order requests arrived in.
type recorder struct {
	mu    sync.Mutex
	paths []string
	slow  map[string]time.Duration
	hang  map[string]bool
	gate  map[string]chan struct{}
}

func (rc *recorder) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		rc.mu.Lock()
		rc.paths = append(rc.paths, req.URL.Path)
		gate, delay, hang := rc.gate[req.URL.Path], rc.slow[req.URL.Path], rc.hang[req.URL.Path]
		rc.mu.Unlock()
		if gate != nil {
			select {
			case <-gate:
			case <-req.Context().Done():
				return
			}
		}
		if hang {
			select {
			case <-time.After(3 * time.Second):
			case <-req.Context().Done():
				return
			}
		}
		time.Sleep(delay)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
}

func (rc *recorder) seen() []string {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return append([]string(nil), rc.paths...)
}

func statuses(rs []Result) string {
	var out []string
	for _, r := range rs {
		out = append(out, string(r.Status))
	}
	return strings.Join(out, ",")
}

func TestSequentialReplayKeepsTheOriginalOrder(t *testing.T) {
	rc := &recorder{slow: map[string]time.Duration{"/step/1": 40 * time.Millisecond}} // an early, slower request must not be overtaken
	r := newRig(t, rigOpts{handler: rc.handler()})
	r.withCollection(4)

	job := r.mustCreateCollection(t, CreateInput{})
	if job.Mode != ModeSequential || job.Concurrency != 1 || job.Total != 4 || job.CollectionID != "col-1" {
		t.Fatalf("job = %+v", job)
	}
	done := r.wait(t, job.ID)
	if done.Status != JobCompleted || done.Completed != 4 || done.Failed != 0 || done.Skipped != 0 {
		t.Fatalf("done = %+v", done)
	}
	if got := strings.Join(rc.seen(), " "); got != "/step/1 /step/2 /step/3 /step/4" {
		t.Errorf("order = %s", got)
	}
	for i, res := range r.results(t, job.ID) {
		if res.Position != i || res.CaptureID != fmt.Sprintf("step-%02d", i+1) || res.Status != ResultSucceeded {
			t.Errorf("result %d = %+v", i, res)
		}
	}
}

func TestConcurrentReplayRespectsTheConcurrencyLimit(t *testing.T) {
	var inFlight, peak atomic.Int32
	r := newRig(t, rigOpts{workers: 1, handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		n := inFlight.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(40 * time.Millisecond)
		inFlight.Add(-1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	})})
	r.withCollection(9)

	job := r.mustCreateCollection(t, CreateInput{Mode: ModeConcurrent, Concurrency: 3})
	if job.Mode != ModeConcurrent || job.Concurrency != 3 {
		t.Fatalf("job = %+v", job)
	}
	done := r.wait(t, job.ID)
	if done.Status != JobCompleted || done.Completed != 9 {
		t.Fatalf("done = %+v", done)
	}
	if p := peak.Load(); p != 3 {
		t.Errorf("peak concurrency = %d, want exactly 3 (limit reached, never exceeded)", p)
	}
}

func TestConcurrencyDefaultsAndLimits(t *testing.T) {
	r := newRig(t, rigOpts{})
	r.withCollection(2)
	r.svc.cfg.MaxConcurrency = 5

	if j := r.mustCreateCollection(t, CreateInput{Mode: ModeConcurrent}); j.Concurrency != 4 {
		t.Errorf("default concurrency = %d", j.Concurrency)
	}
	r.svc.cfg.MaxConcurrency = 2
	if j := r.mustCreateCollection(t, CreateInput{Mode: ModeConcurrent}); j.Concurrency != 2 {
		t.Errorf("the default must respect the maximum: %d", j.Concurrency)
	}

	for name, in := range map[string]CreateInput{
		"too high":                {Mode: ModeConcurrent, Concurrency: 3},
		"negative":                {Mode: ModeConcurrent, Concurrency: -1},
		"sequential with a count": {Mode: ModeSequential, Concurrency: 2},
		"unknown mode":            {Mode: "PARALLEL"},
		"method override":         {Options: Options{MethodOverride: "GET"}},
		"path override":           {Options: Options{PathOverride: "/x"}},
	} {
		_, err := r.createCollection(t, in)
		var oe *OptionsError
		if !errors.As(err, &oe) {
			t.Errorf("%s: want an options error, got %v", name, err)
		}
	}
}

func TestCreateRejectsAmbiguousOrUnavailableCollections(t *testing.T) {
	r := newRig(t, rigOpts{})
	ctx := context.Background()

	var oe *OptionsError
	if _, err := r.svc.Create(ctx, CreateInput{EnvironmentID: "env-1"}); !errors.As(err, &oe) {
		t.Errorf("neither: %v", err)
	}
	if _, err := r.svc.Create(ctx, CreateInput{CaptureID: "cap-1", CollectionID: "col-1", EnvironmentID: "env-1"}); !errors.As(err, &oe) {
		t.Errorf("both: %v", err)
	}
	if _, err := r.createCollection(t, CreateInput{}); !errors.Is(err, ErrCollectionsDisabled) {
		t.Errorf("no collections configured: %v", err)
	}

	r.svc.cfg.Collections = memCollections{ids: map[string][]string{"col-1": {}}}
	if _, err := r.createCollection(t, CreateInput{}); !errors.Is(err, ErrEmptyCollection) {
		t.Errorf("empty: %v", err)
	}
	r.svc.cfg.Collections = memCollections{ids: map[string][]string{}}
	if _, err := r.createCollection(t, CreateInput{}); !errors.Is(err, collection.ErrNotFound) {
		t.Errorf("unknown collection: %v", err)
	}
}

// the third request times out; the others succeed
func timeoutOnStep3() (*recorder, Options) {
	return &recorder{hang: map[string]bool{"/step/3": true}}, Options{TimeoutMs: 150}
}

func TestAFailureDoesNotStopTheSequenceByDefault(t *testing.T) {
	rc, opts := timeoutOnStep3()
	r := newRig(t, rigOpts{handler: rc.handler()})
	r.withCollection(5)

	job := r.mustCreateCollection(t, CreateInput{Options: opts})
	done := r.wait(t, job.ID)
	if done.Status != JobPartiallyCompleted || done.Completed != 4 || done.Failed != 1 || done.Skipped != 0 {
		t.Fatalf("done = %+v", done)
	}
	if got := statuses(r.results(t, job.ID)); got != "SUCCEEDED,SUCCEEDED,TIMED_OUT,SUCCEEDED,SUCCEEDED" {
		t.Errorf("results = %s", got)
	}
}

func TestStopOnFailureSkipsTheRest(t *testing.T) {
	rc, opts := timeoutOnStep3()
	opts.StopOnFailure = true
	r := newRig(t, rigOpts{handler: rc.handler()})
	r.withCollection(5)

	job := r.mustCreateCollection(t, CreateInput{Options: opts})
	done := r.wait(t, job.ID)
	if done.Status != JobPartiallyCompleted || done.Completed != 2 || done.Failed != 1 || done.Skipped != 2 {
		t.Fatalf("done = %+v", done)
	}
	rs := r.results(t, job.ID)
	if got := statuses(rs); got != "SUCCEEDED,SUCCEEDED,TIMED_OUT,SKIPPED,SKIPPED" {
		t.Fatalf("results = %s", got)
	}
	if !strings.Contains(rs[3].ErrorMessage, "stopOnFailure") {
		t.Errorf("the skipped result must say why: %q", rs[3].ErrorMessage)
	}
	if n := len(rc.seen()); n != 3 {
		t.Errorf("the target saw %d requests, want 3", n)
	}
}

func TestACollectionWhereEverythingFailsIsFailed(t *testing.T) {
	rc := &recorder{hang: map[string]bool{"/step/1": true, "/step/2": true}}
	r := newRig(t, rigOpts{handler: rc.handler()})
	r.withCollection(2)

	job := r.mustCreateCollection(t, CreateInput{Options: Options{TimeoutMs: 150}})
	if done := r.wait(t, job.ID); done.Status != JobFailed || done.Failed != 2 || done.Completed != 0 {
		t.Fatalf("done = %+v", done)
	}
}

func TestStopOnFailureInConcurrentMode(t *testing.T) {
	rc := &recorder{hang: map[string]bool{"/step/1": true}}
	r := newRig(t, rigOpts{handler: rc.handler()})
	r.withCollection(6)

	job := r.mustCreateCollection(t, CreateInput{Mode: ModeConcurrent, Concurrency: 1 + 0, Options: Options{TimeoutMs: 150, StopOnFailure: true}})
	done := r.wait(t, job.ID)
	if done.Failed != 1 || done.Skipped != 5 || done.Completed != 0 || done.Status != JobFailed {
		t.Fatalf("done = %+v", done)
	}
}

func TestProgressIsVisibleWhileTheJobRuns(t *testing.T) {
	gate := make(chan struct{})
	rc := &recorder{gate: map[string]chan struct{}{"/step/3": gate}}
	r := newRig(t, rigOpts{handler: rc.handler()})
	r.withCollection(4)
	job := r.mustCreateCollection(t, CreateInput{})

	deadline := time.Now().Add(5 * time.Second)
	for {
		j := r.repo.job(t, job.ID)
		if j.Status == JobRunning && j.Completed == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("progress never showed 2 completed requests: %+v", j)
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(gate)
	if done := r.wait(t, job.ID); done.Status != JobCompleted || done.Completed != 4 {
		t.Fatalf("done = %+v", done)
	}
}

func TestCancellingASequenceSkipsWhatIsLeft(t *testing.T) {
	gate := make(chan struct{}) // never opened: step 2 hangs until it is cancelled
	rc := &recorder{gate: map[string]chan struct{}{"/step/2": gate}}
	r := newRig(t, rigOpts{handler: rc.handler()})
	r.withCollection(4)
	job := r.mustCreateCollection(t, CreateInput{})

	deadline := time.Now().Add(5 * time.Second)
	for len(rc.seen()) < 2 {
		if time.Now().After(deadline) {
			t.Fatal("step 2 never started")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, err := r.svc.Cancel(context.Background(), job.ID); err != nil {
		t.Fatal(err)
	}
	done := r.wait(t, job.ID)
	if done.Status != JobCancelled {
		t.Fatalf("done = %+v", done)
	}
	rs := r.results(t, job.ID)
	if rs[0].Status != ResultSucceeded || rs[1].Status == ResultSucceeded || rs[2].Status != ResultSkipped || rs[3].Status != ResultSkipped {
		t.Fatalf("results = %s", statuses(rs))
	}
	if !strings.Contains(rs[2].ErrorMessage, "cancelled") {
		t.Errorf("message = %q", rs[2].ErrorMessage)
	}
	if done.Completed != 1 || done.Skipped != 2 {
		t.Errorf("counts = %+v", done)
	}
	if n := len(rc.seen()); n != 2 {
		t.Errorf("a cancelled sequence kept sending: %d requests", n)
	}
}

func TestMethodPolicyIsCheckedForEachCollectionMember(t *testing.T) {
	rc := &recorder{}
	r := newRig(t, rigOpts{handler: rc.handler()})
	r.withCollection(3)
	r.caps.m["step-02"] = capture.Capture{ID: "step-02", Method: "POST", URL: "/step/2", Path: "/step/2", RequestHeaders: map[string][]string{}}

	job := r.mustCreateCollection(t, CreateInput{}) // a POST without confirmMutating
	done := r.wait(t, job.ID)
	rs := r.results(t, job.ID)
	if got := statuses(rs); got != "SUCCEEDED,SKIPPED,SUCCEEDED" {
		t.Fatalf("results = %s", got)
	}
	if !strings.Contains(rs[1].ErrorMessage, "confirmMutating") {
		t.Errorf("message = %q", rs[1].ErrorMessage)
	}
	if done.Status != JobPartiallyCompleted || done.Skipped != 1 || done.Failed != 0 {
		t.Errorf("done = %+v", done)
	}
	if got := strings.Join(rc.seen(), " "); got != "/step/1 /step/3" {
		t.Errorf("the skipped POST must not reach the target: %s", got)
	}
}

func TestCollectionJobsCanBeFilteredAndSurviveShutdownChecks(t *testing.T) {
	r := newRig(t, rigOpts{})
	r.withCollection(2)
	job := r.mustCreateCollection(t, CreateInput{})
	r.wait(t, job.ID)

	page, err := r.svc.List(context.Background(), JobFilter{CollectionID: "col-1"})
	if err != nil || len(page.Items) != 1 || page.Items[0].ID != job.ID {
		t.Fatalf("page = %+v err=%v", page, err)
	}
	if page, _ := r.svc.List(context.Background(), JobFilter{CollectionID: "other"}); len(page.Items) != 0 {
		t.Errorf("filter leaked: %+v", page.Items)
	}
}
