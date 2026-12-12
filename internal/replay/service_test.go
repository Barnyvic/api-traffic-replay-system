package replay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/comparator"
	"github.com/Barnyvic/api-traffic-replay-system/internal/environment"
)

type memRepo struct {
	mu      sync.Mutex
	jobs    map[string]Job
	results map[string]Result
	order   []string
	failOn  string
}

func newMemRepo() *memRepo { return &memRepo{jobs: map[string]Job{}, results: map[string]Result{}} }

func (m *memRepo) CreateJob(_ context.Context, j Job, rs []Result) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jobs[j.ID] = j
	m.order = append(m.order, j.ID)
	for _, r := range rs {
		m.results[r.ID] = r
	}
	return nil
}

func (m *memRepo) GetJob(_ context.Context, id string) (Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok {
		return Job{}, ErrJobNotFound
	}
	return j, nil
}

func (m *memRepo) ListJobs(_ context.Context, f JobFilter) (JobPage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Job
	for _, id := range m.order {
		j := m.jobs[id]
		if f.Status != "" && j.Status != f.Status {
			continue
		}
		if f.CollectionID != "" && j.CollectionID != f.CollectionID {
			continue
		}
		out = append(out, j)
	}
	return JobPage{Items: out}, nil
}

func (m *memRepo) ListResults(_ context.Context, jobID string) ([]Result, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Result
	for _, r := range m.results {
		if r.JobID == jobID {
			out = append(out, r)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Position != out[j].Position {
			return out[i].Position < out[j].Position
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func (m *memRepo) MarkJobRunning(_ context.Context, id string, at time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j := m.jobs[id]
	if j.Status != JobQueued {
		return false, nil
	}
	j.Status, j.StartedAt = JobRunning, &at
	m.jobs[id] = j
	return true, nil
}

func (m *memRepo) SaveResult(_ context.Context, r Result) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if old, ok := m.results[r.ID]; ok { // like the real UPDATE, keep what was fixed when the job was created
		r.Position, r.CreatedAt = old.Position, old.CreatedAt
	}
	m.results[r.ID] = r
	return nil
}

func (m *memRepo) SaveComparison(_ context.Context, id, status string, report json.RawMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.results[id]
	if !ok {
		return errors.New("no such result")
	}
	r.ComparisonStatus, r.Comparison = status, report
	m.results[id] = r
	return nil
}

func (m *memRepo) UpdateProgress(_ context.Context, id string, p Progress) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	j := m.jobs[id]
	if j.Status != JobRunning {
		return nil
	}
	j.Completed, j.Failed, j.Skipped = p.Completed, p.Failed, p.Skipped
	m.jobs[id] = j
	return nil
}

func (m *memRepo) FinishJob(_ context.Context, id string, st JobStatus, p Progress, msg string, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	j := m.jobs[id]
	if j.Status.Terminal() {
		return nil
	}
	j.Status, j.Completed, j.Failed, j.Skipped, j.ErrorMessage, j.CompletedAt = st, p.Completed, p.Failed, p.Skipped, msg, &at
	m.jobs[id] = j
	return nil
}

func (m *memRepo) FailUnfinished(_ context.Context, jobID string, st ResultStatus, msg string, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, r := range m.results {
		if r.JobID == jobID && (r.Status == ResultPending || r.Status == ResultRunning) {
			r.Status, r.ErrorMessage, r.CompletedAt = st, msg, &at
			m.results[k] = r
		}
	}
	return nil
}

func (m *memRepo) CancelQueued(_ context.Context, id string, at time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j := m.jobs[id]
	if j.Status != JobQueued {
		return false, nil
	}
	j.Status, j.CompletedAt = JobCancelled, &at
	m.jobs[id] = j
	for k, r := range m.results {
		if r.JobID == id && r.Status == ResultPending {
			r.Status = ResultSkipped
			m.results[k] = r
		}
	}
	return true, nil
}

func (m *memRepo) FailInterrupted(_ context.Context, at time.Time) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for id, j := range m.jobs {
		if !j.Status.Terminal() {
			j.Status, j.ErrorMessage = JobFailed, "interrupted by a restart"
			m.jobs[id] = j
			n++
		}
	}
	return n, nil
}

func (m *memRepo) job(t *testing.T, id string) Job {
	t.Helper()
	j, err := m.GetJob(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

type memEnvs struct {
	mu sync.Mutex
	m  map[string]environment.Environment
}

func (e *memEnvs) Get(_ context.Context, id string) (environment.Environment, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	v, ok := e.m[id]
	if !ok {
		return environment.Environment{}, environment.ErrNotFound
	}
	return v, nil
}

func (e *memEnvs) set(env environment.Environment) {
	e.mu.Lock()
	e.m[env.ID] = env
	e.mu.Unlock()
}

type memCaptures struct{ m map[string]capture.Capture }

func (c memCaptures) Get(_ context.Context, id string) (capture.Capture, error) {
	v, ok := c.m[id]
	if !ok {
		return capture.Capture{}, capture.ErrNotFound
	}
	return v, nil
}
func (c memCaptures) List(context.Context, capture.ListFilter) (capture.Page, error) {
	return capture.Page{}, nil
}
func (c memCaptures) Delete(context.Context, string) error { return nil }

type rig struct {
	svc      *Service
	repo     *memRepo
	envs     *memEnvs
	caps     memCaptures
	env      environment.Environment
	creds    map[string]string
	target   *httptest.Server
	seen     chan *http.Request
	seenBody chan string
}

type rigOpts struct {
	handler http.Handler
	workers int
	queue   int
	env     func(*environment.Environment)
	capture func(*capture.Capture)
	ignore  []comparator.Path
}

func newRig(t *testing.T, o rigOpts) *rig {
	t.Helper()
	r := &rig{repo: newMemRepo(), creds: map[string]string{}, seen: make(chan *http.Request, 32), seenBody: make(chan string, 32)}
	if o.handler == nil {
		o.handler = http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			b, _ := io.ReadAll(req.Body)
			r.seenBody <- string(b)
			r.seen <- req.Clone(context.Background())
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(201)
			_, _ = w.Write([]byte(`{"id":"pay_replayed","token":"RESPONSE-SECRET"}`))
		})
	}
	r.target = httptest.NewServer(o.handler)
	t.Cleanup(r.target.Close)

	r.env = environment.Environment{ID: "env-1", Name: "local", BaseURL: r.target.URL, Enabled: true, AllowInternal: true,
		AllowedMethods: []string{"GET", "POST"}, CredentialRef: "env:LOCAL_TOKEN"}
	if o.env != nil {
		o.env(&r.env)
	}
	r.envs = &memEnvs{m: map[string]environment.Environment{r.env.ID: r.env}}

	c := capture.Capture{
		ID: "cap-1", Method: "POST", URL: "/payments?access_token=%5BREDACTED%5D", Path: "/payments",
		RequestHeaders: map[string][]string{"Content-Type": {"application/json"}, "Authorization": {"[REDACTED]"}},
		RequestBody:    json.RawMessage(`{"amount":10,"pin":"[REDACTED]"}`),
	}
	if o.capture != nil {
		o.capture(&c)
	}
	r.caps = memCaptures{m: map[string]capture.Capture{c.ID: c}}
	r.creds["LOCAL_TOKEN"] = "Bearer local-test-token"

	if o.workers == 0 {
		o.workers = 2
	}
	if o.queue == 0 {
		o.queue = 8
	}
	n := 0
	svc, err := NewService(ServiceConfig{
		Repo: r.repo, Envs: r.envs, Captures: r.caps, Policy: policy,
		Creds:  environment.EnvCredentials{Lookup: func(k string) (string, bool) { v, ok := r.creds[k]; return v, ok }},
		Engine: NewEngine(policy, 4096), Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Workers: o.workers, QueueSize: o.queue, IgnorePaths: o.ignore,
		NewID: func() string { n++; return fmt.Sprintf("id-%03d", n) },
	})
	if err != nil {
		t.Fatal(err)
	}
	r.svc = svc
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = svc.Close(ctx)
	})
	return r
}

func okOptions() Options {
	return Options{ConfirmMutating: true, QueryOverrides: map[string]*string{"access_token": str("test-token")},
		BodyOverrides: map[string]any{"pin": "0000"}}
}

func (r *rig) create(t *testing.T, o Options) Job {
	t.Helper()
	j, err := r.svc.Create(context.Background(), CreateInput{CaptureID: "cap-1", EnvironmentID: "env-1", Options: o})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	return j
}

func (r *rig) wait(t *testing.T, id string) Job {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if j := r.repo.job(t, id); j.Status.Terminal() {
			return j
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("job %s never finished: %+v", id, r.repo.job(t, id))
	return Job{}
}

func (r *rig) results(t *testing.T, id string) []Result {
	t.Helper()
	rs, err := r.repo.ListResults(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return rs
}

func TestReplayRunsEndToEnd(t *testing.T) {
	r := newRig(t, rigOpts{})
	job := r.create(t, okOptions())

	if job.Status != JobQueued || job.Total != 1 || job.EnvironmentID != "env-1" {
		t.Fatalf("created job = %+v", job)
	}
	done := r.wait(t, job.ID)
	if done.Status != JobCompleted || done.Completed != 1 || done.Failed != 0 || done.StartedAt == nil || done.CompletedAt == nil {
		t.Fatalf("finished job = %+v", done)
	}

	req := <-r.seen
	body := <-r.seenBody
	if req.Method != "POST" || req.URL.Path != "/payments" || req.URL.Query().Get("access_token") != "test-token" {
		t.Errorf("target saw %s %s", req.Method, req.URL)
	}
	if !strings.Contains(body, `"pin":"0000"`) || strings.Contains(body, "REDACTED") {
		t.Errorf("target body = %s", body)
	}
	if req.Header.Get("Authorization") != "Bearer local-test-token" {
		t.Errorf("the environment credential must be sent: %q", req.Header.Get("Authorization"))
	}
	if req.Header.Get("X-Replayflow-Replay") != "true" || req.Header.Get("X-Replayflow-Capture-Id") != "cap-1" {
		t.Errorf("replay markers: %v", req.Header)
	}

	res := r.results(t, job.ID)[0]
	if res.Status != ResultSucceeded || res.StatusCode != 201 || res.CaptureID != "cap-1" || res.AttemptCount != 1 {
		t.Fatalf("result = %+v", res)
	}
	if string(res.ResponseBody) != `{"id":"pay_replayed","token":"[REDACTED]"}` {
		t.Errorf("the stored response must be sanitised: %s", res.ResponseBody)
	}
	if strings.Contains(res.TargetURL, "test-token") || !strings.Contains(res.TargetURL, "/payments") {
		t.Errorf("targetUrl = %s", res.TargetURL)
	}
}

func TestSecretsNeverReachStorage(t *testing.T) {
	r := newRig(t, rigOpts{})
	o := okOptions()
	o.QueryOverrides["api_key"] = str("QUERY-SECRET-VALUE")
	o.BodyOverrides["password"] = "BODY-SECRET-VALUE"
	job := r.create(t, o)
	r.wait(t, job.ID)

	dump, _ := json.Marshal(r.repo.job(t, job.ID))
	rs, _ := json.Marshal(r.results(t, job.ID))
	all := string(dump) + string(rs)
	for _, secret := range []string{"QUERY-SECRET-VALUE", "BODY-SECRET-VALUE", "test-token", "0000", "local-test-token", "RESPONSE-SECRET"} {
		if strings.Contains(all, secret) {
			t.Errorf("secret %q reached storage: %s", secret, all)
		}
	}
}

func TestCreateRejectsBadInput(t *testing.T) {
	r := newRig(t, rigOpts{})
	ctx := context.Background()

	var oe *OptionsError
	if _, err := r.svc.Create(ctx, CreateInput{CaptureID: "cap-1", EnvironmentID: "env-1", Options: Options{TimeoutMs: 1}}); !errors.As(err, &oe) {
		t.Errorf("bad options: %v", err)
	}
	if _, err := r.svc.Create(ctx, CreateInput{CaptureID: "nope", EnvironmentID: "env-1", Options: okOptions()}); !errors.Is(err, capture.ErrNotFound) {
		t.Errorf("unknown capture: %v", err)
	}
	if _, err := r.svc.Create(ctx, CreateInput{CaptureID: "cap-1", EnvironmentID: "nope", Options: okOptions()}); !errors.Is(err, environment.ErrNotFound) {
		t.Errorf("unknown environment: %v", err)
	}
	if len(r.repo.jobs) != 0 {
		t.Error("nothing is stored for a rejected request")
	}
}

func TestCreateEnforcesEnvironmentAndMethodPolicy(t *testing.T) {
	ctx := context.Background()

	disabled := newRig(t, rigOpts{env: func(e *environment.Environment) { e.Enabled = false }})
	if _, err := disabled.svc.Create(ctx, CreateInput{CaptureID: "cap-1", EnvironmentID: "env-1", Options: okOptions()}); !errors.Is(err, ErrEnvironmentDisabled) {
		t.Errorf("disabled environment: %v", err)
	}

	readOnly := newRig(t, rigOpts{env: func(e *environment.Environment) { e.AllowedMethods = []string{"GET"} }})
	var pe *PolicyError
	if _, err := readOnly.svc.Create(ctx, CreateInput{CaptureID: "cap-1", EnvironmentID: "env-1", Options: okOptions()}); !errors.As(err, &pe) {
		t.Errorf("POST on a GET-only environment: %v", err)
	}

	r := newRig(t, rigOpts{})
	o := okOptions()
	o.ConfirmMutating = false
	if _, err := r.svc.Create(ctx, CreateInput{CaptureID: "cap-1", EnvironmentID: "env-1", Options: o}); !errors.As(err, &pe) {
		t.Errorf("an unconfirmed POST: %v", err)
	}
}

func TestCreateFailsFastWhenTheCredentialIsMissing(t *testing.T) {
	r := newRig(t, rigOpts{})
	delete(r.creds, "LOCAL_TOKEN")
	if _, err := r.svc.Create(context.Background(), CreateInput{CaptureID: "cap-1", EnvironmentID: "env-1", Options: okOptions()}); !errors.Is(err, ErrCredentialMissing) {
		t.Fatalf("err = %v", err)
	}
}

func TestUnresolvedRedactionsSkipTheReplay(t *testing.T) {
	r := newRig(t, rigOpts{})
	job := r.create(t, Options{ConfirmMutating: true})
	done := r.wait(t, job.ID)

	res := r.results(t, job.ID)[0]
	if res.Status != ResultSkipped || !strings.Contains(res.ErrorMessage, "body:$.pin") {
		t.Fatalf("result = %+v", res)
	}
	if done.Status != JobFailed || done.Failed != 0 || done.Skipped != 1 {
		t.Fatalf("job = %+v", done)
	}
	select {
	case <-r.seen:
		t.Fatal("a skipped replay must not reach the target")
	default:
	}
}

func TestATargetThatTimesOut(t *testing.T) {
	r := newRig(t, rigOpts{handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		select {
		case <-time.After(3 * time.Second):
		case <-req.Context().Done():
		}
	})})
	o := okOptions()
	o.TimeoutMs = 150
	job := r.create(t, o)
	done := r.wait(t, job.ID)

	if res := r.results(t, job.ID)[0]; res.Status != ResultTimedOut || done.Status != JobFailed {
		t.Fatalf("result=%+v job=%+v", res, done)
	}
}

func TestInternalTargetsAreBlockedUnlessAllowed(t *testing.T) {
	r := newRig(t, rigOpts{env: func(e *environment.Environment) { e.AllowInternal = false }})
	// registering such an environment is rejected by the environment service; simulate a stale row
	job, err := r.svc.Create(context.Background(), CreateInput{CaptureID: "cap-1", EnvironmentID: "env-1", Options: okOptions()})
	if err != nil {
		t.Fatal(err)
	}
	r.wait(t, job.ID)

	res := r.results(t, job.ID)[0]
	if res.Status != ResultSkipped && !(res.Status == ResultFailed && strings.HasPrefix(res.ErrorMessage, "blocked:")) {
		t.Fatalf("result = %+v", res)
	}
	select {
	case <-r.seen:
		t.Fatal("the guard must stop the request before it reaches an internal target")
	default:
	}
}

func TestDisablingTheEnvironmentStopsQueuedReplays(t *testing.T) {
	gate := make(chan struct{})
	r := newRig(t, rigOpts{workers: 1, handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		<-gate
		w.WriteHeader(200)
	})})
	first := r.create(t, okOptions())
	second := r.create(t, okOptions())

	env := r.env
	env.Enabled = false
	r.envs.set(env)
	close(gate)

	r.wait(t, first.ID)
	r.wait(t, second.ID)
	if res := r.results(t, second.ID)[0]; res.Status != ResultSkipped || !strings.Contains(res.ErrorMessage, "disabled") {
		t.Fatalf("second result = %+v", res)
	}
}

func TestCancellingAQueuedJob(t *testing.T) {
	gate := make(chan struct{})
	r := newRig(t, rigOpts{workers: 1, handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		<-gate
		w.WriteHeader(200)
	})})
	busy := r.create(t, okOptions())
	queued := r.create(t, okOptions())
	time.Sleep(50 * time.Millisecond)

	got, err := r.svc.Cancel(context.Background(), queued.ID)
	if err != nil || got.Status != JobCancelled {
		t.Fatalf("Cancel = %+v %v", got, err)
	}
	close(gate)
	r.wait(t, busy.ID)
	time.Sleep(50 * time.Millisecond)

	if r.repo.job(t, queued.ID).Status != JobCancelled {
		t.Fatal("a cancelled job must never start")
	}
	if res := r.results(t, queued.ID)[0]; res.Status != ResultSkipped {
		t.Fatalf("result = %+v", res)
	}
}

func TestCancellingARunningJob(t *testing.T) {
	started := make(chan struct{})
	r := newRig(t, rigOpts{handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		close(started)
		<-req.Context().Done()
	})})
	o := okOptions()
	o.TimeoutMs = 30000
	job := r.create(t, o)
	<-started

	begin := time.Now()
	if _, err := r.svc.Cancel(context.Background(), job.ID); err != nil {
		t.Fatal(err)
	}
	done := r.wait(t, job.ID)

	if done.Status != JobCancelled || time.Since(begin) > 3*time.Second {
		t.Fatalf("job = %+v after %v", done, time.Since(begin))
	}
	if res := r.results(t, job.ID)[0]; res.Status != ResultFailed || res.ErrorMessage != "cancelled" {
		t.Fatalf("result = %+v", res)
	}
}

func TestCancelErrors(t *testing.T) {
	r := newRig(t, rigOpts{})
	if _, err := r.svc.Cancel(context.Background(), "nope"); !errors.Is(err, ErrJobNotFound) {
		t.Errorf("unknown job: %v", err)
	}
	job := r.create(t, okOptions())
	r.wait(t, job.ID)
	if _, err := r.svc.Cancel(context.Background(), job.ID); !errors.Is(err, ErrAlreadyFinished) {
		t.Errorf("finished job: %v", err)
	}
}

func TestCancellingAJobStuckInTheDatabaseForcesItClosed(t *testing.T) {
	r := newRig(t, rigOpts{})
	r.repo.jobs["stuck"] = Job{ID: "stuck", Status: JobRunning}

	got, err := r.svc.Cancel(context.Background(), "stuck")
	if err != nil || got.Status != JobCancelled {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestAFullQueueRejectsAndFailsTheJob(t *testing.T) {
	gate := make(chan struct{})
	r := newRig(t, rigOpts{workers: 1, queue: 1, handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		<-gate
		w.WriteHeader(200)
	})})
	defer close(gate)

	r.create(t, okOptions())
	time.Sleep(50 * time.Millisecond)
	r.create(t, okOptions())

	_, err := r.svc.Create(context.Background(), CreateInput{CaptureID: "cap-1", EnvironmentID: "env-1", Options: okOptions()})
	if !errors.Is(err, ErrQueueFull) {
		t.Fatalf("err = %v", err)
	}
	failed := 0
	for _, j := range r.repo.jobs {
		if j.Status == JobFailed && strings.Contains(j.ErrorMessage, "queue is full") {
			failed++
		}
	}
	if failed != 1 {
		t.Fatalf("the rejected job must be recorded as failed, found %d", failed)
	}
}

func TestWorkersBoundConcurrency(t *testing.T) {
	var inflight, peak atomic.Int32
	r := newRig(t, rigOpts{workers: 2, queue: 20, handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		n := inflight.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(60 * time.Millisecond)
		inflight.Add(-1)
		w.WriteHeader(200)
	})})

	var ids []string
	for i := 0; i < 8; i++ {
		ids = append(ids, r.create(t, okOptions()).ID)
	}
	for _, id := range ids {
		r.wait(t, id)
	}
	if peak.Load() != 2 {
		t.Fatalf("peak concurrency = %d, want exactly the 2 configured workers", peak.Load())
	}
}

func TestCloseDrainsQueuedJobs(t *testing.T) {
	r := newRig(t, rigOpts{workers: 1, queue: 10, handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		time.Sleep(30 * time.Millisecond)
		w.WriteHeader(200)
	})})
	var ids []string
	for i := 0; i < 5; i++ {
		ids = append(ids, r.create(t, okOptions()).ID)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.svc.Close(ctx); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if j := r.repo.job(t, id); j.Status != JobCompleted {
			t.Errorf("%s = %s after a graceful close", id, j.Status)
		}
	}
	if _, err := r.svc.Create(context.Background(), CreateInput{CaptureID: "cap-1", EnvironmentID: "env-1", Options: okOptions()}); !errors.Is(err, ErrClosed) {
		t.Errorf("a closed service must refuse work: %v", err)
	}
}

func TestCloseInterruptsStuckJobsAtTheDeadline(t *testing.T) {
	started := make(chan struct{}, 1)
	r := newRig(t, rigOpts{workers: 1, queue: 5, handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		select {
		case started <- struct{}{}:
		default:
		}
		<-req.Context().Done()
	})})
	o := okOptions()
	o.TimeoutMs = 30000
	stuck := r.create(t, o)
	queued := r.create(t, o)
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if err := r.svc.Close(ctx); err == nil {
		t.Fatal("an interrupted close must say so")
	}
	for _, id := range []string{stuck.ID, queued.ID} {
		j := r.repo.job(t, id)
		if j.Status != JobFailed || !strings.Contains(j.ErrorMessage, "interrupted") {
			t.Errorf("%s = %+v", id, j)
		}
	}
}

func TestRecoverInterruptedDelegatesToTheRepository(t *testing.T) {
	r := newRig(t, rigOpts{})
	r.repo.jobs["a"] = Job{ID: "a", Status: JobRunning}
	r.repo.jobs["b"] = Job{ID: "b", Status: JobQueued}
	r.repo.jobs["c"] = Job{ID: "c", Status: JobCompleted}

	n, err := r.svc.RecoverInterrupted(context.Background())
	if err != nil || n != 2 || r.repo.jobs["c"].Status != JobCompleted {
		t.Fatalf("n=%d err=%v", n, err)
	}
}

func TestResultsRequireAnExistingJob(t *testing.T) {
	r := newRig(t, rigOpts{})
	if _, err := r.svc.Results(context.Background(), "nope"); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("err = %v", err)
	}
	job := r.create(t, okOptions())
	r.wait(t, job.ID)
	if rs, err := r.svc.Results(context.Background(), job.ID); err != nil || len(rs) != 1 {
		t.Fatalf("%v %v", rs, err)
	}
	page, err := r.svc.List(context.Background(), JobFilter{Status: JobCompleted})
	if err != nil || len(page.Items) != 1 {
		t.Fatalf("%v %v", page, err)
	}
}

func TestMissingCaptureAtRunTime(t *testing.T) {
	r := newRig(t, rigOpts{})
	job := r.create(t, okOptions())
	delete(r.caps.m, "cap-1")
	r.wait(t, job.ID)
	// whichever side of the race the capture deletion landed on, the job must end in a terminal state
	if !r.repo.job(t, job.ID).Status.Terminal() {
		t.Fatal("job did not finish")
	}
}

func TestNewServiceValidatesItsConfig(t *testing.T) {
	good := ServiceConfig{Repo: newMemRepo(), Envs: &memEnvs{}, Captures: memCaptures{}, Policy: policy, Engine: NewEngine(policy, 0), Workers: 1, QueueSize: 1}
	for name, mutate := range map[string]func(*ServiceConfig){
		"no repo": func(c *ServiceConfig) { c.Repo = nil }, "no envs": func(c *ServiceConfig) { c.Envs = nil },
		"no captures": func(c *ServiceConfig) { c.Captures = nil }, "no engine": func(c *ServiceConfig) { c.Engine = nil },
		"no policy": func(c *ServiceConfig) { c.Policy = nil }, "no workers": func(c *ServiceConfig) { c.Workers = 0 },
		"no queue": func(c *ServiceConfig) { c.QueueSize = 0 },
	} {
		c := good
		mutate(&c)
		if _, err := NewService(c); err == nil {
			t.Errorf("%s should be rejected", name)
		}
	}
	svc, err := NewService(good)
	if err != nil {
		t.Fatal(err)
	}
	_ = svc.Close(context.Background())
}
