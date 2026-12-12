package replay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/comparator"
	"github.com/Barnyvic/api-traffic-replay-system/internal/environment"
	"github.com/Barnyvic/api-traffic-replay-system/internal/sanitization"
)

type EnvironmentReader interface {
	Get(ctx context.Context, id string) (environment.Environment, error)
}

// CollectionReader lists a collection's captures in replay order.
type CollectionReader interface {
	CaptureIDs(ctx context.Context, id string) ([]string, error)
}

const (
	DefaultMaxConcurrency     = 10
	defaultConcurrentRequests = 4
)

type ServiceConfig struct {
	Repo     Repository
	Envs     EnvironmentReader
	Captures capture.Reader
	// Collections is optional; without it only single captures can be replayed.
	Collections CollectionReader
	// MaxConcurrency caps the concurrency a single collection job may ask for (default 10). Jobs themselves are
	// bounded by Workers, so at most Workers*MaxConcurrency requests are ever in flight.
	MaxConcurrency int
	Creds          environment.CredentialResolver
	Engine         *Engine
	Policy         *sanitization.Policy
	Logger         *slog.Logger
	Workers        int
	QueueSize      int

	// IgnorePaths are JSON paths left out of every comparison (timestamps, generated IDs).
	IgnorePaths []comparator.Path

	NewID func() string
	Now   func() time.Time
}

// CreateInput replays either one capture (CaptureID) or a whole collection (CollectionID), never both.
type CreateInput struct {
	CaptureID     string
	CollectionID  string
	EnvironmentID string
	Options       Options

	// Mode and Concurrency apply to collections only. Mode defaults to SEQUENTIAL; Concurrency to 4 for CONCURRENT.
	Mode        JobMode
	Concurrency int
}

type item struct{ resultID, captureID string }

type task struct {
	jobID, envID string
	opts         Options
	mode         JobMode
	concurrency  int
	items        []item
}

type Service struct {
	cfg ServiceConfig

	queue chan task
	wg    sync.WaitGroup

	baseCtx    context.Context
	cancelBase context.CancelFunc

	mu        sync.Mutex
	closed    bool
	shutdown  bool
	running   map[string]context.CancelFunc
	cancelled map[string]bool
}

func NewService(cfg ServiceConfig) (*Service, error) {
	switch {
	case cfg.Repo == nil || cfg.Envs == nil || cfg.Captures == nil || cfg.Engine == nil || cfg.Policy == nil:
		return nil, errors.New("replay service needs a repository, environments, captures, an engine and a policy")
	case cfg.Workers < 1:
		return nil, fmt.Errorf("replay workers must be at least 1, got %d", cfg.Workers)
	case cfg.QueueSize < 1:
		return nil, fmt.Errorf("replay queue size must be at least 1, got %d", cfg.QueueSize)
	}
	if cfg.MaxConcurrency < 1 {
		cfg.MaxConcurrency = DefaultMaxConcurrency
	}
	if cfg.Creds == nil {
		cfg.Creds = environment.EnvCredentials{}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.NewID == nil {
		cfg.NewID = capture.NewID
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}

	ctx, cancel := context.WithCancel(context.Background())
	s := &Service{
		cfg: cfg, queue: make(chan task, cfg.QueueSize), baseCtx: ctx, cancelBase: cancel,
		running: map[string]context.CancelFunc{}, cancelled: map[string]bool{},
	}
	for i := 0; i < cfg.Workers; i++ {
		s.wg.Add(1)
		go s.worker()
	}
	return s, nil
}

func (s *Service) RecoverInterrupted(ctx context.Context) (int, error) {
	return s.cfg.Repo.FailInterrupted(ctx, s.cfg.Now().UTC())
}

func (s *Service) Create(ctx context.Context, in CreateInput) (Job, error) {
	if (in.CaptureID == "") == (in.CollectionID == "") {
		return Job{}, &OptionsError{Problems: []string{"give either a capture or a collection to replay"}}
	}
	if err := in.Options.Validate(s.cfg.Policy); err != nil {
		return Job{}, err
	}
	if in.CollectionID != "" {
		return s.createCollectionJob(ctx, in)
	}

	c, err := s.cfg.Captures.Get(ctx, in.CaptureID)
	if err != nil {
		return Job{}, err
	}
	env, err := s.enabledEnvironment(ctx, in.EnvironmentID)
	if err != nil {
		return Job{}, err
	}
	method := c.Method
	if in.Options.MethodOverride != "" {
		method = in.Options.MethodOverride
	}
	if err := CheckMethodPolicy(method, env, in.Options); err != nil {
		return Job{}, err
	}
	if err := s.checkCredentials(env); err != nil {
		return Job{}, err
	}

	now := s.cfg.Now().UTC()
	job := Job{ID: s.cfg.NewID(), EnvironmentID: env.ID, Status: JobQueued, Mode: ModeSingle, Concurrency: 1, Total: 1, CreatedAt: now}
	results := []Result{{ID: s.cfg.NewID(), JobID: job.ID, CaptureID: c.ID, Status: ResultPending, CreatedAt: now}}
	return s.persistAndEnqueue(ctx, job, results, in.Options)
}

func (s *Service) createCollectionJob(ctx context.Context, in CreateInput) (Job, error) {
	if s.cfg.Collections == nil {
		return Job{}, ErrCollectionsDisabled
	}
	mode, concurrency, err := s.collectionSettings(in)
	if err != nil {
		return Job{}, err
	}
	var problems []string
	if in.Options.MethodOverride != "" {
		problems = append(problems, "methodOverride cannot be used when replaying a collection")
	}
	if in.Options.PathOverride != "" {
		problems = append(problems, "pathOverride cannot be used when replaying a collection")
	}
	if len(problems) > 0 {
		return Job{}, &OptionsError{Problems: problems}
	}

	ids, err := s.cfg.Collections.CaptureIDs(ctx, in.CollectionID)
	if err != nil {
		return Job{}, err
	}
	if len(ids) == 0 {
		return Job{}, ErrEmptyCollection
	}
	env, err := s.enabledEnvironment(ctx, in.EnvironmentID)
	if err != nil {
		return Job{}, err
	}
	if err := s.checkCredentials(env); err != nil {
		return Job{}, err
	}

	now := s.cfg.Now().UTC()
	job := Job{
		ID: s.cfg.NewID(), EnvironmentID: env.ID, CollectionID: in.CollectionID, Status: JobQueued, Mode: mode,
		Concurrency: concurrency, Total: len(ids), CreatedAt: now,
	}
	results := make([]Result, len(ids))
	for i, id := range ids {
		results[i] = Result{ID: s.cfg.NewID(), JobID: job.ID, CaptureID: id, Position: i, Status: ResultPending, CreatedAt: now}
	}
	return s.persistAndEnqueue(ctx, job, results, in.Options)
}

func (s *Service) collectionSettings(in CreateInput) (JobMode, int, error) {
	mode := in.Mode
	if mode == "" {
		mode = ModeSequential
	}
	switch mode {
	case ModeSequential:
		if in.Concurrency > 1 {
			return "", 0, &OptionsError{Problems: []string{"SEQUENTIAL replays run one request at a time; use mode CONCURRENT to set a concurrency"}}
		}
		return mode, 1, nil
	case ModeConcurrent:
		n := in.Concurrency
		if n == 0 {
			n = defaultConcurrentRequests
			if n > s.cfg.MaxConcurrency {
				n = s.cfg.MaxConcurrency
			}
		}
		if n < 1 || n > s.cfg.MaxConcurrency {
			return "", 0, &OptionsError{Problems: []string{fmt.Sprintf("concurrency must be between 1 and %d", s.cfg.MaxConcurrency)}}
		}
		return mode, n, nil
	}
	return "", 0, &OptionsError{Problems: []string{"mode must be SEQUENTIAL or CONCURRENT"}}
}

func (s *Service) enabledEnvironment(ctx context.Context, id string) (environment.Environment, error) {
	env, err := s.cfg.Envs.Get(ctx, id)
	if err != nil {
		return environment.Environment{}, err
	}
	if !env.Enabled {
		return environment.Environment{}, ErrEnvironmentDisabled
	}
	return env, nil
}

func (s *Service) checkCredentials(env environment.Environment) error {
	if _, err := s.cfg.Creds.Resolve(env.CredentialRef); err != nil {
		return fmt.Errorf("%w: %s", ErrCredentialMissing, err)
	}
	return nil
}

func (s *Service) persistAndEnqueue(ctx context.Context, job Job, results []Result, opts Options) (Job, error) {
	stored, err := s.sanitisedOptions(opts)
	if err != nil {
		return Job{}, err
	}
	job.Options = stored
	if err := s.cfg.Repo.CreateJob(ctx, job, results); err != nil {
		return Job{}, err
	}
	items := make([]item, len(results))
	for i, r := range results {
		items[i] = item{resultID: r.ID, captureID: r.CaptureID}
	}
	t := task{jobID: job.ID, envID: job.EnvironmentID, opts: opts, mode: job.Mode, concurrency: job.Concurrency, items: items}
	if err := s.enqueue(t); err != nil {
		s.failJob(job.ID, job.Total, err.Error())
		return Job{}, err
	}
	return job, nil
}

func (s *Service) sanitisedOptions(o Options) (json.RawMessage, error) {
	raw, err := json.Marshal(o)
	if err != nil {
		return nil, fmt.Errorf("encode options: %w", err)
	}
	safe, _, err := s.cfg.Policy.RedactJSON(raw)
	if err != nil {
		return nil, fmt.Errorf("sanitise options: %w", err)
	}
	return safe, nil
}

func (s *Service) enqueue(t task) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	select {
	case s.queue <- t:
		return nil
	default:
		return ErrQueueFull
	}
}

func (s *Service) failJob(jobID string, total int, reason string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	now := s.cfg.Now().UTC()
	if err := s.cfg.Repo.FailUnfinished(ctx, jobID, ResultFailed, reason, now); err != nil {
		s.cfg.Logger.Error("could not save failed replay results", "jobId", jobID, "error", err)
	}
	if err := s.cfg.Repo.FinishJob(ctx, jobID, JobFailed, Progress{Failed: total}, reason, now); err != nil {
		s.cfg.Logger.Error("could not fail replay job", "jobId", jobID, "error", err)
	}
}

func (s *Service) Get(ctx context.Context, id string) (Job, error) { return s.cfg.Repo.GetJob(ctx, id) }

func (s *Service) List(ctx context.Context, f JobFilter) (JobPage, error) {
	return s.cfg.Repo.ListJobs(ctx, f)
}

func (s *Service) Results(ctx context.Context, jobID string) ([]Result, error) {
	if _, err := s.cfg.Repo.GetJob(ctx, jobID); err != nil {
		return nil, err
	}
	return s.cfg.Repo.ListResults(ctx, jobID)
}

func (s *Service) Cancel(ctx context.Context, id string) (Job, error) {
	job, err := s.cfg.Repo.GetJob(ctx, id)
	if err != nil {
		return Job{}, err
	}
	if job.Status.Terminal() {
		return job, ErrAlreadyFinished
	}

	if job.Status == JobQueued {
		ok, err := s.cfg.Repo.CancelQueued(ctx, id, s.cfg.Now().UTC())
		if err != nil {
			return Job{}, err
		}
		if ok {
			return s.cfg.Repo.GetJob(ctx, id)
		}
	}

	s.mu.Lock()
	cancel, local := s.running[id]
	if local {
		s.cancelled[id] = true
	}
	s.mu.Unlock()

	if !local {
		now := s.cfg.Now().UTC()
		if err := s.cfg.Repo.FailUnfinished(ctx, id, ResultSkipped, "cancelled", now); err != nil {
			return Job{}, err
		}
		if err := s.cfg.Repo.FinishJob(ctx, id, JobCancelled, Progress{Completed: job.Completed, Failed: job.Failed, Skipped: job.Total - job.Completed - job.Failed}, "", now); err != nil {
			return Job{}, err
		}
		return s.cfg.Repo.GetJob(ctx, id)
	}
	cancel()
	return s.cfg.Repo.GetJob(ctx, id)
}

func (s *Service) Close(ctx context.Context) error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.queue)
	}
	s.mu.Unlock()

	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
		s.cancelBase()
		return nil
	case <-ctx.Done():
	}

	s.mu.Lock()
	s.shutdown = true
	s.mu.Unlock()
	s.cancelBase()
	select {
	case <-done:
		return fmt.Errorf("replay jobs were interrupted by shutdown: %w", ctx.Err())
	case <-time.After(5 * time.Second):
		return fmt.Errorf("replay workers did not stop: %w", ctx.Err())
	}
}

func (s *Service) worker() {
	defer s.wg.Done()
	for t := range s.queue {
		s.runTask(t)
	}
}

func (s *Service) isShutdown() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.shutdown
}

// tally is the live count of a job's outcomes. Writes to the database happen under its lock so a slower, older
// snapshot can never overwrite a newer one.
type tally struct {
	mu   sync.Mutex
	p    Progress
	repo Repository
	id   string
}

func (t *tally) add(status ResultStatus) {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch status {
	case ResultSucceeded:
		t.p.Completed++
	case ResultSkipped:
		t.p.Skipped++
	default:
		t.p.Failed++
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = t.repo.UpdateProgress(ctx, t.id, t.p) // progress is best effort; the final write is authoritative
}

func (t *tally) snapshot() Progress {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.p
}

func (s *Service) runTask(t task) {
	defer func() {
		if r := recover(); r != nil {
			s.cfg.Logger.Error("replay worker recovered from panic", "jobId", t.jobID, "panic", fmt.Sprint(r))
			s.failJob(t.jobID, len(t.items), "internal error while replaying")
		}
	}()

	bg, cancelBg := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelBg()

	if s.isShutdown() {
		s.failJob(t.jobID, len(t.items), "interrupted by shutdown")
		return
	}

	started := s.cfg.Now().UTC()
	ok, err := s.cfg.Repo.MarkJobRunning(bg, t.jobID, started)
	if err != nil {
		s.cfg.Logger.Error("could not start replay job", "jobId", t.jobID, "error", err)
		return
	}
	if !ok {
		return
	}

	ctx, cancel := context.WithCancel(s.baseCtx)
	s.mu.Lock()
	s.running[t.jobID] = cancel
	s.mu.Unlock()
	defer func() {
		cancel()
		s.mu.Lock()
		delete(s.running, t.jobID)
		delete(s.cancelled, t.jobID)
		s.mu.Unlock()
	}()

	tl := &tally{repo: s.cfg.Repo, id: t.jobID}
	var stopped atomic.Bool
	var ran int

	// canStart is checked right before each request starts; once it is false the rest of the job is skipped.
	canStart := func() bool { return ctx.Err() == nil && !stopped.Load() && !s.isShutdown() }
	run := func(it item) {
		res := s.runItem(ctx, t, it)
		tl.add(res.Status)
		if t.opts.StopOnFailure && res.Status != ResultSucceeded {
			stopped.Store(true)
		}
	}

	if t.mode == ModeConcurrent && t.concurrency > 1 {
		sem := make(chan struct{}, t.concurrency)
		var wg sync.WaitGroup
		for _, it := range t.items {
			if !canStart() {
				break
			}
			sem <- struct{}{}
			if !canStart() { // the wait for a free slot may have outlasted a cancellation or a failure
				<-sem
				break
			}
			ran++
			wg.Add(1)
			go func(it item) {
				defer wg.Done()
				defer func() { <-sem }()
				run(it)
			}(it)
		}
		wg.Wait()
	} else {
		for _, it := range t.items {
			if !canStart() {
				break
			}
			ran++
			run(it)
		}
	}

	s.mu.Lock()
	wasCancelled := s.cancelled[t.jobID]
	s.mu.Unlock()
	shutdown := s.isShutdown()

	completedAt := s.cfg.Now().UTC()
	if unstarted := len(t.items) - ran; unstarted > 0 {
		reason := "skipped because an earlier request failed (stopOnFailure)"
		switch {
		case shutdown:
			reason = "interrupted by shutdown"
		case wasCancelled:
			reason = "cancelled before it started"
		}
		if err := s.cfg.Repo.FailUnfinished(bg, t.jobID, ResultSkipped, reason, completedAt); err != nil {
			s.cfg.Logger.Error("could not skip unstarted replay results", "jobId", t.jobID, "error", err)
		}
		for i := 0; i < unstarted; i++ {
			tl.p.Skipped++
		}
	}

	p := tl.snapshot()
	status, msg := finalStatus(len(t.items), p, wasCancelled, shutdown)
	if err := s.cfg.Repo.FinishJob(bg, t.jobID, status, p, msg, completedAt); err != nil {
		s.cfg.Logger.Error("could not finish replay job", "jobId", t.jobID, "error", err)
	}
}

// runItem replays one capture and stores its result. It never panics: a crash becomes a failed result.
func (s *Service) runItem(ctx context.Context, t task, it item) (res Result) {
	started := s.cfg.Now().UTC()
	res = Result{ID: it.resultID, JobID: t.jobID, CaptureID: it.captureID, AttemptCount: 1, StartedAt: &started}
	bg, cancelBg := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelBg()
	defer func() {
		if r := recover(); r != nil {
			s.cfg.Logger.Error("replay worker recovered from panic", "jobId", t.jobID, "panic", fmt.Sprint(r))
			res.Status, res.ErrorMessage = ResultFailed, "internal error while replaying"
		}
		completedAt := s.cfg.Now().UTC()
		if res.CompletedAt == nil {
			res.CompletedAt = &completedAt
		}
		if err := s.cfg.Repo.SaveResult(bg, res); err != nil {
			s.cfg.Logger.Error("could not save replay result", "jobId", t.jobID, "error", err)
		}
	}()
	s.execute(ctx, t, it, &res)
	return res
}

// finalStatus decides how a finished job is labelled: COMPLETED when every request succeeded, FAILED when none did,
// PARTIALLY_COMPLETED in between.
func finalStatus(total int, p Progress, cancelled, shutdown bool) (JobStatus, string) {
	switch {
	case cancelled:
		return JobCancelled, ""
	case shutdown && p.Completed < total:
		return JobFailed, "interrupted by shutdown"
	case p.Completed == total:
		return JobCompleted, ""
	case p.Completed == 0:
		return JobFailed, ""
	default:
		return JobPartiallyCompleted, ""
	}
}

func (s *Service) execute(ctx context.Context, t task, it item, res *Result) {
	fail := func(status ResultStatus, msg string) {
		res.Status, res.ErrorMessage = status, msg
	}

	c, err := s.cfg.Captures.Get(ctx, it.captureID)
	if err != nil {
		fail(ResultFailed, "the capture is no longer available")
		return
	}
	env, err := s.cfg.Envs.Get(ctx, t.envID)
	if err != nil {
		fail(ResultFailed, "the environment is no longer available")
		return
	}
	if !env.Enabled {
		fail(ResultSkipped, "the environment was disabled before the replay started")
		return
	}
	auth, err := s.cfg.Creds.Resolve(env.CredentialRef)
	if err != nil {
		fail(ResultFailed, "the environment's credential reference is not available")
		return
	}

	if t.mode != ModeSingle {
		// single captures are checked when the job is created; collection members are checked as they come up
		if err := CheckMethodPolicy(c.Method, env, t.opts); err != nil {
			fail(ResultSkipped, err.Error())
			return
		}
	}
	prepared, err := Prepare(c, env, t.opts, auth, t.jobID, s.cfg.Policy)
	if err != nil {
		var skip *SkipError
		if errors.As(err, &skip) {
			fail(ResultSkipped, skip.Reason)
		} else {
			fail(ResultFailed, "the replay request could not be prepared")
		}
		return
	}

	out := s.cfg.Engine.Execute(ctx, env, prepared, t.opts)
	res.Status = out.Status
	res.TargetURL = prepared.TargetURL
	res.StatusCode = out.StatusCode
	res.ResponseHeaders = out.Headers
	res.ResponseBody = out.Body
	res.ResponseBodyOmitted = out.BodyOmitted
	res.DurationMs = out.DurationMs
	res.ErrorMessage = strings.TrimSpace(out.Error)
	started, completed := out.StartedAt, out.CompletedAt
	res.StartedAt, res.CompletedAt = &started, &completed

	if t.opts.CompareResponse {
		res.ComparisonStatus, res.Comparison = s.compare(c, *res)
	}
}

// compare never fails the replay: whatever goes wrong becomes the comparison's own status.
func (s *Service) compare(c capture.Capture, res Result) (string, json.RawMessage) {
	var rep comparator.Report
	if res.Status != ResultSucceeded {
		rep = comparator.Skipped("the replay did not get a response from the target")
	} else {
		rep = comparator.Compare(
			comparator.Response{StatusCode: c.ResponseStatus, Body: c.ResponseBody, BodyOmitted: c.ResponseBodyOmitted, DurationMs: c.DurationMs},
			comparator.Response{StatusCode: res.StatusCode, Body: res.ResponseBody, BodyOmitted: res.ResponseBodyOmitted, DurationMs: res.DurationMs},
			comparator.Options{IgnorePaths: s.cfg.IgnorePaths},
		)
	}
	raw, err := json.Marshal(rep)
	if err != nil {
		return string(comparator.Error), nil
	}
	return string(rep.Status), raw
}

// Recompare recomputes the comparison of every result of a finished job from the stored responses, using the current
// ignore paths. It sends no traffic.
func (s *Service) Recompare(ctx context.Context, jobID string) ([]Result, error) {
	job, err := s.cfg.Repo.GetJob(ctx, jobID)
	if err != nil {
		return nil, err
	}
	if !job.Status.Terminal() {
		return nil, ErrNotFinished
	}
	results, err := s.cfg.Repo.ListResults(ctx, jobID)
	if err != nil {
		return nil, err
	}
	for i := range results {
		res := &results[i]
		c, err := s.cfg.Captures.Get(ctx, res.CaptureID)
		if err != nil {
			rep := comparator.Report{Status: comparator.Error, Reason: "the original capture is no longer available", Differences: []comparator.Difference{}}
			raw, _ := json.Marshal(rep)
			res.ComparisonStatus, res.Comparison = string(rep.Status), raw
		} else {
			res.ComparisonStatus, res.Comparison = s.compare(c, *res)
		}
		if err := s.cfg.Repo.SaveComparison(ctx, res.ID, res.ComparisonStatus, res.Comparison); err != nil {
			return nil, err
		}
	}
	return results, nil
}
