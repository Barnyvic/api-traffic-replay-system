package replay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/environment"
	"github.com/Barnyvic/api-traffic-replay-system/internal/sanitization"
)

type EnvironmentReader interface {
	Get(ctx context.Context, id string) (environment.Environment, error)
}

type ServiceConfig struct {
	Repo      Repository
	Envs      EnvironmentReader
	Captures  capture.Reader
	Creds     environment.CredentialResolver
	Engine    *Engine
	Policy    *sanitization.Policy
	Logger    *slog.Logger
	Workers   int
	QueueSize int

	NewID func() string
	Now   func() time.Time
}

type CreateInput struct {
	CaptureID     string
	EnvironmentID string
	Options       Options
}

type task struct {
	jobID, resultID, captureID, envID string
	opts                              Options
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
	if err := in.Options.Validate(s.cfg.Policy); err != nil {
		return Job{}, err
	}
	c, err := s.cfg.Captures.Get(ctx, in.CaptureID)
	if err != nil {
		return Job{}, err
	}
	env, err := s.cfg.Envs.Get(ctx, in.EnvironmentID)
	if err != nil {
		return Job{}, err
	}
	if !env.Enabled {
		return Job{}, ErrEnvironmentDisabled
	}
	method := c.Method
	if in.Options.MethodOverride != "" {
		method = in.Options.MethodOverride
	}
	if err := CheckMethodPolicy(method, env, in.Options); err != nil {
		return Job{}, err
	}
	if _, err := s.cfg.Creds.Resolve(env.CredentialRef); err != nil {
		return Job{}, fmt.Errorf("%w: %s", ErrCredentialMissing, err)
	}

	stored, err := s.sanitisedOptions(in.Options)
	if err != nil {
		return Job{}, err
	}
	now := s.cfg.Now().UTC()
	job := Job{
		ID: s.cfg.NewID(), EnvironmentID: env.ID, Status: JobQueued, Concurrency: 1, Total: 1,
		Options: stored, CreatedAt: now,
	}
	result := Result{ID: s.cfg.NewID(), JobID: job.ID, CaptureID: c.ID, Status: ResultPending, CreatedAt: now}
	if err := s.cfg.Repo.CreateJob(ctx, job, []Result{result}); err != nil {
		return Job{}, err
	}

	if err := s.enqueue(task{jobID: job.ID, resultID: result.ID, captureID: c.ID, envID: env.ID, opts: in.Options}); err != nil {
		s.failJob(job.ID, result, err.Error())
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

func (s *Service) failJob(jobID string, res Result, reason string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	now := s.cfg.Now().UTC()
	res.Status, res.ErrorMessage, res.CompletedAt = ResultFailed, reason, &now
	if err := s.cfg.Repo.SaveResult(ctx, res); err != nil {
		s.cfg.Logger.Error("could not save failed replay result", "jobId", jobID, "error", err)
	}
	if err := s.cfg.Repo.FinishJob(ctx, jobID, JobFailed, 0, 1, reason, now); err != nil {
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
		if err := s.cfg.Repo.FinishJob(ctx, id, JobCancelled, job.Completed, job.Failed, "", s.cfg.Now().UTC()); err != nil {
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

func (s *Service) runTask(t task) {
	defer func() {
		if r := recover(); r != nil {
			s.cfg.Logger.Error("replay worker recovered from panic", "jobId", t.jobID, "panic", fmt.Sprint(r))
			s.failJob(t.jobID, Result{ID: t.resultID, JobID: t.jobID, CaptureID: t.captureID, AttemptCount: 1}, "internal error while replaying")
		}
	}()

	bg, cancelBg := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelBg()

	if s.isShutdown() {
		s.failJob(t.jobID, Result{ID: t.resultID, JobID: t.jobID, CaptureID: t.captureID}, "interrupted by shutdown")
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

	res := Result{ID: t.resultID, JobID: t.jobID, CaptureID: t.captureID, AttemptCount: 1, StartedAt: &started}
	s.execute(ctx, t, &res)

	s.mu.Lock()
	wasCancelled := s.cancelled[t.jobID]
	s.mu.Unlock()

	status, completed, failed, msg := finalStatus(res, wasCancelled, s.isShutdown())
	completedAt := s.cfg.Now().UTC()
	if res.CompletedAt == nil {
		res.CompletedAt = &completedAt
	}
	if err := s.cfg.Repo.SaveResult(bg, res); err != nil {
		s.cfg.Logger.Error("could not save replay result", "jobId", t.jobID, "error", err)
	}
	if err := s.cfg.Repo.FinishJob(bg, t.jobID, status, completed, failed, msg, completedAt); err != nil {
		s.cfg.Logger.Error("could not finish replay job", "jobId", t.jobID, "error", err)
	}
}

func finalStatus(res Result, cancelled, shutdown bool) (JobStatus, int, int, string) {
	completed, failed := 0, 0
	if res.Status == ResultSucceeded {
		completed = 1
	} else {
		failed = 1
	}
	switch {
	case cancelled:
		return JobCancelled, completed, failed, ""
	case shutdown && res.Status != ResultSucceeded:
		return JobFailed, completed, failed, "interrupted by shutdown"
	case res.Status == ResultSucceeded:
		return JobCompleted, completed, failed, ""
	default:
		return JobFailed, completed, failed, ""
	}
}

func (s *Service) execute(ctx context.Context, t task, res *Result) {
	fail := func(status ResultStatus, msg string) {
		res.Status, res.ErrorMessage = status, msg
	}

	c, err := s.cfg.Captures.Get(ctx, t.captureID)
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
}
