package replay

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

type JobStatus string

const (
	JobQueued             JobStatus = "QUEUED"
	JobRunning            JobStatus = "RUNNING"
	JobCompleted          JobStatus = "COMPLETED"
	JobPartiallyCompleted JobStatus = "PARTIALLY_COMPLETED"
	JobFailed             JobStatus = "FAILED"
	JobCancelled          JobStatus = "CANCELLED"
)

func (s JobStatus) Terminal() bool {
	return s == JobCompleted || s == JobPartiallyCompleted || s == JobFailed || s == JobCancelled
}

type ResultStatus string

const (
	ResultPending   ResultStatus = "PENDING"
	ResultRunning   ResultStatus = "RUNNING"
	ResultSucceeded ResultStatus = "SUCCEEDED"
	ResultFailed    ResultStatus = "FAILED"
	ResultTimedOut  ResultStatus = "TIMED_OUT"
	ResultSkipped   ResultStatus = "SKIPPED"
)

var (
	ErrJobNotFound         = errors.New("replay job not found")
	ErrAlreadyFinished     = errors.New("replay job has already finished")
	ErrEnvironmentDisabled = errors.New("environment is disabled for replay")
	ErrCredentialMissing   = errors.New("the environment's credential reference is not available")
	ErrQueueFull           = errors.New("replay queue is full")
	ErrClosed              = errors.New("replay runner is shutting down")
	ErrNotFinished         = errors.New("replay job has not finished yet")
)

type Job struct {
	ID            string          `json:"id"`
	EnvironmentID string          `json:"environmentId"`
	Status        JobStatus       `json:"status"`
	Concurrency   int             `json:"concurrency"`
	Total         int             `json:"totalRequests"`
	Completed     int             `json:"completedRequests"`
	Failed        int             `json:"failedRequests"`
	Options       json.RawMessage `json:"options,omitempty"`
	ErrorMessage  string          `json:"errorMessage,omitempty"`
	StartedAt     *time.Time      `json:"startedAt,omitempty"`
	CompletedAt   *time.Time      `json:"completedAt,omitempty"`
	CreatedAt     time.Time       `json:"createdAt"`
}

type Result struct {
	ID                  string              `json:"id"`
	JobID               string              `json:"replayJobId"`
	CaptureID           string              `json:"captureId"`
	Status              ResultStatus        `json:"status"`
	TargetURL           string              `json:"targetUrl,omitempty"`
	StatusCode          int                 `json:"statusCode,omitempty"`
	ResponseHeaders     map[string][]string `json:"responseHeaders,omitempty"`
	ResponseBody        json.RawMessage     `json:"responseBody,omitempty"`
	ResponseBodyOmitted string              `json:"responseBodyOmitted,omitempty"`
	DurationMs          int64               `json:"durationMs,omitempty"`
	ComparisonStatus    string              `json:"comparisonStatus,omitempty"`
	Comparison          json.RawMessage     `json:"comparison,omitempty"`
	ErrorMessage        string              `json:"errorMessage,omitempty"`
	AttemptCount        int                 `json:"attemptCount"`
	StartedAt           *time.Time          `json:"startedAt,omitempty"`
	CompletedAt         *time.Time          `json:"completedAt,omitempty"`
	CreatedAt           time.Time           `json:"createdAt"`
}

type JobFilter struct {
	Status        JobStatus
	EnvironmentID string
	Limit         int
	Cursor        string
}

type JobPage struct {
	Items      []Job
	NextCursor string
}

type Repository interface {
	CreateJob(ctx context.Context, job Job, results []Result) error
	GetJob(ctx context.Context, id string) (Job, error)
	ListJobs(ctx context.Context, f JobFilter) (JobPage, error)
	ListResults(ctx context.Context, jobID string) ([]Result, error)

	MarkJobRunning(ctx context.Context, id string, at time.Time) (bool, error)
	SaveResult(ctx context.Context, r Result) error
	// SaveComparison replaces the stored comparison of one result; used when a comparison is recomputed.
	SaveComparison(ctx context.Context, resultID, status string, report json.RawMessage) error
	FinishJob(ctx context.Context, id string, status JobStatus, completed, failed int, errMsg string, at time.Time) error
	CancelQueued(ctx context.Context, id string, at time.Time) (bool, error)
	FailInterrupted(ctx context.Context, at time.Time) (int, error)
}
