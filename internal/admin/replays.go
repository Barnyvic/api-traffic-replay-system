package admin

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/collection"
	"github.com/Barnyvic/api-traffic-replay-system/internal/environment"
	"github.com/Barnyvic/api-traffic-replay-system/internal/replay"
)

const (
	ReplayIDPrefix = "rpl_"
	ResultIDPrefix = "res_"
)

type ReplayService interface {
	Create(ctx context.Context, in replay.CreateInput) (replay.Job, error)
	Get(ctx context.Context, id string) (replay.Job, error)
	List(ctx context.Context, f replay.JobFilter) (replay.JobPage, error)
	Results(ctx context.Context, jobID string) ([]replay.Result, error)
	Cancel(ctx context.Context, id string) (replay.Job, error)
	Recompare(ctx context.Context, jobID string) ([]replay.Result, error)
}

type replayView struct {
	ID            string           `json:"id"`
	CaptureID     string           `json:"captureId,omitempty"`
	EnvironmentID string           `json:"environmentId"`
	Status        replay.JobStatus `json:"status"`
	Concurrency   int              `json:"concurrency"`
	Total         int              `json:"totalRequests"`
	Completed     int              `json:"completedRequests"`
	Failed        int              `json:"failedRequests"`
	Skipped       int              `json:"skippedRequests"`
	Mode          replay.JobMode   `json:"mode"`
	// OrderingGuaranteed is false for CONCURRENT jobs: requests start in capture order but may run and finish in any order.
	OrderingGuaranteed bool            `json:"orderingGuaranteed"`
	CollectionID       string          `json:"collectionId,omitempty"`
	Progress           progressView    `json:"progress"`
	Options            json.RawMessage `json:"options,omitempty"`
	ErrorMessage       string          `json:"errorMessage,omitempty"`
	StartedAt          *time.Time      `json:"startedAt,omitempty"`
	CompletedAt        *time.Time      `json:"completedAt,omitempty"`
	CreatedAt          time.Time       `json:"createdAt"`
}

type progressView struct {
	Total     int `json:"total"`
	Done      int `json:"done"` // succeeded + failed + skipped
	Remaining int `json:"remaining"`
	Percent   int `json:"percent"`
}

func viewProgress(j replay.Job) progressView {
	done := j.Completed + j.Failed + j.Skipped
	if done > j.Total {
		done = j.Total
	}
	p := progressView{Total: j.Total, Done: done, Remaining: j.Total - done}
	switch {
	case j.Total > 0:
		p.Percent = done * 100 / j.Total
	case j.Status.Terminal():
		p.Percent = 100
	}
	return p
}

func viewReplay(j replay.Job, captureID string) replayView {
	v := replayView{
		ID: ReplayIDPrefix + j.ID, EnvironmentID: EnvironmentIDPrefix + j.EnvironmentID, Status: j.Status,
		Concurrency: j.Concurrency, Total: j.Total, Completed: j.Completed, Failed: j.Failed, Skipped: j.Skipped,
		Mode: j.Mode, OrderingGuaranteed: j.Mode.OrderingGuaranteed(), Progress: viewProgress(j), Options: j.Options,
		ErrorMessage: j.ErrorMessage, StartedAt: j.StartedAt, CompletedAt: j.CompletedAt, CreatedAt: j.CreatedAt,
	}
	if captureID != "" {
		v.CaptureID = IDPrefix + captureID
	}
	if j.CollectionID != "" {
		v.CollectionID = CollectionIDPrefix + j.CollectionID
	}
	return v
}

type resultView struct {
	ID                  string              `json:"id"`
	ReplayID            string              `json:"replayId"`
	CaptureID           string              `json:"captureId"`
	Position            int                 `json:"position"`
	Status              replay.ResultStatus `json:"status"`
	TargetURL           string              `json:"targetUrl,omitempty"`
	StatusCode          int                 `json:"statusCode,omitempty"`
	ResponseHeaders     map[string][]string `json:"responseHeaders,omitempty"`
	ResponseBody        json.RawMessage     `json:"responseBody,omitempty"`
	ResponseBodyOmitted string              `json:"responseBodyOmitted,omitempty"`
	DurationMs          int64               `json:"durationMs"`
	ComparisonStatus    string              `json:"comparisonStatus,omitempty"`
	ErrorMessage        string              `json:"errorMessage,omitempty"`
	AttemptCount        int                 `json:"attemptCount"`
	StartedAt           *time.Time          `json:"startedAt,omitempty"`
	CompletedAt         *time.Time          `json:"completedAt,omitempty"`
}

func viewResult(r replay.Result) resultView {
	return resultView{
		ID: ResultIDPrefix + r.ID, ReplayID: ReplayIDPrefix + r.JobID, CaptureID: IDPrefix + r.CaptureID, Position: r.Position, Status: r.Status,
		TargetURL: r.TargetURL, StatusCode: r.StatusCode, ResponseHeaders: r.ResponseHeaders, ResponseBody: r.ResponseBody,
		ResponseBodyOmitted: r.ResponseBodyOmitted, DurationMs: r.DurationMs, ComparisonStatus: r.ComparisonStatus, ErrorMessage: r.ErrorMessage,
		AttemptCount: r.AttemptCount, StartedAt: r.StartedAt, CompletedAt: r.CompletedAt,
	}
}

type createReplayRequest struct {
	CaptureID     string         `json:"captureId"`
	CollectionID  string         `json:"collectionId"`
	EnvironmentID string         `json:"environmentId"`
	Options       replay.Options `json:"options"`
	Mode          replay.JobMode `json:"mode"`
	Concurrency   int            `json:"concurrency"`
}

func (a *API) createReplay(w http.ResponseWriter, r *http.Request) {
	var req createReplayRequest
	if !decodeBody(w, r, &req) {
		return
	}
	if req.EnvironmentID == "" || (req.CaptureID == "") == (req.CollectionID == "") {
		writeError(w, http.StatusBadRequest, "invalid_request", "environmentId and exactly one of captureId or collectionId are required")
		return
	}
	if req.CaptureID != "" && (req.Mode != "" || req.Concurrency != 0) {
		writeError(w, http.StatusBadRequest, "invalid_request", "mode and concurrency only apply when replaying a collection")
		return
	}
	req.Mode = replay.JobMode(strings.ToUpper(string(req.Mode)))
	captureID := ""
	if req.CaptureID != "" {
		captureID = ParseID(req.CaptureID)
	}

	job, err := a.replays.Create(r.Context(), replay.CreateInput{
		CaptureID: captureID, CollectionID: stripPrefix(req.CollectionID, CollectionIDPrefix),
		EnvironmentID: stripPrefix(req.EnvironmentID, EnvironmentIDPrefix), Options: req.Options,
		Mode: req.Mode, Concurrency: req.Concurrency,
	})
	if err != nil {
		a.replayError(w, r, err)
		return
	}
	writeJSON(w, http.StatusAccepted, viewReplay(job, captureID))
}

func (a *API) listReplays(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := replay.JobFilter{
		EnvironmentID: stripPrefix(q.Get("environmentId"), EnvironmentIDPrefix),
		CollectionID:  stripPrefix(q.Get("collectionId"), CollectionIDPrefix),
		Cursor:        q.Get("cursor"),
	}
	if v := q.Get("status"); v != "" {
		f.Status = replay.JobStatus(v)
		switch f.Status {
		case replay.JobQueued, replay.JobRunning, replay.JobCompleted, replay.JobPartiallyCompleted, replay.JobFailed, replay.JobCancelled:
		default:
			writeError(w, http.StatusBadRequest, "invalid_request", "status is not a replay job status")
			return
		}
	}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 200 {
			writeError(w, http.StatusBadRequest, "invalid_request", "limit must be between 1 and 200")
			return
		}
		f.Limit = n
	}

	page, err := a.replays.List(r.Context(), f)
	if err != nil {
		if errors.Is(err, capture.ErrInvalidCursor) {
			writeError(w, http.StatusBadRequest, "invalid_request", "cursor is not valid")
			return
		}
		a.internalError(w, r, err)
		return
	}
	items := make([]replayView, len(page.Items))
	for i, j := range page.Items {
		items[i] = viewReplay(j, "")
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "nextCursor": page.NextCursor})
}

func (a *API) getReplay(w http.ResponseWriter, r *http.Request) {
	job, err := a.replays.Get(r.Context(), stripPrefix(r.PathValue("id"), ReplayIDPrefix))
	if err != nil {
		a.replayError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, viewReplay(job, ""))
}

func (a *API) cancelReplay(w http.ResponseWriter, r *http.Request) {
	job, err := a.replays.Cancel(r.Context(), stripPrefix(r.PathValue("id"), ReplayIDPrefix))
	if err != nil {
		a.replayError(w, r, err)
		return
	}
	writeJSON(w, http.StatusAccepted, viewReplay(job, ""))
}

func (a *API) replayResults(w http.ResponseWriter, r *http.Request) {
	results, err := a.replays.Results(r.Context(), stripPrefix(r.PathValue("id"), ReplayIDPrefix))
	if err != nil {
		a.replayError(w, r, err)
		return
	}
	items := make([]resultView, len(results))
	for i, res := range results {
		items[i] = viewResult(res)
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

type comparisonItem struct {
	ResultID   string          `json:"resultId"`
	CaptureID  string          `json:"captureId"`
	Status     string          `json:"status"`
	Comparison json.RawMessage `json:"comparison,omitempty"`
}

// comparisonView builds the machine-readable report for a job. "NOT_COMPARED" counts results whose replay was run
// without compareResponse and never recomputed.
func comparisonView(jobID string, results []replay.Result) map[string]any {
	summary := map[string]int{"MATCH": 0, "MISMATCH": 0, "NOT_COMPARABLE": 0, "ERROR": 0, "NOT_COMPARED": 0}
	items := make([]comparisonItem, len(results))
	for i, res := range results {
		status := res.ComparisonStatus
		if status == "" {
			status = "NOT_COMPARED"
		}
		summary[status]++
		items[i] = comparisonItem{ResultID: ResultIDPrefix + res.ID, CaptureID: IDPrefix + res.CaptureID, Status: status, Comparison: res.Comparison}
	}
	return map[string]any{"replayId": ReplayIDPrefix + jobID, "summary": summary, "results": items}
}

func (a *API) getComparison(w http.ResponseWriter, r *http.Request) {
	id := stripPrefix(r.PathValue("id"), ReplayIDPrefix)
	results, err := a.replays.Results(r.Context(), id)
	if err != nil {
		a.replayError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, comparisonView(id, results))
}

// recompare recomputes the report from the stored responses with the current ignore paths; no traffic is sent.
func (a *API) recompare(w http.ResponseWriter, r *http.Request) {
	id := stripPrefix(r.PathValue("id"), ReplayIDPrefix)
	results, err := a.replays.Recompare(r.Context(), id)
	if err != nil {
		a.replayError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, comparisonView(id, results))
}

func (a *API) replayError(w http.ResponseWriter, r *http.Request, err error) {
	var (
		oe *replay.OptionsError
		pe *replay.PolicyError
	)
	switch {
	case errors.As(err, &oe):
		writeErrorDetails(w, http.StatusBadRequest, "invalid_request", "the replay options are not valid", oe.Problems)
	case errors.As(err, &pe):
		writeError(w, http.StatusUnprocessableEntity, "policy_violation", pe.Reason)
	case errors.Is(err, capture.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", "capture not found")
	case errors.Is(err, environment.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", "environment not found")
	case errors.Is(err, replay.ErrJobNotFound):
		writeError(w, http.StatusNotFound, "not_found", "replay job not found")
	case errors.Is(err, replay.ErrEnvironmentDisabled):
		writeError(w, http.StatusConflict, "environment_disabled", "the environment is disabled for replay")
	case errors.Is(err, replay.ErrCredentialMissing):
		writeError(w, http.StatusUnprocessableEntity, "credential_unavailable", "the environment's credential reference is not available on this deployment")
	case errors.Is(err, collection.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", "collection not found")
	case errors.Is(err, replay.ErrEmptyCollection):
		writeError(w, http.StatusUnprocessableEntity, "collection_empty", "the collection has no captures to replay")
	case errors.Is(err, replay.ErrCollectionsDisabled):
		writeError(w, http.StatusNotImplemented, "not_implemented", "collection replay is not available on this deployment")
	case errors.Is(err, replay.ErrNotFinished):
		writeError(w, http.StatusConflict, "conflict", "the replay job has not finished yet")
	case errors.Is(err, replay.ErrAlreadyFinished):
		writeError(w, http.StatusConflict, "conflict", "the replay job has already finished")
	case errors.Is(err, replay.ErrQueueFull):
		w.Header().Set("Retry-After", "5")
		writeError(w, http.StatusTooManyRequests, "queue_full", "too many replays are queued; try again shortly")
	case errors.Is(err, replay.ErrClosed):
		writeError(w, http.StatusServiceUnavailable, "shutting_down", "the service is shutting down")
	case errors.Is(err, capture.ErrInvalidCursor):
		writeError(w, http.StatusBadRequest, "invalid_request", "cursor is not valid")
	default:
		a.internalError(w, r, err)
	}
}
