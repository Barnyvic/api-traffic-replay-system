package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/replay"
)

type ReplayRepo struct{ pool *pgxpool.Pool }

func NewReplayRepo(pool *pgxpool.Pool) *ReplayRepo { return &ReplayRepo{pool: pool} }

const jobColumns = `id, environment_id, status, concurrency, total_requests, completed_requests, failed_requests,
	skipped_requests, collection_id, mode, options, error_message, started_at, completed_at, created_at`

const resultColumns = `id, replay_job_id, capture_id, status, target_url, status_code, response_headers, response_body,
	response_body_omitted, duration_ms, comparison_status, differences, error_message, attempt_count, started_at, completed_at, created_at, position`

func (r *ReplayRepo) CreateJob(ctx context.Context, job replay.Job, results []replay.Result) error {
	if job.Mode == "" {
		job.Mode = replay.ModeSingle
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx)

	_, err = tx.Exec(ctx, `
		INSERT INTO replay_jobs (id, environment_id, status, concurrency, total_requests, completed_requests,
		                         failed_requests, collection_id, mode, options, created_at)
		VALUES ($1,$2,$3,$4,$5,0,0,$6,$7,$8,$9)`,
		job.ID, job.EnvironmentID, string(job.Status), job.Concurrency, job.Total, nullIfEmpty(job.CollectionID),
		string(job.Mode), nullableJSON(job.Options), job.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert replay job: %w", err)
	}
	for _, res := range results {
		_, err = tx.Exec(ctx, `
			INSERT INTO replay_results (id, replay_job_id, capture_id, position, status, attempt_count, created_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7)`,
			res.ID, job.ID, res.CaptureID, res.Position, string(res.Status), res.AttemptCount, res.CreatedAt)
		if err != nil {
			return fmt.Errorf("insert replay result: %w", err)
		}
	}
	return tx.Commit(ctx)
}

func (r *ReplayRepo) GetJob(ctx context.Context, id string) (replay.Job, error) {
	if !capture.IsValidID(id) {
		return replay.Job{}, replay.ErrJobNotFound
	}
	j, err := scanJob(r.pool.QueryRow(ctx, `SELECT `+jobColumns+` FROM replay_jobs WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return replay.Job{}, replay.ErrJobNotFound
	}
	return j, err
}

func (r *ReplayRepo) ListJobs(ctx context.Context, f replay.JobFilter) (replay.JobPage, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = defaultLimit
	}
	if limit > maxLimit {
		limit = maxLimit
	}

	var (
		where []string
		args  []any
	)
	add := func(cond string, v any) {
		args = append(args, v)
		where = append(where, fmt.Sprintf(cond, len(args)))
	}
	if f.Status != "" {
		add("status = $%d", string(f.Status))
	}
	if f.EnvironmentID != "" {
		if !capture.IsValidID(f.EnvironmentID) {
			return replay.JobPage{Items: []replay.Job{}}, nil
		}
		add("environment_id = $%d", f.EnvironmentID)
	}
	if f.CollectionID != "" {
		if !capture.IsValidID(f.CollectionID) {
			return replay.JobPage{Items: []replay.Job{}}, nil
		}
		add("collection_id = $%d", f.CollectionID)
	}
	if f.Cursor != "" {
		at, id, err := decodeCursor(f.Cursor)
		if err != nil {
			return replay.JobPage{}, err
		}
		args = append(args, at, id)
		where = append(where, fmt.Sprintf("(created_at, id) < ($%d, $%d)", len(args)-1, len(args)))
	}

	query := `SELECT ` + jobColumns + ` FROM replay_jobs`
	if len(where) > 0 {
		query += ` WHERE ` + strings.Join(where, " AND ")
	}
	args = append(args, limit+1)
	query += fmt.Sprintf(` ORDER BY created_at DESC, id DESC LIMIT $%d`, len(args))

	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return replay.JobPage{}, fmt.Errorf("list replay jobs: %w", err)
	}
	defer rows.Close()

	items := make([]replay.Job, 0, limit)
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return replay.JobPage{}, err
		}
		items = append(items, j)
	}
	if err := rows.Err(); err != nil {
		return replay.JobPage{}, err
	}

	page := replay.JobPage{Items: items}
	if len(items) > limit {
		page.Items = items[:limit]
		last := page.Items[limit-1]
		page.NextCursor = encodeCursor(last.CreatedAt, last.ID)
	}
	return page, nil
}

func (r *ReplayRepo) ListResults(ctx context.Context, jobID string) ([]replay.Result, error) {
	if !capture.IsValidID(jobID) {
		return []replay.Result{}, nil
	}
	rows, err := r.pool.Query(ctx, `SELECT `+resultColumns+` FROM replay_results WHERE replay_job_id = $1 ORDER BY position, created_at, id`, jobID)
	if err != nil {
		return nil, fmt.Errorf("list replay results: %w", err)
	}
	defer rows.Close()
	out := []replay.Result{}
	for rows.Next() {
		res, err := scanResult(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, res)
	}
	return out, rows.Err()
}

func (r *ReplayRepo) MarkJobRunning(ctx context.Context, id string, at time.Time) (bool, error) {
	tag, err := r.pool.Exec(ctx, `UPDATE replay_jobs SET status='RUNNING', started_at=$2 WHERE id=$1 AND status='QUEUED'`, id, at)
	if err != nil {
		return false, fmt.Errorf("mark job running: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

func (r *ReplayRepo) SaveResult(ctx context.Context, res replay.Result) error {
	headers, err := json.Marshal(res.ResponseHeaders)
	if err != nil {
		return fmt.Errorf("encode response headers: %w", err)
	}
	if res.ResponseHeaders == nil {
		headers = nil
	}
	_, err = r.pool.Exec(ctx, `
		UPDATE replay_results SET status=$2, target_url=$3, status_code=$4, response_headers=$5, response_body=$6,
		       response_body_omitted=$7, duration_ms=$8, error_message=$9, attempt_count=$10, started_at=$11, completed_at=$12,
		       comparison_status=$13, differences=$14
		WHERE id=$1`,
		res.ID, string(res.Status), nullIfEmpty(res.TargetURL), nullIfZero(res.StatusCode), nullableBytes(headers),
		nullableJSON(res.ResponseBody), nullIfEmpty(res.ResponseBodyOmitted), res.DurationMs, nullIfEmpty(res.ErrorMessage),
		res.AttemptCount, res.StartedAt, res.CompletedAt, nullIfEmpty(res.ComparisonStatus), nullableJSON(res.Comparison))
	if err != nil {
		return fmt.Errorf("save replay result: %w", err)
	}
	return nil
}

func (r *ReplayRepo) SaveComparison(ctx context.Context, resultID, status string, report json.RawMessage) error {
	_, err := r.pool.Exec(ctx, `UPDATE replay_results SET comparison_status=$2, differences=$3 WHERE id=$1`,
		resultID, nullIfEmpty(status), nullableJSON(report))
	if err != nil {
		return fmt.Errorf("save comparison: %w", err)
	}
	return nil
}

func (r *ReplayRepo) UpdateProgress(ctx context.Context, id string, p replay.Progress) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE replay_jobs SET completed_requests=$2, failed_requests=$3, skipped_requests=$4
		WHERE id=$1 AND status = 'RUNNING'`, id, p.Completed, p.Failed, p.Skipped)
	if err != nil {
		return fmt.Errorf("update progress: %w", err)
	}
	return nil
}

func (r *ReplayRepo) FinishJob(ctx context.Context, id string, status replay.JobStatus, p replay.Progress, errMsg string, at time.Time) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE replay_jobs SET status=$2, completed_requests=$3, failed_requests=$4, skipped_requests=$5, error_message=$6, completed_at=$7
		WHERE id=$1 AND status IN ('QUEUED','RUNNING')`,
		id, string(status), p.Completed, p.Failed, p.Skipped, nullIfEmpty(errMsg), at)
	if err != nil {
		return fmt.Errorf("finish job: %w", err)
	}
	return nil
}

func (r *ReplayRepo) FailUnfinished(ctx context.Context, jobID string, status replay.ResultStatus, msg string, at time.Time) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE replay_results SET status=$2, error_message=$3, completed_at=$4
		WHERE replay_job_id=$1 AND status IN ('PENDING','RUNNING')`, jobID, string(status), nullIfEmpty(msg), at)
	if err != nil {
		return fmt.Errorf("close unfinished results: %w", err)
	}
	return nil
}

func (r *ReplayRepo) CancelQueued(ctx context.Context, id string, at time.Time) (bool, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx, `UPDATE replay_jobs SET status='CANCELLED', completed_at=$2, skipped_requests=total_requests WHERE id=$1 AND status='QUEUED'`, id, at)
	if err != nil {
		return false, fmt.Errorf("cancel job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	if _, err := tx.Exec(ctx, `UPDATE replay_results SET status='SKIPPED', error_message='cancelled before it started', completed_at=$2
		WHERE replay_job_id=$1 AND status='PENDING'`, id, at); err != nil {
		return false, fmt.Errorf("skip results: %w", err)
	}
	return true, tx.Commit(ctx)
}

func (r *ReplayRepo) FailInterrupted(ctx context.Context, at time.Time) (int, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `
		UPDATE replay_results SET status='FAILED', error_message='interrupted by a restart', completed_at=$1
		WHERE status IN ('PENDING','RUNNING')
		  AND replay_job_id IN (SELECT id FROM replay_jobs WHERE status IN ('QUEUED','RUNNING'))`, at); err != nil {
		return 0, fmt.Errorf("fail interrupted results: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		UPDATE replay_jobs SET status='FAILED', error_message='interrupted by a restart', completed_at=$1
		WHERE status IN ('QUEUED','RUNNING')`, at)
	if err != nil {
		return 0, fmt.Errorf("fail interrupted jobs: %w", err)
	}
	return int(tag.RowsAffected()), tx.Commit(ctx)
}

func scanJob(row pgx.Row) (replay.Job, error) {
	var (
		j       replay.Job
		status  string
		mode    string
		colID   *string
		options []byte
		errMsg  *string
	)
	if err := row.Scan(&j.ID, &j.EnvironmentID, &status, &j.Concurrency, &j.Total, &j.Completed, &j.Failed,
		&j.Skipped, &colID, &mode, &options, &errMsg, &j.StartedAt, &j.CompletedAt, &j.CreatedAt); err != nil {
		return replay.Job{}, err
	}
	j.Status = replay.JobStatus(status)
	j.Mode, j.CollectionID = replay.JobMode(mode), deref(colID)
	j.ErrorMessage = deref(errMsg)
	if len(options) > 0 {
		j.Options = json.RawMessage(options)
	}
	j.CreatedAt = j.CreatedAt.UTC()
	j.StartedAt, j.CompletedAt = utcPtr(j.StartedAt), utcPtr(j.CompletedAt)
	return j, nil
}

func scanResult(row pgx.Row) (replay.Result, error) {
	var (
		res                        replay.Result
		status                     string
		targetURL, omitted, errMsg *string
		cmpStatus                  *string
		differences                []byte
		statusCode                 *int
		headers, body              []byte
		duration                   *int64
	)
	if err := row.Scan(&res.ID, &res.JobID, &res.CaptureID, &status, &targetURL, &statusCode, &headers, &body,
		&omitted, &duration, &cmpStatus, &differences, &errMsg, &res.AttemptCount, &res.StartedAt, &res.CompletedAt, &res.CreatedAt, &res.Position); err != nil {
		return replay.Result{}, err
	}
	res.Status = replay.ResultStatus(status)
	res.TargetURL, res.ResponseBodyOmitted, res.ErrorMessage = deref(targetURL), deref(omitted), deref(errMsg)
	if statusCode != nil {
		res.StatusCode = *statusCode
	}
	if duration != nil {
		res.DurationMs = *duration
	}
	if len(headers) > 0 {
		if err := json.Unmarshal(headers, &res.ResponseHeaders); err != nil {
			return replay.Result{}, fmt.Errorf("decode response headers: %w", err)
		}
	}
	if len(body) > 0 {
		res.ResponseBody = json.RawMessage(body)
	}
	res.ComparisonStatus = deref(cmpStatus)
	if len(differences) > 0 {
		res.Comparison = json.RawMessage(differences)
	}
	res.CreatedAt = res.CreatedAt.UTC()
	res.StartedAt, res.CompletedAt = utcPtr(res.StartedAt), utcPtr(res.CompletedAt)
	return res, nil
}

func utcPtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

func nullIfZero(n int) any {
	if n == 0 {
		return nil
	}
	return n
}

func nullableBytes(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return b
}
