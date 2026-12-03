package storage

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
)

const (
	defaultLimit = 50
	maxLimit     = 200
)

type CaptureRepo struct {
	pool *pgxpool.Pool
}

func NewCaptureRepo(pool *pgxpool.Pool) *CaptureRepo { return &CaptureRepo{pool: pool} }

const captureColumns = `id, service_name, environment, method, url, path, request_id,
	request_headers, request_body, request_body_omitted,
	response_status, response_headers, response_body, response_body_omitted,
	duration_ms, redaction_version, redacted, body_truncated, created_at`

func (r *CaptureRepo) Save(ctx context.Context, c capture.Capture) error {
	reqHeaders, err := json.Marshal(c.RequestHeaders)
	if err != nil {
		return fmt.Errorf("encode request headers: %w", err)
	}
	respHeaders, err := json.Marshal(c.ResponseHeaders)
	if err != nil {
		return fmt.Errorf("encode response headers: %w", err)
	}

	_, err = r.pool.Exec(ctx, `
		INSERT INTO captures (`+captureColumns+`)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19)`,
		c.ID, c.ServiceName, c.Environment, c.Method, c.URL, c.Path, nullIfEmpty(c.RequestID),
		reqHeaders, nullableJSON(c.RequestBody), nullIfEmpty(c.RequestBodyOmitted),
		c.ResponseStatus, respHeaders, nullableJSON(c.ResponseBody), nullIfEmpty(c.ResponseBodyOmitted),
		c.DurationMs, c.RedactionVersion, c.Redacted, c.BodyTruncated, c.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("insert capture: %w", err)
	}
	return nil
}

func (r *CaptureRepo) Get(ctx context.Context, id string) (capture.Capture, error) {
	if !capture.IsValidID(id) {
		return capture.Capture{}, capture.ErrNotFound
	}
	row := r.pool.QueryRow(ctx, `SELECT `+captureColumns+` FROM captures WHERE id = $1`, id)
	c, err := scanCapture(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return capture.Capture{}, capture.ErrNotFound
	}
	return c, err
}

func (r *CaptureRepo) Delete(ctx context.Context, id string) error {
	if !capture.IsValidID(id) {
		return capture.ErrNotFound
	}
	tag, err := r.pool.Exec(ctx, `DELETE FROM captures WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete capture: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return capture.ErrNotFound
	}
	return nil
}

func (r *CaptureRepo) List(ctx context.Context, f capture.ListFilter) (capture.Page, error) {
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

	if f.ServiceName != "" {
		add("service_name = $%d", f.ServiceName)
	}
	if f.Environment != "" {
		add("environment = $%d", f.Environment)
	}
	if f.Method != "" {
		add("method = $%d", strings.ToUpper(f.Method))
	}
	if f.Path != "" {
		if prefix, ok := strings.CutSuffix(f.Path, "*"); ok {
			add("path LIKE $%d", escapeLike(prefix)+"%")
		} else {
			add("path = $%d", f.Path)
		}
	}
	if f.Status != 0 {
		add("response_status = $%d", f.Status)
	}
	if f.RequestID != "" {
		add("request_id = $%d", f.RequestID)
	}
	if !f.From.IsZero() {
		add("created_at >= $%d", f.From)
	}
	if !f.To.IsZero() {
		add("created_at <= $%d", f.To)
	}
	if f.Cursor != "" {
		at, id, err := decodeCursor(f.Cursor)
		if err != nil {
			return capture.Page{}, err
		}
		args = append(args, at, id)
		where = append(where, fmt.Sprintf("(created_at, id) < ($%d, $%d)", len(args)-1, len(args)))
	}

	query := `SELECT ` + captureColumns + ` FROM captures`
	if len(where) > 0 {
		query += ` WHERE ` + strings.Join(where, " AND ")
	}
	args = append(args, limit+1)
	query += fmt.Sprintf(` ORDER BY created_at DESC, id DESC LIMIT $%d`, len(args))

	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return capture.Page{}, fmt.Errorf("list captures: %w", err)
	}
	defer rows.Close()

	items := make([]capture.Capture, 0, limit)
	for rows.Next() {
		c, err := scanCapture(rows)
		if err != nil {
			return capture.Page{}, err
		}
		items = append(items, c)
	}
	if err := rows.Err(); err != nil {
		return capture.Page{}, fmt.Errorf("list captures: %w", err)
	}

	page := capture.Page{Items: items}
	if len(items) > limit {
		page.Items = items[:limit]
		last := page.Items[limit-1]
		page.NextCursor = encodeCursor(last.CreatedAt, last.ID)
	}
	return page, nil
}

func scanCapture(row pgx.Row) (capture.Capture, error) {
	var (
		c                     capture.Capture
		requestID             *string
		reqHeaders, respHdrs  []byte
		reqBody, respBody     []byte
		reqOmitted, respOmitt *string
	)
	err := row.Scan(&c.ID, &c.ServiceName, &c.Environment, &c.Method, &c.URL, &c.Path, &requestID,
		&reqHeaders, &reqBody, &reqOmitted,
		&c.ResponseStatus, &respHdrs, &respBody, &respOmitt,
		&c.DurationMs, &c.RedactionVersion, &c.Redacted, &c.BodyTruncated, &c.CreatedAt)
	if err != nil {
		return capture.Capture{}, err
	}
	c.CreatedAt = c.CreatedAt.UTC()
	c.RequestID = deref(requestID)
	c.RequestBodyOmitted = deref(reqOmitted)
	c.ResponseBodyOmitted = deref(respOmitt)
	if len(reqBody) > 0 {
		c.RequestBody = json.RawMessage(reqBody)
	}
	if len(respBody) > 0 {
		c.ResponseBody = json.RawMessage(respBody)
	}
	if err := json.Unmarshal(reqHeaders, &c.RequestHeaders); err != nil {
		return capture.Capture{}, fmt.Errorf("decode request headers: %w", err)
	}
	if err := json.Unmarshal(respHdrs, &c.ResponseHeaders); err != nil {
		return capture.Capture{}, fmt.Errorf("decode response headers: %w", err)
	}
	return c, nil
}

func encodeCursor(at time.Time, id string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(at.UTC().Format(time.RFC3339Nano) + "|" + id))
}

func decodeCursor(cursor string) (time.Time, string, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return time.Time{}, "", capture.ErrInvalidCursor
	}
	ts, id, ok := strings.Cut(string(raw), "|")
	if !ok || !capture.IsValidID(id) {
		return time.Time{}, "", capture.ErrInvalidCursor
	}
	at, err := time.Parse(time.RFC3339Nano, ts)
	if err != nil {
		return time.Time{}, "", capture.ErrInvalidCursor
	}
	return at, id, nil
}

func escapeLike(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(s)
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func nullableJSON(b json.RawMessage) any {
	if len(b) == 0 {
		return nil
	}
	return []byte(b)
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
