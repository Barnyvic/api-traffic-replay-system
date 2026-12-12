package admin

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
)

const (
	IDPrefix       = "cap_"
	MinTokenLength = 16
)

type Config struct {
	Captures     capture.Reader
	Environments EnvironmentService
	Replays      ReplayService
	Collections  CollectionService
	Token        string
	Logger       *slog.Logger
}

type API struct {
	captures     capture.Reader
	environments EnvironmentService
	replays      ReplayService
	collections  CollectionService
	tokenSum     [32]byte
	logger       *slog.Logger
}

func New(cfg Config) (http.Handler, error) {
	if cfg.Captures == nil {
		return nil, errors.New("admin API needs a capture reader")
	}
	if len(cfg.Token) < MinTokenLength {
		return nil, fmt.Errorf("admin token must be at least %d characters", MinTokenLength)
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	a := &API{captures: cfg.Captures, environments: cfg.Environments, replays: cfg.Replays, collections: cfg.Collections, tokenSum: sha256.Sum256([]byte(cfg.Token)), logger: cfg.Logger}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /admin/v1/captures", a.listCaptures)
	mux.HandleFunc("GET /admin/v1/captures/{id}", a.getCapture)
	mux.HandleFunc("GET /admin/v1/captures/{id}/request", a.getRequest)
	mux.HandleFunc("GET /admin/v1/captures/{id}/response", a.getResponse)
	mux.HandleFunc("DELETE /admin/v1/captures/{id}", a.deleteCapture)

	if a.environments != nil {
		mux.HandleFunc("POST /admin/v1/environments", a.createEnvironment)
		mux.HandleFunc("GET /admin/v1/environments", a.listEnvironments)
		mux.HandleFunc("GET /admin/v1/environments/{id}", a.getEnvironment)
		mux.HandleFunc("PATCH /admin/v1/environments/{id}", a.updateEnvironment)
		mux.HandleFunc("DELETE /admin/v1/environments/{id}", a.deleteEnvironment)
	}
	if a.collections != nil {
		mux.HandleFunc("POST /admin/v1/collections", a.createCollection)
		mux.HandleFunc("GET /admin/v1/collections", a.listCollections)
		mux.HandleFunc("GET /admin/v1/collections/{id}", a.getCollection)
		mux.HandleFunc("DELETE /admin/v1/collections/{id}", a.deleteCollection)
		mux.HandleFunc("GET /admin/v1/collections/{id}/captures", a.listCollectionCaptures)
		mux.HandleFunc("POST /admin/v1/collections/{id}/captures", a.addCollectionCaptures)
		mux.HandleFunc("DELETE /admin/v1/collections/{id}/captures/{captureId}", a.removeCollectionCapture)
	}
	if a.replays != nil {
		mux.HandleFunc("POST /admin/v1/replays", a.createReplay)
		mux.HandleFunc("GET /admin/v1/replays", a.listReplays)
		mux.HandleFunc("GET /admin/v1/replays/{id}", a.getReplay)
		mux.HandleFunc("POST /admin/v1/replays/{id}/cancel", a.cancelReplay)
		mux.HandleFunc("GET /admin/v1/replays/{id}/results", a.replayResults)
		mux.HandleFunc("GET /admin/v1/replays/{id}/comparison", a.getComparison)
		mux.HandleFunc("POST /admin/v1/replays/{id}/comparison", a.recompare)
	}

	return a.protect(mux), nil
}

func (a *API) protect(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")

		if !a.authorised(r) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="replayflow-admin"`)
			writeError(w, http.StatusUnauthorized, "unauthorized", "a valid bearer token is required")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a *API) authorised(r *http.Request) bool {
	scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return false
	}
	sum := sha256.Sum256([]byte(strings.TrimSpace(token)))
	return subtle.ConstantTimeCompare(sum[:], a.tokenSum[:]) == 1
}

type captureSummary struct {
	ID             string    `json:"id"`
	ServiceName    string    `json:"serviceName"`
	Environment    string    `json:"environment"`
	Method         string    `json:"method"`
	Path           string    `json:"path"`
	URL            string    `json:"url"`
	ResponseStatus int       `json:"responseStatus"`
	DurationMs     int64     `json:"durationMs"`
	RequestID      string    `json:"requestId,omitempty"`
	Redacted       bool      `json:"redacted"`
	CreatedAt      time.Time `json:"createdAt"`
}

type captureDetail struct {
	captureSummary
	RedactionVersion string `json:"redactionVersion"`
	BodyTruncated    bool   `json:"bodyTruncated"`
}

type requestView struct {
	ID          string              `json:"id"`
	Method      string              `json:"method"`
	URL         string              `json:"url"`
	Headers     map[string][]string `json:"headers"`
	Body        json.RawMessage     `json:"body,omitempty"`
	BodyOmitted string              `json:"bodyOmitted,omitempty"`
}

type responseView struct {
	ID          string              `json:"id"`
	Status      int                 `json:"status"`
	Headers     map[string][]string `json:"headers"`
	Body        json.RawMessage     `json:"body,omitempty"`
	BodyOmitted string              `json:"bodyOmitted,omitempty"`
	DurationMs  int64               `json:"durationMs"`
}

func summarise(c capture.Capture) captureSummary {
	return captureSummary{
		ID: IDPrefix + c.ID, ServiceName: c.ServiceName, Environment: c.Environment, Method: c.Method,
		Path: c.Path, URL: c.URL, ResponseStatus: c.ResponseStatus, DurationMs: c.DurationMs,
		RequestID: c.RequestID, Redacted: c.Redacted, CreatedAt: c.CreatedAt,
	}
}

func (a *API) listCaptures(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := capture.ListFilter{
		ServiceName: q.Get("service"),
		Environment: q.Get("environment"),
		Method:      q.Get("method"),
		Path:        q.Get("path"),
		RequestID:   q.Get("requestId"),
		Cursor:      q.Get("cursor"),
	}

	var err error
	if v := q.Get("status"); v != "" {
		if f.Status, err = strconv.Atoi(v); err != nil || f.Status < 100 || f.Status > 599 {
			writeError(w, http.StatusBadRequest, "invalid_request", "status must be an HTTP status code")
			return
		}
	}
	if v := q.Get("limit"); v != "" {
		if f.Limit, err = strconv.Atoi(v); err != nil || f.Limit < 1 || f.Limit > 200 {
			writeError(w, http.StatusBadRequest, "invalid_request", "limit must be between 1 and 200")
			return
		}
	}
	if f.From, err = parseTime(q.Get("from")); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "from must be an RFC 3339 timestamp")
		return
	}
	if f.To, err = parseTime(q.Get("to")); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "to must be an RFC 3339 timestamp")
		return
	}
	if !f.From.IsZero() && !f.To.IsZero() && f.From.After(f.To) {
		writeError(w, http.StatusBadRequest, "invalid_request", "from must not be after to")
		return
	}

	page, err := a.captures.List(r.Context(), f)
	if err != nil {
		if errors.Is(err, capture.ErrInvalidCursor) {
			writeError(w, http.StatusBadRequest, "invalid_request", "cursor is not valid")
			return
		}
		a.internalError(w, r, err)
		return
	}

	items := make([]captureSummary, len(page.Items))
	for i, c := range page.Items {
		items[i] = summarise(c)
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "nextCursor": page.NextCursor})
}

func (a *API) getCapture(w http.ResponseWriter, r *http.Request) {
	c, ok := a.load(w, r)
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, captureDetail{captureSummary: summarise(c), RedactionVersion: c.RedactionVersion, BodyTruncated: c.BodyTruncated})
}

func (a *API) getRequest(w http.ResponseWriter, r *http.Request) {
	c, ok := a.load(w, r)
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, requestView{ID: IDPrefix + c.ID, Method: c.Method, URL: c.URL, Headers: c.RequestHeaders, Body: c.RequestBody, BodyOmitted: c.RequestBodyOmitted})
}

func (a *API) getResponse(w http.ResponseWriter, r *http.Request) {
	c, ok := a.load(w, r)
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, responseView{ID: IDPrefix + c.ID, Status: c.ResponseStatus, Headers: c.ResponseHeaders, Body: c.ResponseBody, BodyOmitted: c.ResponseBodyOmitted, DurationMs: c.DurationMs})
}

func (a *API) deleteCapture(w http.ResponseWriter, r *http.Request) {
	err := a.captures.Delete(r.Context(), ParseID(r.PathValue("id")))
	switch {
	case errors.Is(err, capture.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", "capture not found")
	case err != nil:
		a.internalError(w, r, err)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

func (a *API) load(w http.ResponseWriter, r *http.Request) (capture.Capture, bool) {
	c, err := a.captures.Get(r.Context(), ParseID(r.PathValue("id")))
	switch {
	case errors.Is(err, capture.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", "capture not found")
		return capture.Capture{}, false
	case err != nil:
		a.internalError(w, r, err)
		return capture.Capture{}, false
	}
	return c, true
}

func ParseID(id string) string { return strings.TrimPrefix(id, IDPrefix) }

func parseTime(v string) (time.Time, error) {
	if v == "" {
		return time.Time{}, nil
	}
	return time.Parse(time.RFC3339, v)
}

func (a *API) internalError(w http.ResponseWriter, r *http.Request, err error) {
	a.logger.Error("admin request failed", "method", r.Method, "path", r.URL.Path, "error", err)
	writeError(w, http.StatusInternalServerError, "internal", "something went wrong")
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}

func writeErrorDetails(w http.ResponseWriter, status int, code, message string, details []string) {
	writeJSON(w, status, map[string]any{"error": map[string]any{"code": code, "message": message, "details": details}})
}
