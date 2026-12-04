package admin

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/environment"
)

const (
	EnvironmentIDPrefix = "env_"
	maxBodyBytes        = 1 << 20
)

type EnvironmentService interface {
	Create(ctx context.Context, in environment.Input) (environment.Environment, error)
	Update(ctx context.Context, id string, p environment.Patch) (environment.Environment, error)
	Get(ctx context.Context, id string) (environment.Environment, error)
	List(ctx context.Context) ([]environment.Environment, error)
	Delete(ctx context.Context, id string) error
}

type environmentView struct {
	ID             string    `json:"id"`
	Name           string    `json:"name"`
	BaseURL        string    `json:"baseUrl"`
	CredentialRef  string    `json:"credentialRef,omitempty"`
	Enabled        bool      `json:"enabled"`
	AllowInternal  bool      `json:"allowInternal"`
	Production     bool      `json:"production"`
	AllowedMethods []string  `json:"allowedMethods"`
	CreatedAt      time.Time `json:"createdAt"`
	UpdatedAt      time.Time `json:"updatedAt"`
}

func viewEnvironment(e environment.Environment) environmentView {
	return environmentView{
		ID: EnvironmentIDPrefix + e.ID, Name: e.Name, BaseURL: e.BaseURL, CredentialRef: e.CredentialRef,
		Enabled: e.Enabled, AllowInternal: e.AllowInternal, Production: e.Production,
		AllowedMethods: e.AllowedMethods, CreatedAt: e.CreatedAt, UpdatedAt: e.UpdatedAt,
	}
}

type environmentRequest struct {
	Name           *string   `json:"name"`
	BaseURL        *string   `json:"baseUrl"`
	CredentialRef  *string   `json:"credentialRef"`
	Enabled        *bool     `json:"enabled"`
	AllowInternal  *bool     `json:"allowInternal"`
	Production     *bool     `json:"production"`
	AllowedMethods *[]string `json:"allowedMethods"`
}

func (a *API) createEnvironment(w http.ResponseWriter, r *http.Request) {
	var req environmentRequest
	if !decodeBody(w, r, &req) {
		return
	}
	in := environment.Input{}
	if req.Name != nil {
		in.Name = *req.Name
	}
	if req.BaseURL != nil {
		in.BaseURL = *req.BaseURL
	}
	if req.CredentialRef != nil {
		in.CredentialRef = *req.CredentialRef
	}
	if req.Enabled != nil {
		in.Enabled = *req.Enabled
	}
	if req.AllowInternal != nil {
		in.AllowInternal = *req.AllowInternal
	}
	if req.Production != nil {
		in.Production = *req.Production
	}
	if req.AllowedMethods != nil {
		in.AllowedMethods = *req.AllowedMethods
	}

	e, err := a.environments.Create(r.Context(), in)
	if err != nil {
		a.environmentError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, viewEnvironment(e))
}

func (a *API) listEnvironments(w http.ResponseWriter, r *http.Request) {
	list, err := a.environments.List(r.Context())
	if err != nil {
		a.internalError(w, r, err)
		return
	}
	items := make([]environmentView, len(list))
	for i, e := range list {
		items[i] = viewEnvironment(e)
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (a *API) getEnvironment(w http.ResponseWriter, r *http.Request) {
	e, err := a.environments.Get(r.Context(), stripPrefix(r.PathValue("id"), EnvironmentIDPrefix))
	if err != nil {
		a.environmentError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, viewEnvironment(e))
}

func (a *API) updateEnvironment(w http.ResponseWriter, r *http.Request) {
	var req environmentRequest
	if !decodeBody(w, r, &req) {
		return
	}
	e, err := a.environments.Update(r.Context(), stripPrefix(r.PathValue("id"), EnvironmentIDPrefix), environment.Patch{
		Name: req.Name, BaseURL: req.BaseURL, CredentialRef: req.CredentialRef, Enabled: req.Enabled,
		AllowInternal: req.AllowInternal, Production: req.Production, AllowedMethods: req.AllowedMethods,
	})
	if err != nil {
		a.environmentError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, viewEnvironment(e))
}

func (a *API) deleteEnvironment(w http.ResponseWriter, r *http.Request) {
	if err := a.environments.Delete(r.Context(), stripPrefix(r.PathValue("id"), EnvironmentIDPrefix)); err != nil {
		a.environmentError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *API) environmentError(w http.ResponseWriter, r *http.Request, err error) {
	var ve *environment.ValidationError
	switch {
	case errors.As(err, &ve):
		writeErrorDetails(w, http.StatusBadRequest, "invalid_request", "the environment is not valid", ve.Problems)
	case errors.Is(err, environment.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", "environment not found")
	case errors.Is(err, environment.ErrDuplicate):
		writeError(w, http.StatusConflict, "conflict", "an environment with that name already exists")
	case errors.Is(err, environment.ErrInUse):
		writeError(w, http.StatusConflict, "conflict", "the environment has replay history; disable it instead of deleting it")
	case errors.Is(err, environment.ErrProductionBlocked):
		writeError(w, http.StatusForbidden, "forbidden", "production environments cannot be enabled for replay on this deployment")
	default:
		a.internalError(w, r, err)
	}
}

func decodeBody(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "invalid_request", "the request body is too large")
			return false
		}
		writeError(w, http.StatusBadRequest, "invalid_request", "the request body is not valid JSON for this endpoint: "+jsonProblem(err))
		return false
	}
	if dec.More() {
		writeError(w, http.StatusBadRequest, "invalid_request", "the request body must contain a single JSON object")
		return false
	}
	return true
}

func jsonProblem(err error) string {
	msg := err.Error()
	if i := strings.Index(msg, "json: "); i >= 0 {
		msg = msg[i+len("json: "):]
	}
	if len(msg) > 120 {
		msg = msg[:120]
	}
	return msg
}

func stripPrefix(id, prefix string) string { return strings.TrimPrefix(id, prefix) }
