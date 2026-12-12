package admin

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/collection"
)

const CollectionIDPrefix = "col_"

type CollectionService interface {
	Create(ctx context.Context, in collection.Input) (collection.Collection, error)
	Get(ctx context.Context, id string) (collection.Collection, error)
	List(ctx context.Context) ([]collection.Collection, error)
	Delete(ctx context.Context, id string) error
	AddCaptures(ctx context.Context, id string, captureIDs []string) (collection.Collection, error)
	RemoveCapture(ctx context.Context, id, captureID string) error
	CaptureIDs(ctx context.Context, id string) ([]string, error)
}

type collectionView struct {
	ID           string    `json:"id"`
	Name         string    `json:"name"`
	Description  string    `json:"description,omitempty"`
	CaptureCount int       `json:"captureCount"`
	CreatedAt    time.Time `json:"createdAt"`
	UpdatedAt    time.Time `json:"updatedAt"`
}

func viewCollection(c collection.Collection) collectionView {
	return collectionView{ID: CollectionIDPrefix + c.ID, Name: c.Name, Description: c.Description,
		CaptureCount: c.CaptureCount, CreatedAt: c.CreatedAt, UpdatedAt: c.UpdatedAt}
}

type createCollectionRequest struct {
	Name        string   `json:"name"`
	Description string   `json:"description"`
	CaptureIDs  []string `json:"captureIds"`
}

type captureIDsRequest struct {
	CaptureIDs []string `json:"captureIds"`
}

func (a *API) createCollection(w http.ResponseWriter, r *http.Request) {
	var req createCollectionRequest
	if !decodeBody(w, r, &req) {
		return
	}
	c, err := a.collections.Create(r.Context(), collection.Input{Name: req.Name, Description: req.Description, CaptureIDs: req.CaptureIDs})
	if err != nil {
		a.collectionError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, viewCollection(c))
}

func (a *API) listCollections(w http.ResponseWriter, r *http.Request) {
	list, err := a.collections.List(r.Context())
	if err != nil {
		a.collectionError(w, r, err)
		return
	}
	items := make([]collectionView, len(list))
	for i, c := range list {
		items[i] = viewCollection(c)
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (a *API) getCollection(w http.ResponseWriter, r *http.Request) {
	c, err := a.collections.Get(r.Context(), stripPrefix(r.PathValue("id"), CollectionIDPrefix))
	if err != nil {
		a.collectionError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, viewCollection(c))
}

func (a *API) deleteCollection(w http.ResponseWriter, r *http.Request) {
	if err := a.collections.Delete(r.Context(), stripPrefix(r.PathValue("id"), CollectionIDPrefix)); err != nil {
		a.collectionError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// listCollectionCaptures returns the member ids in replay order (the order the requests originally arrived in).
func (a *API) listCollectionCaptures(w http.ResponseWriter, r *http.Request) {
	ids, err := a.collections.CaptureIDs(r.Context(), stripPrefix(r.PathValue("id"), CollectionIDPrefix))
	if err != nil {
		a.collectionError(w, r, err)
		return
	}
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = IDPrefix + id
	}
	writeJSON(w, http.StatusOK, map[string]any{"captureIds": out})
}

func (a *API) addCollectionCaptures(w http.ResponseWriter, r *http.Request) {
	var req captureIDsRequest
	if !decodeBody(w, r, &req) {
		return
	}
	c, err := a.collections.AddCaptures(r.Context(), stripPrefix(r.PathValue("id"), CollectionIDPrefix), req.CaptureIDs)
	if err != nil {
		a.collectionError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, viewCollection(c))
}

func (a *API) removeCollectionCapture(w http.ResponseWriter, r *http.Request) {
	err := a.collections.RemoveCapture(r.Context(), stripPrefix(r.PathValue("id"), CollectionIDPrefix), ParseID(r.PathValue("captureId")))
	if err != nil {
		a.collectionError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *API) collectionError(w http.ResponseWriter, r *http.Request, err error) {
	var ie *collection.InputError
	switch {
	case errors.As(err, &ie):
		writeErrorDetails(w, http.StatusBadRequest, "invalid_request", "the collection is not valid", ie.Problems)
	case errors.Is(err, collection.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", "collection not found")
	case errors.Is(err, collection.ErrNotMember):
		writeError(w, http.StatusNotFound, "not_found", "the capture is not in the collection")
	case errors.Is(err, collection.ErrCaptureNotFound):
		writeError(w, http.StatusUnprocessableEntity, "capture_not_found", "one or more captures do not exist")
	case errors.Is(err, collection.ErrDuplicate):
		writeError(w, http.StatusConflict, "conflict", "a collection with that name already exists")
	case errors.Is(err, collection.ErrTooLarge):
		writeError(w, http.StatusUnprocessableEntity, "collection_too_large", "a collection can hold at most 1000 captures")
	default:
		a.internalError(w, r, err)
	}
}
