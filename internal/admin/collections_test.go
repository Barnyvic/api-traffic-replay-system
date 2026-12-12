package admin

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/collection"
	"github.com/Barnyvic/api-traffic-replay-system/internal/replay"
)

const colUUID = "55555555-aaaa-4bbb-8ccc-666666666666"

type fakeCollections struct {
	col      collection.Collection
	ids      []string
	in       collection.Input
	gotID    string
	gotAdded []string
	removed  string
	deleted  string
	err      error
}

func (f *fakeCollections) Create(_ context.Context, in collection.Input) (collection.Collection, error) {
	f.in = in
	return f.col, f.err
}
func (f *fakeCollections) Get(_ context.Context, id string) (collection.Collection, error) {
	f.gotID = id
	return f.col, f.err
}
func (f *fakeCollections) List(context.Context) ([]collection.Collection, error) {
	return []collection.Collection{f.col}, f.err
}
func (f *fakeCollections) Delete(_ context.Context, id string) error { f.deleted = id; return f.err }
func (f *fakeCollections) AddCaptures(_ context.Context, id string, ids []string) (collection.Collection, error) {
	f.gotID, f.gotAdded = id, ids
	return f.col, f.err
}
func (f *fakeCollections) RemoveCapture(_ context.Context, id, captureID string) error {
	f.gotID, f.removed = id, captureID
	return f.err
}
func (f *fakeCollections) CaptureIDs(_ context.Context, id string) ([]string, error) {
	f.gotID = id
	return f.ids, f.err
}

func collectionAPI(t *testing.T) (http.Handler, *fakeCollections, *fakeReplays) {
	t.Helper()
	fc := &fakeCollections{col: collection.Collection{ID: colUUID, Name: "checkout", CaptureCount: 2}, ids: []string{capUUID}}
	fr := &fakeReplays{job: sampleJob()}
	h, err := New(Config{Captures: &fakeReader{byID: map[string]capture.Capture{}}, Environments: &fakeEnvs{env: sampleEnv()},
		Replays: fr, Collections: fc, Token: token, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	return h, fc, fr
}

func TestCollectionEndpointsRequireAuthentication(t *testing.T) {
	h, _, _ := collectionAPI(t)
	for _, ep := range [][2]string{
		{"POST", "/admin/v1/collections"}, {"GET", "/admin/v1/collections"}, {"GET", "/admin/v1/collections/" + colUUID},
		{"DELETE", "/admin/v1/collections/" + colUUID}, {"GET", "/admin/v1/collections/" + colUUID + "/captures"},
		{"POST", "/admin/v1/collections/" + colUUID + "/captures"}, {"DELETE", "/admin/v1/collections/" + colUUID + "/captures/" + capUUID},
	} {
		req := httptest.NewRequest(ep[0], ep[1], strings.NewReader(`{}`))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 401 {
			t.Errorf("%s %s = %d without a token", ep[0], ep[1], rec.Code)
		}
	}
}

func TestCreateAndReadCollections(t *testing.T) {
	h, fc, _ := collectionAPI(t)

	rec := send(h, "POST", "/admin/v1/collections", `{"name":"checkout","description":"flow","captureIds":["cap_`+capUUID+`"]}`)
	if rec.Code != 201 {
		t.Fatalf("create = %d %s", rec.Code, rec.Body)
	}
	if fc.in.Name != "checkout" || fc.in.Description != "flow" || len(fc.in.CaptureIDs) != 1 {
		t.Errorf("input = %+v", fc.in)
	}
	if body := decode(t, rec); body["id"] != CollectionIDPrefix+colUUID || body["captureCount"] != float64(2) {
		t.Errorf("body = %v", body)
	}

	if rec := send(h, "GET", "/admin/v1/collections/"+CollectionIDPrefix+colUUID, ""); rec.Code != 200 || fc.gotID != colUUID {
		t.Errorf("get = %d id=%q", rec.Code, fc.gotID)
	}
	list := decode(t, send(h, "GET", "/admin/v1/collections", ""))
	if items := list["items"].([]any); len(items) != 1 || items[0].(map[string]any)["name"] != "checkout" {
		t.Errorf("list = %v", list)
	}
	members := decode(t, send(h, "GET", "/admin/v1/collections/"+colUUID+"/captures", ""))
	if ids := members["captureIds"].([]any); len(ids) != 1 || ids[0] != IDPrefix+capUUID {
		t.Errorf("members = %v", members)
	}
	if rec := send(h, "DELETE", "/admin/v1/collections/"+colUUID, ""); rec.Code != 204 || fc.deleted != colUUID {
		t.Errorf("delete = %d", rec.Code)
	}
}

func TestAddAndRemoveCollectionCaptures(t *testing.T) {
	h, fc, _ := collectionAPI(t)
	if rec := send(h, "POST", "/admin/v1/collections/"+colUUID+"/captures", `{"captureIds":["cap_`+capUUID+`"]}`); rec.Code != 200 ||
		len(fc.gotAdded) != 1 || fc.gotAdded[0] != "cap_"+capUUID {
		t.Errorf("add = %d %v", rec.Code, fc.gotAdded)
	}
	if rec := send(h, "DELETE", "/admin/v1/collections/"+colUUID+"/captures/cap_"+capUUID, ""); rec.Code != 204 || fc.removed != capUUID {
		t.Errorf("remove = %d removed=%q", rec.Code, fc.removed)
	}
}

func TestCollectionErrorsMapToStatusCodes(t *testing.T) {
	h, fc, _ := collectionAPI(t)
	for _, tc := range []struct {
		err  error
		code int
		name string
	}{
		{collection.ErrNotFound, 404, "not_found"},
		{collection.ErrNotMember, 404, "not_found"},
		{collection.ErrDuplicate, 409, "conflict"},
		{collection.ErrCaptureNotFound, 422, "capture_not_found"},
		{collection.ErrTooLarge, 422, "collection_too_large"},
		{&collection.InputError{Problems: []string{"name is required"}}, 400, "invalid_request"},
	} {
		fc.err = tc.err
		rec := send(h, "GET", "/admin/v1/collections/"+colUUID, "")
		if rec.Code != tc.code || errCode(t, rec) != tc.name {
			t.Errorf("%v -> %d %s", tc.err, rec.Code, rec.Body)
		}
	}
	fc.err = io.ErrUnexpectedEOF
	if rec := send(h, "GET", "/admin/v1/collections", ""); rec.Code != 500 || strings.Contains(rec.Body.String(), "EOF") {
		t.Errorf("internal errors must not leak: %d %s", rec.Code, rec.Body)
	}
}

func TestReplayACollection(t *testing.T) {
	h, _, fr := collectionAPI(t)
	fr.job.CollectionID, fr.job.Mode, fr.job.Total, fr.job.Completed, fr.job.Failed, fr.job.Skipped = colUUID, replay.ModeConcurrent, 10, 4, 1, 1

	rec := send(h, "POST", "/admin/v1/replays", `{"collectionId":"col_`+colUUID+`","environmentId":"env_`+envUUID+
		`","mode":"concurrent","concurrency":3,"options":{"stopOnFailure":true}}`)
	if rec.Code != 202 {
		t.Fatalf("create = %d %s", rec.Code, rec.Body)
	}
	in := fr.in
	if in.CollectionID != colUUID || in.CaptureID != "" || in.Mode != replay.ModeConcurrent || in.Concurrency != 3 || !in.Options.StopOnFailure {
		t.Errorf("input = %+v", in)
	}
	body := decode(t, rec)
	prog := body["progress"].(map[string]any)
	if body["collectionId"] != CollectionIDPrefix+colUUID || body["mode"] != "CONCURRENT" || body["orderingGuaranteed"] != false ||
		body["skippedRequests"] != float64(1) || prog["done"] != float64(6) || prog["remaining"] != float64(4) || prog["percent"] != float64(60) {
		t.Errorf("body = %v", body)
	}
}

func TestReplayRequestNeedsExactlyOneSource(t *testing.T) {
	h, _, _ := collectionAPI(t)
	env := `"environmentId":"env_` + envUUID + `"`
	for name, body := range map[string]string{
		"neither":                  `{` + env + `}`,
		"both":                     `{"captureId":"cap_` + capUUID + `","collectionId":"col_` + colUUID + `",` + env + `}`,
		"mode on a single capture": `{"captureId":"cap_` + capUUID + `","mode":"SEQUENTIAL",` + env + `}`,
		"no environment":           `{"collectionId":"col_` + colUUID + `"}`,
	} {
		if rec := send(h, "POST", "/admin/v1/replays", body); rec.Code != 400 {
			t.Errorf("%s = %d %s", name, rec.Code, rec.Body)
		}
	}
}

func TestSequentialJobsGuaranteeOrdering(t *testing.T) {
	h, _, fr := collectionAPI(t)
	fr.job.Mode = replay.ModeSequential
	if body := decode(t, send(h, "GET", "/admin/v1/replays/"+jobUUID, "")); body["orderingGuaranteed"] != true {
		t.Errorf("body = %v", body)
	}
}

func TestCollectionReplayErrors(t *testing.T) {
	h, _, fr := collectionAPI(t)
	body := `{"collectionId":"col_` + colUUID + `","environmentId":"env_` + envUUID + `"}`
	for _, tc := range []struct {
		err  error
		code int
	}{
		{collection.ErrNotFound, 404}, {replay.ErrEmptyCollection, 422}, {replay.ErrCollectionsDisabled, 501},
		{&replay.OptionsError{Problems: []string{"mode must be SEQUENTIAL or CONCURRENT"}}, 400},
	} {
		fr.err = tc.err
		if rec := send(h, "POST", "/admin/v1/replays", body); rec.Code != tc.code {
			t.Errorf("%v -> %d %s", tc.err, rec.Code, rec.Body)
		}
	}
}
