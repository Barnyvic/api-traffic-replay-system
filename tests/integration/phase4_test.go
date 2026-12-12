package integration

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/collector"
)

// itemsUpstream answers GET /items/N with {"item":"N"}.
func itemsUpstream() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"path":%q,"ok":true}`, r.URL.Path)
	})
}

// captureItems sends GET /items/1..n through the collector, in order, and returns the capture ids (without prefix).
func (s *stack) captureItems(n int) []string {
	s.t.Helper()
	ids := make([]string, n)
	for i := 0; i < n; i++ {
		resp, err := http.Get(fmt.Sprintf("%s/items/%d", s.front.URL, i+1))
		if err != nil {
			s.t.Fatal(err)
		}
		resp.Body.Close()
		ids[i] = resp.Header.Get(collector.CaptureIDHeader)
		if ids[i] == "" {
			s.t.Fatal("no capture id")
		}
		s.flush()
		time.Sleep(5 * time.Millisecond) // distinct capture timestamps
	}
	return ids
}

func (s *stack) createCollection(name string, captureIDs []string) string {
	s.t.Helper()
	prefixed := make([]string, len(captureIDs))
	for i, id := range captureIDs {
		prefixed[i] = "cap_" + id
	}
	status, out := s.adminDo("POST", "/admin/v1/collections", map[string]any{"name": name, "captureIds": prefixed})
	if status != 201 {
		s.t.Fatalf("create collection = %d %v", status, out)
	}
	return out["id"].(string)
}

// orderedTarget answers every request with {"path":..,"ok":true} (like the source) and records the order.
type orderedTarget struct {
	*httptest.Server
	mu    sync.Mutex
	order []string
}

func newOrderedTarget(t *testing.T) *orderedTarget {
	t.Helper()
	ot := &orderedTarget{}
	ot.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ot.mu.Lock()
		ot.order = append(ot.order, r.URL.Path)
		ot.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"path":%q,"ok":true}`, r.URL.Path)
	}))
	t.Cleanup(ot.Close)
	return ot
}

func (ot *orderedTarget) seen() string {
	ot.mu.Lock()
	defer ot.mu.Unlock()
	return strings.Join(ot.order, " ")
}

func TestACollectionIsReplayedInOriginalOrder(t *testing.T) {
	s := newStack(t, opts{upstream: itemsUpstream()})
	tg := newOrderedTarget(t)
	ids := s.captureItems(4)
	envID := s.createEnvironment(localEnvBody("local", tg.URL, nil))
	// add them out of order: the replay order comes from when the requests arrived, not from when they were added
	colID := s.createCollection("items", []string{ids[3], ids[1], ids[0], ids[2]})

	_, members := s.adminDo("GET", "/admin/v1/collections/"+colID+"/captures", nil)
	if got := fmt.Sprint(members["captureIds"]); got != fmt.Sprintf("[cap_%s cap_%s cap_%s cap_%s]", ids[0], ids[1], ids[2], ids[3]) {
		t.Fatalf("members = %s", got)
	}

	status, job := s.adminDo("POST", "/admin/v1/replays", map[string]any{
		"collectionId": colID, "environmentId": envID, "options": map[string]any{"compareResponse": true},
	})
	if status != 202 || job["mode"] != "SEQUENTIAL" || job["orderingGuaranteed"] != true || job["collectionId"] != colID || job["totalRequests"] != float64(4) {
		t.Fatalf("create = %d %v", status, job)
	}
	done := s.waitReplay(job["id"].(string))
	if done["status"] != "COMPLETED" || done["completedRequests"] != float64(4) || done["skippedRequests"] != float64(0) {
		t.Fatalf("job = %v", done)
	}
	if prog := done["progress"].(map[string]any); prog["percent"] != float64(100) || prog["remaining"] != float64(0) {
		t.Errorf("progress = %v", prog)
	}
	if got := tg.seen(); got != "/items/1 /items/2 /items/3 /items/4" {
		t.Errorf("target order = %s", got)
	}

	_, results := s.adminDo("GET", "/admin/v1/replays/"+job["id"].(string)+"/results", nil)
	for i, raw := range results["items"].([]any) {
		res := raw.(map[string]any)
		if res["position"] != float64(i) || res["captureId"] != "cap_"+ids[i] || res["status"] != "SUCCEEDED" || res["comparisonStatus"] != "MATCH" {
			t.Errorf("result %d = %v", i, res)
		}
	}
	_, cmp := s.adminDo("GET", "/admin/v1/replays/"+job["id"].(string)+"/comparison", nil)
	if sum := cmp["summary"].(map[string]any); sum["MATCH"] != float64(4) {
		t.Errorf("comparison = %v", sum)
	}
}

func TestAConcurrentCollectionReplayDoesNotPromiseOrdering(t *testing.T) {
	s := newStack(t, opts{upstream: itemsUpstream()})
	tg := newOrderedTarget(t)
	ids := s.captureItems(6)
	envID := s.createEnvironment(localEnvBody("local", tg.URL, nil))
	colID := s.createCollection("items", ids)

	status, job := s.adminDo("POST", "/admin/v1/replays", map[string]any{
		"collectionId": colID, "environmentId": envID, "mode": "CONCURRENT", "concurrency": 3,
	})
	if status != 202 || job["orderingGuaranteed"] != false || job["concurrency"] != float64(3) || job["mode"] != "CONCURRENT" {
		t.Fatalf("create = %d %v", status, job)
	}
	if done := s.waitReplay(job["id"].(string)); done["status"] != "COMPLETED" || done["completedRequests"] != float64(6) {
		t.Fatalf("job = %v", done)
	}

	status, out := s.adminDo("POST", "/admin/v1/replays", map[string]any{"collectionId": colID, "environmentId": envID, "mode": "CONCURRENT", "concurrency": 999})
	if status != 400 {
		t.Errorf("an excessive concurrency = %d %v", status, out)
	}
	status, out = s.adminDo("POST", "/admin/v1/replays", map[string]any{"collectionId": colID, "environmentId": envID, "options": map[string]any{"methodOverride": "GET"}})
	if status != 400 {
		t.Errorf("methodOverride on a collection = %d %v", status, out)
	}
}

func TestStopOnFailureOverTheAPI(t *testing.T) {
	s := newStack(t, opts{upstream: itemsUpstream()})
	var mu sync.Mutex
	var paths []string
	tg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		if r.URL.Path == "/items/2" {
			time.Sleep(2 * time.Second)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(tg.Close)

	ids := s.captureItems(4)
	envID := s.createEnvironment(localEnvBody("local", tg.URL, nil))
	colID := s.createCollection("items", ids)

	_, job := s.adminDo("POST", "/admin/v1/replays", map[string]any{
		"collectionId": colID, "environmentId": envID, "options": map[string]any{"timeoutMs": 300, "stopOnFailure": true},
	})
	done := s.waitReplay(job["id"].(string))
	if done["status"] != "PARTIALLY_COMPLETED" || done["completedRequests"] != float64(1) || done["failedRequests"] != float64(1) || done["skippedRequests"] != float64(2) {
		t.Fatalf("job = %v", done)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(paths) != 2 {
		t.Errorf("target saw %v", paths)
	}
}

func TestACollectionReplayCanBeCancelled(t *testing.T) {
	s := newStack(t, opts{upstream: itemsUpstream()})
	started := make(chan struct{}, 8)
	tg := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	t.Cleanup(tg.Close)

	ids := s.captureItems(3)
	envID := s.createEnvironment(localEnvBody("local", tg.URL, nil))
	colID := s.createCollection("items", ids)
	_, job := s.adminDo("POST", "/admin/v1/replays", map[string]any{"collectionId": colID, "environmentId": envID})
	jobID := job["id"].(string)

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("the replay never reached the target")
	}
	if status, _ := s.adminDo("POST", "/admin/v1/replays/"+jobID+"/cancel", nil); status != 202 {
		t.Fatalf("cancel = %d", status)
	}
	done := s.waitReplay(jobID)
	if done["status"] != "CANCELLED" {
		t.Fatalf("job = %v", done)
	}
	_, results := s.adminDo("GET", "/admin/v1/replays/"+jobID+"/results", nil)
	items := results["items"].([]any)
	if items[1].(map[string]any)["status"] != "SKIPPED" || items[2].(map[string]any)["status"] != "SKIPPED" {
		t.Errorf("results after cancel = %v", items)
	}
	if got := done["skippedRequests"]; got != float64(2) {
		t.Errorf("skipped = %v", got)
	}
}

func TestCollectionManagement(t *testing.T) {
	s := newStack(t, opts{upstream: itemsUpstream()})
	tg := newOrderedTarget(t)
	ids := s.captureItems(4)
	envID := s.createEnvironment(localEnvBody("local", tg.URL, nil))
	colID := s.createCollection("Suite", ids[:1])

	if status, out := s.adminDo("POST", "/admin/v1/collections", map[string]any{"name": "suite"}); status != 409 {
		t.Errorf("duplicate name = %d %v", status, out)
	}
	if status, out := s.adminDo("POST", "/admin/v1/collections", map[string]any{"name": ""}); status != 400 {
		t.Errorf("empty name = %d %v", status, out)
	}
	if status, out := s.adminDo("POST", "/admin/v1/collections", map[string]any{"name": "ghosts", "captureIds": []string{"cap_00000000-0000-4000-8000-000000000000"}}); status != 422 {
		t.Errorf("unknown capture = %d %v", status, out)
	}

	status, col := s.adminDo("POST", "/admin/v1/collections/"+colID+"/captures", map[string]any{"captureIds": []string{ids[1], ids[2], ids[1]}})
	if status != 200 || col["captureCount"] != float64(3) {
		t.Fatalf("add = %d %v", status, col)
	}
	if status, _ := s.adminDo("DELETE", "/admin/v1/collections/"+colID+"/captures/cap_"+ids[2], nil); status != 204 {
		t.Errorf("remove = %d", status)
	}
	if status, _ := s.adminDo("DELETE", "/admin/v1/collections/"+colID+"/captures/cap_"+ids[2], nil); status != 404 {
		t.Errorf("removing again = %d", status)
	}

	_, job := s.adminDo("POST", "/admin/v1/replays", map[string]any{"collectionId": colID, "environmentId": envID})
	jobID := job["id"].(string)
	if done := s.waitReplay(jobID); done["totalRequests"] != float64(2) || done["status"] != "COMPLETED" {
		t.Fatalf("job = %v", done)
	}
	_, list := s.adminDo("GET", "/admin/v1/replays?collectionId="+colID, nil)
	if items := list["items"].([]any); len(items) != 1 {
		t.Errorf("history by collection = %v", list)
	}

	// deleting a capture removes it from the collection
	if status, col := s.adminDo("POST", "/admin/v1/collections/"+colID+"/captures", map[string]any{"captureIds": []string{ids[3]}}); status != 200 || col["captureCount"] != float64(3) {
		t.Fatalf("add = %d %v", status, col)
	}
	if status, _ := s.adminDo("DELETE", "/admin/v1/captures/cap_"+ids[3], nil); status != 204 {
		t.Fatalf("delete capture = %d", status)
	}
	if _, got := s.adminDo("GET", "/admin/v1/collections/"+colID, nil); got["captureCount"] != float64(2) {
		t.Errorf("after deleting a capture: %v", got)
	}

	// deleting the collection keeps the replay history
	if status, _ := s.adminDo("DELETE", "/admin/v1/collections/"+colID, nil); status != 204 {
		t.Fatalf("delete = %d", status)
	}
	if status, _ := s.adminDo("GET", "/admin/v1/collections/"+colID, nil); status != 404 {
		t.Errorf("deleted collection = %d", status)
	}
	_, after := s.adminDo("GET", "/admin/v1/replays/"+jobID, nil)
	if after["status"] != "COMPLETED" || after["collectionId"] != nil {
		t.Errorf("history after deleting the collection = %v", after)
	}
	if status, out := s.adminDo("POST", "/admin/v1/replays", map[string]any{"collectionId": colID, "environmentId": envID}); status != 404 {
		t.Errorf("replaying a deleted collection = %d %v", status, out)
	}
}

func TestAnEmptyCollectionCannotBeReplayed(t *testing.T) {
	s := newStack(t, opts{upstream: itemsUpstream()})
	tg := newOrderedTarget(t)
	envID := s.createEnvironment(localEnvBody("local", tg.URL, nil))
	colID := s.createCollection("empty", nil)
	if status, out := s.adminDo("POST", "/admin/v1/replays", map[string]any{"collectionId": colID, "environmentId": envID}); status != 422 {
		t.Fatalf("empty replay = %d %v", status, out)
	}
}
