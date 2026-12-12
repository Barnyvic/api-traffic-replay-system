package storage

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/environment"
	"github.com/Barnyvic/api-traffic-replay-system/internal/replay"
)

func newEnv(name string) environment.Environment {
	return environment.Environment{
		ID: capture.NewID(), Name: name, BaseURL: "https://" + name + ".example.com", CredentialRef: "env:" + "TOKEN_X",
		Enabled: true, AllowInternal: false, Production: false, AllowedMethods: []string{"GET", "POST"},
		CreatedAt: base, UpdatedAt: base,
	}
}

func TestEnvironmentCRUD(t *testing.T) {
	_, pool := testPool(t)
	repo := NewEnvironmentRepo(pool)
	ctx := context.Background()

	e := newEnv("staging")
	if _, err := repo.Create(ctx, e); err != nil {
		t.Fatal(err)
	}
	got, err := repo.Get(ctx, e.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "staging" || got.BaseURL != e.BaseURL || got.CredentialRef != "env:TOKEN_X" || !got.Enabled ||
		len(got.AllowedMethods) != 2 || got.AllowedMethods[1] != "POST" || !got.CreatedAt.Equal(base) {
		t.Fatalf("round trip: %+v", got)
	}

	got.Enabled, got.AllowInternal, got.CredentialRef, got.UpdatedAt = false, true, "", base.Add(time.Hour)
	if _, err := repo.Update(ctx, got); err != nil {
		t.Fatal(err)
	}
	again, _ := repo.Get(ctx, e.ID)
	if again.Enabled || !again.AllowInternal || again.CredentialRef != "" || !again.UpdatedAt.Equal(base.Add(time.Hour)) {
		t.Fatalf("after update: %+v", again)
	}

	if err := repo.Delete(ctx, e.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Get(ctx, e.ID); !errors.Is(err, environment.ErrNotFound) {
		t.Fatalf("err = %v", err)
	}
}

func TestEnvironmentNamesAreUniqueIgnoringCase(t *testing.T) {
	_, pool := testPool(t)
	repo := NewEnvironmentRepo(pool)
	ctx := context.Background()

	if _, err := repo.Create(ctx, newEnv("staging")); err != nil {
		t.Fatal(err)
	}
	dup := newEnv("STAGING")
	if _, err := repo.Create(ctx, dup); !errors.Is(err, environment.ErrDuplicate) {
		t.Fatalf("err = %v", err)
	}

	other, _ := repo.Create(ctx, newEnv("qa"))
	other.Name = "Staging"
	if _, err := repo.Update(ctx, other); !errors.Is(err, environment.ErrDuplicate) {
		t.Fatalf("renaming onto an existing name: %v", err)
	}
}

func TestEnvironmentListIsSorted(t *testing.T) {
	_, pool := testPool(t)
	repo := NewEnvironmentRepo(pool)
	ctx := context.Background()
	for _, n := range []string{"qa", "Alpha", "staging"} {
		if _, err := repo.Create(ctx, newEnv(n)); err != nil {
			t.Fatal(err)
		}
	}
	list, err := repo.List(ctx)
	if err != nil || len(list) != 3 || list[0].Name != "Alpha" || list[2].Name != "staging" {
		t.Fatalf("%v %+v", err, list)
	}
	empty := NewEnvironmentRepo(pool)
	pool.Exec(ctx, `TRUNCATE environments CASCADE`)
	if l, _ := empty.List(ctx); l == nil || len(l) != 0 {
		t.Fatalf("an empty list is [] not nil: %#v", l)
	}
}

func TestEnvironmentUnknownAndMalformedIDs(t *testing.T) {
	_, pool := testPool(t)
	repo := NewEnvironmentRepo(pool)
	ctx := context.Background()
	for _, id := range []string{capture.NewID(), "nope", ""} {
		if _, err := repo.Get(ctx, id); !errors.Is(err, environment.ErrNotFound) {
			t.Errorf("Get(%q): %v", id, err)
		}
		if err := repo.Delete(ctx, id); !errors.Is(err, environment.ErrNotFound) {
			t.Errorf("Delete(%q): %v", id, err)
		}
	}
	ghost := newEnv("ghost")
	if _, err := repo.Update(ctx, ghost); !errors.Is(err, environment.ErrNotFound) {
		t.Errorf("Update: %v", err)
	}
}

func setupReplay(t *testing.T) (*ReplayRepo, *CaptureRepo, environment.Environment) {
	t.Helper()
	captures, pool := testPool(t)
	envRepo := NewEnvironmentRepo(pool)
	env, err := envRepo.Create(context.Background(), newEnv("staging"))
	if err != nil {
		t.Fatal(err)
	}
	return NewReplayRepo(pool), captures, env
}

func createJob(t *testing.T, repo *ReplayRepo, captures *CaptureRepo, envID string, offset time.Duration) (replay.Job, replay.Result) {
	t.Helper()
	c := sample(offset)
	save(t, captures, c)
	job := replay.Job{ID: capture.NewID(), EnvironmentID: envID, Status: replay.JobQueued, Concurrency: 1, Total: 1,
		Options: json.RawMessage(`{"timeoutMs":5000}`), CreatedAt: base.Add(offset)}
	res := replay.Result{ID: capture.NewID(), CaptureID: c.ID, Status: replay.ResultPending, CreatedAt: base.Add(offset)}
	if err := repo.CreateJob(context.Background(), job, []replay.Result{res}); err != nil {
		t.Fatal(err)
	}
	return job, res
}

func TestReplayJobLifecycle(t *testing.T) {
	repo, captures, env := setupReplay(t)
	ctx := context.Background()
	job, res := createJob(t, repo, captures, env.ID, 0)

	got, err := repo.GetJob(ctx, job.ID)
	if err != nil || got.Status != replay.JobQueued || got.Total != 1 || string(got.Options) != `{"timeoutMs": 5000}` && string(got.Options) != `{"timeoutMs":5000}` {
		t.Fatalf("created job: %+v %v", got, err)
	}

	started := base.Add(time.Minute)
	if ok, err := repo.MarkJobRunning(ctx, job.ID, started); err != nil || !ok {
		t.Fatalf("first MarkJobRunning = %v %v", ok, err)
	}
	if ok, _ := repo.MarkJobRunning(ctx, job.ID, started); ok {
		t.Fatal("a job can only start once")
	}

	code := 201
	finished := started.Add(time.Second)
	res.Status, res.TargetURL, res.StatusCode = replay.ResultSucceeded, "https://staging.example.com/payments", code
	res.ResponseHeaders = map[string][]string{"Content-Type": {"application/json"}}
	res.ResponseBody = json.RawMessage(`{"id":"pay_1"}`)
	res.DurationMs, res.AttemptCount, res.StartedAt, res.CompletedAt = 87, 1, &started, &finished
	if err := repo.SaveResult(ctx, res); err != nil {
		t.Fatal(err)
	}
	if err := repo.FinishJob(ctx, job.ID, replay.JobCompleted, replay.Progress{Completed: 1}, "", finished); err != nil {
		t.Fatal(err)
	}

	done, _ := repo.GetJob(ctx, job.ID)
	if done.Status != replay.JobCompleted || done.Completed != 1 || done.StartedAt == nil || !done.StartedAt.Equal(started) || done.CompletedAt == nil {
		t.Fatalf("finished job: %+v", done)
	}
	results, err := repo.ListResults(ctx, job.ID)
	if err != nil || len(results) != 1 {
		t.Fatalf("%v %v", results, err)
	}
	r := results[0]
	if r.Status != replay.ResultSucceeded || r.StatusCode != 201 || r.DurationMs != 87 || r.TargetURL != res.TargetURL ||
		r.ResponseHeaders["Content-Type"][0] != "application/json" || r.AttemptCount != 1 || r.CaptureID != res.CaptureID {
		t.Fatalf("result: %+v", r)
	}
}

func TestSaveResultWithoutAResponse(t *testing.T) {
	repo, captures, env := setupReplay(t)
	ctx := context.Background()
	job, res := createJob(t, repo, captures, env.ID, 0)

	res.Status, res.ErrorMessage, res.AttemptCount = replay.ResultSkipped, "POST needs confirmMutating", 1
	if err := repo.SaveResult(ctx, res); err != nil {
		t.Fatal(err)
	}
	got, _ := repo.ListResults(ctx, job.ID)
	if got[0].Status != replay.ResultSkipped || got[0].ErrorMessage != "POST needs confirmMutating" || got[0].ResponseBody != nil || got[0].StatusCode != 0 {
		t.Fatalf("%+v", got[0])
	}
}

func TestFinishJobNeverOverwritesATerminalState(t *testing.T) {
	repo, captures, env := setupReplay(t)
	ctx := context.Background()
	job, _ := createJob(t, repo, captures, env.ID, 0)

	if ok, _ := repo.CancelQueued(ctx, job.ID, base); !ok {
		t.Fatal("a queued job can be cancelled")
	}
	if err := repo.FinishJob(ctx, job.ID, replay.JobCompleted, replay.Progress{Completed: 1}, "", base.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if got, _ := repo.GetJob(ctx, job.ID); got.Status != replay.JobCancelled {
		t.Fatalf("status = %s: a late FinishJob must not resurrect a cancelled job", got.Status)
	}
}

func TestCancelQueuedOnlyWorksOnceAndSkipsPendingResults(t *testing.T) {
	repo, captures, env := setupReplay(t)
	ctx := context.Background()
	job, _ := createJob(t, repo, captures, env.ID, 0)

	if ok, err := repo.CancelQueued(ctx, job.ID, base); err != nil || !ok {
		t.Fatalf("%v %v", ok, err)
	}
	if ok, _ := repo.CancelQueued(ctx, job.ID, base); ok {
		t.Fatal("cancelling twice must report false")
	}
	if ok, _ := repo.MarkJobRunning(ctx, job.ID, base); ok {
		t.Fatal("a cancelled job must not start")
	}
	results, _ := repo.ListResults(ctx, job.ID)
	if results[0].Status != replay.ResultSkipped {
		t.Fatalf("pending results must not stay pending forever: %+v", results[0])
	}
}

func TestCancelQueuedIgnoresRunningJobs(t *testing.T) {
	repo, captures, env := setupReplay(t)
	ctx := context.Background()
	job, _ := createJob(t, repo, captures, env.ID, 0)
	repo.MarkJobRunning(ctx, job.ID, base)

	if ok, _ := repo.CancelQueued(ctx, job.ID, base); ok {
		t.Fatal("a running job is cancelled through its context, not in the database")
	}
}

func TestFailInterruptedClearsStuckJobs(t *testing.T) {
	repo, captures, env := setupReplay(t)
	ctx := context.Background()
	queued, _ := createJob(t, repo, captures, env.ID, 0)
	running, _ := createJob(t, repo, captures, env.ID, time.Second)
	done, _ := createJob(t, repo, captures, env.ID, 2*time.Second)
	repo.MarkJobRunning(ctx, running.ID, base)
	repo.FinishJob(ctx, done.ID, replay.JobCompleted, replay.Progress{Completed: 1}, "", base)

	n, err := repo.FailInterrupted(ctx, base.Add(time.Hour))
	if err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	for _, id := range []string{queued.ID, running.ID} {
		j, _ := repo.GetJob(ctx, id)
		if j.Status != replay.JobFailed || j.ErrorMessage == "" {
			t.Errorf("%s: %+v", id, j)
		}
		rs, _ := repo.ListResults(ctx, id)
		if rs[0].Status != replay.ResultFailed {
			t.Errorf("results of an interrupted job must not stay pending: %+v", rs[0])
		}
	}
	if j, _ := repo.GetJob(ctx, done.ID); j.Status != replay.JobCompleted {
		t.Errorf("finished jobs are untouched: %+v", j)
	}
}

func TestListJobsFiltersAndPages(t *testing.T) {
	repo, captures, env := setupReplay(t)
	ctx := context.Background()
	other, _ := NewEnvironmentRepo(repo.pool).Create(ctx, newEnv("qa"))

	var ids []string
	for i := 0; i < 7; i++ {
		e := env.ID
		if i%2 == 1 {
			e = other.ID
		}
		j, _ := createJob(t, repo, captures, e, time.Duration(i/2)*time.Second)
		ids = append(ids, j.ID)
	}
	repo.MarkJobRunning(ctx, ids[0], base)

	page, err := repo.ListJobs(ctx, replay.JobFilter{EnvironmentID: other.ID})
	if err != nil || len(page.Items) != 3 {
		t.Fatalf("env filter: %d %v", len(page.Items), err)
	}
	page, _ = repo.ListJobs(ctx, replay.JobFilter{Status: replay.JobRunning})
	if len(page.Items) != 1 || page.Items[0].ID != ids[0] {
		t.Fatalf("status filter: %+v", page.Items)
	}
	if page, _ = repo.ListJobs(ctx, replay.JobFilter{EnvironmentID: "garbage"}); len(page.Items) != 0 {
		t.Fatal("a malformed filter id matches nothing")
	}

	seen := map[string]bool{}
	cursor := ""
	for i := 0; i < 10; i++ {
		page, err := repo.ListJobs(ctx, replay.JobFilter{Limit: 3, Cursor: cursor})
		if err != nil {
			t.Fatal(err)
		}
		for _, j := range page.Items {
			if seen[j.ID] {
				t.Fatalf("duplicate %s", j.ID)
			}
			seen[j.ID] = true
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
	if len(seen) != 7 {
		t.Fatalf("paged %d of 7", len(seen))
	}
	if _, err := repo.ListJobs(ctx, replay.JobFilter{Cursor: "!!!"}); !errors.Is(err, capture.ErrInvalidCursor) {
		t.Fatalf("bad cursor: %v", err)
	}
}

func TestEnvironmentWithReplayHistoryCannotBeDeleted(t *testing.T) {
	repo, captures, env := setupReplay(t)
	createJob(t, repo, captures, env.ID, 0)

	if err := NewEnvironmentRepo(repo.pool).Delete(context.Background(), env.ID); !errors.Is(err, environment.ErrInUse) {
		t.Fatalf("err = %v", err)
	}
}

func TestReplayUnknownIDs(t *testing.T) {
	repo, _, _ := setupReplay(t)
	ctx := context.Background()
	for _, id := range []string{capture.NewID(), "nope"} {
		if _, err := repo.GetJob(ctx, id); !errors.Is(err, replay.ErrJobNotFound) {
			t.Errorf("GetJob(%q): %v", id, err)
		}
		if rs, err := repo.ListResults(ctx, id); err != nil || len(rs) != 0 {
			t.Errorf("ListResults(%q): %v %v", id, rs, err)
		}
	}
}

func TestCreateJobIsAtomic(t *testing.T) {
	repo, _, env := setupReplay(t)
	ctx := context.Background()
	job := replay.Job{ID: capture.NewID(), EnvironmentID: env.ID, Status: replay.JobQueued, Concurrency: 1, Total: 1, CreatedAt: base}
	bad := replay.Result{ID: capture.NewID(), CaptureID: capture.NewID(), Status: replay.ResultPending, CreatedAt: base}

	if err := repo.CreateJob(ctx, job, []replay.Result{bad}); err == nil {
		t.Fatal("a result for a capture that does not exist must fail")
	}
	if _, err := repo.GetJob(ctx, job.ID); !errors.Is(err, replay.ErrJobNotFound) {
		t.Fatalf("the job row must be rolled back with it: %v", err)
	}
}

func TestComparisonIsStoredAndReplaced(t *testing.T) {
	repo, captures, env := setupReplay(t)
	ctx := context.Background()
	job, res := createJob(t, repo, captures, env.ID, 0)

	res.Status, res.StatusCode, res.AttemptCount = replay.ResultSucceeded, 200, 1
	res.ComparisonStatus, res.Comparison = "MISMATCH", json.RawMessage(`{"status":"MISMATCH","differences":[{"path":"$.a","kind":"changed"}]}`)
	if err := repo.SaveResult(ctx, res); err != nil {
		t.Fatal(err)
	}
	got, _ := repo.ListResults(ctx, job.ID)
	if got[0].ComparisonStatus != "MISMATCH" || !strings.Contains(string(got[0].Comparison), `"$.a"`) {
		t.Fatalf("%+v", got[0])
	}

	if err := repo.SaveComparison(ctx, res.ID, "MATCH", json.RawMessage(`{"status":"MATCH","differences":[]}`)); err != nil {
		t.Fatal(err)
	}
	got, _ = repo.ListResults(ctx, job.ID)
	if got[0].ComparisonStatus != "MATCH" || strings.Contains(string(got[0].Comparison), "$.a") {
		t.Fatalf("recomputed comparison was not stored: %+v", got[0])
	}
}

func TestCollectionJobProgressOrderAndSkipping(t *testing.T) {
	repo, captures, env := setupReplay(t)
	cols := NewCollectionRepo(repo.pool)
	ctx := context.Background()

	var caps []capture.Capture
	for i := 0; i < 4; i++ {
		c := sample(time.Duration(i) * time.Second)
		save(t, captures, c)
		caps = append(caps, c)
	}
	col, err := cols.Create(ctx, newCollection("flow"), []string{caps[0].ID, caps[1].ID, caps[2].ID, caps[3].ID})
	if err != nil {
		t.Fatal(err)
	}

	job := replay.Job{ID: capture.NewID(), EnvironmentID: env.ID, CollectionID: col.ID, Mode: replay.ModeConcurrent, Status: replay.JobQueued,
		Concurrency: 3, Total: 4, Options: json.RawMessage(`{}`), CreatedAt: base}
	// created out of position order on purpose: the listing must follow position, not insertion
	var results []replay.Result
	for _, pos := range []int{2, 0, 3, 1} {
		results = append(results, replay.Result{ID: capture.NewID(), CaptureID: caps[pos].ID, Position: pos, Status: replay.ResultPending, CreatedAt: base})
	}
	if err := repo.CreateJob(ctx, job, results); err != nil {
		t.Fatal(err)
	}

	got, err := repo.GetJob(ctx, job.ID)
	if err != nil || got.CollectionID != col.ID || got.Mode != replay.ModeConcurrent || got.Concurrency != 3 {
		t.Fatalf("job = %+v err=%v", got, err)
	}
	listed, _ := repo.ListResults(ctx, job.ID)
	for i, r := range listed {
		if r.Position != i || r.CaptureID != caps[i].ID {
			t.Fatalf("result %d = position %d capture %s", i, r.Position, r.CaptureID)
		}
	}

	if ok, _ := repo.MarkJobRunning(ctx, job.ID, base); !ok {
		t.Fatal("job should start")
	}
	if err := repo.UpdateProgress(ctx, job.ID, replay.Progress{Completed: 2, Failed: 1}); err != nil {
		t.Fatal(err)
	}
	if got, _ := repo.GetJob(ctx, job.ID); got.Completed != 2 || got.Failed != 1 || got.Skipped != 0 {
		t.Fatalf("progress = %+v", got)
	}

	// finish the first three results, then skip what is left
	for _, r := range listed[:3] {
		r.Status, r.AttemptCount = replay.ResultSucceeded, 1
		if err := repo.SaveResult(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	if err := repo.FailUnfinished(ctx, job.ID, replay.ResultSkipped, "cancelled", base.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	after, _ := repo.ListResults(ctx, job.ID)
	if after[0].Status != replay.ResultSucceeded || after[3].Status != replay.ResultSkipped || after[3].ErrorMessage != "cancelled" || after[3].CompletedAt == nil {
		t.Fatalf("after skipping: %+v", after)
	}
	if after[3].Position != 3 {
		t.Errorf("saving a result must not change its position: %d", after[3].Position)
	}

	if err := repo.FinishJob(ctx, job.ID, replay.JobPartiallyCompleted, replay.Progress{Completed: 3, Skipped: 1}, "", base.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	fin, _ := repo.GetJob(ctx, job.ID)
	if fin.Status != replay.JobPartiallyCompleted || fin.Completed != 3 || fin.Skipped != 1 || fin.Failed != 0 {
		t.Fatalf("finished = %+v", fin)
	}
	// progress writes after the end must not touch a finished job
	_ = repo.UpdateProgress(ctx, job.ID, replay.Progress{Completed: 1})
	if again, _ := repo.GetJob(ctx, job.ID); again.Completed != 3 {
		t.Errorf("late progress overwrote the final counts: %+v", again)
	}

	page, _ := repo.ListJobs(ctx, replay.JobFilter{CollectionID: col.ID})
	if len(page.Items) != 1 {
		t.Errorf("filter by collection: %+v", page.Items)
	}
	if page, _ := repo.ListJobs(ctx, replay.JobFilter{CollectionID: capture.NewID()}); len(page.Items) != 0 {
		t.Errorf("filter leaked: %+v", page.Items)
	}

	// the history survives deleting the collection
	if err := cols.Delete(ctx, col.ID); err != nil {
		t.Fatal(err)
	}
	if j, err := repo.GetJob(ctx, job.ID); err != nil || j.CollectionID != "" {
		t.Errorf("after deleting the collection: %+v err=%v", j, err)
	}
}

func TestCancellingAQueuedCollectionJobCountsEverythingAsSkipped(t *testing.T) {
	repo, captures, env := setupReplay(t)
	ctx := context.Background()
	c1, c2 := sample(0), sample(time.Second)
	save(t, captures, c1)
	save(t, captures, c2)
	job := replay.Job{ID: capture.NewID(), EnvironmentID: env.ID, Mode: replay.ModeSequential, Status: replay.JobQueued, Concurrency: 1, Total: 2, Options: json.RawMessage(`{}`), CreatedAt: base}
	rs := []replay.Result{
		{ID: capture.NewID(), CaptureID: c1.ID, Position: 0, Status: replay.ResultPending, CreatedAt: base},
		{ID: capture.NewID(), CaptureID: c2.ID, Position: 1, Status: replay.ResultPending, CreatedAt: base},
	}
	if err := repo.CreateJob(ctx, job, rs); err != nil {
		t.Fatal(err)
	}
	if ok, err := repo.CancelQueued(ctx, job.ID, base); !ok || err != nil {
		t.Fatalf("cancel = %v %v", ok, err)
	}
	if got, _ := repo.GetJob(ctx, job.ID); got.Skipped != 2 || got.Status != replay.JobCancelled {
		t.Fatalf("job = %+v", got)
	}
}
