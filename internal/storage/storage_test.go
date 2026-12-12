package storage

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
)

func testPool(t *testing.T) (*CaptureRepo, *pgxpool.Pool) {
	t.Helper()
	url := os.Getenv("REPLAYFLOW_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("REPLAYFLOW_TEST_DATABASE_URL not set")
	}
	if err := Migrate(url); err != nil {
		t.Fatal(err)
	}
	pool, err := Open(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(context.Background(), `TRUNCATE captures, environments, replay_jobs, collections CASCADE`); err != nil {
		t.Fatal(err)
	}
	return NewCaptureRepo(pool), pool
}

var base = time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)

func sample(offset time.Duration) capture.Capture {
	return capture.Capture{
		ID:               capture.NewID(),
		ServiceName:      "payments",
		Environment:      "production",
		Method:           "POST",
		URL:              "/payments?page=1",
		Path:             "/payments",
		RequestID:        "req-1",
		RequestHeaders:   map[string][]string{"Content-Type": {"application/json"}, "Authorization": {"[REDACTED]"}},
		RequestBody:      json.RawMessage(`{"amount":10}`),
		ResponseStatus:   201,
		ResponseHeaders:  map[string][]string{"Content-Type": {"application/json"}},
		ResponseBody:     json.RawMessage(`{"id":"pay_1"}`),
		DurationMs:       42,
		RedactionVersion: "v1",
		Redacted:         true,
		CreatedAt:        base.Add(offset),
	}
}

func save(t *testing.T, r *CaptureRepo, c capture.Capture) capture.Capture {
	t.Helper()
	if err := r.Save(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestMigrateIsIdempotent(t *testing.T) {
	url := os.Getenv("REPLAYFLOW_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("REPLAYFLOW_TEST_DATABASE_URL not set")
	}
	for i := 0; i < 2; i++ {
		if err := Migrate(url); err != nil {
			t.Fatalf("run %d: %v", i+1, err)
		}
	}
}

func TestMigrateURLScheme(t *testing.T) {
	cases := map[string]string{
		"postgres://u:p@h:5432/db?sslmode=disable":   "pgx5://u:p@h:5432/db?sslmode=disable",
		"postgresql://u:p@h:5432/db?sslmode=disable": "pgx5://u:p@h:5432/db?sslmode=disable",
		"pgx5://already/db":                          "pgx5://already/db",
	}
	for in, want := range cases {
		if got := migrateURL(in); got != want {
			t.Errorf("migrateURL(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestSaveAndGetRoundTrip(t *testing.T) {
	repo, _ := testPool(t)
	want := save(t, repo, sample(0))

	got, err := repo.Get(context.Background(), want.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != want.ID || got.Path != "/payments" || got.URL != want.URL || got.RequestID != "req-1" ||
		got.ResponseStatus != 201 || got.DurationMs != 42 || got.RedactionVersion != "v1" || !got.Redacted {
		t.Errorf("round trip mismatch: %+v", got)
	}
	if string(got.RequestBody) != `{"amount": 10}` && string(got.RequestBody) != `{"amount":10}` {
		t.Errorf("request body = %s", got.RequestBody)
	}
	if got.RequestHeaders["Authorization"][0] != "[REDACTED]" || got.ResponseHeaders["Content-Type"][0] != "application/json" {
		t.Errorf("headers = %v / %v", got.RequestHeaders, got.ResponseHeaders)
	}
	if !got.CreatedAt.Equal(want.CreatedAt) || got.CreatedAt.Location() != time.UTC {
		t.Errorf("createdAt = %v want %v (UTC)", got.CreatedAt, want.CreatedAt)
	}
}

func TestSaveWithoutBodiesStoresNulls(t *testing.T) {
	repo, _ := testPool(t)
	c := sample(0)
	c.RequestBody, c.ResponseBody = nil, nil
	c.RequestBodyOmitted, c.ResponseBodyOmitted = capture.OmittedTooLarge, capture.OmittedUnsupportedType
	c.BodyTruncated, c.RequestID = true, ""
	save(t, repo, c)

	got, err := repo.Get(context.Background(), c.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.RequestBody != nil || got.ResponseBody != nil {
		t.Errorf("bodies should be absent: %s / %s", got.RequestBody, got.ResponseBody)
	}
	if got.RequestBodyOmitted != capture.OmittedTooLarge || got.ResponseBodyOmitted != capture.OmittedUnsupportedType || !got.BodyTruncated || got.RequestID != "" {
		t.Errorf("omission details lost: %+v", got)
	}
}

func TestSaveRejectsDuplicateID(t *testing.T) {
	repo, _ := testPool(t)
	c := save(t, repo, sample(0))
	if err := repo.Save(context.Background(), c); err == nil {
		t.Fatal("saving the same capture id twice must fail")
	}
}

func TestGetUnknownAndMalformedIDs(t *testing.T) {
	repo, _ := testPool(t)
	for _, id := range []string{capture.NewID(), "not-a-uuid", "", "'; DROP TABLE captures;--"} {
		if _, err := repo.Get(context.Background(), id); err != capture.ErrNotFound {
			t.Errorf("Get(%q) = %v, want ErrNotFound", id, err)
		}
	}
}

func TestDelete(t *testing.T) {
	repo, _ := testPool(t)
	c := save(t, repo, sample(0))

	if err := repo.Delete(context.Background(), c.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Get(context.Background(), c.ID); err != capture.ErrNotFound {
		t.Fatalf("after delete: %v", err)
	}
	if err := repo.Delete(context.Background(), c.ID); err != capture.ErrNotFound {
		t.Fatalf("second delete = %v, want ErrNotFound", err)
	}
	if err := repo.Delete(context.Background(), "garbage"); err != capture.ErrNotFound {
		t.Fatalf("malformed id delete = %v, want ErrNotFound", err)
	}
}

func TestListFilters(t *testing.T) {
	repo, _ := testPool(t)
	a := sample(0)
	b := sample(time.Minute)
	b.ServiceName, b.Environment, b.Method, b.Path, b.URL, b.ResponseStatus, b.RequestID = "users", "staging", "GET", "/users/42", "/users/42", 404, "req-2"
	c := sample(2 * time.Minute)
	c.Path, c.URL = "/payments/refunds", "/payments/refunds"
	for _, x := range []capture.Capture{a, b, c} {
		save(t, repo, x)
	}

	ids := func(f capture.ListFilter) []string {
		t.Helper()
		page, err := repo.List(context.Background(), f)
		if err != nil {
			t.Fatal(err)
		}
		out := make([]string, len(page.Items))
		for i, it := range page.Items {
			out[i] = it.ID
		}
		return out
	}
	eq := func(name string, got []string, want ...capture.Capture) {
		t.Helper()
		if len(got) != len(want) {
			t.Errorf("%s: got %d items, want %d", name, len(got), len(want))
			return
		}
		for i := range want {
			if got[i] != want[i].ID {
				t.Errorf("%s: item %d mismatch", name, i)
			}
		}
	}

	eq("no filter, newest first", ids(capture.ListFilter{}), c, b, a)
	eq("service", ids(capture.ListFilter{ServiceName: "users"}), b)
	eq("environment", ids(capture.ListFilter{Environment: "staging"}), b)
	eq("method is case-insensitive", ids(capture.ListFilter{Method: "get"}), b)
	eq("exact path", ids(capture.ListFilter{Path: "/payments"}), a)
	eq("path prefix", ids(capture.ListFilter{Path: "/payments*"}), c, a)
	eq("status", ids(capture.ListFilter{Status: 404}), b)
	eq("request id", ids(capture.ListFilter{RequestID: "req-2"}), b)
	eq("from", ids(capture.ListFilter{From: base.Add(time.Minute)}), c, b)
	eq("to", ids(capture.ListFilter{To: base.Add(time.Minute)}), b, a)
	eq("combined", ids(capture.ListFilter{ServiceName: "payments", Status: 201, From: base.Add(time.Second)}), c)
	eq("no match", ids(capture.ListFilter{ServiceName: "nope"}))
}

func TestListPathPrefixTreatsWildcardCharsLiterally(t *testing.T) {
	repo, _ := testPool(t)
	a, b := sample(0), sample(time.Second)
	a.Path, b.Path = "/a_b/x", "/aXb/x"
	save(t, repo, a)
	save(t, repo, b)

	page, err := repo.List(context.Background(), capture.ListFilter{Path: "/a_b*"})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0].ID != a.ID {
		t.Fatalf("'_' must not act as a SQL wildcard: %d items", len(page.Items))
	}
}

func TestListPaginationIsStableWithEqualTimestamps(t *testing.T) {
	repo, _ := testPool(t)
	const total = 25
	want := map[string]bool{}
	for i := 0; i < total; i++ {
		c := sample(time.Duration(i/5) * time.Second) // five captures share each timestamp
		save(t, repo, c)
		want[c.ID] = true
	}

	seen := map[string]bool{}
	cursor, pages := "", 0
	for {
		page, err := repo.List(context.Background(), capture.ListFilter{Limit: 7, Cursor: cursor})
		if err != nil {
			t.Fatal(err)
		}
		pages++
		for _, it := range page.Items {
			if seen[it.ID] {
				t.Fatalf("capture %s appeared on two pages", it.ID)
			}
			seen[it.ID] = true
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
	if len(seen) != total || pages != 4 {
		t.Fatalf("saw %d of %d captures over %d pages (want 4 pages)", len(seen), total, pages)
	}
}

func TestListLimitIsClamped(t *testing.T) {
	repo, _ := testPool(t)
	for i := 0; i < 3; i++ {
		save(t, repo, sample(time.Duration(i)*time.Second))
	}
	page, err := repo.List(context.Background(), capture.ListFilter{Limit: 100000})
	if err != nil || len(page.Items) != 3 || page.NextCursor != "" {
		t.Fatalf("items=%d next=%q err=%v", len(page.Items), page.NextCursor, err)
	}
}

func TestListRejectsBadCursors(t *testing.T) {
	repo, _ := testPool(t)
	for _, cur := range []string{"!!!", "bm90LWEtY3Vyc29y", "MjAyNi0xMi0wM3xub3QtYS11dWlk"} {
		if _, err := repo.List(context.Background(), capture.ListFilter{Cursor: cur}); err != capture.ErrInvalidCursor {
			t.Errorf("cursor %q: %v, want ErrInvalidCursor", cur, err)
		}
	}
}

func TestCursorRoundTrip(t *testing.T) {
	at := time.Date(2026, 12, 3, 10, 0, 0, 123456000, time.UTC)
	id := capture.NewID()
	gotAt, gotID, err := decodeCursor(encodeCursor(at, id))
	if err != nil || !gotAt.Equal(at) || gotID != id {
		t.Fatalf("got %v %v %v", gotAt, gotID, err)
	}
}
