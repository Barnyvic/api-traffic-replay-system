package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/collection"
)

func newCollection(name string) collection.Collection {
	return collection.Collection{ID: capture.NewID(), Name: name, Description: "d", CreatedAt: base, UpdatedAt: base}
}

func TestCollectionMembershipAndOrder(t *testing.T) {
	captures, pool := testPool(t)
	repo := NewCollectionRepo(pool)
	ctx := context.Background()

	// stored out of arrival order on purpose
	late, early, middle := sample(2*time.Minute), sample(0), sample(time.Minute)
	for _, c := range []capture.Capture{late, early, middle} {
		save(t, captures, c)
	}

	c, err := repo.Create(ctx, newCollection("checkout flow"), []string{late.ID, early.ID})
	if err != nil {
		t.Fatal(err)
	}
	if c.CaptureCount != 2 || c.Name != "checkout flow" || c.Description != "d" {
		t.Fatalf("created: %+v", c)
	}
	if err := repo.AddCaptures(ctx, c.ID, []string{middle.ID, early.ID}, 10, base.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	ids, err := repo.CaptureIDs(ctx, c.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != 3 || ids[0] != early.ID || ids[1] != middle.ID || ids[2] != late.ID {
		t.Fatalf("members must come back in arrival order: %v", ids)
	}
	got, _ := repo.Get(ctx, c.ID)
	if got.CaptureCount != 3 || !got.UpdatedAt.Equal(base.Add(time.Hour)) {
		t.Fatalf("after add: %+v", got)
	}

	if err := repo.RemoveCapture(ctx, c.ID, middle.ID, base); err != nil {
		t.Fatal(err)
	}
	if err := repo.RemoveCapture(ctx, c.ID, middle.ID, base); !errors.Is(err, collection.ErrNotMember) {
		t.Fatalf("removing twice: %v", err)
	}
	list, _ := repo.List(ctx)
	if len(list) != 1 || list[0].CaptureCount != 2 {
		t.Fatalf("list: %+v", list)
	}

	// deleting a capture takes it out of the collection
	if err := captures.Delete(ctx, early.ID); err != nil {
		t.Fatal(err)
	}
	if ids, _ := repo.CaptureIDs(ctx, c.ID); len(ids) != 1 {
		t.Fatalf("after deleting a capture: %v", ids)
	}

	if err := repo.Delete(ctx, c.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Get(ctx, c.ID); !errors.Is(err, collection.ErrNotFound) {
		t.Fatalf("after delete: %v", err)
	}
}

func TestCollectionRules(t *testing.T) {
	captures, pool := testPool(t)
	repo := NewCollectionRepo(pool)
	ctx := context.Background()
	a, b, c := sample(0), sample(time.Second), sample(2*time.Second)
	for _, x := range []capture.Capture{a, b, c} {
		save(t, captures, x)
	}

	if _, err := repo.Create(ctx, newCollection("Suite"), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Create(ctx, newCollection("suite"), nil); !errors.Is(err, collection.ErrDuplicate) {
		t.Fatalf("names are unique ignoring case: %v", err)
	}
	if _, err := repo.Create(ctx, newCollection("ghosts"), []string{capture.NewID()}); !errors.Is(err, collection.ErrCaptureNotFound) {
		t.Fatalf("unknown capture: %v", err)
	}
	if list, _ := repo.List(ctx); len(list) != 1 {
		t.Fatalf("a failed create must not leave a collection behind: %+v", list)
	}

	col, _ := repo.Create(ctx, newCollection("small"), []string{a.ID})
	if err := repo.AddCaptures(ctx, col.ID, []string{b.ID, c.ID}, 2, base); !errors.Is(err, collection.ErrTooLarge) {
		t.Fatalf("size limit: %v", err)
	}
	if got, _ := repo.Get(ctx, col.ID); got.CaptureCount != 1 {
		t.Fatalf("a rejected add must change nothing: %+v", got)
	}
	if err := repo.AddCaptures(ctx, capture.NewID(), []string{a.ID}, 5, base); !errors.Is(err, collection.ErrNotFound) {
		t.Fatalf("unknown collection: %v", err)
	}
	if err := repo.AddCaptures(ctx, col.ID, []string{capture.NewID()}, 5, base); !errors.Is(err, collection.ErrCaptureNotFound) {
		t.Fatalf("unknown capture on add: %v", err)
	}
	if _, err := repo.Get(ctx, "not-a-uuid"); !errors.Is(err, collection.ErrNotFound) {
		t.Fatalf("malformed id: %v", err)
	}
}
