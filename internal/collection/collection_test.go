package collection

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
)

type fakeRepo struct {
	created    Collection
	createdIDs []string
	addedIDs   []string
	addMax     int
	err        error
}

func (f *fakeRepo) Create(_ context.Context, c Collection, ids []string) (Collection, error) {
	f.created, f.createdIDs = c, ids
	return c, f.err
}
func (f *fakeRepo) Get(context.Context, string) (Collection, error) { return f.created, f.err }
func (f *fakeRepo) List(context.Context) ([]Collection, error)      { return nil, f.err }
func (f *fakeRepo) Delete(context.Context, string) error            { return f.err }
func (f *fakeRepo) AddCaptures(_ context.Context, _ string, ids []string, max int, _ time.Time) error {
	f.addedIDs, f.addMax = ids, max
	return f.err
}
func (f *fakeRepo) RemoveCapture(context.Context, string, string, time.Time) error { return f.err }
func (f *fakeRepo) CaptureIDs(context.Context, string) ([]string, error)           { return nil, f.err }

func problems(t *testing.T, err error) string {
	t.Helper()
	var ie *InputError
	if !errors.As(err, &ie) {
		t.Fatalf("want *InputError, got %v", err)
	}
	return strings.Join(ie.Problems, "|")
}

func TestCreateValidates(t *testing.T) {
	s := NewService(&fakeRepo{}, nil)
	ctx := context.Background()

	for name, in := range map[string]Input{
		"no name":      {Name: "  "},
		"long name":    {Name: strings.Repeat("a", 101)},
		"control char": {Name: "a\nb"},
		"long desc":    {Name: "ok", Description: strings.Repeat("d", 501)},
		"bad id":       {Name: "ok", CaptureIDs: []string{"nope"}},
		"too many":     {Name: "ok", CaptureIDs: make([]string, MaxCapturesPerCollection+1)},
	} {
		if _, err := s.Create(ctx, in); err == nil {
			t.Errorf("%s: want an error", name)
		} else {
			_ = problems(t, err)
		}
	}
}

func TestCreateNormalises(t *testing.T) {
	repo := &fakeRepo{}
	s := NewService(repo, func() string { return "col-1" })
	a, b := capture.NewID(), capture.NewID()

	c, err := s.Create(context.Background(), Input{Name: "  Checkout  ", Description: " flow ", CaptureIDs: []string{"cap_" + a, b, a}})
	if err != nil {
		t.Fatal(err)
	}
	if c.Name != "Checkout" || c.Description != "flow" || c.ID != "col-1" {
		t.Errorf("collection = %+v", c)
	}
	if len(repo.createdIDs) != 2 || repo.createdIDs[0] != a || repo.createdIDs[1] != b {
		t.Errorf("ids = %v", repo.createdIDs)
	}
}

func TestAddCapturesNeedsIDsAndPassesTheLimit(t *testing.T) {
	repo := &fakeRepo{}
	s := NewService(repo, nil)
	if _, err := s.AddCaptures(context.Background(), "x", nil); err == nil {
		t.Fatal("an empty add is a mistake")
	}
	if _, err := s.AddCaptures(context.Background(), "x", []string{capture.NewID()}); err != nil {
		t.Fatal(err)
	}
	if repo.addMax != MaxCapturesPerCollection {
		t.Errorf("limit = %d", repo.addMax)
	}
	if err := s.RemoveCapture(context.Background(), "x", "bad"); !errors.Is(err, ErrNotMember) {
		t.Errorf("malformed capture id: %v", err)
	}
}
