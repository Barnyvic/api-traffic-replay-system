// Package collection groups captures into named, reusable sets that can be replayed together.
package collection

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
)

const (
	MaxCapturesPerCollection = 1000
	maxNameLen               = 100
	maxDescriptionLen        = 500
)

var (
	ErrNotFound        = errors.New("collection not found")
	ErrDuplicate       = errors.New("a collection with that name already exists")
	ErrCaptureNotFound = errors.New("one or more captures do not exist")
	ErrNotMember       = errors.New("the capture is not in the collection")
	ErrTooLarge        = errors.New("a collection can hold at most 1000 captures")
)

type Collection struct {
	ID           string    `json:"id"`
	Name         string    `json:"name"`
	Description  string    `json:"description,omitempty"`
	CaptureCount int       `json:"captureCount"`
	CreatedAt    time.Time `json:"createdAt"`
	UpdatedAt    time.Time `json:"updatedAt"`
}

type Input struct {
	Name        string
	Description string
	CaptureIDs  []string
}

type InputError struct{ Problems []string }

func (e *InputError) Error() string { return "invalid collection: " + strings.Join(e.Problems, "; ") }

type Repository interface {
	Create(ctx context.Context, c Collection, captureIDs []string) (Collection, error)
	Get(ctx context.Context, id string) (Collection, error)
	List(ctx context.Context) ([]Collection, error)
	Delete(ctx context.Context, id string) error
	AddCaptures(ctx context.Context, id string, captureIDs []string, max int, at time.Time) error
	RemoveCapture(ctx context.Context, id, captureID string, at time.Time) error
	// CaptureIDs returns the members in the order they originally arrived (capture time, then id): the replay order.
	CaptureIDs(ctx context.Context, id string) ([]string, error)
}

type Service struct {
	repo  Repository
	newID func() string
	now   func() time.Time
}

func NewService(repo Repository, newID func() string) *Service {
	if newID == nil {
		newID = capture.NewID
	}
	return &Service{repo: repo, newID: newID, now: time.Now}
}

func (s *Service) Create(ctx context.Context, in Input) (Collection, error) {
	name := strings.TrimSpace(in.Name)
	desc := strings.TrimSpace(in.Description)
	problems := validateText(name, desc)
	ids, idProblems := normaliseIDs(in.CaptureIDs)
	problems = append(problems, idProblems...)
	if len(problems) > 0 {
		return Collection{}, &InputError{Problems: problems}
	}
	now := s.now().UTC()
	return s.repo.Create(ctx, Collection{ID: s.newID(), Name: name, Description: desc, CreatedAt: now, UpdatedAt: now}, ids)
}

func (s *Service) Get(ctx context.Context, id string) (Collection, error) {
	return s.repo.Get(ctx, id)
}

func (s *Service) List(ctx context.Context) ([]Collection, error) { return s.repo.List(ctx) }

func (s *Service) Delete(ctx context.Context, id string) error { return s.repo.Delete(ctx, id) }

func (s *Service) AddCaptures(ctx context.Context, id string, captureIDs []string) (Collection, error) {
	ids, problems := normaliseIDs(captureIDs)
	if len(ids) == 0 && len(problems) == 0 {
		problems = append(problems, "captureIds must list at least one capture")
	}
	if len(problems) > 0 {
		return Collection{}, &InputError{Problems: problems}
	}
	if err := s.repo.AddCaptures(ctx, id, ids, MaxCapturesPerCollection, s.now().UTC()); err != nil {
		return Collection{}, err
	}
	return s.repo.Get(ctx, id)
}

func (s *Service) RemoveCapture(ctx context.Context, id, captureID string) error {
	if !capture.IsValidID(captureID) {
		return ErrNotMember
	}
	return s.repo.RemoveCapture(ctx, id, captureID, s.now().UTC())
}

func (s *Service) CaptureIDs(ctx context.Context, id string) ([]string, error) {
	if _, err := s.repo.Get(ctx, id); err != nil {
		return nil, err
	}
	return s.repo.CaptureIDs(ctx, id)
}

func validateText(name, desc string) []string {
	var problems []string
	switch {
	case name == "":
		problems = append(problems, "name is required")
	case len([]rune(name)) > maxNameLen:
		problems = append(problems, "name must be at most 100 characters")
	case strings.IndexFunc(name, unicode.IsControl) >= 0:
		problems = append(problems, "name must not contain control characters")
	}
	if len([]rune(desc)) > maxDescriptionLen {
		problems = append(problems, "description must be at most 500 characters")
	}
	return problems
}

// normaliseIDs drops duplicates and rejects anything that cannot be a capture id.
func normaliseIDs(in []string) ([]string, []string) {
	if len(in) > MaxCapturesPerCollection {
		return nil, []string{"captureIds can hold at most 1000 captures"}
	}
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, raw := range in {
		id := strings.TrimPrefix(strings.TrimSpace(raw), "cap_")
		if !capture.IsValidID(id) {
			return nil, []string{"captureIds contains a value that is not a capture id"}
		}
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out, nil
}
