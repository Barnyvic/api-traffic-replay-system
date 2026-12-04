package environment

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

var (
	ErrNotFound          = errors.New("environment not found")
	ErrDuplicate         = errors.New("an environment with that name already exists")
	ErrInUse             = errors.New("environment has replay history")
	ErrProductionBlocked = errors.New("production environments cannot be enabled for replay")
)

type ValidationError struct{ Problems []string }

func (e *ValidationError) Error() string {
	return "invalid environment: " + strings.Join(e.Problems, "; ")
}

type Environment struct {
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

func (e Environment) Allows(method string) bool {
	m := strings.ToUpper(method)
	for _, a := range e.AllowedMethods {
		if a == m {
			return true
		}
	}
	return false
}

type Repository interface {
	Create(ctx context.Context, e Environment) (Environment, error)
	Get(ctx context.Context, id string) (Environment, error)
	List(ctx context.Context) ([]Environment, error)
	Update(ctx context.Context, e Environment) (Environment, error)
	Delete(ctx context.Context, id string) error
}

type Input struct {
	Name           string
	BaseURL        string
	CredentialRef  string
	Enabled        bool
	AllowInternal  bool
	Production     bool
	AllowedMethods []string
}

type Patch struct {
	Name           *string
	BaseURL        *string
	CredentialRef  *string
	Enabled        *bool
	AllowInternal  *bool
	Production     *bool
	AllowedMethods *[]string
}

type Service struct {
	repo            Repository
	allowProduction bool
	now             func() time.Time
	newID           func() string
}

func NewService(repo Repository, allowProduction bool, newID func() string) *Service {
	return &Service{repo: repo, allowProduction: allowProduction, now: time.Now, newID: newID}
}

func (s *Service) Create(ctx context.Context, in Input) (Environment, error) {
	e := Environment{
		ID:             s.newID(),
		Name:           strings.TrimSpace(in.Name),
		BaseURL:        strings.TrimSpace(in.BaseURL),
		CredentialRef:  strings.TrimSpace(in.CredentialRef),
		Enabled:        in.Enabled,
		AllowInternal:  in.AllowInternal,
		Production:     in.Production,
		AllowedMethods: in.AllowedMethods,
	}
	if len(e.AllowedMethods) == 0 {
		e.AllowedMethods = append([]string(nil), DefaultAllowedMethods...)
	}
	if err := s.check(&e); err != nil {
		return Environment{}, err
	}
	now := s.now().UTC()
	e.CreatedAt, e.UpdatedAt = now, now
	return s.repo.Create(ctx, e)
}

func (s *Service) Update(ctx context.Context, id string, p Patch) (Environment, error) {
	e, err := s.repo.Get(ctx, id)
	if err != nil {
		return Environment{}, err
	}
	if p.Name != nil {
		e.Name = strings.TrimSpace(*p.Name)
	}
	if p.BaseURL != nil {
		e.BaseURL = strings.TrimSpace(*p.BaseURL)
	}
	if p.CredentialRef != nil {
		e.CredentialRef = strings.TrimSpace(*p.CredentialRef)
	}
	if p.Enabled != nil {
		e.Enabled = *p.Enabled
	}
	if p.AllowInternal != nil {
		e.AllowInternal = *p.AllowInternal
	}
	if p.Production != nil {
		e.Production = *p.Production
	}
	if p.AllowedMethods != nil {
		e.AllowedMethods = *p.AllowedMethods
	}
	if err := s.check(&e); err != nil {
		return Environment{}, err
	}
	e.UpdatedAt = s.now().UTC()
	return s.repo.Update(ctx, e)
}

func (s *Service) Get(ctx context.Context, id string) (Environment, error) {
	return s.repo.Get(ctx, id)
}

func (s *Service) List(ctx context.Context) ([]Environment, error) {
	return s.repo.List(ctx)
}

func (s *Service) Delete(ctx context.Context, id string) error {
	return s.repo.Delete(ctx, id)
}

func (s *Service) check(e *Environment) error {
	var problems []string
	if e.Name == "" || len(e.Name) > 100 {
		problems = append(problems, "name must be 1 to 100 characters")
	}
	if _, err := ValidateBaseURL(e.BaseURL, e.AllowInternal); err != nil {
		problems = append(problems, "baseUrl: "+err.Error())
	}
	if err := ValidateCredentialRef(e.CredentialRef); err != nil {
		problems = append(problems, "credentialRef: "+err.Error())
	}
	methods, err := NormalizeMethods(e.AllowedMethods)
	if err != nil {
		problems = append(problems, "allowedMethods: "+err.Error())
	}
	if len(problems) > 0 {
		return &ValidationError{Problems: problems}
	}
	e.AllowedMethods = methods
	if e.Production && e.Enabled && !s.allowProduction {
		return fmt.Errorf("%w (set ALLOW_PRODUCTION_REPLAY to override)", ErrProductionBlocked)
	}
	return nil
}
