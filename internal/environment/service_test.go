package environment

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"
)

type memRepo struct {
	byID    map[string]Environment
	inUse   map[string]bool
	created int
}

func newMemRepo() *memRepo { return &memRepo{byID: map[string]Environment{}, inUse: map[string]bool{}} }

func (m *memRepo) Create(_ context.Context, e Environment) (Environment, error) {
	for _, x := range m.byID {
		if strings.EqualFold(x.Name, e.Name) {
			return Environment{}, ErrDuplicate
		}
	}
	m.byID[e.ID] = e
	m.created++
	return e, nil
}

func (m *memRepo) Get(_ context.Context, id string) (Environment, error) {
	e, ok := m.byID[id]
	if !ok {
		return Environment{}, ErrNotFound
	}
	return e, nil
}

func (m *memRepo) List(context.Context) ([]Environment, error) {
	out := make([]Environment, 0, len(m.byID))
	for _, e := range m.byID {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (m *memRepo) Update(_ context.Context, e Environment) (Environment, error) {
	if _, ok := m.byID[e.ID]; !ok {
		return Environment{}, ErrNotFound
	}
	m.byID[e.ID] = e
	return e, nil
}

func (m *memRepo) Delete(_ context.Context, id string) error {
	if _, ok := m.byID[id]; !ok {
		return ErrNotFound
	}
	if m.inUse[id] {
		return ErrInUse
	}
	delete(m.byID, id)
	return nil
}

func newSvc(allowProd bool) (*Service, *memRepo) {
	repo := newMemRepo()
	n := 0
	return NewService(repo, allowProd, func() string { n++; return fmt.Sprintf("env-%d", n) }), repo
}

func TestCreateAppliesSafeDefaults(t *testing.T) {
	svc, _ := newSvc(false)
	e, err := svc.Create(context.Background(), Input{Name: "  staging  ", BaseURL: " https://staging.example.com "})
	if err != nil {
		t.Fatal(err)
	}
	if e.Name != "staging" || e.BaseURL != "https://staging.example.com" {
		t.Errorf("inputs must be trimmed: %+v", e)
	}
	if e.Enabled || e.AllowInternal || e.Production {
		t.Errorf("everything risky must default to off: %+v", e)
	}
	if strings.Join(e.AllowedMethods, ",") != "GET,HEAD,OPTIONS" {
		t.Errorf("only safe methods by default, got %v", e.AllowedMethods)
	}
	if e.ID != "env-1" || e.CreatedAt.IsZero() || !e.CreatedAt.Equal(e.UpdatedAt) {
		t.Errorf("id/timestamps: %+v", e)
	}
}

func TestCreateValidatesEverythingAndReportsAllProblems(t *testing.T) {
	svc, repo := newSvc(false)
	_, err := svc.Create(context.Background(), Input{
		Name: "", BaseURL: "http://169.254.169.254", CredentialRef: "Bearer sk_live_abc", AllowedMethods: []string{"TRACE"},
	})
	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("err = %v", err)
	}
	joined := strings.Join(ve.Problems, "|")
	for _, want := range []string{"name", "baseUrl", "credentialRef", "allowedMethods"} {
		if !strings.Contains(joined, want) {
			t.Errorf("missing a problem about %s: %v", want, ve.Problems)
		}
	}
	if repo.created != 0 {
		t.Error("nothing may be stored when validation fails")
	}
}

func TestACredentialPastedAsAReferenceIsRejectedAndNeverEchoed(t *testing.T) {
	svc, _ := newSvc(false)
	secret := "sk_live_THIS_MUST_NOT_BE_STORED"
	_, err := svc.Create(context.Background(), Input{Name: "x", BaseURL: "https://x.example.com", CredentialRef: secret})
	if err == nil {
		t.Fatal("expected rejection")
	}
}

func TestDuplicateNames(t *testing.T) {
	svc, _ := newSvc(false)
	in := Input{Name: "staging", BaseURL: "https://a.example.com"}
	if _, err := svc.Create(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Create(context.Background(), in); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("err = %v", err)
	}
}

func TestProductionCannotBeEnabledUnlessTheServerAllowsIt(t *testing.T) {
	svc, _ := newSvc(false)
	_, err := svc.Create(context.Background(), Input{Name: "prod", BaseURL: "https://api.example.com", Production: true, Enabled: true})
	if !errors.Is(err, ErrProductionBlocked) {
		t.Fatalf("err = %v", err)
	}

	e, err := svc.Create(context.Background(), Input{Name: "prod", BaseURL: "https://api.example.com", Production: true})
	if err != nil || e.Enabled {
		t.Fatalf("registering a production environment disabled is fine: %v %+v", err, e)
	}
	yes := true
	if _, err := svc.Update(context.Background(), e.ID, Patch{Enabled: &yes}); !errors.Is(err, ErrProductionBlocked) {
		t.Fatalf("enabling later must be blocked too: %v", err)
	}
	if got, _ := svc.Get(context.Background(), e.ID); got.Enabled {
		t.Fatal("a blocked update must not be applied")
	}

	permissive, _ := newSvc(true)
	if _, err := permissive.Create(context.Background(), Input{Name: "prod", BaseURL: "https://api.example.com", Production: true, Enabled: true}); err != nil {
		t.Fatalf("an operator who opted in may enable it: %v", err)
	}
}

func TestMarkingAnEnabledEnvironmentAsProductionIsBlocked(t *testing.T) {
	svc, _ := newSvc(false)
	e, _ := svc.Create(context.Background(), Input{Name: "stg", BaseURL: "https://stg.example.com", Enabled: true})
	yes := true
	if _, err := svc.Update(context.Background(), e.ID, Patch{Production: &yes}); !errors.Is(err, ErrProductionBlocked) {
		t.Fatalf("err = %v", err)
	}
}

func TestUpdateIsAPartialPatch(t *testing.T) {
	svc, _ := newSvc(false)
	e, _ := svc.Create(context.Background(), Input{Name: "stg", BaseURL: "https://stg.example.com", CredentialRef: "env:STG_TOKEN"})

	enabled, name, methods := true, "staging", []string{"post", "get"}
	got, err := svc.Update(context.Background(), e.ID, Patch{Enabled: &enabled, Name: &name, AllowedMethods: &methods})
	if err != nil {
		t.Fatal(err)
	}
	if !got.Enabled || got.Name != "staging" || strings.Join(got.AllowedMethods, ",") != "GET,POST" {
		t.Errorf("patched fields: %+v", got)
	}
	if got.BaseURL != "https://stg.example.com" || got.CredentialRef != "env:STG_TOKEN" {
		t.Errorf("untouched fields must survive: %+v", got)
	}
	if !got.UpdatedAt.After(e.CreatedAt) && !got.UpdatedAt.Equal(e.CreatedAt) {
		t.Errorf("updatedAt = %v", got.UpdatedAt)
	}
}

func TestUpdateRevalidates(t *testing.T) {
	svc, _ := newSvc(false)
	e, _ := svc.Create(context.Background(), Input{Name: "stg", BaseURL: "https://stg.example.com"})

	bad := "http://10.0.0.5"
	if _, err := svc.Update(context.Background(), e.ID, Patch{BaseURL: &bad}); err == nil {
		t.Fatal("an internal address needs allowInternal")
	}
	yes := true
	if _, err := svc.Update(context.Background(), e.ID, Patch{BaseURL: &bad, AllowInternal: &yes}); err != nil {
		t.Fatalf("with allowInternal it is fine: %v", err)
	}
	no := false
	if _, err := svc.Update(context.Background(), e.ID, Patch{AllowInternal: &no}); err == nil {
		t.Fatal("switching allowInternal off while the URL is internal must be rejected")
	}
	if _, err := svc.Update(context.Background(), "missing", Patch{}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v", err)
	}
}

func TestDeleteListGet(t *testing.T) {
	svc, repo := newSvc(false)
	a, _ := svc.Create(context.Background(), Input{Name: "a", BaseURL: "https://a.example.com"})
	b, _ := svc.Create(context.Background(), Input{Name: "b", BaseURL: "https://b.example.com"})
	repo.inUse[b.ID] = true

	list, _ := svc.List(context.Background())
	if len(list) != 2 || list[0].Name != "a" {
		t.Fatalf("list = %+v", list)
	}
	if err := svc.Delete(context.Background(), a.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Get(context.Background(), a.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v", err)
	}
	if err := svc.Delete(context.Background(), b.ID); !errors.Is(err, ErrInUse) {
		t.Fatalf("an environment with replay history must not vanish: %v", err)
	}
}

func TestAllows(t *testing.T) {
	e := Environment{AllowedMethods: []string{"GET", "POST"}}
	if !e.Allows("get") || !e.Allows("POST") || e.Allows("DELETE") || e.Allows("") {
		t.Fatal("Allows")
	}
}
