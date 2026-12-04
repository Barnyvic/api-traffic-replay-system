package storage

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/environment"
)

type EnvironmentRepo struct{ pool *pgxpool.Pool }

func NewEnvironmentRepo(pool *pgxpool.Pool) *EnvironmentRepo { return &EnvironmentRepo{pool: pool} }

const environmentColumns = `id, name, base_url, credential_ref, enabled, allow_internal, production, allowed_methods, created_at, updated_at`

func (r *EnvironmentRepo) Create(ctx context.Context, e environment.Environment) (environment.Environment, error) {
	_, err := r.pool.Exec(ctx, `
		INSERT INTO environments (`+environmentColumns+`)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
		e.ID, e.Name, e.BaseURL, nullIfEmpty(e.CredentialRef), e.Enabled, e.AllowInternal, e.Production,
		e.AllowedMethods, e.CreatedAt, e.UpdatedAt)
	if isPgCode(err, "23505") {
		return environment.Environment{}, environment.ErrDuplicate
	}
	if err != nil {
		return environment.Environment{}, fmt.Errorf("insert environment: %w", err)
	}
	return e, nil
}

func (r *EnvironmentRepo) Get(ctx context.Context, id string) (environment.Environment, error) {
	if !capture.IsValidID(id) {
		return environment.Environment{}, environment.ErrNotFound
	}
	e, err := scanEnvironment(r.pool.QueryRow(ctx, `SELECT `+environmentColumns+` FROM environments WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return environment.Environment{}, environment.ErrNotFound
	}
	return e, err
}

func (r *EnvironmentRepo) List(ctx context.Context) ([]environment.Environment, error) {
	rows, err := r.pool.Query(ctx, `SELECT `+environmentColumns+` FROM environments ORDER BY lower(name), id`)
	if err != nil {
		return nil, fmt.Errorf("list environments: %w", err)
	}
	defer rows.Close()
	out := []environment.Environment{}
	for rows.Next() {
		e, err := scanEnvironment(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (r *EnvironmentRepo) Update(ctx context.Context, e environment.Environment) (environment.Environment, error) {
	tag, err := r.pool.Exec(ctx, `
		UPDATE environments SET name=$2, base_url=$3, credential_ref=$4, enabled=$5, allow_internal=$6,
		       production=$7, allowed_methods=$8, updated_at=$9
		WHERE id=$1`,
		e.ID, e.Name, e.BaseURL, nullIfEmpty(e.CredentialRef), e.Enabled, e.AllowInternal, e.Production,
		e.AllowedMethods, e.UpdatedAt)
	if isPgCode(err, "23505") {
		return environment.Environment{}, environment.ErrDuplicate
	}
	if err != nil {
		return environment.Environment{}, fmt.Errorf("update environment: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return environment.Environment{}, environment.ErrNotFound
	}
	return e, nil
}

func (r *EnvironmentRepo) Delete(ctx context.Context, id string) error {
	if !capture.IsValidID(id) {
		return environment.ErrNotFound
	}
	tag, err := r.pool.Exec(ctx, `DELETE FROM environments WHERE id = $1`, id)
	if isPgCode(err, "23503") {
		return environment.ErrInUse
	}
	if err != nil {
		return fmt.Errorf("delete environment: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return environment.ErrNotFound
	}
	return nil
}

func scanEnvironment(row pgx.Row) (environment.Environment, error) {
	var (
		e   environment.Environment
		ref *string
	)
	if err := row.Scan(&e.ID, &e.Name, &e.BaseURL, &ref, &e.Enabled, &e.AllowInternal, &e.Production,
		&e.AllowedMethods, &e.CreatedAt, &e.UpdatedAt); err != nil {
		return environment.Environment{}, err
	}
	e.CredentialRef = deref(ref)
	e.CreatedAt, e.UpdatedAt = e.CreatedAt.UTC(), e.UpdatedAt.UTC()
	return e, nil
}

func isPgCode(err error, code string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == code
}
