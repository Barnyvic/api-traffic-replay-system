package storage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Barnyvic/api-traffic-replay-system/internal/capture"
	"github.com/Barnyvic/api-traffic-replay-system/internal/collection"
)

type CollectionRepo struct{ pool *pgxpool.Pool }

func NewCollectionRepo(pool *pgxpool.Pool) *CollectionRepo { return &CollectionRepo{pool: pool} }

const collectionSelect = `
	SELECT c.id, c.name, c.description, c.created_at, c.updated_at,
	       (SELECT count(*) FROM collection_captures cc WHERE cc.collection_id = c.id)
	FROM collections c`

func (r *CollectionRepo) Create(ctx context.Context, c collection.Collection, captureIDs []string) (collection.Collection, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return collection.Collection{}, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx)

	_, err = tx.Exec(ctx, `INSERT INTO collections (id, name, description, created_at, updated_at) VALUES ($1,$2,$3,$4,$5)`,
		c.ID, c.Name, nullIfEmpty(c.Description), c.CreatedAt, c.UpdatedAt)
	if isPgCode(err, "23505") {
		return collection.Collection{}, collection.ErrDuplicate
	}
	if err != nil {
		return collection.Collection{}, fmt.Errorf("insert collection: %w", err)
	}
	if err := insertMembers(ctx, tx, c.ID, captureIDs, collection.MaxCapturesPerCollection, c.CreatedAt); err != nil {
		return collection.Collection{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return collection.Collection{}, fmt.Errorf("commit: %w", err)
	}
	return r.Get(ctx, c.ID)
}

func (r *CollectionRepo) Get(ctx context.Context, id string) (collection.Collection, error) {
	if !capture.IsValidID(id) {
		return collection.Collection{}, collection.ErrNotFound
	}
	c, err := scanCollection(r.pool.QueryRow(ctx, collectionSelect+` WHERE c.id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return collection.Collection{}, collection.ErrNotFound
	}
	return c, err
}

func (r *CollectionRepo) List(ctx context.Context) ([]collection.Collection, error) {
	rows, err := r.pool.Query(ctx, collectionSelect+` ORDER BY lower(c.name), c.id`)
	if err != nil {
		return nil, fmt.Errorf("list collections: %w", err)
	}
	defer rows.Close()
	out := []collection.Collection{}
	for rows.Next() {
		c, err := scanCollection(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (r *CollectionRepo) Delete(ctx context.Context, id string) error {
	if !capture.IsValidID(id) {
		return collection.ErrNotFound
	}
	tag, err := r.pool.Exec(ctx, `DELETE FROM collections WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete collection: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return collection.ErrNotFound
	}
	return nil
}

func (r *CollectionRepo) AddCaptures(ctx context.Context, id string, captureIDs []string, max int, at time.Time) error {
	if !capture.IsValidID(id) {
		return collection.ErrNotFound
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx)

	// the row lock serialises concurrent additions so the size limit cannot be raced past
	var locked string
	if err := tx.QueryRow(ctx, `SELECT id FROM collections WHERE id = $1 FOR UPDATE`, id).Scan(&locked); errors.Is(err, pgx.ErrNoRows) {
		return collection.ErrNotFound
	} else if err != nil {
		return fmt.Errorf("lock collection: %w", err)
	}
	if err := insertMembers(ctx, tx, id, captureIDs, max, at); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE collections SET updated_at = $2 WHERE id = $1`, id, at); err != nil {
		return fmt.Errorf("touch collection: %w", err)
	}
	return tx.Commit(ctx)
}

func insertMembers(ctx context.Context, tx pgx.Tx, id string, captureIDs []string, max int, at time.Time) error {
	if len(captureIDs) == 0 {
		return nil
	}
	var found int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM captures WHERE id = ANY($1::uuid[])`, captureIDs).Scan(&found); err != nil {
		return fmt.Errorf("check captures: %w", err)
	}
	if found != len(captureIDs) {
		return collection.ErrCaptureNotFound
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO collection_captures (collection_id, capture_id, added_at)
		SELECT $1, unnest($2::uuid[]), $3
		ON CONFLICT DO NOTHING`, id, captureIDs, at); err != nil {
		return fmt.Errorf("add captures: %w", err)
	}
	var total int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM collection_captures WHERE collection_id = $1`, id).Scan(&total); err != nil {
		return fmt.Errorf("count captures: %w", err)
	}
	if total > max {
		return collection.ErrTooLarge
	}
	return nil
}

func (r *CollectionRepo) RemoveCapture(ctx context.Context, id, captureID string, at time.Time) error {
	if !capture.IsValidID(id) {
		return collection.ErrNotFound
	}
	if _, err := r.Get(ctx, id); err != nil {
		return err
	}
	tag, err := r.pool.Exec(ctx, `DELETE FROM collection_captures WHERE collection_id = $1 AND capture_id = $2`, id, captureID)
	if err != nil {
		return fmt.Errorf("remove capture: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return collection.ErrNotMember
	}
	_, err = r.pool.Exec(ctx, `UPDATE collections SET updated_at = $2 WHERE id = $1`, id, at)
	return err
}

func (r *CollectionRepo) CaptureIDs(ctx context.Context, id string) ([]string, error) {
	if !capture.IsValidID(id) {
		return nil, collection.ErrNotFound
	}
	rows, err := r.pool.Query(ctx, `
		SELECT cc.capture_id FROM collection_captures cc JOIN captures c ON c.id = cc.capture_id
		WHERE cc.collection_id = $1 ORDER BY c.created_at, c.id`, id)
	if err != nil {
		return nil, fmt.Errorf("list collection captures: %w", err)
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var cid string
		if err := rows.Scan(&cid); err != nil {
			return nil, err
		}
		out = append(out, cid)
	}
	return out, rows.Err()
}

func scanCollection(row pgx.Row) (collection.Collection, error) {
	var (
		c    collection.Collection
		desc *string
	)
	if err := row.Scan(&c.ID, &c.Name, &desc, &c.CreatedAt, &c.UpdatedAt, &c.CaptureCount); err != nil {
		return collection.Collection{}, err
	}
	c.Description = deref(desc)
	c.CreatedAt, c.UpdatedAt = c.CreatedAt.UTC(), c.UpdatedAt.UTC()
	return c, nil
}
