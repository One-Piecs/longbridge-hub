package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

var ErrCursorExpired = fmt.Errorf("event prefix pruned: %w", ErrCursor)

// RetentionResult records the effect of a single bounded maintenance transaction.
// PrunedThrough is a dataset-specific event ID, not an event count.
type RetentionResult struct {
	Deleted       int64 `json:"deleted"`
	PrunedThrough int64 `json:"pruned_through"`
}

func (s *Store) retentionFloor(ctx context.Context, key string) (int64, error) {
	var floor int64
	err := s.db.QueryRowContext(ctx, `SELECT r.pruned_through FROM outbox_retention r JOIN datasets d ON d.id=r.dataset_id WHERE d.identity=?`, key).Scan(&floor)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return floor, err
}

// PruneEvents deletes a bounded oldest prefix for one dataset while preserving
// at least keep newest events (including the latest snapshot anchor). It is an
// explicit owner maintenance operation, never triggered by reads or startup.
// The deletion and durable floor advance commit together. Bar versions, commits,
// current bars, coverage and budgets are untouched. Older pins may expire.
func (s *Store) PruneEvents(ctx context.Context, d Dataset, keep, batch int) (RetentionResult, error) {
	var out RetentionResult
	key, err := d.Key()
	if err != nil {
		return out, err
	}
	if keep < 1 || keep > 1000000 || batch < 1 || batch > 2000 {
		return out, hub.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return out, sql.ErrConnDone
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	var id int64
	if err = tx.QueryRowContext(ctx, "SELECT id FROM datasets WHERE identity=?", key).Scan(&id); errors.Is(err, sql.ErrNoRows) {
		return out, nil
	} else if err != nil {
		return out, err
	}
	if err = tx.QueryRowContext(ctx, "SELECT COALESCE((SELECT pruned_through FROM outbox_retention WHERE dataset_id=?),0)", id).Scan(&out.PrunedThrough); err != nil {
		return RetentionResult{}, err
	}
	var anchor int64
	if err = tx.QueryRowContext(ctx, "SELECT id FROM event_outbox WHERE dataset_id=? ORDER BY id DESC LIMIT 1 OFFSET ?", id, keep-1).Scan(&anchor); errors.Is(err, sql.ErrNoRows) {
		return out, nil
	} else if err != nil {
		return RetentionResult{}, err
	}
	var last sql.NullInt64
	if err = tx.QueryRowContext(ctx, "SELECT MAX(id) FROM (SELECT id FROM event_outbox WHERE dataset_id=? AND id<? ORDER BY id LIMIT ?)", id, anchor, batch).Scan(&last); err != nil {
		return RetentionResult{}, err
	}
	if !last.Valid {
		return out, nil
	}
	res, err := tx.ExecContext(ctx, "DELETE FROM event_outbox WHERE dataset_id=? AND id<=?", id, last.Int64)
	if err != nil {
		return RetentionResult{}, err
	}
	out.Deleted, err = res.RowsAffected()
	if err != nil {
		return RetentionResult{}, err
	}
	if out.Deleted < 1 || out.Deleted > int64(batch) || last.Int64 <= out.PrunedThrough {
		return RetentionResult{}, errors.New("outbox retention invariant violated")
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO outbox_retention(dataset_id,pruned_through) VALUES(?,?) ON CONFLICT(dataset_id) DO UPDATE SET pruned_through=excluded.pruned_through", id, last.Int64); err != nil {
		return RetentionResult{}, err
	}
	if err = tx.Commit(); err != nil {
		return RetentionResult{}, err
	}
	out.PrunedThrough = last.Int64
	return out, nil
}
