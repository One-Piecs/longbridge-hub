package storage

import (
	"context"
	"database/sql"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

// CacheView is the current local view, not a historical coverage snapshot or a
// freshness claim. NextFrom is a paging hint, not a pinned snapshot cursor.
type CacheView struct {
	Bars     []Observation   `json:"bars"`
	Missing  []Interval      `json:"unverified_ranges"`
	Complete bool            `json:"coverage_complete"`
	Coverage []CoverageRange `json:"coverage_ranges"`
	NextFrom *int64          `json:"next_from,omitempty"`
}

// View reads bars and current coverage while excluding writes through this Store.
// As with PutHistory, a single Store owner for the database is required.
func (s *Store) View(ctx context.Context, d Dataset, want Interval, limit int) (CacheView, error) {
	var v CacheView
	if !want.valid() || limit < 1 || limit > 1000 {
		return v, hub.ErrInvalid
	}
	key, err := d.Key()
	if err != nil {
		return v, err
	}
	k := viewKey{key, want, limit}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return v, sql.ErrConnDone
	}
	if err := ctx.Err(); err != nil {
		return v, err
	}
	if cached, ok := s.views.get(k); ok {
		return cached, nil
	}
	rows, err := s.Read(ctx, d, want.Start, want.End, 0, limit+1)
	if err != nil {
		return v, err
	}
	ranges, err := s.Coverage(ctx, d, want)
	if err != nil {
		return v, err
	}
	missing, err := MissingRanges(want, ranges)
	if err != nil {
		return v, err
	}
	v = CacheView{Bars: rows, Missing: missing, Complete: len(missing) == 0, Coverage: ranges}
	if len(rows) > limit {
		next := rows[limit].Bar.OpenAt
		v.NextFrom = &next
		v.Bars = rows[:limit]
	}
	s.views.add(k, v)
	return v, nil
}
