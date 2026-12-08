package storage

import (
	"context"
	"database/sql"
	"sort"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

// Interval denotes [Start, End) in Unix milliseconds.
type Interval struct {
	Start int64 `json:"start_at"`
	End   int64 `json:"end_at"`
}

func (r Interval) valid() bool { return r.Start >= 0 && r.End > r.Start }

type CoverageStatus string

const (
	CoverageVerified CoverageStatus = "verified"
	CoverageGap      CoverageStatus = "gap"
	CoverageUnknown  CoverageStatus = "unknown"
)

// CoverageRange is explicit upstream/calendar evidence, not a count of bars.
// A verified range may contain no bars only if its absence is evidenced.
type CoverageRange struct {
	Interval
	Status    CoverageStatus `json:"status"`
	Evidence  string         `json:"evidence"`
	FetchedAt int64          `json:"fetched_at,omitempty"` // local receipt, not completeness
}

func (r CoverageRange) valid() bool {
	if r.FetchedAt < 0 || !r.Interval.valid() || len(r.Evidence) == 0 || len(r.Evidence) > 4096 {
		return false
	}
	return r.Status == CoverageVerified || r.Status == CoverageGap || r.Status == CoverageUnknown
}

// MissingRanges computes the complement of verified, non-overlapping coverage.
// Unrecorded, gap and unknown intervals all require verification. Overlapping
// evidence is rejected rather than treating contradictory coverage as complete.
func MissingRanges(want Interval, ranges []CoverageRange) ([]Interval, error) {
	return uncovered(want, ranges, func(r CoverageRange) bool { return r.Status == CoverageVerified })
}

// RefreshRanges is a request plan, not a completeness assertion. Recently
// fetched unknown pages can be reused only under an explicit age policy.
func RefreshRanges(want Interval, ranges []CoverageRange, now time.Time, maxAge time.Duration) ([]Interval, error) {
	if maxAge < 0 || maxAge > 24*time.Hour {
		return nil, hub.ErrInvalid
	}
	ms := now.UnixMilli()
	return uncovered(want, ranges, func(r CoverageRange) bool {
		return r.Status == CoverageVerified || (r.Status == CoverageUnknown && maxAge > 0 && r.FetchedAt > 0 && r.FetchedAt >= r.End && r.FetchedAt <= ms && ms-r.FetchedAt < maxAge.Milliseconds())
	})
}

func uncovered(want Interval, ranges []CoverageRange, reusable func(CoverageRange) bool) ([]Interval, error) {
	if !want.valid() {
		return nil, hub.ErrInvalid
	}
	ordered := append([]CoverageRange(nil), ranges...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Start < ordered[j].Start })
	out := []Interval{}
	cursor := want.Start
	for i, r := range ordered {
		if !r.valid() || (i > 0 && ordered[i-1].End > r.Start) {
			return nil, hub.ErrInvalid
		}
		if !reusable(r) || r.End <= want.Start || r.Start >= want.End {
			continue
		}
		start, end := max(r.Start, want.Start), min(r.End, want.End)
		if start > cursor {
			out = append(out, Interval{cursor, start})
		}
		cursor = max(cursor, end)
	}
	if cursor < want.End {
		out = append(out, Interval{cursor, want.End})
	}
	return out, nil
}

// Coverage returns current evidence intersecting want. It is not historical
// snapshot coverage; an uncovered range is unknown, even if bars exist there.
func (s *Store) Coverage(ctx context.Context, d Dataset, want Interval) ([]CoverageRange, error) {
	key, err := d.Key()
	if err != nil {
		return nil, err
	}
	if !want.valid() {
		return nil, hub.ErrInvalid
	}
	rows, err := s.db.QueryContext(ctx, `SELECT c.start_at,c.end_at,c.status,c.evidence,c.fetched_at
		FROM coverage_ranges c JOIN datasets d ON d.id=c.dataset_id
		WHERE d.identity=? AND c.start_at<? AND c.end_at>? ORDER BY c.start_at`, key, want.End, want.Start)
	if err != nil {
		return nil, err
	}
	return readCoverage(rows)
}

func readCoverage(rows *sql.Rows) ([]CoverageRange, error) {
	defer rows.Close()
	out := []CoverageRange{}
	for rows.Next() {
		var r CoverageRange
		if err := rows.Scan(&r.Start, &r.End, &r.Status, &r.Evidence, &r.FetchedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// replaceCoverage applies new evidence to precisely its interval; old evidence
// outside it survives. The caller serializes evidence acquisition per dataset.
func replaceCoverage(ctx context.Context, tx *sql.Tx, id int64, r CoverageRange) error {
	rows, err := tx.QueryContext(ctx, `SELECT start_at,end_at,status,evidence,fetched_at FROM coverage_ranges
		WHERE dataset_id=? AND start_at<? AND end_at>? ORDER BY start_at`, id, r.End, r.Start)
	if err != nil {
		return err
	}
	old, err := readCoverage(rows)
	if err != nil {
		return err
	}
	if _, err = MissingRanges(r.Interval, old); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM coverage_ranges WHERE dataset_id=? AND start_at<? AND end_at>?`, id, r.End, r.Start); err != nil {
		return err
	}
	insert := func(v CoverageRange) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO coverage_ranges(dataset_id,start_at,end_at,status,evidence,fetched_at) VALUES(?,?,?,?,?,?)`, id, v.Start, v.End, v.Status, v.Evidence, v.FetchedAt)
		return err
	}
	for _, v := range old {
		if v.Start < r.Start {
			left := v
			left.End = r.Start
			if err = insert(left); err != nil {
				return err
			}
		}
		if v.End > r.End {
			right := v
			right.Start = r.End
			if err = insert(right); err != nil {
				return err
			}
		}
	}
	return insert(r)
}
