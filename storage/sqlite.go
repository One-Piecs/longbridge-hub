package storage

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"sync"
	"time"
)

//go:embed schema.sql
var schema string

//go:embed migration_2.sql
var migration2 string

//go:embed migration_3.sql
var migration3 string

//go:embed migration_4.sql
var migration4 string

//go:embed migration_5.sql
var migration5 string

//go:embed migration_6.sql
var migration6 string

// ErrFinalityDowngrade preserves an existing confirmed raw observation.
var ErrFinalityDowngrade = errors.New("confirmed bar finality downgrade")

// Open receives a database/sql handle with the pure-Go SQLite driver registered
// by the caller. Configure per-connection foreign_keys and busy_timeout in DSN.
// Ownership transfers to Store only on success. Single process owner required.
type Store struct {
	db         *sql.DB
	mu         sync.Mutex
	now        func() time.Time
	views      *viewLRU
	closed     bool
	databaseID string
	quality    CandleQuality
}

func Open(db *sql.DB) (*Store, error) {
	if db == nil {
		return nil, hub.ErrInvalid
	}
	var mode string
	if e := db.QueryRow("PRAGMA journal_mode=WAL").Scan(&mode); e != nil {
		return nil, e
	}
	if mode != "wal" {
		return nil, fmt.Errorf("WAL unavailable: %s", mode)
	}
	var version int
	if e := db.QueryRow("PRAGMA user_version").Scan(&version); e != nil {
		return nil, e
	}
	if version < 0 || version > 6 {
		return nil, errors.New("unsupported schema version")
	}
	tx, e := db.Begin()
	if e != nil {
		return nil, e
	}
	defer tx.Rollback()
	if version < 2 {
		if _, e = tx.Exec(schema); e != nil {
			return nil, e
		}
		if _, e = tx.Exec(migration2); e != nil {
			return nil, e
		}
	}
	if version < 3 {
		if _, e = tx.Exec(migration3); e != nil {
			return nil, e
		}
	}
	if version < 4 {
		if _, e = tx.Exec(migration4); e != nil {
			return nil, e
		}
	}
	if version < 5 {
		if _, e = tx.Exec(migration5); e != nil {
			return nil, e
		}
	}
	if version < 6 {
		if _, e = tx.Exec(migration6); e != nil {
			return nil, e
		}
	}
	var databaseID string
	if e = tx.QueryRow("SELECT database_id FROM store_identity WHERE singleton=1").Scan(&databaseID); e != nil {
		return nil, e
	}
	if !validDatabaseID(databaseID) {
		return nil, errors.New("invalid database identity")
	}
	// Opening under the exclusive owner lock recovers abandoned claims.
	if _, e = tx.Exec("UPDATE repair_tasks SET status='interrupted' WHERE status='running'"); e != nil {
		return nil, e
	}
	if e = tx.Commit(); e != nil {
		return nil, e
	}
	return &Store{db: db, now: time.Now, views: newViewLRU(defaultViewEntries, defaultViewBytes), databaseID: databaseID}, nil
}
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.views = newViewLRU(defaultViewEntries, defaultViewBytes)
	return s.db.Close()
}

// Put atomically writes current bars, immutable versions and event outbox.
// commit IDs are a precise snapshot cursor; wall-clock times are diagnostic.
func (s *Store) Put(ctx context.Context, d Dataset, in []Observation) (int64, error) {
	return s.put(ctx, d, in, nil)
}

// PutHistory atomically commits bars and explicit coverage evidence. Callers
// must validate the provider response and calendar before claiming verified;
// partial pages, request failures and inferred min/max ranges are not evidence.
// A zero commit ID means no bar changed, even if coverage changed.
func (s *Store) PutHistory(ctx context.Context, d Dataset, in []Observation, coverage CoverageRange) (int64, error) {
	if !coverage.valid() {
		return 0, hub.ErrInvalid
	}
	for _, o := range in {
		if o.Bar.OpenAt < coverage.Start || o.Bar.OpenAt >= coverage.End {
			return 0, hub.ErrInvalid
		}
	}
	// Only an elapsed, nonempty unknown page with a valid receipt clock is
	// eligible for optional reuse. Never trust a caller-supplied receipt.
	coverage.FetchedAt = 0
	if coverage.Status == CoverageUnknown && len(in) > 0 {
		now := s.now().UnixMilli()
		oldest := now
		for _, o := range in {
			if o.ReceivedAt < coverage.End || o.ReceivedAt > now {
				oldest = 0
				break
			}
			oldest = min(oldest, o.ReceivedAt)
		}
		coverage.FetchedAt = oldest
	}
	return s.put(ctx, d, in, &coverage)
}

func (s *Store) put(ctx context.Context, d Dataset, in []Observation, coverage *CoverageRange) (int64, error) {
	key, e := d.Key()
	if e != nil {
		return 0, e
	}
	if (len(in) == 0 && coverage == nil) || len(in) > 2000 {
		return 0, hub.ErrInvalid
	}
	for _, o := range in {
		if e = o.Validate(); e != nil {
			return 0, e
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, e := s.db.BeginTx(ctx, nil)
	if e != nil {
		return 0, e
	}
	defer tx.Rollback()
	if _, e = tx.ExecContext(ctx, "INSERT OR IGNORE INTO datasets(identity) VALUES(?)", key); e != nil {
		return 0, e
	}
	var id int64
	if e = tx.QueryRowContext(ctx, "SELECT id FROM datasets WHERE identity=?", key).Scan(&id); e != nil {
		return 0, e
	}
	var commit int64
	var qualityDelta CandleQuality
	for _, o := range in {
		var previous string
		var rev int64
		e = tx.QueryRowContext(ctx, "SELECT payload,revision FROM bars WHERE dataset_id=? AND open_at=?", id, o.Bar.OpenAt).Scan(&previous, &rev)
		typ := "bar.observed"
		if e == nil {
			var old Observation
			if e = json.Unmarshal([]byte(previous), &old); e != nil {
				return 0, e
			}
			a, _ := json.Marshal(o.Bar)
			b, _ := json.Marshal(old.Bar)
			if string(a) == string(b) {
				continue
			}
			if o.ReceivedAt < old.ReceivedAt {
				s.quality.StaleRejected++
				continue
			}
			// Receipt ordering is not finality authority. Unknown or provisional
			// updates cannot replace an explicitly confirmed observation.
			// Reject the entire page, including any coverage change.
			if old.Bar.Confirmed != nil && *old.Bar.Confirmed &&
				(o.Bar.Confirmed == nil || !*o.Bar.Confirmed) {
				s.quality.FinalityDowngradeRejected++
				return 0, ErrFinalityDowngrade
			}
			if o.ReceivedAt == old.ReceivedAt {
				return 0, errors.New("conflicting observations at same receipt time")
			}
			qualityDelta.Revisions++
			if o.Bar.Confirmed != nil && *o.Bar.Confirmed {
				qualityDelta.ConfirmedRevisions++
			}
			if candleShrank(old, o) {
				qualityDelta.OHLCVRegression++
			}
			typ = "bar.revised"
		} else if !errors.Is(e, sql.ErrNoRows) {
			return 0, e
		}
		if commit == 0 {
			r, e := tx.ExecContext(ctx, "INSERT INTO commits(observed_at) VALUES(?)", s.now().UnixMilli())
			if e != nil {
				return 0, e
			}
			commit, e = r.LastInsertId()
			if e != nil {
				return 0, e
			}
		}
		o.Revision = rev + 1
		o.CommitID = commit
		raw, e := json.Marshal(o)
		if e != nil {
			return 0, e
		}
		if _, e = tx.ExecContext(ctx, "INSERT INTO bar_versions VALUES(?,?,?,?,?)", id, o.Bar.OpenAt, o.Revision, commit, string(raw)); e != nil {
			return 0, e
		}
		if _, e = tx.ExecContext(ctx, "INSERT INTO bars VALUES(?,?,?,?) ON CONFLICT(dataset_id,open_at) DO UPDATE SET revision=excluded.revision,payload=excluded.payload", id, o.Bar.OpenAt, o.Revision, string(raw)); e != nil {
			return 0, e
		}
		if _, e = tx.ExecContext(ctx, "INSERT INTO event_outbox(dataset_id,commit_id,event_type,payload) VALUES(?,?,?,?)", id, commit, typ, string(raw)); e != nil {
			return 0, e
		}
	}
	if coverage != nil {
		if e = replaceCoverage(ctx, tx, id, *coverage); e != nil {
			return 0, e
		}
	}
	// Invalidate only this identity, including coverage-only commits. A failed
	// commit may be ambiguous, so discard cached views on any commit attempt
	// that could have changed data. Earlier rolled-back writes do not evict.
	e = tx.Commit()
	if commit != 0 || coverage != nil {
		s.views.invalidate(key)
	}
	if e != nil {
		return 0, e
	}
	s.quality.Revisions += qualityDelta.Revisions
	s.quality.ConfirmedRevisions += qualityDelta.ConfirmedRevisions
	s.quality.OHLCVRegression += qualityDelta.OHLCVRegression
	return commit, nil
}

// Read uses a half-open time interval. Commit=0 means current state.
// It never asserts that the requested range is complete.
func (s *Store) Read(ctx context.Context, d Dataset, from, to, commit int64, limit int) ([]Observation, error) {
	key, e := d.Key()
	if e != nil {
		return nil, e
	}
	if from < 0 || to <= from || commit < 0 || limit < 1 || limit > 10000 {
		return nil, hub.ErrInvalid
	}
	query := "SELECT b.payload FROM bars b JOIN datasets d ON d.id=b.dataset_id WHERE d.identity=? AND b.open_at>=? AND b.open_at<? ORDER BY b.open_at LIMIT ?"
	args := []any{key, from, to, limit}
	if commit > 0 {
		query = "SELECT b.payload FROM bar_versions b JOIN datasets d ON d.id=b.dataset_id WHERE d.identity=? AND b.open_at>=? AND b.open_at<? AND b.commit_id<=? AND b.revision=(SELECT MAX(v.revision) FROM bar_versions v WHERE v.dataset_id=b.dataset_id AND v.open_at=b.open_at AND v.commit_id<=?) ORDER BY b.open_at LIMIT ?"
		args = []any{key, from, to, commit, commit, limit}
	}
	rows, e := s.db.QueryContext(ctx, query, args...)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := []Observation{}
	for rows.Next() {
		var raw string
		var o Observation
		if e = rows.Scan(&raw); e != nil {
			return nil, e
		}
		if e = json.Unmarshal([]byte(raw), &o); e != nil {
			return nil, e
		}
		out = append(out, o)
	}
	return out, rows.Err()
}
func (s *Store) Events(ctx context.Context, after int64, limit int) ([]Event, error) {
	if after < 0 || limit < 1 || limit > 1000 {
		return nil, hub.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var floor int64
	if e := s.db.QueryRowContext(ctx, "SELECT COALESCE(MAX(pruned_through),0) FROM outbox_retention").Scan(&floor); e != nil {
		return nil, e
	}
	// A global legacy cursor cannot safely resume across any deleted prefix.
	if floor > 0 && after <= floor {
		return nil, ErrCursorExpired
	}
	rows, e := s.db.QueryContext(ctx, "SELECT o.id,d.identity,o.event_type,o.payload FROM event_outbox o JOIN datasets d ON d.id=o.dataset_id WHERE o.id>? ORDER BY o.id LIMIT ?", after, limit)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := []Event{}
	for rows.Next() {
		var v Event
		var d, b string
		if e = rows.Scan(&v.ID, &d, &v.Type, &b); e != nil {
			return nil, e
		}
		if e = json.Unmarshal([]byte(d), &v.Dataset); e != nil {
			return nil, e
		}
		if e = json.Unmarshal([]byte(b), &v.Observation); e != nil {
			return nil, e
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
