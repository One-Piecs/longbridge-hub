package researchview

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

const archiveApplicationID = 0x4c425256 // LBRV
var ErrSnapshotUnavailable = errors.New("research snapshot unavailable")

// Archive is an explicitly owned dedicated SQLite catalog. No eviction,
// upstream fetch, latest selection or implicit restore is performed.
type Archive struct {
	db  *sql.DB
	mu  sync.Mutex
	max int
}

func OpenArchive(ctx context.Context, db *sql.DB, maxSnapshots int) (*Archive, error) {
	if db == nil || maxSnapshots < 1 || maxSnapshots > 1024 {
		return nil, hub.ErrInvalid
	}
	tx, e := db.BeginTx(ctx, nil)
	if e != nil {
		return nil, e
	}
	defer tx.Rollback()
	var app, version, objects int
	if e = tx.QueryRowContext(ctx, "PRAGMA application_id").Scan(&app); e != nil {
		return nil, e
	}
	if e = tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); e != nil {
		return nil, e
	}
	if app != archiveApplicationID || version != 1 {
		if e = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'").Scan(&objects); e != nil {
			return nil, e
		}
		if app != 0 || version != 0 || objects != 0 {
			return nil, hub.ErrInvalid
		}
		if _, e = tx.ExecContext(ctx, `CREATE TABLE research_snapshots(id TEXT PRIMARY KEY, as_of INTEGER NOT NULL CHECK(as_of>0), saved_at INTEGER NOT NULL CHECK(saved_at>=as_of), payload BLOB NOT NULL CHECK(length(payload)<=8388608)); PRAGMA application_id=1279414870; PRAGMA user_version=1;`); e != nil {
			return nil, e
		}
	}
	if e = tx.Commit(); e != nil {
		return nil, e
	}
	return &Archive{db: db, max: maxSnapshots}, nil
}
func (a *Archive) Close() error { a.mu.Lock(); defer a.mu.Unlock(); return a.db.Close() }

type ArchivedSnapshot struct {
	Snapshot Snapshot
	SavedAt  int64
}

func (r ArchivedSnapshot) Replay(asOf time.Time) (Input, error) {
	if asOf.UnixMilli() < r.SavedAt {
		return Input{}, ErrSnapshotUnavailable
	}
	return r.Snapshot.Replay(asOf)
}

func readArchived(row interface{ Scan(...any) error }, id string) (ArchivedSnapshot, error) {
	var raw []byte
	var cutoff, saved int64
	e := row.Scan(&cutoff, &saved, &raw)
	if errors.Is(e, sql.ErrNoRows) {
		return ArchivedSnapshot{}, ErrSnapshotUnavailable
	}
	if e != nil {
		return ArchivedSnapshot{}, e
	}
	s, e := DecodeSnapshot(raw)
	if e != nil {
		return ArchivedSnapshot{}, e
	}
	if s.ID() != id || s.AsOf() != cutoff || saved < cutoff {
		return ArchivedSnapshot{}, hub.ErrInvalid
	}
	return ArchivedSnapshot{s, saved}, nil
}

const archiveRead = "SELECT as_of,saved_at,CASE WHEN length(payload)<=8388608 THEN payload END FROM research_snapshots WHERE id=?"

// Save is idempotent by content ID. Local SavedAt is sampled before commit,
// not a claim of exact commit time. Duplicate saves never backdate registration.
func (a *Archive) Save(ctx context.Context, s Snapshot) (ArchivedSnapshot, error) {
	if s.ID() == "" {
		return ArchivedSnapshot{}, hub.ErrInvalid
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	tx, e := a.db.BeginTx(ctx, nil)
	if e != nil {
		return ArchivedSnapshot{}, e
	}
	defer tx.Rollback()
	old, e := readArchived(tx.QueryRowContext(ctx, archiveRead, s.ID()), s.ID())
	if e == nil {
		return old, nil
	}
	if !errors.Is(e, ErrSnapshotUnavailable) {
		return ArchivedSnapshot{}, e
	}
	var count int
	var last int64
	if e = tx.QueryRowContext(ctx, "SELECT COUNT(*),COALESCE(MAX(saved_at),0) FROM research_snapshots").Scan(&count, &last); e != nil {
		return ArchivedSnapshot{}, e
	}
	now := time.Now().UnixMilli()
	if now < s.AsOf() || now < last {
		return ArchivedSnapshot{}, hub.ErrInvalid
	}
	if count >= a.max {
		return ArchivedSnapshot{}, hub.ErrCapacity
	}
	if _, e = tx.ExecContext(ctx, "INSERT INTO research_snapshots(id,as_of,saved_at,payload) VALUES(?,?,?,?)", s.ID(), s.AsOf(), now, s.Bytes()); e != nil {
		return ArchivedSnapshot{}, e
	}
	if e = tx.Commit(); e != nil {
		return ArchivedSnapshot{}, e
	}
	return ArchivedSnapshot{s, now}, nil
}
func (a *Archive) Load(ctx context.Context, id string) (ArchivedSnapshot, error) {
	if len(id) != 64 {
		return ArchivedSnapshot{}, hub.ErrInvalid
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return readArchived(a.db.QueryRowContext(ctx, archiveRead, id), id)
}
