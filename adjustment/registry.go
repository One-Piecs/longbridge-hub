package adjustment

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

const registryApplicationID = 0x4c424146 // LBAF

// RegistrySchemaVersion is the exact supported on-disk factor schema.
const RegistrySchemaVersion = 1
const maxFactorPayload = 1 << 20

var ErrFactorUnavailable = errors.New("no applicable factor snapshot")
var ErrFactorClock = errors.New("factor registry clock moved backwards")
var ErrFactorConflict = errors.New("factor snapshot is stale or conflicts with current version")

// Record distinguishes claimed factor availability from local registration time.
// ID orders registrations within this registry; it is not a market commit ID.
type Record struct {
	ID           int64     `json:"id"`
	Basis        string    `json:"basis"`
	RegisteredAt int64     `json:"registered_at"`
	Factors      FactorSet `json:"factors"`
}

// Registry owns a dedicated local database under one exclusive owner. There is
// no automatic deletion, fetch, or default source selection.
type Registry struct {
	db          *sql.DB
	mu          sync.Mutex
	now         func() time.Time
	maxVersions int
}

const registrySchema = `CREATE TABLE factor_versions (
 id INTEGER PRIMARY KEY,
 basis TEXT NOT NULL UNIQUE,
 dataset TEXT NOT NULL,
 source TEXT NOT NULL,
 known_at INTEGER NOT NULL CHECK(known_at>0),
 registered_at INTEGER NOT NULL CHECK(registered_at>=known_at),
 payload BLOB NOT NULL CHECK(length(payload)<=1048576)
);
CREATE INDEX factor_selection ON factor_versions(dataset,source,registered_at,id);
PRAGMA application_id=1279410502;
PRAGMA user_version=1;`

// OpenRegistry takes ownership of db on success. The caller must configure
// SQLite durability and hold exclusive ownership; never use market.db.
func OpenRegistry(ctx context.Context, db *sql.DB, maxVersions int) (*Registry, error) {
	if db == nil || maxVersions < 1 || maxVersions > 1024 {
		return nil, hub.ErrInvalid
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var app, version, objects int
	if err = tx.QueryRowContext(ctx, "PRAGMA application_id").Scan(&app); err != nil {
		return nil, err
	}
	if err = tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return nil, err
	}
	if app != registryApplicationID || version != RegistrySchemaVersion {
		if err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'").Scan(&objects); err != nil {
			return nil, err
		}
		if app != 0 || version != 0 || objects != 0 {
			return nil, hub.ErrInvalid
		}
		if _, err = tx.ExecContext(ctx, registrySchema); err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return &Registry{db: db, now: time.Now, maxVersions: maxVersions}, nil
}
func (r *Registry) Close() error { r.mu.Lock(); defer r.mu.Unlock(); return r.db.Close() }

const recordColumns = "id,basis,dataset,source,known_at,registered_at,CASE WHEN length(payload)<=1048576 THEN payload END"

type scanner interface{ Scan(...any) error }

func readRecord(row scanner) (Record, error) {
	var out Record
	var key, source string
	var known int64
	var raw []byte
	if err := row.Scan(&out.ID, &out.Basis, &key, &source, &known, &out.RegisteredAt, &raw); err != nil {
		return Record{}, err
	}
	if len(raw) > maxFactorPayload || json.Unmarshal(raw, &out.Factors) != nil {
		return Record{}, hub.ErrInvalid
	}
	f, basis, err := normalize(out.Factors)
	if err != nil {
		return Record{}, err
	}
	k, _ := f.Raw.Key()
	if out.ID <= 0 || basis != out.Basis || k != key || f.Source != source || f.KnownAt != known || out.RegisteredAt < known {
		return Record{}, hub.ErrInvalid
	}
	out.Factors = f
	return out, nil
}

// Register appends a canonical snapshot. Identical snapshots are idempotent,
// not reactivated. A new version must advance the claimed source availability.
// The local registration timestamp is sampled before commit, never supplied by
// the caller; this is millisecond-resolution receipt evidence, not an exact
// commit clock. On an ambiguous commit, retry the identical snapshot.
func (r *Registry) Register(ctx context.Context, f FactorSet) (Record, error) {
	f, basis, err := normalize(f)
	if err != nil {
		return Record{}, err
	}
	raw, err := json.Marshal(f)
	if err != nil {
		return Record{}, err
	}
	if len(raw) > maxFactorPayload {
		return Record{}, hub.ErrCapacity
	}
	key, _ := f.Raw.Key()
	r.mu.Lock()
	defer r.mu.Unlock()
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return Record{}, err
	}
	defer tx.Rollback()
	prior, err := readRecord(tx.QueryRowContext(ctx, "SELECT "+recordColumns+" FROM factor_versions WHERE basis=?", basis))
	if err == nil {
		return prior, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Record{}, err
	}
	at := r.now().UnixMilli()
	if at < f.KnownAt {
		return Record{}, hub.ErrInvalid
	}
	var count int
	var last int64
	if err = tx.QueryRowContext(ctx, "SELECT COUNT(*),COALESCE(MAX(registered_at),0) FROM factor_versions").Scan(&count, &last); err != nil {
		return Record{}, err
	}
	if at < last {
		return Record{}, ErrFactorClock
	}
	if count >= r.maxVersions {
		return Record{}, hub.ErrCapacity
	}
	var known int64
	if err = tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(known_at),0) FROM factor_versions WHERE dataset=? AND source=?", key, f.Source).Scan(&known); err != nil {
		return Record{}, err
	}
	if f.KnownAt <= known {
		return Record{}, ErrFactorConflict
	}
	res, err := tx.ExecContext(ctx, "INSERT INTO factor_versions(basis,dataset,source,known_at,registered_at,payload) VALUES(?,?,?,?,?,?)", basis, key, f.Source, f.KnownAt, at, raw)
	if err != nil {
		return Record{}, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return Record{}, err
	}
	if err = tx.Commit(); err != nil {
		return Record{}, err
	}
	return Record{ID: id, Basis: basis, RegisteredAt: at, Factors: f}, nil
}

// Select chooses the newest locally registered snapshot at asOf for exactly
// one dataset and explicit factor source. If that version cannot cover want,
// fail rather than fall back to an older factor version. Same-ms ties use ID.
// basis, if nonempty, pins an exact historical version instead.
func (r *Registry) Select(ctx context.Context, d storage.Dataset, source, basis string, want storage.Interval, asOf time.Time) (Record, error) {
	if want.Start < 0 || want.End <= want.Start {
		return Record{}, hub.ErrInvalid
	}
	rec, err := r.SelectRecord(ctx, d, source, basis, asOf)
	if err != nil {
		return Record{}, err
	}
	if want.Start < rec.Factors.Interval.Start || want.End > rec.Factors.Interval.End {
		return Record{}, ErrFactorUnavailable
	}
	return rec, nil
}

// SelectRecord selects the latest locally registered factor record (or an
// exact pinned basis) for one explicit dataset and source. It makes no claim
// about coverage of a requested market interval or factor authority.
func (r *Registry) SelectRecord(ctx context.Context, d storage.Dataset, source, basis string, asOf time.Time) (Record, error) {
	key, err := d.Key()
	if err != nil {
		return Record{}, err
	}
	ms := asOf.UnixMilli()
	if source == "" || len(source) > 64 || len(basis) > 128 || ms <= 0 {
		return Record{}, hub.ErrInvalid
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if ms > r.now().UnixMilli() {
		return Record{}, hub.ErrInvalid
	}
	q := "SELECT " + recordColumns + " FROM factor_versions WHERE dataset=? AND source=? AND registered_at<=?"
	args := []any{key, source, ms}
	if basis != "" {
		q += " AND basis=?"
		args = append(args, basis)
	}
	q += " ORDER BY registered_at DESC,id DESC LIMIT 1"
	rec, err := readRecord(r.db.QueryRowContext(ctx, q, args...))
	if errors.Is(err, sql.ErrNoRows) {
		return Record{}, ErrFactorUnavailable
	}
	return rec, err
}

// Project applies a registered record without pretending the factor was locally
// available before registration. The caller supplies causal raw observations.
func (r Record) Project(raw storage.Dataset, want storage.Interval, rows []storage.Observation, asOf time.Time) (View, error) {
	_, basis, err := normalize(r.Factors)
	if err != nil {
		return View{}, err
	}
	if r.ID <= 0 || r.Basis != basis || r.RegisteredAt < r.Factors.KnownAt || r.RegisteredAt > asOf.UnixMilli() {
		return View{}, hub.ErrInvalid
	}
	v, err := ProjectForward(r.Factors, raw, want, rows, asOf)
	if err != nil {
		return View{}, err
	}
	for i := range v.Bars {
		v.Bars[i].KnownAt = max(v.Bars[i].KnownAt, r.RegisteredAt)
	}
	return v, nil
}
