package persist

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"

	"github.com/One-Piecs/longbridge-hub/v3/historyclient"
)

// Distinct SQLite application ID (LBHC); never initialize over a market DB.
const checkpointApplicationID = 0x4c424843

var ErrCheckpointConflict = errors.New("checkpoint changed or identity differs")

type CheckpointStore struct{ db *sql.DB }

// OpenCheckpoint opens a dedicated consumer database, not the Hub market.db.
// Use a private owner directory and an explicit path for one dataset/range.
func OpenCheckpoint(ctx context.Context, path string) (*CheckpointStore, error) {
	if path == "" {
		return nil, errors.New("checkpoint path required")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(filepath.Dir(abs), 0700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(abs, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = f.Close(); err != nil {
		return nil, err
	}
	u := url.URL{Scheme: "file", Path: filepath.ToSlash(abs)}
	if filepath.VolumeName(abs) != "" {
		u.Path = "/" + u.Path
	}
	q := u.Query()
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "synchronous(FULL)")
	u.RawQuery = q.Encode()
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if err = initCheckpoint(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	return &CheckpointStore{db: db}, nil
}
func initCheckpoint(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var app, version, objects int
	if err = tx.QueryRowContext(ctx, "PRAGMA application_id").Scan(&app); err != nil {
		return err
	}
	if err = tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	if app == checkpointApplicationID && version == 1 {
		return tx.Commit()
	}
	if err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'").Scan(&objects); err != nil {
		return err
	}
	if app != 0 || version != 0 || objects != 0 {
		return errors.New("not a checkpoint database")
	}
	if _, err = tx.ExecContext(ctx, `CREATE TABLE consumer_checkpoint(singleton INTEGER PRIMARY KEY CHECK(singleton=1),payload BLOB NOT NULL CHECK(length(payload)<=8388608)); PRAGMA application_id=1279412291; PRAGMA user_version=1;`); err != nil {
		return err
	}
	return tx.Commit()
}
func (s *CheckpointStore) Close() error { return s.db.Close() }

type checkpointReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func readCheckpoint(ctx context.Context, r checkpointReader) (historyclient.Checkpoint, bool, error) {
	var raw []byte
	err := r.QueryRowContext(ctx, "SELECT CASE WHEN length(payload)<=8388608 THEN payload END FROM consumer_checkpoint WHERE singleton=1").Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return historyclient.Checkpoint{}, false, nil
	}
	if err != nil {
		return historyclient.Checkpoint{}, false, err
	}
	p, err := historyclient.DecodeCheckpoint(raw)
	return p, err == nil, err
}
func (s *CheckpointStore) Load(ctx context.Context) (historyclient.Checkpoint, bool, error) {
	return readCheckpoint(ctx, s.db)
}

// Save commits bars and cursor together. expected is the last loaded cursor or
// empty for initialization. The caller supplies a validated fresh snapshot for
// resync; no automatic rollback prevention across database identity changes.
func (s *CheckpointStore) Save(ctx context.Context, expected string, next historyclient.Checkpoint) error {
	raw, err := historyclient.EncodeCheckpoint(next)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	old, ok, err := readCheckpoint(ctx, tx)
	if err != nil {
		return err
	}
	if (!ok && expected != "") || (ok && (old.Cursor != expected || old.Dataset != next.Dataset || old.Interval != next.Interval)) {
		return ErrCheckpointConflict
	}
	if ok {
		a, b := strings.Split(old.Cursor, "."), strings.Split(next.Cursor, ".")
		x, _ := strconv.ParseInt(a[3], 10, 64)
		y, _ := strconv.ParseInt(b[3], 10, 64)
		if a[1] == b[1] && (y < x || (y == x && !reflect.DeepEqual(old, next))) {
			return ErrCheckpointConflict
		}
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO consumer_checkpoint(singleton,payload) VALUES(1,?) ON CONFLICT(singleton) DO UPDATE SET payload=excluded.payload", raw); err != nil {
		return err
	}
	return tx.Commit()
}
