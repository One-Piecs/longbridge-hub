package storage

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
)

// RotateDatabaseIdentity invalidates all cursor tokens issued for this store.
// Call only as exclusive owner maintenance, before serving a restored or forked
// database. No bars, versions, events, coverage, repair tasks or quota are changed.
// A commit error makes the in-memory identity unsafe: close the store and reopen.
func (s *Store) RotateDatabaseIdentity(ctx context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return "", sql.ErrConnDone
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	id := hex.EncodeToString(raw[:])
	if id == s.databaseID {
		return "", errors.New("database identity collision")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, "UPDATE store_identity SET database_id=? WHERE singleton=1 AND database_id=?", id, s.databaseID)
	if err != nil {
		return "", err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return "", err
	}
	if n != 1 {
		return "", errors.New("database identity changed outside owner")
	}
	if err = tx.Commit(); err != nil {
		s.closed = true
		s.views = newViewLRU(defaultViewEntries, defaultViewBytes)
		_ = s.db.Close()
		return "", err
	}
	s.databaseID = id
	return id, nil
}
