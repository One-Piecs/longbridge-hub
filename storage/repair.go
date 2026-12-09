package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

const MaxRepairTasks = 4096

var (
	ErrRepairFull       = errors.New("repair queue full")
	ErrRepairClaim      = errors.New("repair task claim unavailable or superseded")
	ErrRepairUnverified = errors.New("repair reference coverage is not verified")
)

type RepairReason string

const (
	RepairDisconnect   RepairReason = "disconnect"
	RepairLateTrade    RepairReason = "late_trade"
	RepairCapacity     RepairReason = "capacity"
	RepairConflict     RepairReason = "conflict"
	RepairEpochChanged RepairReason = "epoch_changed"
	RepairExplicitGap  RepairReason = "explicit_gap"
)

type RepairStatus string

const (
	RepairPending           RepairStatus = "pending"
	RepairRunning           RepairStatus = "running"
	RepairInterrupted       RepairStatus = "interrupted"
	RepairFailed            RepairStatus = "failed"
	RepairUnverified        RepairStatus = "unverified"
	RepairReferenceVerified RepairStatus = "reference_verified"
)

// RepairTask is explicit work on a reference dataset, not evidence of a provider
// gap. ReferenceVerified only describes current coverage checked at finish.
type RepairTask struct {
	ID          int64        `json:"id"`
	Dataset     Dataset      `json:"dataset"`
	Interval    Interval     `json:"interval"`
	Reason      RepairReason `json:"reason"`
	Generation  int64        `json:"generation"`
	RaisedAt    int64        `json:"raised_at"`
	Attempts    int64        `json:"attempts"`
	AttemptedAt int64        `json:"attempted_at"`
	Status      RepairStatus `json:"status"`
}

func repairKey(d Dataset, i Interval, reason RepairReason, at time.Time) (string, error) {
	key, err := d.Key()
	if err != nil {
		return "", err
	}
	if d.Source != "longbridge" || d.Basis != "date-v1" || d.Period != "1m" || d.Session != "regular" || d.Adjustment != "none" {
		return "", hub.ErrUnsupported
	}
	if !i.valid() || i.Start <= 0 || i.Start%60000 != 0 || i.End%60000 != 0 || i.End-i.Start > 31*24*60*60000 || i.End > at.UnixMilli() {
		return "", hub.ErrInvalid
	}
	switch reason {
	case RepairDisconnect, RepairLateTrade, RepairCapacity, RepairConflict, RepairEpochChanged, RepairExplicitGap:
	default:
		return "", hub.ErrInvalid
	}
	return key, nil
}

const repairSelect = `SELECT r.id,d.identity,r.start_at,r.end_at,r.reason,r.generation,r.raised_at,r.attempts,r.attempted_at,r.status FROM repair_tasks r JOIN datasets d ON d.id=r.dataset_id`

type repairScanner interface{ Scan(...any) error }

func scanRepair(row repairScanner) (RepairTask, error) {
	var t RepairTask
	var key string
	if err := row.Scan(&t.ID, &key, &t.Interval.Start, &t.Interval.End, &t.Reason, &t.Generation, &t.RaisedAt, &t.Attempts, &t.AttemptedAt, &t.Status); err != nil {
		return t, err
	}
	return t, json.Unmarshal([]byte(key), &t.Dataset)
}
func repairByID(ctx context.Context, tx *sql.Tx, id int64) (RepairTask, error) {
	return scanRepair(tx.QueryRowContext(ctx, repairSelect+" WHERE r.id=?", id))
}

// EnqueueRepair coalesces an exact identity/range, but records new work by
// increasing generation. It does not guess a repair interval from a gap flag.
// One database-wide cap; no silent eviction or reset on restart.
func (s *Store) EnqueueRepair(ctx context.Context, d Dataset, i Interval, reason RepairReason, at time.Time) (RepairTask, error) {
	return s.enqueueRepair(ctx, d, i, reason, at, false)
}

// EnsureRepair records a repeatedly observed diagnostic range only once.
// Existing tasks retain their generation, reason and retry history.
func (s *Store) EnsureRepair(ctx context.Context, d Dataset, i Interval, at time.Time) (RepairTask, error) {
	return s.enqueueRepair(ctx, d, i, RepairExplicitGap, at, true)
}

func (s *Store) enqueueRepair(ctx context.Context, d Dataset, i Interval, reason RepairReason, at time.Time, ensure bool) (RepairTask, error) {
	key, err := repairKey(d, i, reason, at)
	if err != nil {
		return RepairTask{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return RepairTask{}, err
	}
	defer tx.Rollback()
	t, err := scanRepair(tx.QueryRowContext(ctx, repairSelect+" WHERE d.identity=? AND r.start_at=? AND r.end_at=?", key, i.Start, i.End))
	switch {
	case err == nil:
		if ensure {
			return t, nil
		}
		if at.UnixMilli() < max(t.RaisedAt, t.AttemptedAt) || t.Generation == math.MaxInt64 {
			return RepairTask{}, hub.ErrInvalid
		}
		// Retain an active claim until it finishes, so another worker cannot
		// dispatch the same task concurrently. Finish will notice generation.
		if _, err = tx.ExecContext(ctx, `UPDATE repair_tasks SET generation=generation+1,raised_at=?,reason=?,status=CASE WHEN status='running' THEN status ELSE 'pending' END WHERE id=?`, at.UnixMilli(), reason, t.ID); err != nil {
			return RepairTask{}, err
		}
	case errors.Is(err, sql.ErrNoRows):
		var count int
		if err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM repair_tasks").Scan(&count); err != nil {
			return RepairTask{}, err
		}
		if count >= MaxRepairTasks {
			return RepairTask{}, ErrRepairFull
		}
		if _, err = tx.ExecContext(ctx, "INSERT OR IGNORE INTO datasets(identity) VALUES(?)", key); err != nil {
			return RepairTask{}, err
		}
		r, e := tx.ExecContext(ctx, `INSERT INTO repair_tasks(dataset_id,start_at,end_at,reason,generation,raised_at,status) SELECT id,?,?,?,?,?,'pending' FROM datasets WHERE identity=?`, i.Start, i.End, reason, 1, at.UnixMilli(), key)
		if e != nil {
			return RepairTask{}, e
		}
		t.ID, err = r.LastInsertId()
		if err != nil {
			return RepairTask{}, err
		}
	default:
		return RepairTask{}, err
	}
	t, err = repairByID(ctx, tx, t.ID)
	if err != nil {
		return RepairTask{}, err
	}
	if err = tx.Commit(); err != nil {
		return RepairTask{}, err
	}
	return t, nil
}

// Repairs is a bounded owner-internal list, ordered by durable task ID.
func (s *Store) Repairs(ctx context.Context, after int64, limit int) ([]RepairTask, error) {
	if after < 0 || limit < 1 || limit > 1000 {
		return nil, hub.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, repairSelect+" WHERE r.id>? ORDER BY r.id LIMIT ?", after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []RepairTask{}
	for rows.Next() {
		t, e := scanRepair(rows)
		if e != nil {
			return nil, e
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// BeginRepair durably records the attempt before dispatch. Open recovers an
// interrupted running claim under the same exclusive database owner contract.
func (s *Store) BeginRepair(ctx context.Context, id int64, at time.Time) (RepairTask, error) {
	if id <= 0 || at.UnixMilli() <= 0 {
		return RepairTask{}, hub.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return RepairTask{}, err
	}
	defer tx.Rollback()
	t, err := repairByID(ctx, tx, id)
	if err != nil {
		return RepairTask{}, err
	}
	if t.Status == RepairRunning {
		return RepairTask{}, ErrRepairClaim
	}
	if at.UnixMilli() < max(t.RaisedAt, t.AttemptedAt) || t.Attempts == math.MaxInt64 {
		return RepairTask{}, hub.ErrInvalid
	}
	if _, err = tx.ExecContext(ctx, "UPDATE repair_tasks SET attempts=attempts+1,attempted_at=?,status='running' WHERE id=?", at.UnixMilli(), id); err != nil {
		return RepairTask{}, err
	}
	t, err = repairByID(ctx, tx, id)
	if err != nil {
		return RepairTask{}, err
	}
	if err = tx.Commit(); err != nil {
		return RepairTask{}, err
	}
	return t, nil
}

func repairCoverage(ctx context.Context, tx *sql.Tx, t RepairTask) (bool, error) {
	key, err := t.Dataset.Key()
	if err != nil {
		return false, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT c.start_at,c.end_at,c.status,c.evidence,c.fetched_at FROM coverage_ranges c JOIN datasets d ON d.id=c.dataset_id WHERE d.identity=? AND c.start_at<? AND c.end_at>? ORDER BY c.start_at`, key, t.Interval.End, t.Interval.Start)
	if err != nil {
		return false, err
	}
	ranges, err := readCoverage(rows)
	if err != nil {
		return false, err
	}
	missing, err := MissingRanges(t.Interval, ranges)
	return len(missing) == 0, err
}

// FinishRepair never trusts a caller's coverage claim. If a new generation
// arrived during the attempt, release the old claim to pending, not completion.
// No outcome deletes the task or certifies authoritative stream repair.
func (s *Store) FinishRepair(ctx context.Context, claim RepairTask, success bool) (RepairTask, error) {
	if claim.ID <= 0 || claim.Generation <= 0 || claim.Attempts <= 0 {
		return RepairTask{}, hub.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return RepairTask{}, err
	}
	defer tx.Rollback()
	t, err := repairByID(ctx, tx, claim.ID)
	if err != nil {
		return RepairTask{}, err
	}
	if t.Status != RepairRunning || t.Attempts != claim.Attempts || claim.Generation > t.Generation {
		return RepairTask{}, ErrRepairClaim
	}
	status := RepairFailed
	if t.Generation != claim.Generation {
		status = RepairPending
	} else if success {
		complete, e := repairCoverage(ctx, tx, t)
		if e != nil {
			return RepairTask{}, e
		}
		status = RepairUnverified
		if complete {
			status = RepairReferenceVerified
		}
	}
	if _, err = tx.ExecContext(ctx, "UPDATE repair_tasks SET status=? WHERE id=?", status, t.ID); err != nil {
		return RepairTask{}, err
	}
	t.Status = status
	if err = tx.Commit(); err != nil {
		return RepairTask{}, err
	}
	return t, nil
}

// AcknowledgeRepair is an explicit trusted-owner disposition, never invoked by
// the runner. It requires the exact completed generation/attempt and current
// verified reference coverage. It does not certify trade completeness or clear
// any Stream flag. Caller must have performed authoritative reconciliation.
func (s *Store) AcknowledgeRepair(ctx context.Context, claim RepairTask) error {
	if claim.ID <= 0 || claim.Generation <= 0 || claim.Attempts <= 0 {
		return hub.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	t, err := repairByID(ctx, tx, claim.ID)
	if err != nil {
		return err
	}
	if t.Generation != claim.Generation || t.Attempts != claim.Attempts || t.Status != RepairReferenceVerified {
		return ErrRepairClaim
	}
	complete, err := repairCoverage(ctx, tx, t)
	if err != nil {
		return err
	}
	if !complete {
		return ErrRepairUnverified
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM repair_tasks WHERE id=?", t.ID); err != nil {
		return err
	}
	return tx.Commit()
}
