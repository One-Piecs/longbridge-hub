package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

var ErrCursor = errors.New("cursor does not belong to this database and dataset or is unavailable")

// EventCursor is the last consumed event for exactly one canonical dataset.
// Zero means before its first event, not the latest event. IDs are opaque
// int64 values; consumers must not infer gaps from nonconsecutive IDs.
type EventCursor struct {
	DatabaseID  string `json:"database_id"`
	DatasetHash string `json:"dataset_hash"`
	EventID     int64  `json:"event_id"`
}

// SnapshotCursor pins bars to a commit and its corresponding last dataset
// event. Coverage is not versioned and deliberately excluded from this view.
type SnapshotCursor struct {
	EventCursor
	CommitID int64 `json:"commit_id"`
}

type SnapshotPage struct {
	Cursor   SnapshotCursor `json:"cursor"`
	Bars     []Observation  `json:"bars"`
	NextFrom *int64         `json:"next_from,omitempty"`
}

type EventPage struct {
	Cursor EventCursor `json:"cursor"`
	Events []Event     `json:"events"`
	More   bool        `json:"more"`
}

func validDatabaseID(id string) bool {
	b, err := hex.DecodeString(id)
	return err == nil && len(b) == 16 && hex.EncodeToString(b) == id
}
func datasetHash(key string) string {
	x := sha256.Sum256([]byte(key))
	return hex.EncodeToString(x[:])
}
func (s *Store) cursorBase(key string) EventCursor {
	return EventCursor{DatabaseID: s.databaseID, DatasetHash: datasetHash(key)}
}
func (s *Store) cursorCommit(ctx context.Context, key string, c EventCursor) (int64, error) {
	base := s.cursorBase(key)
	if c.DatabaseID != base.DatabaseID || c.DatasetHash != base.DatasetHash || c.EventID < 0 {
		return 0, ErrCursor
	}
	floor, err := s.retentionFloor(ctx, key)
	if err != nil {
		return 0, err
	}
	if floor > 0 && c.EventID <= floor {
		return 0, ErrCursorExpired
	}
	if c.EventID == 0 {
		return 0, nil
	}
	var commit int64
	err = s.db.QueryRowContext(ctx, `SELECT o.commit_id FROM event_outbox o JOIN datasets d ON d.id=o.dataset_id WHERE d.identity=? AND o.id=?`, key, c.EventID).Scan(&commit)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrCursor
	}
	return commit, err
}

// ReadSnapshot obtains the first cursor and page under the same owner mutex,
// or reads at a previously pinned cursor. It never uses Read's commit=0
// latest convention for an empty snapshot. Versions and the pin event must be retained.
func (s *Store) ReadSnapshot(ctx context.Context, d Dataset, want Interval, limit int, pin *SnapshotCursor) (SnapshotPage, error) {
	var out SnapshotPage
	key, err := d.Key()
	if err != nil {
		return out, err
	}
	if !want.valid() || limit < 1 || limit > 1000 {
		return out, hub.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return out, sql.ErrConnDone
	}
	if err = ctx.Err(); err != nil {
		return out, err
	}
	if pin == nil {
		out.Cursor.EventCursor = s.cursorBase(key)
		err = s.db.QueryRowContext(ctx, `SELECT o.id,o.commit_id FROM event_outbox o JOIN datasets d ON d.id=o.dataset_id WHERE d.identity=? ORDER BY o.id DESC LIMIT 1`, key).Scan(&out.Cursor.EventID, &out.Cursor.CommitID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return SnapshotPage{}, err
		}
	} else {
		out.Cursor = *pin
		commit, e := s.cursorCommit(ctx, key, pin.EventCursor)
		if e != nil {
			return SnapshotPage{}, e
		}
		if commit != pin.CommitID {
			return SnapshotPage{}, ErrCursor
		}
		if commit > 0 {
			// Reject a cursor inside a multi-bar commit: all of its events must
			// precede the snapshot-to-event handoff.
			var last int64
			if e = s.db.QueryRowContext(ctx, `SELECT MAX(o.id) FROM event_outbox o JOIN datasets d ON d.id=o.dataset_id WHERE d.identity=? AND o.commit_id=?`, key, commit).Scan(&last); e != nil {
				return SnapshotPage{}, e
			}
			if last != pin.EventID {
				return SnapshotPage{}, ErrCursor
			}
		}
	}
	out.Bars = []Observation{}
	if out.Cursor.CommitID == 0 {
		return out, nil
	}
	out.Bars, err = s.Read(ctx, d, want.Start, want.End, out.Cursor.CommitID, limit+1)
	if err != nil {
		return SnapshotPage{}, err
	}
	if len(out.Bars) > limit {
		next := out.Bars[limit].Bar.OpenAt
		out.NextFrom = &next
		out.Bars = out.Bars[:limit]
	}
	return out, nil
}

// ReadEvents resumes strictly after the supplied dataset cursor. A nil cursor
// starts at zero. Only delivered events advance the returned cursor; consumers
// persist it after processing. A pruned prefix requires resnapshot; no silent fast-forward.
func (s *Store) ReadEvents(ctx context.Context, d Dataset, after *EventCursor, limit int) (EventPage, error) {
	var out EventPage
	key, err := d.Key()
	if err != nil {
		return out, err
	}
	if limit < 1 || limit > 1000 {
		return out, hub.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return out, sql.ErrConnDone
	}
	if err = ctx.Err(); err != nil {
		return out, err
	}
	out.Cursor = s.cursorBase(key)
	if after != nil {
		out.Cursor = *after
	}
	if _, err = s.cursorCommit(ctx, key, out.Cursor); err != nil {
		return EventPage{}, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT o.id,o.event_type,o.payload FROM event_outbox o JOIN datasets d ON d.id=o.dataset_id WHERE d.identity=? AND o.id>? ORDER BY o.id LIMIT ?`, key, out.Cursor.EventID, limit+1)
	if err != nil {
		return EventPage{}, err
	}
	defer rows.Close()
	d.Symbol, _ = hub.Normalize(d.Symbol)
	out.Events = []Event{}
	for rows.Next() {
		var ev Event
		var raw string
		if err = rows.Scan(&ev.ID, &ev.Type, &raw); err != nil {
			return EventPage{}, err
		}
		if err = json.Unmarshal([]byte(raw), &ev.Observation); err != nil {
			return EventPage{}, err
		}
		ev.Dataset = d
		out.Events = append(out.Events, ev)
	}
	if err = rows.Err(); err != nil {
		return EventPage{}, err
	}
	if len(out.Events) > limit {
		out.More = true
		out.Events = out.Events[:limit]
	}
	if n := len(out.Events); n > 0 {
		out.Cursor.EventID = out.Events[n-1].ID
	}
	return out, nil
}
