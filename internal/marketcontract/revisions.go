package marketcontract

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

const RevisionPageLimit = 128
const RevisionMaxClients = 8
const RevisionMaxPages = 16
const RevisionLifetime = 20 * time.Second
const RevisionPoll = time.Second

func CursorMatches(d storage.Dataset, c storage.EventCursor) bool {
	key, err := d.Key()
	if err != nil {
		return false
	}
	hash := sha256.Sum256([]byte(key))
	b, err := hex.DecodeString(c.DatabaseID)
	return err == nil && len(b) == 16 && hex.EncodeToString(b) == c.DatabaseID && c.DatasetHash == hex.EncodeToString(hash[:]) && c.EventID >= 0
}

func ValidateEventPage(d storage.Dataset, after *storage.EventCursor, limit int, v storage.EventPage) error {
	if limit < 1 || limit > 1000 || !CursorMatches(d, v.Cursor) || len(v.Events) > limit || (v.More && len(v.Events) != limit) || (after != nil && (!CursorMatches(d, *after) || v.Cursor.DatabaseID != after.DatabaseID)) {
		return hub.ErrInvalid
	}
	prev := int64(0)
	if after != nil {
		prev = after.EventID
	}
	key, _ := d.Key()
	for _, ev := range v.Events {
		k, err := ev.Dataset.Key()
		o := ev.Observation
		if err != nil || k != key || ev.ID <= prev || (ev.Type != "bar.observed" && ev.Type != "bar.revised") || o.Revision <= 0 || o.CommitID <= 0 || o.Validate() != nil {
			return hub.ErrInvalid
		}
		prev = ev.ID
	}
	if v.Cursor.EventID != prev {
		return hub.ErrInvalid
	}
	return nil
}

// WaitRevision polls only when the previous page has no queued suffix.
func WaitRevision(ctx context.Context, more bool, poll time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if more {
		return nil
	}
	timer := time.NewTimer(poll)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}
