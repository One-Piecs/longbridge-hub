package researchview

import (
	"context"
	"encoding/hex"
	"reflect"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

const MaxTimelineSteps = 16

// ArchiveReader loads an explicitly pinned, locally registered snapshot.
type ArchiveReader interface {
	Load(context.Context, string) (ArchivedSnapshot, error)
}

type RowChanges struct {
	Added       int    `json:"added"`
	Absent      int    `json:"absent"` // absent in the next view, not a market deletion
	Changed     int    `json:"changed"`
	FirstOpenAt *int64 `json:"first_open_at"`
}

type TimelineStep struct {
	SnapshotID string                  `json:"snapshot_id"`
	SavedAt    int64                   `json:"saved_at"`
	AsOf       int64                   `json:"as_of"`
	Dataset    storage.Dataset         `json:"dataset"`
	Interval   storage.Interval        `json:"interval"`
	RawPin     *storage.SnapshotCursor `json:"raw_pin,omitempty"`
	Plan       Plan                    `json:"plan"`
	Changes    *RowChanges             `json:"changes"` // null when identities cannot be compared
}

type Timeline struct {
	Version int            `json:"version"`
	Steps   []TimelineStep `json:"steps"`
}

// rowChanges compares exact observed rows, not rounded chart prices. The
// first differing label is diagnostic, never a partial-rebuild boundary.
func rowChanges(a, b []Row) RowChanges {
	var c RowChanges
	mark := func(at int64) {
		if c.FirstOpenAt == nil {
			c.FirstOpenAt = &at
		}
	}
	for i, j := 0, 0; i < len(a) || j < len(b); {
		switch {
		case j == len(b) || (i < len(a) && a[i].Bar.OpenAt < b[j].Bar.OpenAt):
			c.Absent++
			mark(a[i].Bar.OpenAt)
			i++
		case i == len(a) || b[j].Bar.OpenAt < a[i].Bar.OpenAt:
			c.Added++
			mark(b[j].Bar.OpenAt)
			j++
		default:
			if !reflect.DeepEqual(a[i], b[j]) {
				c.Changed++
				mark(a[i].Bar.OpenAt)
			}
			i++
			j++
		}
	}
	return c
}

// PlanTimeline replays only explicitly named archives in strictly increasing
// registration order, at their respective local availability cutoffs. It
// rejects the entire plan on invalid identity, ordering or unavailable input.
// It does not evaluate signals or infer missing historical events.
func PlanTimeline(ctx context.Context, reader ArchiveReader, ids []string, asOf time.Time) (Timeline, error) {
	if reader == nil || len(ids) < 1 || len(ids) > MaxTimelineSteps || asOf.UnixMilli() <= 0 {
		return Timeline{}, hub.ErrInvalid
	}
	out := Timeline{Version: 1, Steps: make([]TimelineStep, 0, len(ids))}
	var previous Input
	type watermark struct {
		pin     storage.SnapshotCursor
		origins string
	}
	watermarks := map[string]watermark{}
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return Timeline{}, err
		}
		b, err := hex.DecodeString(id)
		if err != nil || len(b) != 32 || hex.EncodeToString(b) != id {
			return Timeline{}, hub.ErrInvalid
		}
		r, err := reader.Load(ctx, id)
		if err != nil {
			return Timeline{}, err
		}
		if r.Snapshot.ID() != id || r.SavedAt < r.Snapshot.AsOf() || r.SavedAt <= 0 {
			return Timeline{}, hub.ErrInvalid
		}
		if r.SavedAt > asOf.UnixMilli() {
			return Timeline{}, ErrSnapshotUnavailable
		}
		next, err := r.Replay(time.UnixMilli(r.SavedAt))
		if err != nil {
			return Timeline{}, err
		}
		d, w := next.data.Dataset, next.data.Interval
		step := TimelineStep{SnapshotID: id, SavedAt: r.SavedAt, AsOf: r.Snapshot.AsOf(), Dataset: d, Interval: w}
		if next.data.Pin != nil {
			p := *next.data.Pin
			step.RawPin = &p
			origins := make([]storage.Observation, len(next.data.Rows))
			for i, row := range next.data.Rows {
				origins[i] = row.Origin
			}
			mark := watermark{p, digest(origins)}
			if old, ok := watermarks[p.DatabaseID]; ok {
				if p.DatasetHash != old.pin.DatasetHash || p.EventID < old.pin.EventID || p.CommitID < old.pin.CommitID || (p.EventID == old.pin.EventID && (p.CommitID != old.pin.CommitID || mark.origins != old.origins)) {
					return Timeline{}, hub.ErrInvalid
				}
			}
			watermarks[p.DatabaseID] = mark
		}
		if len(out.Steps) > 0 {
			last := out.Steps[len(out.Steps)-1]
			a := last.Dataset
			if step.SavedAt <= last.SavedAt || step.AsOf < last.AsOf || w != last.Interval || a.Symbol != d.Symbol || a.Source != d.Source || a.Scope != d.Scope || a.Period != d.Period || a.Session != d.Session || a.Adjustment != d.Adjustment {
				return Timeline{}, hub.ErrInvalid
			}
			p, q := previous.data.Pin, next.data.Pin
			if a == d && p != nil && q != nil && p.DatabaseID == q.DatabaseID {
				c := rowChanges(previous.data.Rows, next.data.Rows)
				step.Changes = &c
			}
		}
		step.Plan, err = RebuildPlan(previous, next)
		if err != nil {
			return Timeline{}, err
		}
		out.Steps = append(out.Steps, step)
		previous = next
	}
	if err := ctx.Err(); err != nil {
		return Timeline{}, err
	}
	return out, nil
}
