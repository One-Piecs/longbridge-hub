package researchview

import (
	"context"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

// SnapshotReader is implemented by storage.Store. It must return complete
// pages under the requested pin and preserve the fixed dataset identity.
type SnapshotReader interface {
	ReadSnapshot(context.Context, storage.Dataset, storage.Interval, int, *storage.SnapshotCursor) (storage.SnapshotPage, error)
}

// CapturePinned assembles one bounded, elapsed range from the existing owner
// store. It never fetches upstream, retries an expired pin, or infers coverage.
// A nonnil factor explicitly selects registered forward adjustment. AsOf is
// sampled after the final successful page, not a historical cutoff.
func CapturePinned(ctx context.Context, reader SnapshotReader, d storage.Dataset, want storage.Interval, factor *adjustment.Record, maxBars int) (Snapshot, error) {
	if reader == nil || maxBars < 1 || maxBars > 10000 || want.Start < 0 || want.End <= want.Start || want.End > time.Now().UnixMilli() {
		return Snapshot{}, hub.ErrInvalid
	}
	if _, err := d.Key(); err != nil {
		return Snapshot{}, err
	}
	d.Symbol, _ = hub.Normalize(d.Symbol)
	if d.Source != "longbridge" || d.Basis != "date-v1" || d.Adjustment != "none" || d.Session != "regular" || (d.Period != "1m" && d.Period != "1d") {
		return Snapshot{}, hub.ErrUnsupported
	}
	const pageSize = 256
	var pin storage.SnapshotCursor
	start := want.Start
	rows := make([]storage.Observation, 0, min(maxBars, pageSize))
	for page := 0; page < 40; page++ {
		if err := ctx.Err(); err != nil {
			return Snapshot{}, err
		}
		var requestPin *storage.SnapshotCursor
		if page > 0 {
			copyPin := pin
			requestPin = &copyPin
		}
		v, err := reader.ReadSnapshot(ctx, d, storage.Interval{Start: start, End: want.End}, pageSize, requestPin)
		if err != nil {
			return Snapshot{}, err
		}
		if err = ctx.Err(); err != nil {
			return Snapshot{}, err
		}
		if !validPin(d, v.Cursor) || (page > 0 && v.Cursor != pin) || v.Bars == nil || len(v.Bars) > pageSize {
			return Snapshot{}, hub.ErrInvalid
		}
		if page == 0 {
			pin = v.Cursor
		} else if len(v.Bars) == 0 || v.Bars[0].Bar.OpenAt != start {
			return Snapshot{}, hub.ErrInvalid
		}
		if len(v.Bars) > maxBars-len(rows) {
			return Snapshot{}, hub.ErrCapacity
		}
		prev := start - 1
		for _, o := range v.Bars {
			at := o.Bar.OpenAt
			if o.Validate() != nil || at <= prev || at < start || at >= want.End || o.ReceivedAt < at || o.Revision <= 0 || o.CommitID <= 0 || o.CommitID > pin.CommitID {
				return Snapshot{}, hub.ErrInvalid
			}
			if o.Bar.CloseAt != nil {
				x := *o.Bar.CloseAt
				o.Bar.CloseAt = &x
			}
			if o.Bar.Confirmed != nil {
				x := *o.Bar.Confirmed
				o.Bar.Confirmed = &x
			}
			rows = append(rows, o)
			prev = at
		}
		if v.NextFrom == nil {
			return Seal(SnapshotSpec{AsOf: time.Now().UnixMilli(), Raw: d, Interval: want, Pin: &pin, Rows: rows, Factor: factor})
		}
		if len(v.Bars) != pageSize || *v.NextFrom <= prev || *v.NextFrom >= want.End {
			return Snapshot{}, hub.ErrInvalid
		}
		start = *v.NextFrom
	}
	return Snapshot{}, hub.ErrCapacity
}
