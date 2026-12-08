package researchview

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type snapshotReaderFunc func(context.Context, storage.Dataset, storage.Interval, int, *storage.SnapshotCursor) (storage.SnapshotPage, error)

func (f snapshotReaderFunc) ReadSnapshot(ctx context.Context, d storage.Dataset, w storage.Interval, n int, p *storage.SnapshotCursor) (storage.SnapshotPage, error) {
	return f(ctx, d, w, n, p)
}
func TestCapturePinnedPages(t *testing.T) {
	spec := snapshotFixture()
	want := storage.Interval{Start: 1, End: 500}
	pin := *spec.Pin
	for _, mode := range []string{"ok", "changed_pin", "missing_boundary", "expired", "capacity", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			calls := 0
			reader := snapshotReaderFunc(func(_ context.Context, d storage.Dataset, w storage.Interval, n int, p *storage.SnapshotCursor) (storage.SnapshotPage, error) {
				calls++
				if d != spec.Raw || n != 256 || w.End != want.End {
					t.Fatal(d, w, n)
				}
				v := storage.SnapshotPage{Cursor: pin, Bars: []storage.Observation{}}
				if calls == 1 {
					if p != nil || w.Start != 1 {
						t.Fatal(p, w)
					}
					for i := int64(1); i <= 256; i++ {
						o := spec.Rows[0]
						o.Bar.OpenAt = i
						v.Bars = append(v.Bars, o)
					}
					next := int64(257)
					v.NextFrom = &next
				} else {
					if p == nil || *p != pin || w.Start != 257 {
						t.Fatal(p, w)
					}
					if mode == "expired" {
						return storage.SnapshotPage{}, storage.ErrCursorExpired
					}
					o := spec.Rows[0]
					o.Bar.OpenAt = 257
					if mode == "missing_boundary" {
						o.Bar.OpenAt++
					}
					v.Bars = append(v.Bars, o)
					if mode == "changed_pin" {
						v.Cursor.EventID++
					}
					if mode == "cancel" {
						cancel()
					}
				}
				return v, nil
			})
			cap := 300
			if mode == "capacity" {
				cap = 256
			}
			s, err := CapturePinned(ctx, reader, spec.Raw, want, nil, cap)
			if mode == "ok" {
				if err != nil || calls != 2 {
					t.Fatal(err, calls)
				}
				i, e := s.Replay(time.Now())
				if e != nil {
					t.Fatal(e)
				}
				_, _, rows := i.Export()
				if len(rows) != 257 || rows[256].Bar.OpenAt != 257 {
					t.Fatal(len(rows))
				}
			} else {
				expected := hub.ErrInvalid
				switch mode {
				case "expired":
					expected = storage.ErrCursorExpired
				case "capacity":
					expected = hub.ErrCapacity
				case "cancel":
					expected = context.Canceled
				}
				if !errors.Is(err, expected) || s.ID() != "" || calls != 2 {
					t.Fatal(err, s.ID(), calls)
				}
			}
		})
	}
}
