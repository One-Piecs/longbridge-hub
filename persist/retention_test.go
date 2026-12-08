package persist

import (
	"context"
	"errors"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestOutboxRetentionResumeAndReopen(t *testing.T) {
	ctx := context.Background()
	s, path := openStore(t)
	d := testDataset
	other := d
	other.Scope = "other"
	want := storage.Interval{Start: 10, End: 100}
	empty, e := s.ReadSnapshot(ctx, d, want, 1, nil)
	if e != nil {
		t.Fatal(e)
	}
	c1, e := s.Put(ctx, d, []storage.Observation{obs(20, "11", 100), obs(30, "11", 100)})
	if e != nil {
		t.Fatal(e)
	}
	old, e := s.ReadSnapshot(ctx, d, want, 1, nil)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.Put(ctx, other, []storage.Observation{obs(20, "11", 100)}); e != nil {
		t.Fatal(e)
	}
	if _, e = s.Put(ctx, d, []storage.Observation{obs(20, "12", 101), obs(40, "11", 101)}); e != nil {
		t.Fatal(e)
	}
	latest, e := s.ReadSnapshot(ctx, d, want, 1, nil)
	if e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 3; i++ {
		v, e := s.PruneEvents(ctx, d, 1, 1)
		if e != nil || v.Deleted != 1 || v.PrunedThrough <= 0 {
			t.Fatal(v, e)
		}
	}
	v, e := s.PruneEvents(ctx, d, 1, 1)
	if e != nil || v.Deleted != 0 || v.PrunedThrough <= old.Cursor.EventID {
		t.Fatal(v, e)
	}
	if e = s.Close(); e != nil {
		t.Fatal(e)
	}
	s, e = Open(path)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	for _, pin := range []storage.SnapshotCursor{empty.Cursor, old.Cursor} {
		if _, e = s.ReadSnapshot(ctx, d, want, 1, &pin); !errors.Is(e, storage.ErrCursorExpired) {
			t.Fatal(e)
		}
		if _, e = s.ReadEvents(ctx, d, &pin.EventCursor, 1); !errors.Is(e, storage.ErrCursorExpired) {
			t.Fatal(e)
		}
	}
	if _, e = s.ReadEvents(ctx, d, nil, 1); !errors.Is(e, storage.ErrCursorExpired) {
		t.Fatal(e)
	}
	if _, e = s.Events(ctx, 0, 10); !errors.Is(e, storage.ErrCursorExpired) {
		t.Fatal(e)
	}
	p, e := s.ReadSnapshot(ctx, d, want, 10, nil)
	if e != nil || p.Cursor != latest.Cursor || len(p.Bars) != 3 || p.Bars[0].Bar.Close != "12" {
		t.Fatal(p, e)
	}
	p, e = s.ReadSnapshot(ctx, d, want, 10, &latest.Cursor)
	if e != nil || len(p.Bars) != 3 {
		t.Fatal(p, e)
	}
	oldBars, e := s.Read(ctx, d, 10, 100, c1, 10)
	if e != nil || len(oldBars) != 2 || oldBars[0].Bar.Close != "11" {
		t.Fatal(oldBars, e)
	}
	ev, e := s.ReadEvents(ctx, other, nil, 10)
	if e != nil || len(ev.Events) != 1 {
		t.Fatal(ev, e)
	}
	if _, e = s.Put(ctx, d, []storage.Observation{obs(40, "12", 102)}); e != nil {
		t.Fatal(e)
	}
	ev, e = s.ReadEvents(ctx, d, &latest.Cursor.EventCursor, 10)
	if e != nil || len(ev.Events) != 1 || ev.Events[0].ID <= latest.Cursor.EventID {
		t.Fatal(ev, e)
	}
	var rows, versions int
	rawQuery(t, path, "SELECT COUNT(*) FROM event_outbox", &rows)
	rawQuery(t, path, "SELECT COUNT(*) FROM bar_versions", &versions)
	if rows != 3 || versions != 6 {
		t.Fatal(rows, versions)
	}
}
