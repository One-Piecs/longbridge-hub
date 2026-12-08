package persist

import (
	"context"
	"errors"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"testing"
)

func TestSnapshotAndEventCursorHandoff(t *testing.T) {
	ctx := context.Background()
	s, path := openStore(t)
	d := testDataset
	other := d
	other.Scope = "other"
	want := storage.Interval{Start: 10, End: 100}
	empty, e := s.ReadSnapshot(ctx, d, want, 1, nil)
	if e != nil || empty.Cursor.CommitID != 0 || empty.Cursor.EventID != 0 || len(empty.Bars) != 0 {
		t.Fatal(empty, e)
	}
	if _, e = s.Put(ctx, d, []storage.Observation{obs(20, "11", 100), obs(30, "11", 100)}); e != nil {
		t.Fatal(e)
	}
	if _, e = s.Put(ctx, other, []storage.Observation{obs(20, "12", 100)}); e != nil {
		t.Fatal(e)
	}
	first, e := s.ReadSnapshot(ctx, d, want, 1, nil)
	if e != nil || len(first.Bars) != 1 || first.NextFrom == nil || *first.NextFrom != 30 || first.Cursor.CommitID <= 0 {
		t.Fatal(first, e)
	}
	if _, e = s.Put(ctx, d, []storage.Observation{obs(30, "12", 101), obs(40, "11", 101)}); e != nil {
		t.Fatal(e)
	}
	if e = s.Close(); e != nil {
		t.Fatal(e)
	}
	s, e = Open(path)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	stillEmpty, e := s.ReadSnapshot(ctx, d, want, 1, &empty.Cursor)
	if e != nil || len(stillEmpty.Bars) != 0 {
		t.Fatal(stillEmpty, e)
	}
	second, e := s.ReadSnapshot(ctx, d, storage.Interval{Start: *first.NextFrom, End: want.End}, 1, &first.Cursor)
	if e != nil || second.Cursor != first.Cursor || len(second.Bars) != 1 || second.Bars[0].Bar.Close != "11" || second.NextFrom != nil {
		t.Fatal(second, e)
	}
	events, e := s.ReadEvents(ctx, d, &first.Cursor.EventCursor, 1)
	if e != nil || !events.More || len(events.Events) != 1 || events.Events[0].Type != "bar.revised" || events.Events[0].Observation.Bar.OpenAt != 30 {
		t.Fatal(events, e)
	}
	tail, e := s.ReadEvents(ctx, d, &events.Cursor, 1)
	if e != nil || tail.More || len(tail.Events) != 1 || tail.Events[0].Observation.Bar.OpenAt != 40 {
		t.Fatal(tail, e)
	}
	end, e := s.ReadEvents(ctx, d, &tail.Cursor, 1)
	if e != nil || len(end.Events) != 0 || end.Cursor != tail.Cursor || end.More {
		t.Fatal(end, e)
	}
	if _, e = s.ReadEvents(ctx, other, &tail.Cursor, 1); !errors.Is(e, storage.ErrCursor) {
		t.Fatal(e)
	}
	bad := first.Cursor
	bad.EventID--
	if _, e = s.ReadSnapshot(ctx, d, want, 1, &bad); !errors.Is(e, storage.ErrCursor) {
		t.Fatal("mid-commit", e)
	}
	bad = first.Cursor
	bad.CommitID++
	if _, e = s.ReadSnapshot(ctx, d, want, 1, &bad); !errors.Is(e, storage.ErrCursor) {
		t.Fatal(e)
	}
	bad = first.Cursor
	bad.EventID = tail.Cursor.EventID + 1
	if _, e = s.ReadEvents(ctx, d, &bad.EventCursor, 1); !errors.Is(e, storage.ErrCursor) {
		t.Fatal(e)
	}
	another, _ := openStore(t)
	if _, e = another.ReadSnapshot(ctx, d, want, 1, &empty.Cursor); !errors.Is(e, storage.ErrCursor) {
		t.Fatal("foreign DB", e)
	}
}
