package persist

import (
	"context"
	"errors"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestRotateIdentityPreservesHistoryAndRejectsOldCursors(t *testing.T) {
	ctx := context.Background()
	s, path := openStore(t)
	d := testDataset
	want := storage.Interval{Start: 10, End: 100}
	if _, err := s.Put(ctx, d, []storage.Observation{obs(20, "11", 100)}); err != nil {
		t.Fatal(err)
	}
	old, err := s.ReadSnapshot(ctx, d, want, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err = s.RotateDatabaseIdentity(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if p, e := s.ReadSnapshot(ctx, d, want, 10, &old.Cursor); e != nil || p.Cursor != old.Cursor {
		t.Fatal(p, e)
	}
	id, err := s.RotateDatabaseIdentity(ctx)
	if err != nil || id == old.Cursor.DatabaseID || len(id) != 32 {
		t.Fatal(id, err)
	}
	if _, err = s.ReadEvents(ctx, d, &old.Cursor.EventCursor, 10); !errors.Is(err, storage.ErrCursor) {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err = s.ReadSnapshot(ctx, d, want, 10, &old.Cursor); !errors.Is(err, storage.ErrCursor) {
		t.Fatal(err)
	}
	fresh, err := s.ReadSnapshot(ctx, d, want, 10, nil)
	if err != nil || fresh.Cursor.DatabaseID != id || fresh.Cursor.EventID != old.Cursor.EventID || fresh.Cursor.CommitID != old.Cursor.CommitID || len(fresh.Bars) != 1 || fresh.Bars[0].Bar.Close != "11" {
		t.Fatal(fresh, err)
	}
	v, err := s.ReadEvents(ctx, d, &fresh.Cursor.EventCursor, 10)
	if err != nil || len(v.Events) != 0 || v.Cursor != fresh.Cursor.EventCursor {
		t.Fatal(v, err)
	}
}
