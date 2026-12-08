package persist

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/researchview"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestResearchArchiveReopen(t *testing.T) {
	ctx := context.Background()
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "fixture", Basis: "date-v1"}
	k, _ := d.Key()
	h := sha256.Sum256([]byte(k))
	pin := storage.SnapshotCursor{EventCursor: storage.EventCursor{DatabaseID: "0123456789abcdef0123456789abcdef", DatasetHash: hex.EncodeToString(h[:]), EventID: 7}, CommitID: 5}
	spec := researchview.SnapshotSpec{AsOf: 250000, Raw: d, Interval: storage.Interval{Start: 60000, End: 180000}, Pin: &pin, Rows: []storage.Observation{{Bar: hub.Bar{OpenAt: 60000, Open: "10", High: "12", Low: "9", Close: "11", Volume: 1}, ReceivedAt: 120001, Revision: 1, CommitID: 5}}}
	s, e := researchview.Seal(spec)
	if e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(t.TempDir(), "research.db")
	a, e := OpenResearchArchive(ctx, path, 1)
	if e != nil {
		t.Fatal(e)
	}
	defer a.Close()
	first, e := a.Save(ctx, s)
	if e != nil {
		t.Fatal(e)
	}
	dup, e := a.Save(ctx, s)
	if e != nil || dup.SavedAt != first.SavedAt {
		t.Fatal(dup, e)
	}
	spec.AsOf++
	other, e := researchview.Seal(spec)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = a.Save(ctx, other); !errors.Is(e, hub.ErrCapacity) {
		t.Fatal(e)
	}
	if e = a.Close(); e != nil {
		t.Fatal(e)
	}
	a, e = OpenResearchArchive(ctx, path, 1)
	if e != nil {
		t.Fatal(e)
	}
	defer a.Close()
	got, e := a.Load(ctx, s.ID())
	if e != nil || got.Snapshot.ID() != s.ID() || got.SavedAt != first.SavedAt {
		t.Fatal(got, e)
	}
	if _, e = got.Replay(time.UnixMilli(got.SavedAt - 1)); !errors.Is(e, researchview.ErrSnapshotUnavailable) {
		t.Fatal(e)
	}
	i, e := got.Replay(time.Now())
	if e != nil {
		t.Fatal(e)
	}
	j, e := s.Replay(time.Now())
	if e != nil || i.ID() != j.ID() {
		t.Fatal(e)
	}
	if _, e = a.Load(ctx, other.ID()); !errors.Is(e, researchview.ErrSnapshotUnavailable) {
		t.Fatal(e)
	}
	market, marketPath := openStore(t)
	defer market.Close()
	if wrong, e := OpenResearchArchive(ctx, marketPath, 1); e == nil {
		wrong.Close()
		t.Fatal("market DB accepted")
	}
}
