package marketcontract

import (
	"context"
	"errors"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"testing"
	"time"
)

type fixtureCoverage struct{ calls int }

func (f *fixtureCoverage) Coverage(_ context.Context, _ storage.Dataset, i storage.Interval) ([]storage.CoverageRange, error) {
	f.calls++
	return []storage.CoverageRange{{Interval: i, Status: storage.CoverageUnknown, Evidence: "fixture", FetchedAt: i.End}}, nil
}
func TestSharedRequestPolicy(t *testing.T) {
	id := Identity{"longbridge", "fixture", "date-v1"}
	d, err := id.Dataset("us:aapl", "1m", "regular", "none")
	if err != nil || d.Symbol != "AAPL.US" {
		t.Fatal(d, err)
	}
	if _, err := Range(0, MaxSpanMS+1, MaxSpanMS); !errors.Is(err, hub.ErrInvalid) {
		t.Fatal(err)
	}
	if SnapshotSpan("1d", "regular", "none") != MaxDailySnapshotSpanMS || SnapshotSpan("1d", "regular", "forward") != MaxSpanMS || SnapshotSpan("1m", "regular", "none") != MaxSpanMS {
		t.Fatal("snapshot range")
	}
	at := time.UnixMilli(1700000120000)
	i := storage.Interval{Start: 1700000000000, End: 1700000060000}
	f := &fixtureCoverage{}
	p, err := Plan(context.Background(), f, d, i, 120, at)
	if err != nil || p.Complete || len(p.Unverified) != 1 || len(p.RefreshPending) != 0 || f.calls != 1 {
		t.Fatal(p, err)
	}
	if _, err = Plan(context.Background(), f, d, i, 86401, at); !errors.Is(err, hub.ErrInvalid) || f.calls != 1 {
		t.Fatal(err, f.calls)
	}
}
