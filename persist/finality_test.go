package persist

import (
	"context"
	"errors"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestConfirmedBarRejectsDowngradeAndAcceptsCorrection(t *testing.T) {
	ctx := context.Background()
	s, _ := openStore(t)
	end := int64(70)
	yes, no := true, false
	old := obs(10, "11", 100)
	old.Bar.CloseAt, old.Bar.Confirmed = &end, &yes
	old.Bar.Volume = 100
	if _, e := s.Put(ctx, testDataset, []storage.Observation{old}); e != nil {
		t.Fatal(e)
	}
	for _, flag := range []*bool{nil, &no} {
		in := obs(10, "10", 101)
		in.Bar.CloseAt, in.Bar.Confirmed = &end, flag
		c, e := s.PutHistory(ctx, testDataset, []storage.Observation{obs(5, "11", 101), in}, storage.CoverageRange{Interval: storage.Interval{Start: 0, End: 80}, Status: storage.CoverageUnknown, Evidence: "synthetic downgrade"})
		if c != 0 || !errors.Is(e, storage.ErrFinalityDowngrade) {
			t.Fatal(c, e)
		}
		rows, e := s.Read(ctx, testDataset, 0, 80, 0, 10)
		if e != nil || len(rows) != 1 || rows[0].Bar.Volume != 100 || rows[0].Revision != 1 {
			t.Fatal(rows, e)
		}
		coverage, e := s.Coverage(ctx, testDataset, storage.Interval{Start: 0, End: 80})
		if e != nil || len(coverage) != 0 {
			t.Fatal(coverage, e)
		}
	}
	// A confirmed higher-receipt correction can legitimately shrink OHLCV.
	correct := obs(10, "10", 102)
	correct.Bar.High = "11"
	correct.Bar.Low = "9.5"
	correct.Bar.Volume = 80
	correct.Bar.CloseAt, correct.Bar.Confirmed = &end, &yes
	if _, e := s.Put(ctx, testDataset, []storage.Observation{correct}); e != nil {
		t.Fatal(e)
	}
	rows, e := s.Read(ctx, testDataset, 0, 80, 0, 10)
	if e != nil || len(rows) != 1 || rows[0].Bar.Volume != 80 || rows[0].Bar.High != "11" || rows[0].Revision != 2 {
		t.Fatal(rows, e)
	}
	events, e := s.Events(ctx, 0, 10)
	if e != nil || len(events) != 2 || events[1].Type != "bar.revised" {
		t.Fatal(events, e)
	}
}
