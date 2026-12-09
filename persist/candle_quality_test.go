package persist

import (
	"context"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestCandleQualityTracksAttemptsAndCommittedRevisions(t *testing.T) {
	ctx := context.Background()
	s, _ := openStore(t)
	a := obs(10, "11", 100)
	a.Bar.Volume = 100
	end := int64(70)
	yes := true
	a.Bar.CloseAt = &end
	a.Bar.Confirmed = &yes
	if _, e := s.Put(ctx, testDataset, []storage.Observation{a}); e != nil {
		t.Fatal(e)
	}
	b := a
	b.ReceivedAt = 99
	b.Bar.Volume = 90
	if _, e := s.Put(ctx, testDataset, []storage.Observation{b}); e != nil {
		t.Fatal(e)
	}
	b.ReceivedAt = 101
	b.Bar.Confirmed = nil
	if _, e := s.Put(ctx, testDataset, []storage.Observation{b}); e == nil {
		t.Fatal("downgrade accepted")
	}
	b.Bar.Confirmed = &yes
	b.Bar.High = "11.5"
	b.Bar.Low = "9.1"
	bad := a
	bad.Bar.Volume = 80
	bad.ReceivedAt = 101
	// First valid revision is rolled back by a second conflicting observation.
	if _, e := s.Put(ctx, testDataset, []storage.Observation{b, bad}); e == nil {
		t.Fatal("conflict accepted")
	}
	if q := s.CandleQuality(); q != (storage.CandleQuality{StaleRejected: 1, FinalityDowngradeRejected: 1}) {
		t.Fatal(q)
	}
	if _, e := s.Put(ctx, testDataset, []storage.Observation{b}); e != nil {
		t.Fatal(e)
	}
	if q := s.CandleQuality(); q != (storage.CandleQuality{StaleRejected: 1, FinalityDowngradeRejected: 1, OHLCVRegression: 1, Revisions: 1, ConfirmedRevisions: 1}) {
		t.Fatal(q)
	}
}
