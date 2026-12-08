package persist

import (
	"context"
	"reflect"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestCoveragePersistenceAndInvalidation(t *testing.T) {
	ctx := context.Background()
	s, p := openStore(t)
	want := storage.Interval{Start: 10, End: 100}
	assertMissing := func(s *storage.Store, d storage.Dataset, expected []storage.Interval) {
		t.Helper()
		ranges, err := s.Coverage(ctx, d, want)
		if err != nil {
			t.Fatal(err)
		}
		got, err := storage.MissingRanges(want, ranges)
		if err != nil || !reflect.DeepEqual(got, expected) {
			t.Fatalf("missing %v %v; want %v", got, err, expected)
		}
	}
	if _, err := s.Put(ctx, testDataset, []storage.Observation{obs(20, "11", 100)}); err != nil {
		t.Fatal(err)
	}
	assertMissing(s, testDataset, []storage.Interval{want}) // ordinary Put proves no coverage
	verified := storage.CoverageRange{Interval: want, Status: storage.CoverageVerified, Evidence: "synthetic complete response and calendar"}
	if _, err := s.PutHistory(ctx, testDataset, []storage.Observation{obs(20, "11", 100)}, verified); err != nil {
		t.Fatal(err)
	}
	assertMissing(s, testDataset, []storage.Interval{})
	gap := storage.CoverageRange{Interval: storage.Interval{Start: 30, End: 60}, Status: storage.CoverageGap, Evidence: "synthetic missing interval"}
	if _, err := s.PutHistory(ctx, testDataset, nil, gap); err != nil {
		t.Fatal(err)
	}
	assertMissing(s, testDataset, []storage.Interval{gap.Interval})
	other := testDataset
	other.Scope = "different"
	assertMissing(s, other, []storage.Interval{want})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	assertMissing(s2, testDataset, []storage.Interval{gap.Interval})
	gap.Status = storage.CoverageVerified
	gap.Evidence = "synthetic successful repair"
	if _, err = s2.PutHistory(ctx, testDataset, nil, gap); err != nil {
		t.Fatal(err)
	}
	assertMissing(s2, testDataset, []storage.Interval{})
}

func TestCoverageRollbackWithBars(t *testing.T) {
	ctx := context.Background()
	s, _ := openStore(t)
	if _, err := s.Put(ctx, testDataset, []storage.Observation{obs(20, "11", 100)}); err != nil {
		t.Fatal(err)
	}
	r := storage.CoverageRange{Interval: storage.Interval{Start: 10, End: 100}, Status: storage.CoverageVerified, Evidence: "synthetic response"}
	if _, err := s.PutHistory(ctx, testDataset, []storage.Observation{obs(30, "11", 101), obs(20, "12", 100)}, r); err == nil {
		t.Fatal("expected conflict")
	}
	ranges, err := s.Coverage(ctx, testDataset, r.Interval)
	if err != nil || len(ranges) != 0 {
		t.Fatalf("coverage after rollback %v %v", ranges, err)
	}
	bars, err := s.Read(ctx, testDataset, 0, 100, 0, 10)
	if err != nil || len(bars) != 1 || bars[0].Bar.OpenAt != 20 {
		t.Fatalf("bars after rollback %v %v", bars, err)
	}
	if _, err = s.PutHistory(ctx, testDataset, []storage.Observation{obs(100, "11", 101)}, r); err == nil {
		t.Fatal("accepted bar outside half-open interval")
	}
}
