package persist

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type syncFixture func(context.Context, storage.Dataset, storage.Interval, int) (historysync.Page, error)

func (f syncFixture) FetchPage(c context.Context, d storage.Dataset, i storage.Interval, n int) (historysync.Page, error) {
	return f(c, d, i, n)
}

func TestHistorySyncResumesAfterStoreReopen(t *testing.T) {
	ctx := context.Background()
	s, path := openStore(t)
	want := storage.Interval{Start: 10, End: 40}
	var calls []int64
	source := syncFixture(func(_ context.Context, d storage.Dataset, i storage.Interval, _ int) (historysync.Page, error) {
		calls = append(calls, i.Start)
		return historysync.Page{
			Dataset:  d,
			Coverage: storage.CoverageRange{Interval: storage.Interval{Start: i.Start, End: i.Start + 10}, Status: storage.CoverageVerified, Evidence: "synthetic complete fixture"},
			Bars:     []storage.Observation{obs(i.Start, "11", 100)},
		}, nil
	})
	cfg := historysync.Config{PageSize: 1, MaxPages: 2, MaxPending: 2}
	e, err := historysync.New(s, source, cfg)
	if err != nil {
		t.Fatal(err)
	}
	first, err := e.Fill(ctx, testDataset, want)
	if !errors.Is(err, historysync.ErrPageBudget) || first.Complete || first.Pages != 2 {
		t.Fatalf("first %+v %v", first, err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	e, err = historysync.New(s2, source, cfg)
	if err != nil {
		t.Fatal(err)
	}
	second, err := e.Fill(ctx, testDataset, want)
	if err != nil || !second.Complete || second.Pages != 1 {
		t.Fatalf("second %+v %v", second, err)
	}
	cached, err := e.Fill(ctx, testDataset, want)
	if err != nil || !cached.Complete || cached.Pages != 0 || !reflect.DeepEqual(calls, []int64{10, 20, 30}) {
		t.Fatalf("cached %+v %v calls %v", cached, err, calls)
	}
	bars, err := s2.Read(ctx, testDataset, want.Start, want.End, 0, 10)
	if err != nil || len(bars) != 3 {
		t.Fatalf("bars %+v %v", bars, err)
	}
	events, err := s2.Events(ctx, 0, 10)
	if err != nil || len(events) != 3 {
		t.Fatalf("events %+v %v", events, err)
	}
}
