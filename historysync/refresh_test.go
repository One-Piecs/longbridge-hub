package historysync

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestFillWithMaxAgeSkipsRecentUnknownNotCompleteness(t *testing.T) {
	c := page(dataset, interval(10, 20), storage.CoverageUnknown).Coverage
	c.FetchedAt = 1000
	r := &memoryRepo{ranges: []storage.CoverageRange{c}}
	calls := 0
	e := newEngine(t, r, fetchFunc(func(_ context.Context, d storage.Dataset, i storage.Interval, _ int) (Page, error) {
		calls++
		return page(d, i, storage.CoverageUnknown), nil
	}), 2, 2)
	e.now = func() time.Time { return time.UnixMilli(1500) }
	got, err := e.FillWithMaxAge(context.Background(), dataset, interval(10, 20), time.Second)
	if err != nil || got.Complete || got.Pages != 0 || calls != 0 || len(got.RefreshPending) != 0 || !reflect.DeepEqual(got.Missing, []storage.Interval{interval(10, 20)}) {
		t.Fatalf("%+v %v calls=%d", got, err, calls)
	}
	// The memory repository appends rather than replaces; test expiry on a fresh
	// store with no conflicting rows, and observe admission before the write.
	e.source = fetchFunc(func(_ context.Context, d storage.Dataset, i storage.Interval, _ int) (Page, error) {
		calls++
		r.ranges = nil
		return page(d, i, storage.CoverageUnknown), nil
	})
	e.now = func() time.Time { return time.UnixMilli(2000) }
	got, err = e.FillWithMaxAge(context.Background(), dataset, interval(10, 20), time.Second)
	if err != nil || got.Complete || got.Pages != 1 || calls != 1 || len(got.RefreshPending) != 1 {
		t.Fatalf("%+v %v calls=%d", got, err, calls)
	}
}
