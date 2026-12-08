package historysync

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestGuardRollingWindowAndSymbolBudget(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("provider failure")
	calls := 0
	g, err := NewGuardedSource(fetchFunc(func(_ context.Context, d storage.Dataset, i storage.Interval, _ int) (Page, error) {
		calls++
		if calls == 1 {
			return Page{}, boom
		}
		return page(d, i, storage.CoverageUnknown), nil
	}), GuardConfig{Scope: dataset.Scope, MaxRequests: 2, Window: time.Second, MaxSymbols: 1})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	g.now = func() time.Time { return now }
	request := func(d storage.Dataset) error { _, err := g.FetchPage(ctx, d, interval(10, 20), 10); return err }
	if err = request(dataset); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	alias := dataset
	alias.Symbol = "US:AAPL"
	alias.Period = "1d"
	now = now.Add(100 * time.Millisecond)
	if err = request(alias); err != nil {
		t.Fatal(err)
	}
	now = now.Add(400 * time.Millisecond)
	var limited *RateLimitError
	if err = request(dataset); !errors.As(err, &limited) || !errors.Is(err, ErrRateLimited) || limited.RetryAfter != 500*time.Millisecond {
		t.Fatalf("%v %+v", err, limited)
	}
	other := dataset
	other.Symbol = "700.HK"
	if err = request(other); !errors.Is(err, ErrSymbolBudget) {
		t.Fatal(err)
	}
	now = now.Add(-time.Second) // rollback cannot create new capacity
	if err = request(dataset); !errors.Is(err, ErrRateLimited) {
		t.Fatal(err)
	}
	now = time.Unix(101, 0)
	if err = request(alias); err != nil {
		t.Fatal(err)
	}
	if err = request(dataset); !errors.Is(err, ErrRateLimited) {
		t.Fatal(err)
	}
	if calls != 3 || len(g.symbols) != 1 {
		t.Fatalf("calls=%d symbols=%d", calls, len(g.symbols))
	}
}

func TestGuardRejectsInvalidAndCancelledBeforeAdmission(t *testing.T) {
	calls := 0
	g, err := NewGuardedSource(fetchFunc(func(_ context.Context, d storage.Dataset, i storage.Interval, _ int) (Page, error) {
		calls++
		return page(d, i, storage.CoverageUnknown), nil
	}), GuardConfig{Scope: dataset.Scope, MaxRequests: 1, Window: time.Minute, MaxSymbols: 1})
	if err != nil {
		t.Fatal(err)
	}
	other := dataset
	other.Scope = "other"
	if _, err = g.FetchPage(context.Background(), other, interval(10, 20), 1); !errors.Is(err, hub.ErrUnsupported) {
		t.Fatal(err)
	}
	if _, err = g.FetchPage(context.Background(), dataset, interval(20, 20), 1); !errors.Is(err, hub.ErrInvalid) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = g.FetchPage(ctx, dataset, interval(10, 20), 1); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if calls != 0 || len(g.calls) != 0 || len(g.symbols) != 0 {
		t.Fatal("unexpected admission")
	}
	if _, err = g.FetchPage(context.Background(), dataset, interval(10, 20), 1); err != nil {
		t.Fatal(err)
	}
}

func TestGuardConcurrentAdmission(t *testing.T) {
	var calls atomic.Int32
	g, err := NewGuardedSource(fetchFunc(func(_ context.Context, d storage.Dataset, i storage.Interval, _ int) (Page, error) {
		calls.Add(1)
		return page(d, i, storage.CoverageUnknown), nil
	}), GuardConfig{Scope: dataset.Scope, MaxRequests: 3, Window: time.Minute, MaxSymbols: 1})
	if err != nil {
		t.Fatal(err)
	}
	g.now = func() time.Time { return time.Unix(100, 0) }
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := g.FetchPage(context.Background(), dataset, interval(10, 20), 1)
			if err != nil && !errors.Is(err, ErrRateLimited) {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if calls.Load() != 3 || len(g.calls) != 3 {
		t.Fatalf("calls=%d admitted=%d", calls.Load(), len(g.calls))
	}
}

func TestGuardPreservesEngineProgress(t *testing.T) {
	r := &memoryRepo{}
	g, err := NewGuardedSource(fetchFunc(func(_ context.Context, d storage.Dataset, i storage.Interval, _ int) (Page, error) {
		return page(d, interval(i.Start, i.Start+10), storage.CoverageVerified), nil
	}), GuardConfig{Scope: dataset.Scope, MaxRequests: 1, Window: time.Second, MaxSymbols: 1})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	g.now = func() time.Time { return now }
	e := newEngine(t, r, g, 4, 2)
	got, err := e.Fill(context.Background(), dataset, interval(10, 30))
	if !errors.Is(err, ErrRateLimited) || got.Pages != 1 || got.Complete {
		t.Fatalf("%+v %v", got, err)
	}
	now = now.Add(time.Second)
	got, err = e.Fill(context.Background(), dataset, interval(10, 30))
	if err != nil || !got.Complete || got.Pages != 1 || r.writes != 2 {
		t.Fatalf("%+v %v", got, err)
	}
}
