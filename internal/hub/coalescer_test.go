package hub

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSingleflightDeduplicatesConcurrentCalls(t *testing.T) {
	sf := NewSingleflight[string]()
	var calls atomic.Int32

	task := func(context.Context) (string, error) {
		n := calls.Add(1)
		time.Sleep(25 * time.Millisecond)
		return fmt.Sprintf("res-%d", n), nil
	}

	type out struct {
		val       string
		coalesced bool
		err       error
	}
	results := make([]out, 3)
	var wg sync.WaitGroup
	for i := range 3 {
		idx := i
		wg.Go(func() {
			v, c, err := sf.Do(t.Context(), "k1", task)
			results[idx] = out{val: v, coalesced: c, err: err}
		})
	}
	wg.Wait()

	if calls.Load() != 1 {
		t.Fatalf("expected calls=1, got %d", calls.Load())
	}
	coalescedCount := 0
	for _, r := range results {
		if r.err != nil || r.val != "res-1" {
			t.Fatalf("unexpected result: %+v", r)
		}
		if r.coalesced {
			coalescedCount++
		}
	}
	if coalescedCount != 2 {
		t.Fatalf("expected 2 coalesced joiners, got %d", coalescedCount)
	}
	if sf.PendingCount() != 0 {
		t.Fatalf("expected pending=0, got %d", sf.PendingCount())
	}

	v2, c2, err := sf.Do(t.Context(), "k1", task)
	if err != nil || v2 != "res-2" || c2 {
		t.Fatalf("second run unexpected: val=%q coalesced=%v err=%v", v2, c2, err)
	}
}

func TestSymbolBatcherMergesAndChunks(t *testing.T) {
	limiter := NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec:    100,
		Burst:         10,
		MaxConcurrent: 2,
		MaxQueueSize:  50,
	})
	defer limiter.Close()

	type row struct {
		symbol string
		price  int
	}

	var mu sync.Mutex
	var fetchedBatches [][]string

	batcher := NewSymbolBatcher(SymbolBatcherOptions[row]{
		Window:       25 * time.Millisecond,
		MaxBatchSize: 3,
		Limiter:      limiter,
		Label:        "test-batch",
		KeyOf:        func(item row) string { return item.symbol },
		FetchBatch: func(_ context.Context, symbols []string) ([]row, error) {
			mu.Lock()
			copied := append([]string(nil), symbols...)
			fetchedBatches = append(fetchedBatches, copied)
			mu.Unlock()
			out := make([]row, len(symbols))
			for i, sym := range symbols {
				out[i] = row{symbol: sym, price: 100 + i}
			}
			return out, nil
		},
	})
	defer batcher.Close()

	var r1, r2 BatchResult[row]
	var err1, err2 error
	var wg sync.WaitGroup
	wg.Go(func() {
		r1, err1 = batcher.Request(t.Context(), []string{"AAPL.US", "700.HK"}, PriorityLow)
	})
	wg.Go(func() {
		r2, err2 = batcher.Request(t.Context(), []string{"700.HK", "600519.SH", "NVDA.US"}, PriorityHigh)
	})
	wg.Wait()

	if err1 != nil || err2 != nil {
		t.Fatalf("batch errors: %v / %v", err1, err2)
	}
	if len(fetchedBatches) != 2 {
		t.Fatalf("expected 2 chunks for 4 unique symbols with maxBatchSize=3, got %d (%v)", len(fetchedBatches), fetchedBatches)
	}
	if !r1.Coalesced || !r2.Coalesced {
		t.Fatalf("expected both callers coalesced=true, got %v, %v", r1.Coalesced, r2.Coalesced)
	}

	k1 := make([]string, 0, len(r1.Items))
	for k := range r1.Items {
		k1 = append(k1, k)
	}
	sort.Strings(k1)
	if !reflect.DeepEqual(k1, []string{"700.HK", "AAPL.US"}) {
		t.Fatalf("r1 keys = %v", k1)
	}

	k2 := make([]string, 0, len(r2.Items))
	for k := range r2.Items {
		k2 = append(k2, k)
	}
	sort.Strings(k2)
	if !reflect.DeepEqual(k2, []string{"600519.SH", "700.HK", "NVDA.US"}) {
		t.Fatalf("r2 keys = %v", k2)
	}
}
