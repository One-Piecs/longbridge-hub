package engine

import (
	"context"
	"errors"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/One-Piecs/longbridge-hub/v3/persist"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

type offlineSource struct{ calls atomic.Int32 }

func (s *offlineSource) FetchPage(context.Context, storage.Dataset, storage.Interval, int) (historysync.Page, error) {
	s.calls.Add(1)
	return historysync.Page{}, errors.New("unexpected source request")
}

func TestHistoryResourcesOffline(t *testing.T) {
	dir := t.TempDir()
	lock, e := owner.Acquire(dir)
	if e != nil {
		t.Fatal(e)
	}
	defer lock.Release()
	src := &offlineSource{}
	opts := HistoryOptions{Guard: historysync.GuardConfig{Scope: "fixture", MaxRequests: 6, MaxSymbols: 3, Window: 30 * time.Second}}
	ctx := context.Background()
	h, e := OpenHistory(ctx, dir, opts, src)
	if e != nil {
		t.Fatal(e)
	}
	if h.Store() == nil || h.Coalescer() == nil || h.Factors() != nil {
		t.Fatal("wrong resource assembly")
	}
	if _, e = h.Budget(ctx); e != nil {
		t.Fatal(e)
	}
	if e = h.Close(); e != nil {
		t.Fatal(e)
	}
	if e = h.Close(); e != nil {
		t.Fatal("non-idempotent close", e)
	}
	h, e = OpenHistory(ctx, dir, opts, src)
	if e != nil {
		t.Fatal(e)
	}
	if e = h.Close(); e != nil {
		t.Fatal(e)
	}
	opts.FactorSource = "fixture"
	if _, e = OpenHistory(ctx, dir, opts, src); e == nil {
		t.Fatal("missing factor registry admitted")
	}
	// Failure must not leave a database open.
	db, e := persist.Open(filepath.Join(dir, "market.db"))
	if e != nil {
		t.Fatal(e)
	}
	if e = db.Close(); e != nil {
		t.Fatal(e)
	}
	reg, e := persist.OpenFactorRegistry(ctx, filepath.Join(dir, "factors.db"), 1024)
	if e != nil {
		t.Fatal(e)
	}
	if e = reg.Close(); e != nil {
		t.Fatal(e)
	}
	h, e = OpenHistory(ctx, dir, opts, src)
	if e != nil {
		t.Fatal(e)
	}
	if h.Factors() == nil {
		t.Fatal("factor registry not mounted")
	}
	if e = h.Close(); e != nil {
		t.Fatal(e)
	}
	if src.calls.Load() != 0 {
		t.Fatal("unexpected provider request")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, e = OpenHistory(canceled, dir, opts, src); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
}
