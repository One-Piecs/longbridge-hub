package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestHistoryServiceIdentityAndClose(t *testing.T) {
	dir := t.TempDir()
	lock, err := owner.Acquire(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Release()
	ctx := context.Background()
	src := &offlineSource{}
	h, err := OpenHistory(ctx, dir, HistoryOptions{Guard: historysync.GuardConfig{Scope: "fixture", MaxRequests: 6, MaxSymbols: 3, Window: 30 * time.Second}}, src)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	service, err := NewHistoryService(h, "longbridge", "fixture", "date-v1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = NewHistoryService(h, "longbridge", "wrong", "date-v1"); !errors.Is(err, hub.ErrInvalid) {
		t.Fatal(err)
	}
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "fixture", Basis: "date-v1"}
	i := storage.Interval{Start: 1700000000000, End: 1700000060000}
	if _, err = service.View(ctx, d, i, 10); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []storage.Dataset{
		{Symbol: d.Symbol, Period: d.Period, Session: d.Session, Adjustment: d.Adjustment, Source: d.Source, Scope: "wrong", Basis: d.Basis},
		{Symbol: d.Symbol, Period: d.Period, Session: d.Session, Adjustment: d.Adjustment, Source: "wrong", Scope: d.Scope, Basis: d.Basis},
		{Symbol: d.Symbol, Period: d.Period, Session: d.Session, Adjustment: d.Adjustment, Source: d.Source, Scope: d.Scope, Basis: "wrong"},
	} {
		if _, err = service.View(ctx, bad, i, 10); !errors.Is(err, hub.ErrInvalid) {
			t.Fatal(err)
		}
		if _, err = service.Fill(ctx, bad, i); !errors.Is(err, hub.ErrInvalid) {
			t.Fatal(err)
		}
	}
	if src.calls.Load() != 0 {
		t.Fatal("unexpected provider access")
	}
	if err = h.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = service.View(ctx, d, i, 10); !errors.Is(err, hub.ErrClosed) {
		t.Fatal(err)
	}
	if _, err = service.Fill(ctx, d, i); !errors.Is(err, hub.ErrClosed) {
		t.Fatal(err)
	}
	if _, err = service.Budget(ctx); !errors.Is(err, hub.ErrClosed) {
		t.Fatal(err)
	}
}

func TestAdmissionCancelsAndWaits(t *testing.T) {
	a := newAdmission(context.Background())
	ctx, finish, err := a.enter(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer finishOnce(&finish)
	done := make(chan struct{})
	go func() { a.drain(); close(done) }()
	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("not cancelled")
	}
	if _, _, err = a.enter(context.Background()); !errors.Is(err, hub.ErrClosed) {
		t.Fatal(err)
	}
	select {
	case <-done:
		t.Fatal("drained while active")
	default:
	}
	finishOnce(&finish)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("not drained")
	}
}
func finishOnce(f *func()) {
	if *f != nil {
		(*f)()
		*f = nil
	}
}
