package engine

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/One-Piecs/longbridge-hub/v3/persist"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestPermissionServiceDrainsBlockedRefresh(t *testing.T) {
	entered, cancelled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	raw := entitlement.New(entitlement.Unknown("unknown"), func(ctx context.Context) (entitlement.Snapshot, error) {
		close(entered)
		<-ctx.Done()
		close(cancelled)
		<-release
		return entitlement.Snapshot{}, ctx.Err()
	})
	service := newPermissionService(context.Background(), raw)
	result := make(chan error, 1)
	go func() { _, err := service.Refresh(context.Background(), time.Now()); result <- err }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("refresh not admitted")
	}
	done := make(chan struct{})
	go func() { service.drain(); close(done) }()
	select {
	case <-cancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("refresh not cancelled")
	}
	if _, err := service.Refresh(context.Background(), time.Now()); !errors.Is(err, hub.ErrClosed) {
		t.Fatal(err)
	}
	select {
	case <-done:
		t.Fatal("drained before provider returned")
	default:
	}
	close(release)
	select {
	case err := <-result:
		if !errors.Is(err, entitlement.ErrRefreshFailed) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("refresh stuck")
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("drain stuck")
	}
	if service.Read().State != "unknown" {
		t.Fatal("failed refresh modified snapshot")
	}
}

func TestFactorServiceOwnerPolicy(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	lock, err := owner.Acquire(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Release()
	reg, err := persist.OpenFactorRegistry(ctx, filepath.Join(dir, "factors.db"), 1024)
	if err != nil {
		t.Fatal(err)
	}
	if err = reg.Close(); err != nil {
		t.Fatal(err)
	}
	opts := HistoryOptions{Guard: historysync.GuardConfig{Scope: "fixture", MaxRequests: 6, MaxSymbols: 3, Window: 30 * time.Second}, FactorSource: "fixture"}
	open := func() (*History, *FactorService) {
		t.Helper()
		h, err := OpenHistory(ctx, dir, opts, &offlineSource{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = h.Close() })
		history, err := NewHistoryService(h, "longbridge", "fixture", "date-v1")
		if err != nil {
			t.Fatal(err)
		}
		f, err := NewFactorService(history)
		if err != nil {
			t.Fatal(err)
		}
		return h, f
	}
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "fixture", Basis: "date-v1"}
	i := storage.Interval{Start: 1700000000000, End: 1700000060000}
	f := adjustment.FactorSet{Raw: d, Interval: i, KnownAt: i.End, Source: "fixture", Evidence: "synthetic test", Bands: []adjustment.Band{{Interval: i, Factor: "1"}}}
	h, service := open()
	if _, err = service.Register(ctx, f); !errors.Is(err, hub.ErrUnsupported) {
		t.Fatal(err)
	}
	if _, err = service.SelectRecord(ctx, d, "wrong", "", time.Now()); !errors.Is(err, hub.ErrInvalid) {
		t.Fatal(err)
	}
	if _, err = service.SelectRecord(ctx, d, "fixture", "", time.Now()); !errors.Is(err, adjustment.ErrFactorUnavailable) {
		t.Fatal(err)
	}
	if err = h.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = service.SelectRecord(ctx, d, "fixture", "", time.Now()); !errors.Is(err, hub.ErrClosed) {
		t.Fatal(err)
	}
	opts.AllowFactorWrite = true
	h, service = open()
	bad := f
	bad.Raw.Scope = "wrong"
	if _, err = service.Register(ctx, bad); !errors.Is(err, hub.ErrInvalid) {
		t.Fatal(err)
	}
	rec, err := service.Register(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	got, err := service.SelectRecord(ctx, d, "fixture", rec.Basis, time.Now())
	if err != nil || got.ID != rec.ID {
		t.Fatal(err, got.ID, rec.ID)
	}
	if err = h.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = service.Register(ctx, f); !errors.Is(err, hub.ErrClosed) {
		t.Fatal(err)
	}
}
