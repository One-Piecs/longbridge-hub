package engine

import (
	"context"
	"errors"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

type sessionProvider struct {
	closed atomic.Int32
	calls  atomic.Int32
}

func (p *sessionProvider) Quotes(context.Context, []string) ([]hub.Quote, error) {
	p.calls.Add(1)
	return nil, nil
}
func (p *sessionProvider) History(context.Context, hub.Query) (hub.Series, error) {
	p.calls.Add(1)
	return hub.Series{}, nil
}
func (p *sessionProvider) Subscribe(context.Context, string) error   { p.calls.Add(1); return nil }
func (p *sessionProvider) Unsubscribe(context.Context, string) error { p.calls.Add(1); return nil }
func (p *sessionProvider) Close() error                              { p.closed.Add(1); return nil }

func TestSessionWithoutTransport(t *testing.T) {
	dir := t.TempDir()
	p := &sessionProvider{}
	src := &offlineSource{}
	opts := Options{DataDir: dir, HistoryEnabled: true, Scope: "fixture", Source: "longbridge", Basis: "date-v1",
		HistoryOptions: HistoryOptions{Guard: historysync.GuardConfig{Scope: "fixture", MaxRequests: 6, MaxSymbols: 3, Window: 30 * time.Second}}}
	var calls, cleanups int
	var callback func(hub.Quote)
	factory := func(context.Context) (Connection, error) {
		calls++
		return Connection{Provider: p, Permissions: entitlement.New(entitlement.Unknown("unknown"), nil),
			HistorySource: func(scope, basis string) (historysync.Source, error) {
				if scope != "fixture" || basis != "date-v1" {
					t.Fatal("wrong dataset")
				}
				return src, nil
			},
			BindQuotes: func(f func(hub.Quote)) { callback = f },
			Cleanup: func() {
				cleanups++
				if p.closed.Load() != 1 {
					t.Error("cleanup before provider close")
				}
			}}, nil
	}
	e := Run(context.Background(), opts, nil, factory, func(ctx context.Context, s Session) error {
		if s.State != "ok" || s.Market == nil || s.History == nil || s.Entitlement == nil || callback == nil {
			t.Fatal("incomplete session")
		}
		if s.Entitlement.Read().ProviderRequestPerformed {
			t.Fatal("permission claim")
		}
		if _, e := s.History.Budget(ctx); e != nil {
			t.Fatal(e)
		}
		// Reuse the identical owner boundary without an HTTP listener.
		if e := Run(ctx, opts, nil, factory, func(context.Context, Session) error { t.Fatal("competing owner admitted"); return nil }); !errors.Is(e, owner.ErrHeld) {
			t.Fatal(e)
		}
		if calls != 1 {
			t.Fatal("second factory invoked")
		}
		return nil
	})
	if e != nil || p.closed.Load() != 1 || cleanups != 1 || p.calls.Load() != 0 || src.calls.Load() != 0 {
		t.Fatal(e, p.closed.Load(), cleanups, p.calls.Load(), src.calls.Load())
	}
	lock, e := owner.Acquire(dir)
	if e != nil {
		t.Fatal(e)
	}
	defer lock.Release()
	h, e := OpenHistory(context.Background(), dir, opts.HistoryOptions, src)
	if e != nil {
		t.Fatal(e)
	}
	if e = h.Close(); e != nil {
		t.Fatal(e)
	}
}

func TestSessionPreparationAndAuthRequired(t *testing.T) {
	opts := Options{DataDir: t.TempDir()}
	denied := errors.New("adapter unavailable")
	calls, release := 0, 0
	factory := func(context.Context) (Connection, error) { calls++; return Connection{}, ErrAuthRequired }
	use := func(_ context.Context, s Session) error {
		if s.State != "auth_required" || s.Market != nil || s.History != nil || s.Entitlement.Read().State != "auth_required" {
			t.Fatal(s)
		}
		return nil
	}
	if e := Run(context.Background(), opts, func() (func(), error) { return func() { release++ }, denied }, factory, use); !errors.Is(e, denied) || calls != 0 || release != 1 {
		t.Fatal(e, calls, release)
	}
	if e := Run(context.Background(), opts, nil, factory, use); e != nil || calls != 1 {
		t.Fatal(e, calls)
	}
	if _, e := os.Stat(filepath.Join(opts.DataDir, "market.db")); !os.IsNotExist(e) {
		t.Fatal("auth-required created database")
	}
}

func TestSessionFactoryErrorClosesProvider(t *testing.T) {
	p := &sessionProvider{}
	failed := errors.New("fixture startup failure")
	e := Run(context.Background(), Options{DataDir: t.TempDir()}, nil, func(context.Context) (Connection, error) {
		return Connection{Provider: p}, failed
	}, func(context.Context, Session) error { t.Fatal("failed startup entered adapter"); return nil })
	if !errors.Is(e, failed) || p.closed.Load() != 1 {
		t.Fatal(e, p.closed.Load())
	}
}

func TestSessionCrossDirectoryProviderOwner(t *testing.T) {
	shared := t.TempDir()
	first := Options{DataDir: t.TempDir(), ProviderLockDir: shared}
	second := Options{DataDir: t.TempDir(), ProviderLockDir: shared}
	calls := 0
	factory := func(context.Context) (Connection, error) { calls++; return Connection{}, ErrAuthRequired }
	e := Run(context.Background(), first, nil, factory, func(ctx context.Context, s Session) error {
		if s.State != "auth_required" {
			t.Fatal(s.State)
		}
		if e := Run(ctx, second, nil, factory, func(context.Context, Session) error { t.Fatal("competing session entered"); return nil }); !errors.Is(e, owner.ErrHeld) {
			t.Fatal(e)
		}
		if calls != 1 {
			t.Fatal("second factory called")
		}
		return nil
	})
	if e != nil {
		t.Fatal(e)
	}
	e = Run(context.Background(), second, nil, factory, func(context.Context, Session) error { return nil })
	if e != nil || calls != 2 {
		t.Fatal(e, calls)
	}
}

func TestSessionProviderLockRetainedUntilCleanupReturns(t *testing.T) {
	first := Options{DataDir: t.TempDir(), ProviderLockDir: t.TempDir()}
	second := Options{DataDir: t.TempDir(), ProviderLockDir: first.ProviderLockDir}
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	go func() {
		done <- Run(context.Background(), first, nil, func(context.Context) (Connection, error) {
			return Connection{Cleanup: func() { close(entered); <-release }}, ErrAuthRequired
		}, func(context.Context, Session) error { return nil })
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup not entered")
	}
	factory := func(context.Context) (Connection, error) { return Connection{}, ErrAuthRequired }
	if e := Run(context.Background(), second, nil, factory, func(context.Context, Session) error { t.Fatal("competing session entered"); return nil }); !errors.Is(e, owner.ErrHeld) {
		t.Fatal(e)
	}
	close(release)
	select {
	case e := <-done:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup did not exit")
	}
	if e := Run(context.Background(), second, nil, factory, func(context.Context, Session) error { return nil }); e != nil {
		t.Fatal(e)
	}
}
