package native

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/internal/engine"
	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
	lbprovider "github.com/One-Piecs/longbridge-hub/v3/internal/provider/longbridge"
)

func TestNativeOfflineLifecycle(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("LB_HUB_TOKEN", "")
	t.Setenv("LB_CLIENT_ID", "ignored")
	dir := filepath.Join(home, "market")
	e, err := New(Config{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("New created files")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	defer e.Close(context.Background())
	if _, err = e.Permissions(ctx); !errors.Is(err, ErrNotReady) {
		t.Fatal(err)
	}
	if err = e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if e.Status().State != StateAuthRequired {
		t.Fatal(e.Status())
	}
	caps, err := e.Capabilities(ctx)
	if err != nil || caps.Mode != "native" || len(caps.Routes) != 0 || caps.Persistence || caps.ProductionReady {
		t.Fatal(caps, err)
	}
	p, err := e.Permissions(ctx)
	if err != nil || p.State != "auth_required" || p.ProviderRequestPerformed {
		t.Fatal(p, err)
	}
	if _, err = e.PullQuotes(ctx, []string{"AAPL.US"}); !errors.Is(err, ErrAuthRequired) {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(dir, "market.db")); !os.IsNotExist(err) {
		t.Fatal("offline database created")
	}
	competing, err := New(Config{DataDir: filepath.Join(home, "other")})
	if err != nil {
		t.Fatal(err)
	}
	if err = competing.Start(ctx); !errors.Is(err, ErrOwnerHeld) {
		t.Fatal(err)
	}
	if err = e.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if e.Status().State != StateClosed {
		t.Fatal(e.Status())
	}
	if _, err = e.Permissions(ctx); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if err = e.Start(ctx); !errors.Is(err, ErrAlreadyUsed) {
		t.Fatal(err)
	}
	next, err := New(Config{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close(context.Background())
	if err = next.Start(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestNativeConfigPreflight(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "missing")
	h := DefaultHistoryConfig("fixture")
	for _, c := range []Config{{DataDir: "relative"}, {DataDir: dir, History: h}, {DataDir: dir, ClientID: "../bad"}, {DataDir: dir, QuotePolicy: QuotePolicy{MaxSymbols: 1}}} {
		if _, err := New(c); !errors.Is(err, ErrInvalid) {
			t.Fatal(err)
		}
	}
	if _, err := New(Config{DataDir: dir, ClientID: "fixture", ProxyURL: "invalid proxy"}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("preflight created directory")
	}
}

type blockedProvider struct {
	entered, release chan struct{}
	closed           atomic.Bool
}

func (p *blockedProvider) Quotes(ctx context.Context, _ []string) ([]hub.Quote, error) {
	close(p.entered)
	<-ctx.Done()
	<-p.release
	return nil, ctx.Err()
}
func (p *blockedProvider) History(context.Context, hub.Query) (hub.Series, error) {
	return hub.Series{}, ErrUnsupported
}
func (p *blockedProvider) Subscribe(context.Context, string) error   { return nil }
func (p *blockedProvider) Unsubscribe(context.Context, string) error { return nil }
func (p *blockedProvider) Close() error                              { p.closed.Store(true); return nil }

func TestNativeCloseTimeoutRetainsOwner(t *testing.T) {
	p := &blockedProvider{entered: make(chan struct{}), release: make(chan struct{})}
	opts := engine.Options{DataDir: t.TempDir(), ProviderLockDir: t.TempDir()}
	f := func(context.Context) (engine.Connection, error) {
		return engine.Connection{Provider: p, Permissions: entitlement.New(entitlement.Unknown("unknown"), nil), BindQuotes: func(func(hub.Quote)) {}}, nil
	}
	e := newEngine(opts, f)
	defer func() {
		select {
		case <-p.release:
		default:
			close(p.release)
		}
		_ = e.Close(context.Background())
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	pull := make(chan error, 1)
	go func() { _, err := e.PullQuotes(ctx, []string{"AAPL.US"}); pull <- err }()
	select {
	case <-p.entered:
	case <-ctx.Done():
		t.Fatal("pull not admitted")
	}
	short, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	defer stop()
	if err := e.Close(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if p.closed.Load() || e.Status().State != StateClosing {
		t.Fatal("premature close")
	}
	select {
	case <-e.Done():
		t.Fatal("premature Done")
	default:
	}
	if _, err := e.PullQuotes(ctx, []string{"AAPL.US"}); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	competing := newEngine(opts, func(context.Context) (engine.Connection, error) {
		t.Error("factory invoked while owner held")
		return engine.Connection{}, engine.ErrAuthRequired
	})
	if err := competing.Start(ctx); !errors.Is(err, ErrOwnerHeld) {
		t.Fatal(err)
	}
	close(p.release)
	select {
	case err := <-pull:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("pull not joined")
	}
	if err := e.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if !p.closed.Load() {
		t.Fatal("provider not closed")
	}
}

func TestNativeAuthorizedMissingCache(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("LB_CLIENT_ID", "unrelated")
	t.Setenv("LONGBRIDGE_ENV", "staging")
	t.Setenv("HTTPS_PROXY", "http://host-proxy.invalid:8080")
	dir := filepath.Join(home, "market")
	h := DefaultHistoryConfig("fixture")
	h.RetentionAllowed = true
	e, err := New(Config{DataDir: dir, ClientID: "fixture", History: h})
	if !lbprovider.IsolatedSDKAvailable() {
		if e != nil || !errors.Is(err, ErrAuthorizedUnavailable) {
			t.Fatal("stock build must fail closed", err)
		}
		if _, err = os.Stat(dir); !os.IsNotExist(err) {
			t.Fatal("stock constructor created files")
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	// Constructor remains entirely offline even for a nonempty ClientID.
	if _, err = os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("constructor created files")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	defer e.Close(context.Background())
	if err = e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if e.Status().State != StateAuthRequired || e.Status().HistoryAvailable {
		t.Fatal(e.Status())
	}
	p, err := e.Permissions(ctx)
	if err != nil || p.State != "auth_required" || p.ProviderRequestPerformed {
		t.Fatal(p, err)
	}
	if _, err = e.PullQuotes(ctx, []string{"AAPL.US"}); !errors.Is(err, ErrAuthRequired) {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(dir, "market.db")); !os.IsNotExist(err) {
		t.Fatal("unauthorized persistence")
	}
	if os.Getenv("LONGBRIDGE_ENV") != "staging" || os.Getenv("HTTPS_PROXY") != "http://host-proxy.invalid:8080" {
		t.Fatal("host environment changed")
	}
	if err = e.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
