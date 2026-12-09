package native

import (
	"context"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/internal/engine"
	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
)

func TestNativeRefreshMinuteUsesSharedHistory(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h := DefaultHistoryConfig("fixture")
	h.RetentionAllowed = true
	opts, err := options(Config{DataDir: t.TempDir(), History: h})
	if err != nil {
		t.Fatal(err)
	}
	opts.ProviderLockDir = t.TempDir()
	src := &historyFixture{}
	e := newEngine(opts, func(context.Context) (engine.Connection, error) {
		return engine.Connection{
			Provider: &blockedProvider{}, Permissions: entitlement.New(entitlement.Unknown("unknown"), nil),
			BindQuotes: func(func(hub.Quote)) {}, HistorySource: func(string, string) (historysync.Source, error) { return src, nil },
		}, nil
	})
	defer e.Close(context.Background())
	if err = e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	const version = "longbridge-openapi-go-v0.31.0@2026-12-08"
	// Historical test clock controls only the requested interval.
	// The provider fixture receipts still use the real Engine clock.
	at := time.Date(2026, 12, 7, 14, 33, 0, 0, time.UTC)
	if _, err = e.refreshMinuteAt(ctx, "AAPL.US", "wrong", at); err == nil || src.calls.Load() != 0 {
		t.Fatal("unknown calendar admitted", err)
	}
	if r, err := e.refreshMinuteAt(ctx, "AAPL.US", version, at.Add(-time.Hour)); err != nil || r.Attempted || src.calls.Load() != 0 {
		t.Fatal("closed market accessed provider", r, err)
	}
	r, err := e.refreshMinuteAt(ctx, "AAPL.US", version, at)
	if err != nil || !r.Attempted || src.calls.Load() != 1 {
		t.Fatal(r, err)
	}
	q := HistoryQuery{Symbol: "AAPL.US", Period: "1m", Session: "regular", FromMS: r.Interval.Start, ToMS: r.Interval.End}
	page, err := e.HistorySnapshot(ctx, q, 10, nil)
	if err != nil || len(page.Bars) != 2 {
		t.Fatal(page, err)
	}
}
