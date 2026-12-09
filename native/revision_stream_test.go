package native

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/internal/engine"
	"github.com/One-Piecs/longbridge-hub/v3/internal/entitlement"
)

func TestNativeRevisionStreamOwnerAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h := DefaultHistoryConfig("fixture")
	h.RetentionAllowed = true
	opts, err := options(Config{DataDir: t.TempDir(), History: h})
	if err != nil {
		t.Fatal(err)
	}
	src := &historyFixture{}
	e := newEngine(opts, func(context.Context) (engine.Connection, error) {
		return engine.Connection{Provider: &blockedProvider{}, Permissions: entitlement.New(entitlement.Unknown("unknown"), nil), BindQuotes: func(func(hub.Quote)) {}, HistorySource: func(string, string) (historysync.Source, error) { return src, nil }}, nil
	})
	defer e.Close(context.Background())
	if err = e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	q := HistoryQuery{"AAPL.US", "1m", "regular", 1700000000000, 1700000120000}
	if _, err = e.SyncHistory(ctx, q, 0); err != nil {
		t.Fatal(err)
	}
	key := HistoryDataset{q.Symbol, q.Period, q.Session}
	// Simulate eight other facade streams over the same owner.
	func() {
		s, finish, err := e.borrow(ctx, false)
		if err != nil {
			t.Fatal(err)
		}
		defer finish()
		for i := 0; i < 8; i++ {
			_, release, err := s.HistoryService.BeginRevisionStream(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer release()
		}
		if err = e.StreamHistoryRevisions(ctx, key, nil, func(context.Context, RevisionPage) error { t.Fatal("admitted ninth stream"); return nil }); !errors.Is(err, ErrCapacity) {
			t.Fatal(err)
		}
	}()
	stop := errors.New("consumer stopped")
	var last RevisionCursor
	if err = e.StreamHistoryRevisions(ctx, key, nil, func(_ context.Context, v RevisionPage) error {
		if len(v.Events) != 2 {
			t.Fatal(v)
		}
		last = v.Cursor
		return stop
	}); !errors.Is(err, stop) {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- e.StreamHistoryRevisions(ctx, key, &last, func(c context.Context, v RevisionPage) error {
			if len(v.Events) != 0 || v.Cursor != last {
				t.Error("resume mismatch", v)
			}
			close(entered)
			<-c.Done()
			return c.Err()
		})
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("stream did not start")
	}
	if err = e.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err = <-result; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if src.calls.Load() != 1 {
		t.Fatal("stream requested upstream")
	}
}
