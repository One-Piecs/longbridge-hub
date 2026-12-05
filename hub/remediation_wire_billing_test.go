package hub

import (
	"context"
	"errors"
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
)

// H12 deadlock probe. wsDo runs inside a limiter task, so charging quota there
// via limiter.Do would nest a second task. With MaxConcurrent=1 the outer task
// holds the only slot while waiting on the nested one -> deadlock. The direct
// consumeWireToken path must complete instead.
func TestWireTokenChargeDoesNotNestUnderConcurrencyLimit(t *testing.T) {
	limiter := NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec:    1000,
		Burst:         4,
		MaxConcurrent: 1,
		MaxQueueSize:  4,
	})
	defer limiter.Close()

	done := make(chan error, 1)
	go func() {
		_, err := limiter.Do(t.Context(), PriorityHigh, "task-with-wires", func(ctx context.Context) (any, error) {
			for i := 0; i < 3; i++ {
				if err := limiter.consumeWireToken(ctx, wireGroupWire); err != nil {
					return nil, err
				}
			}
			return nil, nil
		})
		done <- err
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("wire token charge failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("wire token charge deadlocked under MaxConcurrent=1 (nested scheduler task)")
	}
	if got := limiter.Stats().WireTokensConsumed; got != 3 {
		t.Fatalf("WireTokensConsumed = %d, want 3", got)
	}
}

// H12: every wsDo call consumes exactly one token, regardless of how many
// logical requests fan out into it. The counter tracks actual socket writes.
func TestEachWsDoConsumesOneWireToken(t *testing.T) {
	limiter := NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec:    1000,
		Burst:         8,
		MaxConcurrent: 1,
		MaxQueueSize:  8,
	})
	defer limiter.Close()

	u := NewLongbridgeUpstream(HubConfig{})
	u.client = &mockLBClient{}
	u.authStatus = "connected"
	u.SetWireLimiter(limiter)

	for i := 0; i < 3; i++ {
		if err := u.wsDo(t.Context(), quotev1.Command_QueryUserQuoteProfile, &quotev1.UserQuoteProfileRequest{}, nil); err != nil {
			t.Fatalf("wsDo %d: %v", i, err)
		}
	}
	if err := u.wsDo(t.Context(), quotev1.Command_QueryHistoryCandlestick, &quotev1.SecurityHistoryCandlestickRequest{}, nil); err != nil {
		t.Fatalf("history wsDo: %v", err)
	}
	if err := u.wsDo(t.Context(), quotev1.Command_Subscribe, &quotev1.SubscribeRequest{}, nil); err != nil {
		t.Fatalf("subscribe wsDo: %v", err)
	}
	if got := u.WireRequestCount(); got != 5 {
		t.Fatalf("WireRequestCount = %d, want 5", got)
	}
	stats := limiter.Stats()
	if stats.WireTokensConsumed != 3 || stats.HistoryWireTokensUsed != 1 || stats.ControlWireTokensUsed != 1 {
		t.Fatalf("stats = %+v, want wire=3 history=1 control=1", stats)
	}
}

// H12: waiting for a depleted token bucket is cancellable and never charges a
// token for a command that was not written.
func TestWireTokenChargeHonorsContextCancellation(t *testing.T) {
	limiter := NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec:    0.0001,
		Burst:         1,
		MaxConcurrent: 1,
		MaxQueueSize:  4,
	})
	defer limiter.Close()

	if err := limiter.consumeWireToken(t.Context(), wireGroupWire); err != nil {
		t.Fatalf("first token: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Millisecond)
	defer cancel()
	err := limiter.consumeWireToken(ctx, wireGroupWire)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second token error = %v, want context deadline exceeded", err)
	}
	if got := limiter.Stats().WireTokensConsumed; got != 1 {
		t.Fatalf("WireTokensConsumed = %d, want 1 (cancelled charge must not count)", got)
	}
}

// H12/H14: history wire commands have their own quota. A history burst must not
// deplete the bucket that subscription/quote commands depend on.
func TestHistoryWireCommandsUseSeparateBudget(t *testing.T) {
	limiter := NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec:        0.0001,
		Burst:             1,
		HistoryRatePerSec: 0.0001,
		HistoryBurst:      1,
		MaxConcurrent:     1,
		MaxQueueSize:      4,
	})
	defer limiter.Close()

	// Exhaust the ordinary bucket first.
	if err := limiter.consumeWireToken(t.Context(), wireGroupWire); err != nil {
		t.Fatalf("first wire token: %v", err)
	}
	// The history bucket is untouched and can still admit a command.
	if err := limiter.consumeWireToken(t.Context(), wireGroupHistory); err != nil {
		t.Fatalf("history token unavailable after wire bucket drained: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Millisecond)
	defer cancel()
	if err := limiter.consumeWireToken(ctx, wireGroupWire); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wire token error = %v, want deadline exceeded", err)
	}
	stats := limiter.Stats()
	if stats.WireTokensConsumed != 1 || stats.HistoryWireTokensUsed != 1 {
		t.Fatalf("stats = %+v, want wire=1 history=1", stats)
	}
}

func TestHistoryCommandClassifiedIntoOwnGroup(t *testing.T) {
	if got := wireCommandGroup(quotev1.Command_QueryHistoryCandlestick); got != wireGroupHistory {
		t.Fatalf("history command group = %q, want %q", got, wireGroupHistory)
	}
	for _, cmd := range []quotev1.Command{quotev1.Command_QueryCandlestick, quotev1.Command_QueryUserQuoteProfile} {
		if got := wireCommandGroup(cmd); got != wireGroupWire {
			t.Fatalf("command %s group = %q, want %q", cmd, got, wireGroupWire)
		}
	}
	for _, cmd := range []quotev1.Command{quotev1.Command_Subscribe, quotev1.Command_Unsubscribe} {
		if got := wireCommandGroup(cmd); got != wireGroupControl {
			t.Fatalf("command %s group = %q, want %q", cmd, got, wireGroupControl)
		}
	}
}

// H12/H14: subscribe/unsubscribe commands use their own budget so a burst of
// quote or history traffic cannot delay a control operation.
func TestControlWireCommandsUseSeparateBudget(t *testing.T) {
	limiter := NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec:    0.0001,
		Burst:         1,
		MaxConcurrent: 1,
		MaxQueueSize:  4,
	})
	defer limiter.Close()

	if err := limiter.consumeWireToken(t.Context(), wireGroupWire); err != nil {
		t.Fatalf("first wire token: %v", err)
	}
	if err := limiter.consumeWireToken(t.Context(), wireGroupControl); err != nil {
		t.Fatalf("control token unavailable after wire bucket drained: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Millisecond)
	defer cancel()
	if err := limiter.consumeWireToken(ctx, wireGroupWire); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wire token error = %v, want deadline exceeded", err)
	}
	stats := limiter.Stats()
	if stats.WireTokensConsumed != 1 || stats.ControlWireTokensUsed != 1 {
		t.Fatalf("stats = %+v, want wire=1 control=1", stats)
	}
}
