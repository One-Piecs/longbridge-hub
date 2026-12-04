package hub

import (
	"context"
	"testing"
	"time"
)

type blockedUnsubscribe struct {
	stubSubUpstream
	started chan struct{}
	release chan struct{}
}

func (u *blockedUnsubscribe) wait(ctx context.Context) error {
	close(u.started)
	select {
	case <-u.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (u *blockedUnsubscribe) Unsubscribe(ctx context.Context, symbols []string, channels []SubscribeChannel) error {
	if err := u.wait(ctx); err != nil {
		return err
	}
	return u.stubSubUpstream.Unsubscribe(ctx, symbols, channels)
}

func (u *blockedUnsubscribe) UnsubscribeCandlesticks(ctx context.Context, symbol string, period PeriodKey) error {
	if err := u.wait(ctx); err != nil {
		return err
	}
	return u.stubSubUpstream.UnsubscribeCandlesticks(ctx, symbol, period)
}

func TestResubscribeWaitsForPriorUnsubscribe(t *testing.T) {
	quoteReq := `{"action":"subscribe","symbols":["AAPL.US"],"channels":["quote"]}`
	candle1mReq := `{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":"all"}`
	candle5mReq := `{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"5m","session":"all"}`
	otherQuoteReq := `{"action":"subscribe","symbols":["MSFT.US"],"channels":["quote"]}`
	otherCandleReq := `{"action":"subscribe_candlesticks","symbol":"MSFT.US","period":"1m","session":"all"}`

	cases := []struct {
		name, req, again, other string
	}{
		{"quote", quoteReq, quoteReq, otherQuoteReq},
		{"candle", candle1mReq, candle1mReq, otherCandleReq},
		{"quote-to-candle", quoteReq, candle1mReq, otherQuoteReq},
		{"candle-to-quote", candle1mReq, quoteReq, otherQuoteReq},
		{"different-candle-period", candle1mReq, candle5mReq, otherQuoteReq},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			up := &blockedUnsubscribe{started: make(chan struct{}), release: make(chan struct{})}
			limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
			defer limiter.Close()
			h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
			defer h.Close()

			a := h.RegisterClient(newFakeSocket())
			h.HandleClientMessage(t.Context(), a, []byte(tc.req))
			h.RemoveClient(a)

			select {
			case <-up.started:
			case <-time.After(time.Second):
				t.Fatal("unsubscribe did not start")
			}
			defer func() {
				select {
				case <-up.release:
				default:
					close(up.release)
				}
			}()

			b := h.RegisterClient(newFakeSocket())
			done := make(chan struct{})
			go func() {
				h.HandleClientMessage(t.Context(), b, []byte(tc.again))
				close(done)
			}()
			select {
			case <-done:
				t.Fatal("resubscribe completed before older unsubscribe")
			case <-time.After(30 * time.Millisecond):
			}

			other := h.RegisterClient(newFakeSocket())
			otherDone := make(chan struct{})
			go func() {
				h.HandleClientMessage(t.Context(), other, []byte(tc.other))
				close(otherDone)
			}()
			select {
			case <-otherDone:
			case <-time.After(time.Second):
				t.Fatal("unrelated subscription blocked")
			}

			canceled := h.RegisterClient(newFakeSocket())
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			cancelDone := make(chan struct{})
			go func() {
				h.HandleClientMessage(ctx, canceled, []byte(tc.again))
				close(cancelDone)
			}()
			select {
			case <-cancelDone:
			case <-time.After(time.Second):
				t.Fatal("canceled resubscribe blocked")
			}

			close(up.release)
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("resubscribe did not complete")
			}
		})
	}
}
