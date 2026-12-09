package hub

import (
	"context"
	"errors"
	"testing"
	"time"
)

type desktopTradeFixture struct {
	Provider
	stream func(context.Context, string, func(TradeBatch) error) error
}

func (p *desktopTradeFixture) StreamDesktopTrades(ctx context.Context, symbol string, emit func(TradeBatch) error) error {
	return p.stream(ctx, symbol, emit)
}

func TestDesktopTradesAdmissionAndDetachment(t *testing.T) {
	now := time.Now().UnixMilli()
	b := TradeBatch{Symbol: "AAPL.US", Sequence: 1, ReceivedAt: now, Trades: []BatchTrade{{EventAt: now, Price: "123.45", Size: 10, Session: "regular"}}}
	p := &desktopTradeFixture{stream: func(_ context.Context, symbol string, emit func(TradeBatch) error) error {
		if symbol != "AAPL.US" {
			t.Fatal(symbol)
		}
		return emit(b)
	}}
	policy := DefaultQuotePolicy()
	policy.StreamStartsPerWindow = 1
	s, err := NewQuoteService(New(p, 10, 10), policy)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Drain()
	called := false
	err = s.DesktopTrades(context.Background(), "US:AAPL", func(batch TradeBatch) error {
		called = true
		batch.Trades[0].Price = "999"
		return nil
	})
	if !called || !errors.Is(err, ErrTradeInterrupted) || b.Trades[0].Price != "123.45" {
		t.Fatal(called, err, b)
	}
	if s.Budget()["active_streams"] != 0 || s.Budget()["stream_starts_used"] != 1 {
		t.Fatal(s.Budget())
	}
	if err := s.DesktopTrades(context.Background(), "AAPL.US", func(TradeBatch) error { return nil }); !errors.Is(err, ErrCapacity) {
		t.Fatal(err)
	}
}

func TestDesktopTradesRejectsWrongSymbolAndUnsupportedProvider(t *testing.T) {
	p := &desktopTradeFixture{stream: func(_ context.Context, _ string, emit func(TradeBatch) error) error {
		return emit(TradeBatch{Symbol: "MSFT.US"})
	}}
	s, err := NewQuoteService(New(p, 10, 10), DefaultQuotePolicy())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Drain()
	if err := s.DesktopTrades(context.Background(), "AAPL.US", func(TradeBatch) error {
		t.Fatal("invalid batch delivered")
		return nil
	}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	other, err := NewQuoteService(New(&fake{}, 10, 10), DefaultQuotePolicy())
	if err != nil {
		t.Fatal(err)
	}
	defer other.Drain()
	if err := other.DesktopTrades(context.Background(), "AAPL.US", func(TradeBatch) error { return nil }); !errors.Is(err, ErrUnsupported) {
		t.Fatal(err)
	}
	if other.Budget()["stream_starts_used"] != 0 {
		t.Fatal(other.Budget())
	}
}

func TestDesktopTradesDrainCancelsTransport(t *testing.T) {
	entered := make(chan struct{})
	canceled := make(chan struct{})
	p := &desktopTradeFixture{stream: func(ctx context.Context, _ string, _ func(TradeBatch) error) error {
		close(entered)
		<-ctx.Done()
		close(canceled)
		return ctx.Err()
	}}
	s, err := NewQuoteService(New(p, 10, 10), DefaultQuotePolicy())
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- s.DesktopTrades(context.Background(), "AAPL.US", func(TradeBatch) error { return nil })
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("stream did not start")
	}
	s.Drain()
	<-canceled
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
