package hub

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestCandleRecoveryJoinsAndReplacesGeneration(t *testing.T) {
	var calls int
	var events []string
	var generations []uint64
	stop := errors.New("consumer stopped")
	err := recoverDesktopCandles(context.Background(), time.Minute, func(ctx context.Context, emit func(DesktopCandleEvent) error) error {
		calls++
		if err := emit(DesktopCandleEvent{Kind: "snapshot"}); err != nil {
			return err
		}
		if calls == 1 {
			return ErrTradeInterrupted
		}
		return emit(DesktopCandleEvent{Kind: "bar", Quality: "provisional"})
	}, func(event DesktopCandleEvent) error {
		events = append(events, event.Kind)
		generations = append(generations, event.Generation)
		if event.Kind == "bar" {
			return stop
		}
		return nil
	}, func(context.Context, time.Duration) error { return nil })
	if !errors.Is(err, stop) || calls != 2 || !reflect.DeepEqual(events, []string{"snapshot", "reconnecting", "snapshot", "bar"}) ||
		!reflect.DeepEqual(generations, []uint64{1, 1, 2, 2}) {
		t.Fatal(err, calls, events, generations)
	}
}

func TestCandleRecoveryBoundsRetriesAndPermission(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want int
	}{
		{ErrTradeInterrupted, 4},
		{ErrCapacity, 4},
		{ErrUnsupported, 1},
		{ErrQuotePermissionDenied, 1},
	} {
		calls := 0
		err := recoverDesktopCandles(context.Background(), time.Minute, func(context.Context, func(DesktopCandleEvent) error) error {
			calls++
			return tc.err
		}, func(DesktopCandleEvent) error { return nil }, func(context.Context, time.Duration) error { return nil })
		if !errors.Is(err, tc.err) || calls != tc.want {
			t.Fatal(tc, calls, err)
		}
	}
}

func TestCandleRecoveryCancellationDuringBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	err := recoverDesktopCandles(ctx, time.Minute, func(context.Context, func(DesktopCandleEvent) error) error {
		calls++
		return ErrTradeInterrupted
	}, func(DesktopCandleEvent) error {
		cancel()
		return nil
	}, candleReconnectWait)
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatal(calls, err)
	}
}

func TestCandleBatchLedgerFencesReplay(t *testing.T) {
	var l candleBatchLedger
	b := TradeBatch{Sequence: 1, Trades: []BatchTrade{{Price: "100", Size: 5}}}
	if duplicate, err := l.accept(b); duplicate || err != nil {
		t.Fatal(duplicate, err)
	}
	b.ReceivedAt++
	if duplicate, err := l.accept(b); !duplicate || err != nil {
		t.Fatal(duplicate, err)
	}
	b.Trades[0].Size = 6
	if _, err := l.accept(b); !errors.Is(err, ErrTradeInterrupted) {
		t.Fatal(err)
	}
	b.Sequence = 4
	if duplicate, err := l.accept(b); duplicate || err != nil {
		t.Fatal("sequence jumps are not proof of loss", duplicate, err)
	}
	b.Sequence = 3
	if _, err := l.accept(b); !errors.Is(err, ErrTradeInterrupted) {
		t.Fatal(err)
	}
}
