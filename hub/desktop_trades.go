package hub

import (
	"context"
	"errors"
	"regexp"
	"time"
)

const MaxBatchTrades = 1024

var (
	ErrTradeInterrupted = errors.New("trade stream continuity unverified")
	tradePricePattern   = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?$`)
)

// BatchTrade preserves exact upstream price, size and sale classification.
// Neither a batch sequence nor a position in it is an exchange execution ID.
type BatchTrade struct {
	EventAt            int64
	Price              string
	Size               int64
	TradeType, Session string
	Direction          int32
}

type TradeBatch struct {
	Symbol     string
	Sequence   int64
	ReceivedAt int64
	Trades     []BatchTrade
}

// DesktopTradeProvider is an optional production transport boundary. The
// provider must obtain an explicit subscribe ACK before delivering batches,
// preserve callback order, stop on reconnect/overflow/ambiguous subscription
// state, and join callbacks and unsubscribe before returning. A reconnect
// notification is not evidence of continuity. No persistence is implied.
type DesktopTradeProvider interface {
	StreamDesktopTrades(context.Context, string, func(TradeBatch) error) error
}

// DesktopTrades shares the Engine admission and stream budget with quotes.
// It is deliberately transport-only: neither order/completeness nor realtime
// entitlement is inferred from a validated batch. No history store, factor
// record, revision reader or research epoch is needed.
func (s *QuoteService) DesktopTrades(ctx context.Context, symbol string, consume func(TradeBatch) error) error {
	symbol, err := Normalize(symbol)
	if err != nil || consume == nil {
		return ErrInvalid
	}
	p, ok := s.hub.p.(DesktopTradeProvider)
	if !ok {
		return ErrUnsupported
	}
	admitted, finish, err := s.admit(ctx)
	if err != nil {
		return err
	}
	defer finish()
	if !s.gate.take(true) {
		return ErrCapacity
	}
	defer s.gate.release(true)
	call, cancel := context.WithTimeout(admitted, s.gate.policy.StreamLifetime)
	defer cancel()

	err = p.StreamDesktopTrades(call, symbol, func(batch TradeBatch) error {
		if e := call.Err(); e != nil {
			return e
		}
		if !validDesktopTradeBatch(symbol, batch, time.Now().UnixMilli()) {
			cancel()
			return ErrInvalid
		}
		// Detach the provider's slice before passing ownership to consumers.
		batch.Trades = append([]BatchTrade(nil), batch.Trades...)
		if e := consume(batch); e != nil {
			cancel()
			return e
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := call.Err(); err != nil {
		return err
	}
	// A transport ending unexpectedly must never be mistaken for continuous
	// coverage. The caller must acquire a new subscription and repair history.
	return ErrTradeInterrupted
}

func validDesktopTradeBatch(symbol string, b TradeBatch, now int64) bool {
	if b.Symbol != symbol || b.Sequence <= 0 || b.ReceivedAt <= 0 ||
		b.ReceivedAt > now || len(b.Trades) == 0 || len(b.Trades) > MaxBatchTrades {
		return false
	}
	for _, t := range b.Trades {
		if t.EventAt <= 0 || t.EventAt > b.ReceivedAt || t.Size <= 0 ||
			len(t.Price) > 80 || !tradePricePattern.MatchString(t.Price) || len(t.TradeType) > 16 {
			return false
		}
		switch t.Session {
		case "regular", "pre", "post", "overnight":
		default:
			return false
		}
	}
	return true
}
