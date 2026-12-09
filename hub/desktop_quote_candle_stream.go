package hub

import (
	"context"
	"errors"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/internal/candleagg"
	"github.com/shopspring/decimal"
)

// DesktopQuoteEpochProvider exposes the same native socket-loss fence as
// the trade path. Use the existing Hub quote lease and its single callback,
// not a second SDK quote subscription.
type DesktopQuoteEpochProvider interface {
	DesktopQuoteEpoch(context.Context) (<-chan struct{}, error)
}

func quoteEpochAlive(ctx context.Context, epoch <-chan struct{}) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-epoch:
		return ErrTradeInterrupted
	default:
		return nil
	}
}

type desktopQuoteLedger struct {
	last Quote
}

func (l *desktopQuoteLedger) accept(q Quote) (bool, error) {
	q.ReceivedAt = 0
	if q.SourceSequence <= 0 {
		return false, ErrInvalid
	}
	if q.SourceSequence < l.last.SourceSequence || q.EventAt < l.last.EventAt {
		return false, ErrTradeInterrupted
	}
	if q.SourceSequence == l.last.SourceSequence {
		if q == l.last {
			return true, nil
		}
		return false, ErrTradeInterrupted
	}
	l.last = q
	return false, nil
}

func (s *QuoteService) desktopQuoteCandleAttempt(ctx context.Context, q Query, state *desktopCandleState, consume func(DesktopCandleEvent) error) error {
	p, ok := s.hub.p.(DesktopQuoteEpochProvider)
	if !ok {
		return ErrUnsupported
	}
	epoch, err := p.DesktopQuoteEpoch(ctx)
	if err != nil {
		return errors.Join(ErrTradeInterrupted, err)
	}
	if epoch == nil {
		return ErrUnsupported
	}
	// Forward daily display is guarded by same-day elapsed minute evidence
	// and the current daily open; older adjusted history stays provider-owned.
	var display, raw Series
	if q.Period == "1d" {
		display, raw, err = s.desktopDailySeeds(ctx, q, state)
	} else {
		display, raw, err = s.desktopCandleSeeds(ctx, q, state)
	}
	if err != nil {
		return err
	}
	seedAt := time.Now()
	initial := raw
	initial.Bars = append([]Bar(nil), raw.Bars...)
	emit := func(event DesktopCandleEvent) error {
		if err := quoteEpochAlive(ctx, epoch); err != nil {
			return err
		}
		return consume(event)
	}
	if err := emit(DesktopCandleEvent{Kind: "snapshot", Series: &display, Source: display.Source, Quality: "provider_history"}); err != nil {
		return err
	}
	return s.Stream(ctx, []string{q.Symbol}, func(call context.Context, ch <-chan Event) error {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		var ledger desktopQuoteLedger
		for {
			select {
			case <-call.Done():
				return call.Err()
			case <-epoch:
				return ErrTradeInterrupted
			case ev, ok := <-ch:
				if !ok {
					return ErrTradeInterrupted
				}
				if err := quoteEpochAlive(call, epoch); err != nil {
					return err
				}
				push := ev.Quote
				if push.ReceivedAt < seedAt.UnixMilli() || push.Session != "regular" {
					continue // never seed from cached or extended-session quotes
				}
				if push.Symbol != q.Symbol || ev.Type != "quote" {
					return ErrInvalid
				}
				now := time.Now()
				if state.tradingDate(seedAt) != state.tradingDate(now) {
					return ErrTradeInterrupted
				}
				normalized, err := quoteCandleInput(push, state.market(), q.Period == "1d", now)
				if err != nil {
					return err
				}
				duplicate, err := ledger.accept(push)
				if err != nil {
					return err
				}
				if duplicate {
					continue
				}
				period := state.period()
				bucket, ok := state.agg.Bucket(state.market(), state.board, candleagg.TradeSessionIntraday, period, normalized.Time)
				if !ok {
					continue
				}
				open := bucket * 1000
				if state.agg.CalendarSkipReason(state.market(), candleagg.TradeSessionIntraday, time.UnixMilli(push.EventAt), now) != "" {
					return ErrTradeInterrupted
				}
				if !state.seeded {
					if state.tradingDate(time.UnixMilli(open)) != state.tradingDate(now) {
						continue
					}
					state.boundary = open
					if q.Period != "1d" && seedAt.UnixMilli() < open {
						return ErrTradeInterrupted // replace stale seed on next generation
					}
					for len(initial.Bars) > 0 && initial.Bars[len(initial.Bars)-1].OpenAt > open {
						initial.Bars = initial.Bars[:len(initial.Bars)-1]
					}
					if err := state.seed(initial); err != nil {
						return err
					}
					if err := emit(DesktopCandleEvent{Kind: "bootstrap", Source: "longbridge", Quality: "overlap_unverified", BoundaryMS: open}); err != nil {
						return err
					}
				}
				if open < state.boundary || state.repaired[open] {
					continue
				}
				if q.Period != "1d" {
					if err := state.observeMinute(open); err != nil {
						return err
					}
				}
				state.scheduleRepair(open)
				updates, err := state.events(state.agg.OnQuote(normalized))
				if err != nil {
					return err
				}
				for _, update := range updates {
					if err := emit(update); err != nil {
						return err
					}
				}
			case now := <-ticker.C:
				if state.tradingDate(seedAt) != state.tradingDate(now) {
					return ErrTradeInterrupted
				}
				if !state.seeded {
					continue
				}
				events, err := state.finalize(now)
				if err != nil {
					return err
				}
				for _, event := range events {
					if err := emit(event); err != nil {
						return err
					}
				}
				due := state.dueRepairs(now)
				if len(due) == 0 {
					continue
				}
				repairQuery := q
				repairQuery.Count = 32
				rows, pullErr := s.desktopCandleRepairRows(call, repairQuery, due, state)
				if errors.Is(pullErr, ErrCandleBasis) {
					return pullErr
				}
				events, err = state.repair(due, rows, pullErr, time.Now())
				if err != nil {
					return err
				}
				for _, event := range events {
					if err := emit(event); err != nil {
						return err
					}
				}
			}
		}
	})
}

// Require the provider's current day label to match the V2 local-midnight
// contract. Never append a second daily row at an invented timestamp.
func dailySeedOpen(series Series, now time.Time) (Bar, bool) {
	if len(series.Bars) == 0 {
		return Bar{}, false
	}
	b := series.Bars[len(series.Bars)-1]
	_, zone, _ := desktopMarket(series.Symbol)
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return Bar{}, false
	}
	at := now.In(loc)
	open := time.Date(at.Year(), at.Month(), at.Day(), 0, 0, 0, 0, loc).UnixMilli()
	return b, b.OpenAt == open
}

func (s *QuoteService) desktopDailySeeds(ctx context.Context, q Query, state *desktopCandleState) (Series, Series, error) {
	display, err := s.DesktopHistory(ctx, q, 0)
	if err != nil {
		return Series{}, Series{}, err
	}
	now := time.Now()
	fwd, ok := dailySeedOpen(display, now)
	if !ok {
		return Series{}, Series{}, ErrCandleBasis
	}
	if q.Adjustment == "none" {
		return display, display, nil
	}
	rawQuery := q
	rawQuery.Adjustment = "none"
	raw, err := s.DesktopHistory(ctx, rawQuery, 0)
	if err != nil {
		return Series{}, Series{}, err
	}
	current, ok := dailySeedOpen(raw, now)
	a, e1 := decimal.NewFromString(current.Open)
	b, e2 := decimal.NewFromString(fwd.Open)
	if !ok || e1 != nil || e2 != nil || !a.IsPositive() || !a.Equal(b) {
		return Series{}, Series{}, ErrCandleBasis
	}
	witness := q
	witness.Period, witness.Count = "1m", 32
	minuteState := *state
	minuteState.q = witness
	if _, _, err := s.desktopCandleSeeds(ctx, witness, &minuteState); err != nil {
		return Series{}, Series{}, err
	}
	return display, raw, nil
}
