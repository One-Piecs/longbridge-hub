package hub

import (
	"context"
	"errors"
	"time"
)

// Calendar candles remain provider-authored: a quote triggers a bounded
// refresh, never a fabricated week/month OHLCV from today's daily values.
// Periodic refresh also captures end-of-day and calendar boundary revisions
// when the market stops emitting quote pushes.
func (s *QuoteService) desktopCalendarCandleAttempt(ctx context.Context, q Query, consume func(DesktopCandleEvent) error) error {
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
	seed, err := s.DesktopHistory(ctx, q, 0)
	if err != nil {
		return err
	}
	if len(seed.Bars) == 0 {
		return ErrUnsupported
	}
	if err := quoteEpochAlive(ctx, epoch); err != nil {
		return err
	}
	last := seed.Bars[len(seed.Bars)-1]
	if err := consume(DesktopCandleEvent{Kind: "snapshot", Series: &seed, Source: "longbridge", Quality: "provider_history"}); err != nil {
		return err
	}
	return s.Stream(ctx, []string{q.Symbol}, func(call context.Context, ch <-chan Event) error {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		dirty := false
		ticks := 0
		failures := 0
		var ledger desktopQuoteLedger
		for {
			select {
			case <-call.Done():
				return call.Err()
			case <-epoch:
				return ErrTradeInterrupted
			case e, ok := <-ch:
				if !ok {
					return ErrTradeInterrupted
				}
				if e.Type != "quote" || e.Quote.Symbol != q.Symbol {
					return ErrInvalid
				}
				if e.Quote.Session != "regular" {
					continue
				}
				dup, err := ledger.accept(e.Quote)
				if err != nil {
					return err
				}
				dirty = dirty || !dup
			case <-ticker.C:
				ticks++
				if !dirty && ticks < 4 {
					continue
				}
				request := q
				request.Count = min(q.Count, 4)
				rows, err := s.DesktopHistory(call, request, 0)
				if err != nil || len(rows.Bars) == 0 {
					failures++
					if failures >= 3 {
						return errors.Join(ErrTradeInterrupted, err)
					}
					continue
				}
				if err := quoteEpochAlive(call, epoch); err != nil {
					return err
				}
				failures, ticks, dirty = 0, 0, false
				tail := rows.Bars[len(rows.Bars)-1]
				if tail.OpenAt < last.OpenAt {
					return ErrTradeInterrupted
				}
				// A new period or changed older rows requires a full
				// replacement, not a partial append from the previous period.
				if tail.OpenAt != last.OpenAt {
					return ErrTradeInterrupted
				}
				last = tail
				for _, b := range rows.Bars {
					b.Confirmed = nil
					if err := quoteEpochAlive(call, epoch); err != nil {
						return err
					}
					if err := consume(DesktopCandleEvent{Kind: "bar", Bar: &b, Source: "longbridge", Quality: "provider_refresh"}); err != nil {
						return err
					}
				}
			}
		}
	})
}
