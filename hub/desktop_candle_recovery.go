package hub

import (
	"context"
	"errors"
	"time"
)

const desktopCandleReconnectLimit = 3

// DesktopCandleStream owns bounded recovery for one display consumer.
// A fresh attempt must join the previous subscription and replace its
// entire history snapshot before publishing a new live generation.
func (s *QuoteService) DesktopCandleStream(ctx context.Context, q Query, consume func(DesktopCandleEvent) error) error {
	if ctx == nil || consume == nil {
		return ErrInvalid
	}
	call, finish, err := s.admit(ctx)
	if err != nil {
		return err
	}
	defer finish()
	return recoverDesktopCandles(call, s.gate.policy.StreamLifetime, func(ctx context.Context, emit func(DesktopCandleEvent) error) error {
		return s.desktopCandleAttempt(ctx, q, emit)
	}, consume, candleReconnectWait)
}

type candleAttempt func(context.Context, func(DesktopCandleEvent) error) error

func candleReconnectWait(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func recoverDesktopCandles(ctx context.Context, lifetime time.Duration, attempt candleAttempt, consume func(DesktopCandleEvent) error, wait func(context.Context, time.Duration) error) error {
	var generation uint64
	failures := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		generation++
		// Renew metadata, history, and the upstream lease together.
		epoch, cancel := context.WithTimeout(ctx, lifetime)
		var consumerErr error
		snapshot := false
		var firstLive time.Time
		err := attempt(epoch, func(event DesktopCandleEvent) error {
			if err := epoch.Err(); err != nil {
				return err
			}
			if event.Kind == "snapshot" {
				snapshot = true
			} else if !snapshot {
				return ErrInvalid
			}
			event.Generation = generation
			if err := consume(event); err != nil {
				consumerErr = err
				return err
			}
			// A snapshot alone does not mean the stream has recovered.
			// Only sustained live traffic resets the retry budget.
			if event.Kind == "bar" && (event.Quality == "provisional" || event.Quality == "provider_refresh") {
				if firstLive.IsZero() {
					firstLive = time.Now()
				} else if time.Since(firstLive) >= 30*time.Second {
					failures = 0
				}
			}
			return nil
		})
		plannedRenewal := snapshot && errors.Is(epoch.Err(), context.DeadlineExceeded) && errors.Is(err, context.DeadlineExceeded)
		cancel()
		if consumerErr != nil {
			return consumerErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err == nil {
			err = ErrTradeInterrupted
		}
		if !retryableCandleError(err) {
			return err
		}
		if plannedRenewal {
			// A healthy lease expiring at its configured deadline is not a
			// failed reconnect, even when a closed market had no pushes.
			failures = 0
		}
		if failures >= desktopCandleReconnectLimit {
			return err
		}
		failures++
		// The consumer must mark the old view stale; no old-generation
		// events may be published after this notification.
		if e := consume(DesktopCandleEvent{Kind: "reconnecting", Source: "longbridge", Quality: "stale", Generation: generation}); e != nil {
			return e
		}
		if e := wait(ctx, time.Second*time.Duration(1<<(failures-1))); e != nil {
			return e
		}
	}
}

func retryableCandleError(err error) bool {
	if errors.Is(err, ErrInvalid) || errors.Is(err, ErrUnsupported) || errors.Is(err, ErrClosed) ||
		errors.Is(err, ErrQuotePermissionDenied) || errors.Is(err, ErrQuoteSymbolNotFound) {
		return false
	}
	return errors.Is(err, ErrTradeInterrupted) || errors.Is(err, ErrCapacity) ||
		errors.Is(err, context.DeadlineExceeded)
}
