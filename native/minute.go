package native

import (
	"context"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
)

type MinuteRefreshResult = historysync.MinuteRefreshResult

// RefreshMinute reuses the persistent, guarded history pipeline for one
// symbol and one elapsed regular session. It does not start a worker,
// subscribe to trades, or manufacture candles from quotes.
func (e *Engine) RefreshMinute(ctx context.Context, symbol, calendarVersion string) (MinuteRefreshResult, error) {
	return e.refreshMinuteAt(ctx, symbol, calendarVersion, time.Now())
}

func (e *Engine) refreshMinuteAt(ctx context.Context, symbol, calendarVersion string, now time.Time) (MinuteRefreshResult, error) {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return MinuteRefreshResult{}, err
	}
	defer finish()
	if s.HistoryService == nil {
		return MinuteRefreshResult{}, ErrUnsupported
	}
	d, err := e.series(HistoryDataset{Symbol: symbol, Period: "1m", Session: "regular"})
	if err != nil {
		return MinuteRefreshResult{}, err
	}
	cal, err := calendar.BundledDiagnostic(d.Symbol, calendarVersion)
	if err != nil {
		return MinuteRefreshResult{}, err
	}
	call, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return historysync.RefreshMinuteOnce(call, s.HistoryService, historysync.MinuteRefreshTarget{Dataset: d, Calendar: cal}, now)
}
