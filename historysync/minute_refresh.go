package historysync

import (
	"context"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

// MinuteRefreshPlan is one explicit regular-session refresh attempt using the
// same date-v1 raw dataset and the owner's existing guarded history pipeline.
// It is not a subscription or a completeness/finality assertion.
func MinuteRefreshPlan(d storage.Dataset, c *calendar.Calendar, now time.Time) (storage.Interval, bool, error) {
	if _, e := d.Key(); e != nil {
		return storage.Interval{}, false, e
	}
	symbol, _ := hub.Normalize(d.Symbol)
	market := calendar.CN
	if strings.HasSuffix(symbol, ".US") {
		market = calendar.US
	} else if strings.HasSuffix(symbol, ".HK") {
		market = calendar.HK
	}
	if c == nil || c.Market() != market || d.Source != "longbridge" || d.Basis != "date-v1" || d.Period != "1m" || d.Adjustment != "none" || d.Session != "regular" {
		return storage.Interval{}, false, hub.ErrUnsupported
	}
	day := c.RegularDayAt(now)
	if day.State != calendar.Open || len(day.Windows) == 0 {
		return storage.Interval{}, false, nil
	}
	for _, w := range day.Windows {
		if now.Before(w.Start) {
			break
		}
		if now.Before(w.End.Add(2 * time.Minute)) {
			end := now
			if end.After(w.End) {
				end = w.End
			}
			start := day.Windows[0].Start
			if !end.After(start) {
				return storage.Interval{}, false, nil
			}
			return storage.Interval{Start: start.UnixMilli(), End: end.UnixMilli()}, true, nil
		}
	}
	return storage.Interval{}, false, nil
}

type MinuteRefreshTarget struct {
	Dataset  storage.Dataset
	Calendar *calendar.Calendar
}
type MinuteRefreshResult struct {
	Attempted bool
	Interval  storage.Interval
	Sync      Result
}

// RefreshMinuteOnce reuses the same coalescer and persistent budget. The
// elapsed session prefix is rechecked (zero maxAge). Verified ranges may
// still be skipped by the engine. Missing rows are not deleted or synthesized.
// No automatic retry, polling goroutine or new provider connection.
func RefreshMinuteOnce(ctx context.Context, fill RepairFiller, t MinuteRefreshTarget, now time.Time) (MinuteRefreshResult, error) {
	var out MinuteRefreshResult
	if fill == nil {
		return out, hub.ErrInvalid
	}
	if e := ctx.Err(); e != nil {
		return out, e
	}
	i, ok, e := MinuteRefreshPlan(t.Dataset, t.Calendar, now)
	if e != nil || !ok {
		return out, e
	}
	out.Attempted, out.Interval = true, i
	out.Sync, e = fill.FillWithPriority(ctx, t.Dataset, i, 0, PriorityPrefetch)
	return out, e
}
