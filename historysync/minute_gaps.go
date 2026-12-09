package historysync

import (
	"context"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

const gapLookbackDates = 3
const gapRetryInterval = 5 * time.Minute
const gapMaxAttempts = 3

type MinuteGapStore interface {
	RepairQueue
	Read(context.Context, storage.Dataset, int64, int64, int64, int) ([]storage.Observation, error)
	EnsureRepair(context.Context, storage.Dataset, storage.Interval, time.Time) (storage.RepairTask, error)
}
type MinuteGapResult struct {
	Windows           int
	MissingLabels     int
	UnresolvedWindows int
	Attempted         bool
	RecoveredLabels   int
}

// completedWindows scans market-local dates, not UTC 24-hour offsets.
// Stable full-session intervals avoid allocating a new task on each minute.
func completedWindows(c *calendar.Calendar, now time.Time) []storage.Interval {
	out := []storage.Interval{}
	at := now
	for n := 0; n < gapLookbackDates; n++ {
		d := c.RegularDayAt(at)
		if d.State == calendar.Open {
			for _, w := range d.Windows {
				if !now.Before(w.End.Add(2 * time.Minute)) {
					out = append(out, storage.Interval{Start: w.Start.UnixMilli(), End: w.End.UnixMilli()})
				}
			}
		}
		at = d.Start.Add(-time.Millisecond)
	}
	return out
}

func missingMinuteLabels(ctx context.Context, s MinuteGapStore, d storage.Dataset, i storage.Interval) (int, error) {
	rows, e := s.Read(ctx, d, i.Start, i.End, 0, 10000)
	if e != nil {
		return 0, e
	}
	labels := map[int64]bool{}
	for _, o := range rows {
		at := o.Bar.OpenAt
		if at >= i.Start && at < i.End && (at-i.Start)%60000 == 0 {
			labels[at] = true
		}
	}
	return int((i.End-i.Start)/60000) - len(labels), nil
}

// RepairMinuteGapsOnce is a diagnostic/recovery attempt, not a certification.
// No synthetic candles; a missing label may reflect no trades or provider
// semantics. Retry only explicitly configured datasets and existing queue
// tasks of the same diagnostic reason. Never acknowledge or delete a task.
func RepairMinuteGapsOnce(ctx context.Context, s MinuteGapStore, r *RepairRunner, t MinuteRefreshTarget, now time.Time, allowAttempt bool) (MinuteGapResult, error) {
	var out MinuteGapResult
	if s == nil || (allowAttempt && r == nil) {
		return out, hub.ErrInvalid
	}
	if _, _, e := MinuteRefreshPlan(t.Dataset, t.Calendar, now); e != nil {
		return out, e
	}
	for _, i := range completedWindows(t.Calendar, now) {
		if e := ctx.Err(); e != nil {
			return out, e
		}
		n, e := missingMinuteLabels(ctx, s, t.Dataset, i)
		if e != nil {
			return out, e
		}
		out.Windows++
		out.MissingLabels += n
		if n == 0 {
			continue
		}
		out.UnresolvedWindows++
		task, e := s.EnsureRepair(ctx, t.Dataset, i, now)
		if e != nil {
			return out, e
		}
		if !allowAttempt || out.Attempted || task.Reason != storage.RepairExplicitGap || task.Status == storage.RepairRunning || task.Status == storage.RepairReferenceVerified || task.Attempts >= gapMaxAttempts || now.UnixMilli() < task.RaisedAt || (task.Attempts > 0 && now.UnixMilli()-task.AttemptedAt < gapRetryInterval.Milliseconds()) {
			continue
		}
		out.Attempted = true
		_, e = r.Run(ctx, task.ID)
		if e != nil {
			return out, e
		}
		after, e := missingMinuteLabels(ctx, s, t.Dataset, i)
		if e != nil {
			return out, e
		}
		out.RecoveredLabels += max(0, n-after)
		// Task remains durable, even if all minute labels are now observed.
		if after == 0 {
			out.UnresolvedWindows--
		}
		out.MissingLabels += after - n
	}
	return out, nil
}
