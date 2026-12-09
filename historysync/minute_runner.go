package historysync

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

type MinuteRunnerConfig struct {
	Targets    []MinuteRefreshTarget
	Interval   time.Duration
	MaxBatches int
	RepairGaps bool
}
type MinuteRunnerStatus struct {
	Running              bool   `json:"running"`
	Finished             bool   `json:"finished"`
	Batches              int    `json:"batches"`
	MaxBatches           int    `json:"max_batches"`
	Attempts             int    `json:"attempts"`
	Succeeded            int    `json:"succeeded"`
	Skipped              int    `json:"skipped"`
	Failed               int    `json:"failed"`
	BudgetDenied         int    `json:"budget_denied"`
	LastAttemptAt        int64  `json:"last_attempt_at"`
	LastSuccessAt        int64  `json:"last_success_at"`
	GapScannedWindows    int    `json:"gap_scanned_windows"`
	GapMissingLabels     int    `json:"gap_missing_labels"`
	GapUnresolvedWindows int    `json:"gap_unresolved_windows"`
	GapRecoveredLabels   int    `json:"gap_recovered_labels"`
	GapRepairAttempts    int    `json:"gap_repair_attempts"`
	GapScanFailures      int    `json:"gap_scan_failures"`
	LastError            string `json:"last_error,omitempty"`
}

// MinuteRunner is single-use and sequential. It does not create a provider,
// claim completeness, replenish a budget, or retry outside the next batch.
type MinuteRunner struct {
	cfg      MinuteRunnerConfig
	fill     RepairFiller
	mu       sync.Mutex
	started  bool
	gapStore MinuteGapStore
	repair   *RepairRunner
	status   MinuteRunnerStatus
	now      func() time.Time
	wait     func(context.Context, time.Duration) error
}

func NewMinuteRunner(c MinuteRunnerConfig, f RepairFiller) (*MinuteRunner, error) {
	return NewMinuteRunnerWithRepair(c, f, nil)
}
func NewMinuteRunnerWithRepair(c MinuteRunnerConfig, f RepairFiller, s MinuteGapStore) (*MinuteRunner, error) {
	if f == nil || len(c.Targets) < 1 || len(c.Targets) > 8 || c.Interval < 15*time.Second || c.Interval > 5*time.Minute || c.MaxBatches < 1 || c.MaxBatches > 120 {
		return nil, hub.ErrInvalid
	}
	c.Targets = append([]MinuteRefreshTarget(nil), c.Targets...)
	seen := map[string]bool{}
	for _, t := range c.Targets {
		k, e := t.Dataset.Key()
		if e != nil || seen[k] {
			return nil, hub.ErrInvalid
		}
		if _, _, e = MinuteRefreshPlan(t.Dataset, t.Calendar, time.Now()); e != nil {
			return nil, e
		}
		seen[k] = true
	}
	r := &MinuteRunner{cfg: c, fill: f, status: MinuteRunnerStatus{MaxBatches: c.MaxBatches}, now: time.Now, wait: minuteRunnerWait}
	if c.RepairGaps {
		if s == nil {
			return nil, hub.ErrInvalid
		}
		var e error
		r.repair, e = NewRepairRunner(s, f)
		if e != nil {
			return nil, e
		}
		r.gapStore = s
	}
	return r, nil
}
func minuteRunnerWait(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
func (r *MinuteRunner) Status() MinuteRunnerStatus { r.mu.Lock(); defer r.mu.Unlock(); return r.status }
func (r *MinuteRunner) Run(ctx context.Context) error {
	r.mu.Lock()
	if r.started {
		r.mu.Unlock()
		return hub.ErrInvalid
	}
	r.started = true
	r.status.Running = true
	r.mu.Unlock()
	defer func() { r.mu.Lock(); r.status.Running = false; r.status.Finished = true; r.mu.Unlock() }()
	for b := 0; b < r.cfg.MaxBatches; b++ {
		if e := ctx.Err(); e != nil {
			return e
		}
		r.mu.Lock()
		r.status.Batches++
		r.mu.Unlock()
		for _, t := range r.cfg.Targets {
			if e := ctx.Err(); e != nil {
				return e
			}
			now := r.now()
			out, e := RefreshMinuteOnce(ctx, r.fill, t, now)
			r.mu.Lock()
			if out.Attempted {
				r.status.Attempts++
				r.status.LastAttemptAt = now.UnixMilli()
			}
			switch {
			case e != nil:
				r.status.Failed++
				switch {
				case errors.Is(e, ErrRateLimited), errors.Is(e, ErrSymbolBudget):
					r.status.BudgetDenied++
					r.status.LastError = "budget_denied"
				case errors.Is(e, ErrBusy):
					r.status.LastError = "busy"
				case errors.Is(e, context.Canceled), errors.Is(e, context.DeadlineExceeded):
					r.status.LastError = "canceled_or_timeout"
				default:
					r.status.LastError = "refresh_failed"
				}
			case !out.Attempted:
				r.status.Skipped++
			default:
				r.status.Succeeded++
				r.status.LastSuccessAt = r.now().UnixMilli()
				r.status.LastError = ""
			}
			r.mu.Unlock()
		}
		if r.repair != nil {
			var total MinuteGapResult
			failures := 0
			// Rotate the first target. At most one repair dispatch per batch.
			for j := range r.cfg.Targets {
				t := r.cfg.Targets[(b+j)%len(r.cfg.Targets)]
				v, e := RepairMinuteGapsOnce(ctx, r.gapStore, r.repair, t, r.now(), !total.Attempted)
				total.Windows += v.Windows
				total.MissingLabels += v.MissingLabels
				total.UnresolvedWindows += v.UnresolvedWindows
				total.RecoveredLabels += v.RecoveredLabels
				total.Attempted = total.Attempted || v.Attempted
				if e != nil {
					failures++
				}
			}
			r.mu.Lock()
			r.status.GapScannedWindows = total.Windows
			r.status.GapMissingLabels = total.MissingLabels
			r.status.GapUnresolvedWindows = total.UnresolvedWindows
			r.status.GapRecoveredLabels += total.RecoveredLabels
			if total.Attempted {
				r.status.GapRepairAttempts++
			}
			r.status.GapScanFailures += failures
			r.mu.Unlock()
		}
		if b+1 < r.cfg.MaxBatches {
			if e := r.wait(ctx, r.cfg.Interval); e != nil {
				return e
			}
		}
	}
	return ctx.Err()
}
