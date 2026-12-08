package historysync

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type repairQueueFixture struct {
	claim               storage.RepairTask
	beginErr, finishErr error
	begun, finished     bool
	success             bool
}

func (q *repairQueueFixture) BeginRepair(ctx context.Context, id int64, _ time.Time) (storage.RepairTask, error) {
	if err := ctx.Err(); err != nil {
		return storage.RepairTask{}, err
	}
	q.begun = true
	return q.claim, q.beginErr
}
func (q *repairQueueFixture) FinishRepair(ctx context.Context, claim storage.RepairTask, success bool) (storage.RepairTask, error) {
	if err := ctx.Err(); err != nil {
		return storage.RepairTask{}, err
	}
	q.finished = true
	q.success = success
	if claim != q.claim {
		return storage.RepairTask{}, errors.New("wrong claim")
	}
	claim.Status = storage.RepairUnverified
	return claim, q.finishErr
}

type repairFillFunc func(context.Context, storage.Dataset, storage.Interval, time.Duration, Priority) (Result, error)

func (f repairFillFunc) FillWithPriority(c context.Context, d storage.Dataset, i storage.Interval, a time.Duration, p Priority) (Result, error) {
	return f(c, d, i, a, p)
}
func TestRepairRunnerClaimBeforeDispatchAndStrictPrefetch(t *testing.T) {
	boom := errors.New("synthetic claim failure")
	for _, tc := range []struct {
		name                         string
		beginErr, fillErr, finishErr error
		cancel                       bool
	}{{"success", nil, nil, nil, false}, {"claim error", boom, nil, nil, false}, {"upstream error", nil, boom, nil, false}, {"cancel", nil, context.Canceled, nil, true}, {"finish error", nil, nil, boom, false}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			q := &repairQueueFixture{claim: storage.RepairTask{ID: 1, Dataset: dataset, Interval: interval(10, 20), Generation: 1, Attempts: 1, Status: storage.RepairRunning}, beginErr: tc.beginErr, finishErr: tc.finishErr}
			called := false
			r, e := NewRepairRunner(q, repairFillFunc(func(_ context.Context, d storage.Dataset, i storage.Interval, a time.Duration, p Priority) (Result, error) {
				called = true
				if !q.begun || q.beginErr != nil || d != q.claim.Dataset || i != q.claim.Interval || a != 0 || p != PriorityPrefetch {
					t.Fatal("wrong dispatch")
				}
				if tc.cancel {
					cancel()
				}
				return Result{Pages: 1}, tc.fillErr
			}))
			if e != nil {
				t.Fatal(e)
			}
			v, e := r.Run(ctx, 1)
			want := errors.Join(tc.beginErr, tc.fillErr, tc.finishErr)
			if (want == nil) != (e == nil) || (tc.beginErr != nil && !errors.Is(e, tc.beginErr)) || (tc.fillErr != nil && !errors.Is(e, tc.fillErr)) || (tc.finishErr != nil && !errors.Is(e, tc.finishErr)) {
				t.Fatal(v, e)
			}
			if called != (tc.beginErr == nil) || q.finished != called || (called && q.success != (tc.fillErr == nil)) {
				t.Fatal(called, q)
			}
			if e == nil && (v.Task.Status != storage.RepairUnverified || v.Sync.Pages != 1) {
				t.Fatal(v)
			}
		})
	}
}
