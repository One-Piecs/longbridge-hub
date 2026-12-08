package historysync

import (
	"context"
	"errors"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type RepairQueue interface {
	BeginRepair(context.Context, int64, time.Time) (storage.RepairTask, error)
	FinishRepair(context.Context, storage.RepairTask, bool) (storage.RepairTask, error)
}

type RepairFiller interface {
	FillWithPriority(context.Context, storage.Dataset, storage.Interval, time.Duration, Priority) (Result, error)
}

// RepairRunner uses the owner's existing guarded Coalescer, not a new source.
// It executes one explicit attempt, with no background workers or automatic
// retries. A successful fetch is not authority to remove a repair task.
type RepairRunner struct {
	queue  RepairQueue
	filler RepairFiller
	now    func() time.Time
}

func NewRepairRunner(queue RepairQueue, filler RepairFiller) (*RepairRunner, error) {
	if queue == nil || filler == nil {
		return nil, hub.ErrInvalid
	}
	return &RepairRunner{queue: queue, filler: filler, now: time.Now}, nil
}

type RepairAttempt struct {
	Task storage.RepairTask `json:"task"`
	Sync Result             `json:"sync"`
}

func (r *RepairRunner) Run(ctx context.Context, id int64) (RepairAttempt, error) {
	var out RepairAttempt
	if err := ctx.Err(); err != nil {
		return out, err
	}
	claim, err := r.queue.BeginRepair(ctx, id, r.now())
	if err != nil {
		return out, err
	}
	out.Task = claim
	work, cancel := context.WithTimeout(ctx, 30*time.Second)
	out.Sync, err = r.filler.FillWithPriority(work, claim.Dataset, claim.Interval, 0, PriorityPrefetch)
	cancel()
	// Preserve the outcome even if the initiating request was cancelled. The
	// short detached DB context never dispatches another provider request.
	finish, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer stop()
	task, e := r.queue.FinishRepair(finish, claim, err == nil)
	if e != nil {
		return out, errors.Join(err, e)
	}
	out.Task = task
	return out, err
}
