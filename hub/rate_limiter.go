package hub

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"sync"
	"time"
)

type RateLimiterOptions struct {
	RatePerSec    float64
	Burst         int
	MaxConcurrent int
	MaxQueueSize  int
	Now           func() time.Time
}

type RateLimiterStats struct {
	InFlight         int   `json:"inFlight"`
	QueuedHigh       int   `json:"queuedHigh"`
	QueuedLow        int   `json:"queuedLow"`
	TotalExecuted    int64 `json:"totalExecuted"`
	TotalRateLimited int64 `json:"totalRateLimited"`
	BackoffUntil     int64 `json:"backoffUntil"`
}

type queuedTask struct {
	priority Priority
	label    string
	fn       func(context.Context) (any, error)
	ctx      context.Context
	done     chan taskResult
	removed  bool
}

type taskResult struct {
	value   any
	err     error
	started bool
}

// PriorityRateLimiter combines a priority queue (high before low), concurrency limit,
// fractional token bucket, and adaptive exponential backoff on upstream 301606.
type PriorityRateLimiter struct {
	mu            sync.Mutex
	ratePerSec    float64
	burst         float64
	maxConcurrent int
	maxQueueSize  int
	now           func() time.Time

	tokens                float64
	lastRefill            time.Time
	inFlight              int
	totalExecuted         int64
	totalRateLimited      int64
	consecutiveRateLimits int
	backoffUntil          time.Time

	highQueue  []*queuedTask
	lowQueue   []*queuedTask
	drainTimer *time.Timer
	closed     bool
}

func NewPriorityRateLimiter(opts RateLimiterOptions) *PriorityRateLimiter {
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	rate := opts.RatePerSec
	if rate <= 0 {
		rate = 6
	}
	burst := opts.Burst
	if burst <= 0 {
		burst = 6
	}
	maxConc := opts.MaxConcurrent
	if maxConc <= 0 {
		maxConc = 3
	}
	maxQ := opts.MaxQueueSize
	if maxQ <= 0 {
		maxQ = 200
	}
	return &PriorityRateLimiter{
		ratePerSec:    rate,
		burst:         float64(burst),
		maxConcurrent: maxConc,
		maxQueueSize:  maxQ,
		now:           nowFn,
		tokens:        float64(burst),
		lastRefill:    nowFn(),
	}
}

// Do schedules fn respecting priority, concurrency, token budget, and ctx cancellation.
func (l *PriorityRateLimiter) Do(ctx context.Context, priority Priority, label string, fn func(context.Context) (any, error)) (any, error) {
	val, err, _ := l.do(ctx, priority, label, fn, false)
	return val, err
}

func (l *PriorityRateLimiter) do(ctx context.Context, priority Priority, label string, fn func(context.Context) (any, error), waitStarted bool) (any, error, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err, false
	}
	if priority != PriorityLow {
		priority = PriorityHigh
	}
	if label == "" {
		label = "upstream"
	}

	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil, NewHubError(503, "HUB_SHUTTING_DOWN", "Gateway is shutting down"), false
	}
	if len(l.highQueue)+len(l.lowQueue) >= l.maxQueueSize {
		l.mu.Unlock()
		return nil, NewHubError(429, "HUB_QUEUE_FULL", "Upstream request queue full"), false
	}

	task := &queuedTask{
		priority: priority,
		label:    label,
		fn:       fn,
		ctx:      ctx,
		done:     make(chan taskResult, 1),
	}
	if priority == PriorityHigh {
		l.highQueue = append(l.highQueue, task)
	} else {
		l.lowQueue = append(l.lowQueue, task)
	}
	l.pumpLocked()
	l.mu.Unlock()

	select {
	case res := <-task.done:
		return res.value, res.err, res.started
	case <-ctx.Done():
		l.mu.Lock()
		canceledBeforeStart := !task.removed
		if !task.removed {
			task.removed = true
			if task.priority == PriorityHigh {
				l.highQueue = removeQueuedTask(l.highQueue, task)
			} else {
				l.lowQueue = removeQueuedTask(l.lowQueue, task)
			}
		}
		l.mu.Unlock()

		if !canceledBeforeStart {
			if waitStarted {
				res := <-task.done
				return res.value, res.err, res.started
			}
			// Task already started executing; wait for result or ctx error.
			select {
			case res := <-task.done:
				return res.value, res.err, res.started
			default:
			}
		}
		return nil, ctx.Err(), false
	}
}

func scheduleWireOperation[T any](l *PriorityRateLimiter, ctx context.Context, priority Priority, label string, fn func(context.Context) (T, error)) (T, error, bool) {
	val, err, started := l.do(ctx, priority, label, func(c context.Context) (any, error) {
		return fn(c)
	}, true)
	if err != nil {
		var zero T
		return zero, err, started
	}
	return val.(T), nil, started
}

// ScheduleTyped executes a typed function via the priority rate limiter.
func ScheduleTyped[T any](l *PriorityRateLimiter, ctx context.Context, priority Priority, label string, fn func(context.Context) (T, error)) (T, error) {
	val, err := l.Do(ctx, priority, label, func(c context.Context) (any, error) {
		return fn(c)
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return val.(T), nil
}

// NotifyUpstreamRateLimit applies exponential backoff matching 301606 throttling.
func (l *PriorityRateLimiter) NotifyUpstreamRateLimit() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.notifyUpstreamRateLimitLocked()
}

func (l *PriorityRateLimiter) notifyUpstreamRateLimitLocked() {
	l.totalRateLimited++
	l.consecutiveRateLimits = min(l.consecutiveRateLimits+1, 6)
	delayMs := min(15_000, 1500<<(l.consecutiveRateLimits-1))
	delay := time.Duration(delayMs) * time.Millisecond
	until := l.now().Add(delay)
	if until.After(l.backoffUntil) {
		l.backoffUntil = until
	}
	l.tokens = 0
	l.schedulePumpLocked(delay)
}

func (l *PriorityRateLimiter) Stats() RateLimiterStats {
	l.mu.Lock()
	defer l.mu.Unlock()
	var backoffMs int64
	if !l.backoffUntil.IsZero() {
		backoffMs = l.backoffUntil.UnixMilli()
	}
	return RateLimiterStats{
		InFlight:         l.inFlight,
		QueuedHigh:       len(l.highQueue),
		QueuedLow:        len(l.lowQueue),
		TotalExecuted:    l.totalExecuted,
		TotalRateLimited: l.totalRateLimited,
		BackoffUntil:     backoffMs,
	}
}

func (l *PriorityRateLimiter) Close() {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	l.closed = true
	if l.drainTimer != nil {
		l.drainTimer.Stop()
		l.drainTimer = nil
	}
	high := l.highQueue
	low := l.lowQueue
	l.highQueue = nil
	l.lowQueue = nil
	for _, task := range high {
		task.removed = true
	}
	for _, task := range low {
		task.removed = true
	}
	l.mu.Unlock()

	err := NewHubError(503, "HUB_SHUTTING_DOWN", "Gateway is shutting down")
	for _, task := range high {
		task.done <- taskResult{err: err, started: false}
	}
	for _, task := range low {
		task.done <- taskResult{err: err, started: false}
	}
}

func (l *PriorityRateLimiter) refillTokensLocked(now time.Time) {
	if now.After(l.lastRefill) {
		elapsedSec := now.Sub(l.lastRefill).Seconds()
		l.tokens = min(l.burst, l.tokens+elapsedSec*l.ratePerSec)
		l.lastRefill = now
	}
}

func (l *PriorityRateLimiter) nextTaskLocked() *queuedTask {
	if len(l.highQueue) > 0 {
		task := l.highQueue[0]
		copy(l.highQueue, l.highQueue[1:])
		l.highQueue[len(l.highQueue)-1] = nil
		l.highQueue = l.highQueue[:len(l.highQueue)-1]
		return task
	}
	if len(l.lowQueue) > 0 {
		task := l.lowQueue[0]
		copy(l.lowQueue, l.lowQueue[1:])
		l.lowQueue[len(l.lowQueue)-1] = nil
		l.lowQueue = l.lowQueue[:len(l.lowQueue)-1]
		return task
	}
	return nil
}

func (l *PriorityRateLimiter) schedulePumpLocked(wait time.Duration) {
	if wait < 5*time.Millisecond {
		wait = 5 * time.Millisecond
	}
	if l.drainTimer != nil || l.closed {
		return
	}
	l.drainTimer = time.AfterFunc(wait, func() {
		l.mu.Lock()
		l.drainTimer = nil
		if !l.closed {
			l.pumpLocked()
		}
		l.mu.Unlock()
	})
}

func (l *PriorityRateLimiter) pumpLocked() {
	for len(l.highQueue) > 0 || len(l.lowQueue) > 0 {
		if l.inFlight >= l.maxConcurrent {
			return
		}
		now := l.now()
		if l.backoffUntil.After(now) {
			l.schedulePumpLocked(l.backoffUntil.Sub(now))
			return
		}
		l.refillTokensLocked(now)
		if l.tokens < 1 {
			waitSec := (1 - l.tokens) / l.ratePerSec
			wait := time.Duration(math.Ceil(waitSec*1000)) * time.Millisecond
			l.schedulePumpLocked(wait)
			return
		}

		task := l.nextTaskLocked()
		if task == nil {
			return
		}
		task.removed = true
		if err := task.ctx.Err(); err != nil {
			task.done <- taskResult{err: err, started: false}
			continue
		}

		l.tokens--
		l.inFlight++
		l.totalExecuted++

		go l.runTask(task)
	}
}

func (l *PriorityRateLimiter) runTask(task *queuedTask) {
	var val any
	var err error
	func() {
		defer func() {
			if r := recover(); r != nil {
				fmt.Fprintf(os.Stderr, "[longbridge-hub] rate limiter task %q panicked: %v\n", task.label, r)
				err = NewHubError(500, "INTERNAL_PANIC", fmt.Sprintf("task %s panicked: %v", task.label, r))
			}
		}()
		val, err = task.fn(task.ctx)
	}()

	l.mu.Lock()
	l.inFlight--
	if err == nil {
		l.consecutiveRateLimits = 0
	} else if hubErr, ok := errors.AsType[*HubError](err); ok && hubErr.HasUpstreamCode(301606) {
		l.notifyUpstreamRateLimitLocked()
	}
	if !l.closed {
		l.pumpLocked()
	}
	l.mu.Unlock()

	task.done <- taskResult{value: val, err: err, started: true}
}

func removeQueuedTask(queue []*queuedTask, target *queuedTask) []*queuedTask {
	for i, item := range queue {
		if item == target {
			copy(queue[i:], queue[i+1:])
			queue[len(queue)-1] = nil
			return queue[:len(queue)-1]
		}
	}
	return queue
}
