package hub

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

type RateLimiterOptions struct {
	RatePerSec    float64
	Burst         int
	MaxConcurrent int
	MaxQueueSize  int
	// HistoryRatePerSec/HistoryBurst optionally give history wire commands their
	// own budget. Defaults are conservative because the vendor quota is not yet
	// probed; the isolation itself does not depend on the exact numbers.
	HistoryRatePerSec float64
	HistoryBurst      int
	// HistoryConcurrency caps how many history tasks may hold a wire slot at
	// once (DESIGN §6: history worker defaults to 1). It keeps a history burst
	// from occupying every slot that live subscriptions need.
	HistoryConcurrency int
	Now                func() time.Time
}

type RateLimiterStats struct {
	InFlight              int   `json:"inFlight"`
	QueuedHigh            int   `json:"queuedHigh"`
	QueuedLow             int   `json:"queuedLow"`
	TotalExecuted         int64 `json:"totalExecuted"`
	TotalRateLimited      int64 `json:"totalRateLimited"`
	WireTokensConsumed    int64 `json:"wireTokensConsumed"`
	HistoryWireTokensUsed int64 `json:"historyWireTokensUsed"`
	ControlWireTokensUsed int64 `json:"controlWireTokensUsed"`
	BackoffUntil          int64 `json:"backoffUntil"`
	HistoryInFlight       int   `json:"historyInFlight,omitzero"`
	HistoryConcurrency    int   `json:"historyConcurrency,omitzero"`
	// Wait time is measured from admission to dispatch, so a deferred low
	// priority task is visible as a number instead of an unverifiable claim.
	HighWaitMsTotal int64 `json:"highWaitMsTotal,omitzero"`
	HighWaitMsMax   int64 `json:"highWaitMsMax,omitzero"`
	LowWaitMsTotal  int64 `json:"lowWaitMsTotal,omitzero"`
	LowWaitMsMax    int64 `json:"lowWaitMsMax,omitzero"`
}

type queuedTask struct {
	priority   Priority
	label      string
	fn         func(context.Context) (any, error)
	ctx        context.Context
	done       chan taskResult
	enqueuedAt time.Time
	removed    bool
}

type taskResult struct {
	value   any
	err     error
	started bool
}

// PriorityRateLimiter combines a priority queue (high before low), concurrency limit,
// fractional token bucket, and adaptive exponential backoff on upstream 301606.
type PriorityRateLimiter struct {
	mu                 sync.Mutex
	ratePerSec         float64
	burst              float64
	historyRatePerSec  float64
	historyBurst       float64
	maxConcurrent      int
	maxQueueSize       int
	controlReserve     int
	historyConcurrency int
	now                func() time.Time

	tokens                float64
	lastRefill            time.Time
	historyTokens         float64
	historyLastRefill     time.Time
	controlTokens         float64
	controlLastRefill     time.Time
	inFlight              int
	totalExecuted         int64
	totalRateLimited      int64
	wireTokensConsumed    int64
	historyWireTokensUsed int64
	controlWireTokensUsed int64
	consecutiveRateLimits int
	backoffUntil          time.Time
	historyInFlight       int

	highQueue  []*queuedTask
	lowQueue   []*queuedTask
	highStreak int
	// Dispatch wait accounting per priority class.
	highWaitMsTotal int64
	highWaitMsMax   int64
	lowWaitMsTotal  int64
	lowWaitMsMax    int64
	drainTimer      *time.Timer
	closed          bool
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
	historyRate := opts.HistoryRatePerSec
	if historyRate <= 0 {
		historyRate = max(1, rate/4)
	}
	historyBurst := opts.HistoryBurst
	if historyBurst <= 0 {
		historyBurst = max(2, burst/2)
	}
	return &PriorityRateLimiter{
		ratePerSec:        rate,
		burst:             float64(burst),
		historyRatePerSec: historyRate,
		historyBurst:      float64(historyBurst),
		maxConcurrent:     maxConc,
		maxQueueSize:      maxQ,
		controlReserve:    min(8, max(1, maxQ/10)),
		historyConcurrency: func() int {
			if opts.HistoryConcurrency > 0 {
				return opts.HistoryConcurrency
			}
			return 1
		}(),
		now:               nowFn,
		tokens:            float64(burst),
		lastRefill:        nowFn(),
		historyTokens:     float64(historyBurst),
		historyLastRefill: nowFn(),
		controlTokens:     float64(burst),
		controlLastRefill: nowFn(),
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
	// Cancellation cleanup in Do may still be waiting for this mutex.
	// Reclaim canceled entries before rejecting an otherwise valid caller.
	queued := len(l.highQueue) + len(l.lowQueue)
	if queued >= l.maxQueueSize {
		l.highQueue = pruneCanceledQueue(l.highQueue)
		l.lowQueue = pruneCanceledQueue(l.lowQueue)
		queued = len(l.highQueue) + len(l.lowQueue)
	}
	if queued >= l.maxQueueSize && (!isControlTask(label) || queued-l.maxQueueSize >= l.controlReserve) {
		l.mu.Unlock()
		return nil, NewHubError(429, "HUB_QUEUE_FULL", "Upstream request queue full"), false
	}

	// A high-priority waiter can join before a leader reaches Do.
	// Inspect the existing priority state before the first pump.
	if shared,ok:=ctx.Value(sharedPriorityKey{}).(*sharedPriority);ok&&shared.isHigh(){
		priority=PriorityHigh
	}
	task := &queuedTask{
		priority:   priority,
		label:      label,
		fn:         fn,
		ctx:        ctx,
		done:       make(chan taskResult, 1),
		enqueuedAt: l.now(),
	}
	if priority == PriorityHigh {
		l.highQueue = append(l.highQueue, task)
	} else {
		l.lowQueue = append(l.lowQueue, task)
	}
	l.pumpLocked()
	l.mu.Unlock()
	if shared, ok := ctx.Value(sharedPriorityKey{}).(*sharedPriority); ok {
		unregister := shared.register(func() { l.promoteQueued(task) })
		defer unregister()
	}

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

func isControlTask(label string) bool {
	return strings.HasPrefix(label, "ws.subscribe") || strings.HasPrefix(label, "ws.unsubscribe") || strings.HasPrefix(label, "ws.rollback") || strings.HasPrefix(label, "ws.control_")
}

// isHistoryTask covers the labels history commands are scheduled under, so the
// per-class concurrency cap cannot be bypassed by a new call site.
func isHistoryTask(label string) bool {
	return strings.Contains(label, "history")
}

func (l *PriorityRateLimiter) promoteQueued(task *queuedTask) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if task.removed || task.priority != PriorityLow || l.closed {
		return
	}
	l.lowQueue = removeQueuedTask(l.lowQueue, task)
	task.priority = PriorityHigh
	l.highQueue = append(l.highQueue, task)
	l.pumpLocked()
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
	l.historyTokens = 0
	l.controlTokens = 0
	l.schedulePumpLocked(delay)
}

// consumeWireToken charges exactly one token for a command actually written to
// the vendor socket. It deliberately does NOT create a queuedTask or occupy an
// inFlight slot: wsDo is called from inside a limiter task, so scheduling a
// nested task here would deadlock once every concurrency slot is taken by a
// caller waiting on its own nested task. Token admission and backoff are
// applied directly instead, with ctx cancellation honored while waiting.
//
// History commands use a separate bucket so a history burst cannot starve the
// subscription/quote traffic that shares the ordinary wire quota.
func (l *PriorityRateLimiter) consumeWireToken(ctx context.Context, group string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	history := group == wireGroupHistory
	control := group == wireGroupControl
	for {
		l.mu.Lock()
		// Cancellation wins over available tokens. A context already
		// canceled when admission is checked must not consume quota.
		if err:=ctx.Err();err!=nil{
			l.mu.Unlock()
			return err
		}
		if l.closed {
			l.mu.Unlock()
			return NewHubError(503, "HUB_SHUTTING_DOWN", "Gateway is shutting down")
		}
		now := l.now()
		if l.backoffUntil.After(now) {
			wait := l.backoffUntil.Sub(now)
			l.mu.Unlock()
			select {
			case <-time.After(wait):
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		var tokens float64
		var rate float64
		switch {
		case history:
			l.refillHistoryTokensLocked(now)
			tokens, rate = l.historyTokens, l.historyRatePerSec
		case control:
			l.refillControlTokensLocked(now)
			tokens, rate = l.controlTokens, l.ratePerSec
		default:
			l.refillTokensLocked(now)
			tokens, rate = l.tokens, l.ratePerSec
		}
		if tokens >= 1 {
			switch {
			case history:
				l.historyTokens--
				l.historyWireTokensUsed++
			case control:
				l.controlTokens--
				l.controlWireTokensUsed++
			default:
				l.tokens--
				l.wireTokensConsumed++
			}
			l.mu.Unlock()
			return nil
		}
		waitSec := (1 - tokens) / rate
		wait := time.Duration(math.Ceil(waitSec*1000)) * time.Millisecond
		l.mu.Unlock()
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (l *PriorityRateLimiter) refillControlTokensLocked(now time.Time) {
	if now.After(l.controlLastRefill) {
		elapsedSec := now.Sub(l.controlLastRefill).Seconds()
		l.controlTokens = min(float64(l.burst), l.controlTokens+elapsedSec*l.ratePerSec)
		l.controlLastRefill = now
	}
}

func (l *PriorityRateLimiter) refillHistoryTokensLocked(now time.Time) {
	if now.After(l.historyLastRefill) {
		elapsedSec := now.Sub(l.historyLastRefill).Seconds()
		l.historyTokens = min(l.historyBurst, l.historyTokens+elapsedSec*l.historyRatePerSec)
		l.historyLastRefill = now
	}
}

func (l *PriorityRateLimiter) Stats() RateLimiterStats {
	l.mu.Lock()
	defer l.mu.Unlock()
	var backoffMs int64
	if !l.backoffUntil.IsZero() {
		backoffMs = l.backoffUntil.UnixMilli()
	}
	return RateLimiterStats{
		InFlight:              l.inFlight,
		QueuedHigh:            len(l.highQueue),
		QueuedLow:             len(l.lowQueue),
		TotalExecuted:         l.totalExecuted,
		TotalRateLimited:      l.totalRateLimited,
		WireTokensConsumed:    l.wireTokensConsumed,
		HistoryWireTokensUsed: l.historyWireTokensUsed,
		ControlWireTokensUsed: l.controlWireTokensUsed,
		BackoffUntil:          backoffMs,
		HistoryInFlight:       l.historyInFlight,
		HistoryConcurrency:    l.historyConcurrency,
		HighWaitMsTotal:       l.highWaitMsTotal,
		HighWaitMsMax:         l.highWaitMsMax,
		LowWaitMsTotal:        l.lowWaitMsTotal,
		LowWaitMsMax:          l.lowWaitMsMax,
	}
}

// recordWaitLocked accumulates how long a task waited for a dispatch slot. It
// uses the priority the task is dispatched under, so a promoted low-priority
// task is reported where it actually ran.
func (l *PriorityRateLimiter) recordWaitLocked(task *queuedTask, now time.Time) {
	if task.enqueuedAt.IsZero() {
		return
	}
	wait := now.Sub(task.enqueuedAt)
	if wait < 0 {
		wait = 0
	}
	ms := wait.Milliseconds()
	if task.priority == PriorityHigh {
		l.highWaitMsTotal += ms
		l.highWaitMsMax = max(l.highWaitMsMax, ms)
		return
	}
	l.lowWaitMsTotal += ms
	l.lowWaitMsMax = max(l.lowWaitMsMax, ms)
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
	const maxHighStreak = 8
	preferHigh := len(l.highQueue) > 0 && (len(l.lowQueue) == 0 || l.highStreak < maxHighStreak)
	if preferHigh {
		if next, task := takeAdmissibleTask(l.highQueue, l.admissibleLocked); task != nil {
			l.highQueue = next
			l.highStreak = min(maxHighStreak, l.highStreak+1)
			return task
		}
	}
	if next, task := takeAdmissibleTask(l.lowQueue, l.admissibleLocked); task != nil {
		l.lowQueue = next
		l.highStreak = 0
		return task
	}
	// A history task blocked by its own concurrency cap must not stop an
	// admissible task behind it in the high queue from running.
	if !preferHigh {
		if next, task := takeAdmissibleTask(l.highQueue, l.admissibleLocked); task != nil {
			l.highQueue = next
			l.highStreak = min(maxHighStreak, l.highStreak+1)
			return task
		}
	}
	return nil
}

// admissibleLocked reports whether a queued task may hold a wire slot now.
func (l *PriorityRateLimiter) admissibleLocked(task *queuedTask) bool {
	if !isHistoryTask(task.label) {
		return true
	}
	return l.historyInFlight < l.historyConcurrency
}

// takeAdmissibleTask removes and returns the first task in queue order that is
// admissible, preserving relative order for everything else.
func takeAdmissibleTask(queue []*queuedTask, admissible func(*queuedTask) bool) ([]*queuedTask, *queuedTask) {
	for i, task := range queue {
		if !admissible(task) {
			continue
		}
		return slices.Delete(queue, i, i+1), task
	}
	return queue, nil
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
		// Token quota is no longer charged at task admission: it is charged per
		// wire command in consumeWireToken. Admission is governed only by
		// concurrency and backoff, so a task never double-charges and quota wait
		// happens without nesting a scheduler task inside this one.

		task := l.nextTaskLocked()
		if task == nil {
			return
		}
		task.removed = true
		if err := task.ctx.Err(); err != nil {
			task.done <- taskResult{err: err, started: false}
			continue
		}

		l.inFlight++
		l.totalExecuted++
		l.recordWaitLocked(task, now)
		if isHistoryTask(task.label) {
			l.historyInFlight++
		}

		go l.runTask(task)
	}
}

func (l *PriorityRateLimiter) runTask(task *queuedTask) {
	var val any
	// The task may have been canceled after pumpLocked selected it but
	// before this goroutine starts. Do not call the supplier in that case.
	err := task.ctx.Err()
	started := err == nil
	if started {func() {
		defer func() {
			if r := recover(); r != nil {
				fmt.Fprintf(os.Stderr, "[longbridge-hub] rate limiter task %q panicked: %v\n", task.label, r)
				err = NewHubError(500, "INTERNAL_PANIC", fmt.Sprintf("task %s panicked: %v", task.label, r))
			}
		}()
		val, err = task.fn(task.ctx)
	}()}

	l.mu.Lock()
	l.inFlight--
	if isHistoryTask(task.label) {
		l.historyInFlight--
	}
	if err == nil {
		l.consecutiveRateLimits = 0
	} else if hubErr, ok := errors.AsType[*HubError](err); ok && hubErr.HasUpstreamCode(301606) {
		l.notifyUpstreamRateLimitLocked()
	}
	if !l.closed {
		l.pumpLocked()
	}
	l.mu.Unlock()

	task.done <- taskResult{value: val, err: err, started: started}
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


// Called with the limiter mutex held. Match the existing pump cancellation
// result and preserve FIFO for all remaining tasks.
func pruneCanceledQueue(queue []*queuedTask) []*queuedTask {
	return slices.DeleteFunc(queue,func(task *queuedTask)bool{
		if err:=task.ctx.Err();err!=nil{
			task.removed=true
			task.done<-taskResult{err:err,started:false}
			return true
		}
		return false
	})
}
