import { HubError, type Priority } from './types.js';

export interface RateLimiterOptions {
  ratePerSec: number;
  burst: number;
  maxConcurrent: number;
  maxQueueSize: number;
  now?: () => number;
}

export interface RateLimiterStats {
  inFlight: number;
  queuedHigh: number;
  queuedLow: number;
  totalExecuted: number;
  totalRateLimited: number;
  backoffUntil: number;
}

interface QueuedTask<T> {
  fn: () => Promise<T>;
  resolve: (value: T) => void;
  reject: (err: unknown) => void;
  label: string;
}

/**
 * Priority-aware token bucket + concurrency gate with adaptive upstream 301606 backoff.
 * High-priority interactive requests always drain before low-priority background sync calls.
 */
export class PriorityRateLimiter {
  private readonly ratePerSec: number;
  private readonly burst: number;
  private readonly maxConcurrent: number;
  private readonly maxQueueSize: number;
  private readonly now: () => number;

  private tokens: number;
  private lastRefillMs: number;
  private inFlight = 0;
  private totalExecuted = 0;
  private totalRateLimited = 0;
  private consecutiveRateLimits = 0;
  private backoffUntil = 0;

  private readonly highQueue: QueuedTask<unknown>[] = [];
  private readonly lowQueue: QueuedTask<unknown>[] = [];
  private drainTimer: ReturnType<typeof setTimeout> | null = null;

  constructor(options: RateLimiterOptions) {
    this.ratePerSec = options.ratePerSec;
    this.burst = options.burst;
    this.maxConcurrent = options.maxConcurrent;
    this.maxQueueSize = options.maxQueueSize;
    this.now = options.now ?? (() => Date.now());
    this.tokens = options.burst;
    this.lastRefillMs = this.now();
  }

  schedule<T>(fn: () => Promise<T>, opts: { priority?: Priority; label?: string } = {}): Promise<T> {
    const priority = opts.priority ?? 'high';
    const label = opts.label ?? 'upstream';

    if (this.highQueue.length + this.lowQueue.length >= this.maxQueueSize) {
      return Promise.reject(
        new HubError(429, 'HUB_QUEUE_FULL', `Upstream request queue full (${this.maxQueueSize})`),
      );
    }

    return new Promise<T>((resolve, reject) => {
      const task: QueuedTask<unknown> = {
        fn: fn as () => Promise<unknown>,
        resolve: resolve as (value: unknown) => void,
        reject,
        label,
      };
      if (priority === 'high') {
        this.highQueue.push(task);
      } else {
        this.lowQueue.push(task);
      }
      this.pump();
    });
  }

  notifyUpstreamRateLimit(): void {
    this.totalRateLimited += 1;
    this.consecutiveRateLimits = Math.min(this.consecutiveRateLimits + 1, 6);
    const delayMs = Math.min(15_000, 1_500 * 2 ** (this.consecutiveRateLimits - 1));
    const until = this.now() + delayMs;
    if (until > this.backoffUntil) {
      this.backoffUntil = until;
    }
    this.tokens = 0;
    this.schedulePump(delayMs);
  }

  stats(): RateLimiterStats {
    return {
      inFlight: this.inFlight,
      queuedHigh: this.highQueue.length,
      queuedLow: this.lowQueue.length,
      totalExecuted: this.totalExecuted,
      totalRateLimited: this.totalRateLimited,
      backoffUntil: this.backoffUntil,
    };
  }

  close(): void {
    if (this.drainTimer) {
      clearTimeout(this.drainTimer);
      this.drainTimer = null;
    }
    const err = new HubError(503, 'HUB_SHUTTING_DOWN', 'Gateway is shutting down');
    while (this.highQueue.length) this.highQueue.shift()!.reject(err);
    while (this.lowQueue.length) this.lowQueue.shift()!.reject(err);
  }

  private refillTokens(nowMs: number): void {
    if (nowMs > this.lastRefillMs) {
      const elapsedSec = (nowMs - this.lastRefillMs) / 1000;
      this.tokens = Math.min(this.burst, this.tokens + elapsedSec * this.ratePerSec);
      this.lastRefillMs = nowMs;
    }
  }

  private nextTask(): QueuedTask<unknown> | undefined {
    if (this.highQueue.length > 0) return this.highQueue.shift();
    if (this.lowQueue.length > 0) return this.lowQueue.shift();
    return undefined;
  }

  private schedulePump(waitMs: number): void {
    const clamped = Math.max(5, Math.ceil(waitMs));
    if (this.drainTimer) return;
    this.drainTimer = setTimeout(() => {
      this.drainTimer = null;
      this.pump();
    }, clamped);
    this.drainTimer.unref?.();
  }

  private pump(): void {
    while (this.highQueue.length > 0 || this.lowQueue.length > 0) {
      if (this.inFlight >= this.maxConcurrent) {
        return;
      }
      const nowMs = this.now();
      if (this.backoffUntil > nowMs) {
        this.schedulePump(this.backoffUntil - nowMs);
        return;
      }
      this.refillTokens(nowMs);
      if (this.tokens < 1) {
        const waitMs = ((1 - this.tokens) / this.ratePerSec) * 1000;
        this.schedulePump(waitMs);
        return;
      }

      const task = this.nextTask();
      if (!task) return;
      this.tokens -= 1;
      this.inFlight += 1;
      this.totalExecuted += 1;

      Promise.resolve()
        .then(() => task.fn())
        .then(
          (value) => {
            this.consecutiveRateLimits = 0;
            this.inFlight -= 1;
            task.resolve(value);
            this.pump();
          },
          (err) => {
            this.inFlight -= 1;
            if (err instanceof HubError && err.upstreamCode === 301606) {
              this.notifyUpstreamRateLimit();
            }
            task.reject(err);
            this.pump();
          },
        );
    }
  }
}
