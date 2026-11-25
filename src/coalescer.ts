import type { PriorityRateLimiter } from './rate-limiter.js';
import type { Priority } from './types.js';

export interface SingleflightResult<T> {
  value: T;
  coalesced: boolean;
}

/**
 * Deduplicates concurrent in-flight requests sharing the same cache key.
 */
export class Singleflight {
  private readonly inflight = new Map<string, Promise<unknown>>();

  async run<T>(key: string, fn: () => Promise<T>): Promise<SingleflightResult<T>> {
    const existing = this.inflight.get(key) as Promise<T> | undefined;
    if (existing) {
      const value = await existing;
      return { value, coalesced: true };
    }
    const promise = fn().finally(() => {
      if (this.inflight.get(key) === promise) {
        this.inflight.delete(key);
      }
    });
    this.inflight.set(key, promise);
    const value = await promise;
    return { value, coalesced: false };
  }

  pendingCount(): number {
    return this.inflight.size;
  }
}

export interface SymbolBatcherOptions<T> {
  windowMs: number;
  maxBatchSize?: number;
  limiter: PriorityRateLimiter;
  label: string;
  keyOf: (item: T) => string;
  fetchBatch: (symbols: string[]) => Promise<T[]>;
}

interface PendingBatchRequest<T> {
  symbols: string[];
  priority: Priority;
  resolve: (result: { items: Map<string, T>; coalesced: boolean }) => void;
  reject: (err: unknown) => void;
}

/**
 * Collects concurrent per-symbol requests arriving within a short window (e.g. 40ms),
 * merges and deduplicates symbols, chunks into slices of <= 500, and dispatches via
 * the priority rate limiter.
 */
export class SymbolBatcher<T> {
  private readonly windowMs: number;
  private readonly maxBatchSize: number;
  private readonly limiter: PriorityRateLimiter;
  private readonly label: string;
  private readonly keyOf: (item: T) => string;
  private readonly fetchBatch: (symbols: string[]) => Promise<T[]>;

  private pending: PendingBatchRequest<T>[] = [];
  private timer: ReturnType<typeof setTimeout> | null = null;

  constructor(options: SymbolBatcherOptions<T>) {
    this.windowMs = options.windowMs;
    this.maxBatchSize = options.maxBatchSize ?? 500;
    this.limiter = options.limiter;
    this.label = options.label;
    this.keyOf = options.keyOf;
    this.fetchBatch = options.fetchBatch;
  }

  request(symbols: string[], priority: Priority = 'high'): Promise<{ items: Map<string, T>; coalesced: boolean }> {
    return new Promise((resolve, reject) => {
      this.pending.push({ symbols, priority, resolve, reject });
      if (!this.timer) {
        this.timer = setTimeout(() => {
          this.timer = null;
          void this.flush();
        }, this.windowMs);
        this.timer.unref?.();
      }
    });
  }

  close(): void {
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    const err = new Error('SymbolBatcher closed');
    while (this.pending.length) {
      this.pending.shift()!.reject(err);
    }
  }

  private async flush(): Promise<void> {
    const waiters = this.pending.splice(0, this.pending.length);
    if (waiters.length === 0) return;

    const mergedSymbols: string[] = [];
    const seen = new Set<string>();
    let batchPriority: Priority = 'low';

    for (const waiter of waiters) {
      if (waiter.priority === 'high') batchPriority = 'high';
      for (const sym of waiter.symbols) {
        if (!seen.has(sym)) {
          seen.add(sym);
          mergedSymbols.push(sym);
        }
      }
    }

    const coalesced = waiters.length > 1;
    try {
      const mergedResult = new Map<string, T>();
      for (let i = 0; i < mergedSymbols.length; i += this.maxBatchSize) {
        const chunk = mergedSymbols.slice(i, i + this.maxBatchSize);
        const rows = await this.limiter.schedule(() => this.fetchBatch(chunk), {
          priority: batchPriority,
          label: this.label,
        });
        for (const row of rows) {
          mergedResult.set(this.keyOf(row), row);
        }
      }

      for (const waiter of waiters) {
        const subset = new Map<string, T>();
        for (const sym of waiter.symbols) {
          const item = mergedResult.get(sym);
          if (item !== undefined) subset.set(sym, item);
        }
        waiter.resolve({ items: subset, coalesced });
      }
    } catch (err) {
      for (const waiter of waiters) {
        waiter.reject(err);
      }
    }
  }
}
