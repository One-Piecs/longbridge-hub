import test from 'node:test';
import assert from 'node:assert/strict';
import { PriorityRateLimiter } from '../src/rate-limiter.js';
import { HubError } from '../src/types.js';

test('PriorityRateLimiter executes high-priority tasks before low-priority and enforces concurrency', async () => {
  const limiter = new PriorityRateLimiter({
    ratePerSec: 100,
    burst: 10,
    maxConcurrent: 1,
    maxQueueSize: 20,
  });

  const order: string[] = [];
  let active = 0;
  let maxSeen = 0;

  let releaseFirst!: () => void;
  const firstGate = new Promise<void>((resolve) => {
    releaseFirst = resolve;
  });

  const p1 = limiter.schedule(async () => {
    active += 1;
    maxSeen = Math.max(maxSeen, active);
    await firstGate;
    order.push('first');
    active -= 1;
  }, { priority: 'low' });

  const p2 = limiter.schedule(async () => {
    active += 1;
    maxSeen = Math.max(maxSeen, active);
    order.push('low-1');
    active -= 1;
  }, { priority: 'low' });

  const p3 = limiter.schedule(async () => {
    active += 1;
    maxSeen = Math.max(maxSeen, active);
    order.push('high-1');
    active -= 1;
  }, { priority: 'high' });

  releaseFirst();
  await Promise.all([p1, p2, p3]);

  assert.equal(maxSeen, 1);
  assert.deepEqual(order, ['first', 'high-1', 'low-1']);
  limiter.close();
});

test('PriorityRateLimiter rejects with 429 when queue overflows and backs off on 301606', async () => {
  let fakeNow = 10_000;
  const limiter = new PriorityRateLimiter({
    ratePerSec: 100,
    burst: 10,
    maxConcurrent: 1,
    maxQueueSize: 1,
    now: () => fakeNow,
  });

  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });

  const running = limiter.schedule(() => gate);
  const queued = limiter.schedule(async () => {
    throw new HubError(429, 'UPSTREAM_RATE_LIMITED', '301606 rate limit', 301606);
  });

  await assert.rejects(
    limiter.schedule(async () => 'overflow'),
    (err: unknown) => err instanceof HubError && err.status === 429 && err.code === 'HUB_QUEUE_FULL',
  );

  release();
  await running;
  await assert.rejects(queued, (err: unknown) => err instanceof HubError && err.upstreamCode === 301606);

  const stats = limiter.stats();
  assert.equal(stats.totalRateLimited, 1);
  assert.ok(stats.backoffUntil > fakeNow);
  limiter.close();
});
