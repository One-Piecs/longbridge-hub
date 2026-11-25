import test from 'node:test';
import assert from 'node:assert/strict';
import { Singleflight, SymbolBatcher } from '../src/coalescer.js';
import { PriorityRateLimiter } from '../src/rate-limiter.js';

test('Singleflight deduplicates concurrent calls with identical keys and cleans up afterwards', async () => {
  const sf = new Singleflight();
  let calls = 0;

  const task = async () => {
    calls += 1;
    await new Promise((r) => setTimeout(r, 20));
    return `res-${calls}`;
  };

  const [a, b, c] = await Promise.all([
    sf.run('k1', task),
    sf.run('k1', task),
    sf.run('k1', task),
  ]);

  assert.equal(calls, 1);
  assert.equal(a.value, 'res-1');
  assert.equal(b.value, 'res-1');
  assert.equal(c.value, 'res-1');
  assert.equal(a.coalesced, false);
  assert.equal(b.coalesced, true);
  assert.equal(c.coalesced, true);
  assert.equal(sf.pendingCount(), 0);

  const d = await sf.run('k1', task);
  assert.equal(calls, 2);
  assert.equal(d.coalesced, false);
});

test('SymbolBatcher merges concurrent requests into deduplicated batches and preserves caller slices', async () => {
  const limiter = new PriorityRateLimiter({
    ratePerSec: 100,
    burst: 10,
    maxConcurrent: 2,
    maxQueueSize: 50,
  });

  const fetchedBatches: string[][] = [];
  const batcher = new SymbolBatcher<{ symbol: string; price: number }>({
    windowMs: 25,
    maxBatchSize: 3,
    limiter,
    label: 'test-batch',
    keyOf: (item) => item.symbol,
    fetchBatch: async (symbols) => {
      fetchedBatches.push(symbols);
      return symbols.map((symbol, idx) => ({ symbol, price: 100 + idx }));
    },
  });

  const [r1, r2] = await Promise.all([
    batcher.request(['AAPL.US', '700.HK'], 'low'),
    batcher.request(['700.HK', '600519.SH', 'NVDA.US'], 'high'),
  ]);

  assert.equal(fetchedBatches.length, 2); // 4 unique symbols chunked by maxBatchSize=3 -> [3, 1]
  assert.deepEqual(fetchedBatches.flat(), ['AAPL.US', '700.HK', '600519.SH', 'NVDA.US']);
  assert.equal(r1.coalesced, true);
  assert.equal(r2.coalesced, true);
  assert.deepEqual([...r1.items.keys()], ['AAPL.US', '700.HK']);
  assert.deepEqual([...r2.items.keys()], ['700.HK', '600519.SH', 'NVDA.US']);

  batcher.close();
  limiter.close();
});
