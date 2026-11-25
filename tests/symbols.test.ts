import test from 'node:test';
import assert from 'node:assert/strict';
import {
  detectMarket,
  normalizeSymbol,
  normalizeSymbols,
  parseAdjustMode,
  parseCalcIndexes,
  parseDateParam,
  parseMarketParam,
  parseOptionalDatetimeParam,
  parsePeriod,
  parseSessionMode,
} from '../src/symbols.js';
import { HubError } from '../src/types.js';

test('normalizeSymbol supports US, HK (strips leading zeros), and 6-digit CN symbols', () => {
  assert.equal(normalizeSymbol(' aapl.us '), 'AAPL.US');
  assert.equal(normalizeSymbol('brk.b.us'), 'BRK.B.US');
  assert.equal(normalizeSymbol('00700.hk'), '700.HK');
  assert.equal(normalizeSymbol('09988.HK'), '9988.HK');
  assert.equal(normalizeSymbol('600519.sh'), '600519.SH');
  assert.equal(normalizeSymbol('000001.sz'), '000001.SZ');

  assert.throws(() => normalizeSymbol('AAPL'), HubError);
  assert.throws(() => normalizeSymbol('00000.HK'), HubError);
  assert.throws(() => normalizeSymbol('6005.SH'), HubError);
  assert.throws(() => normalizeSymbol('BTCUSD.HAS'), HubError);
});

test('normalizeSymbols deduplicates preserving order and enforces limits', () => {
  assert.deepEqual(
    normalizeSymbols('00700.HK, aapl.us, 700.hk, 600519.sh'),
    ['700.HK', 'AAPL.US', '600519.SH'],
  );
  assert.throws(() => normalizeSymbols('   '), HubError);
  assert.throws(() => normalizeSymbols(['AAPL.US', 'NVDA.US', 'TSLA.US'], 2), HubError);
});

test('detectMarket and session/period/adjust/date parsers work across US/HK/CN', () => {
  assert.equal(detectMarket('AAPL.US'), 'US');
  assert.equal(detectMarket('700.HK'), 'HK');
  assert.equal(detectMarket('600519.SH'), 'CN');
  assert.equal(detectMarket('000001.SZ'), 'CN');

  assert.equal(parsePeriod('1m'), '1m');
  assert.equal(parsePeriod('Min_60'), '1h');
  assert.equal(parsePeriod('1M'), '1M');
  assert.equal(parsePeriod('day'), '1d');
  assert.throws(() => parsePeriod('99m'), HubError);

  assert.equal(parseSessionMode(undefined, 'US'), 'all');
  assert.equal(parseSessionMode(undefined, 'HK'), 'intraday');
  assert.equal(parseSessionMode(undefined, 'CN'), 'intraday');
  assert.equal(parseSessionMode('all', 'HK'), 'intraday');
  assert.equal(parseSessionMode('intraday', 'US'), 'intraday');

  assert.equal(parseAdjustMode(undefined), 'none');
  assert.equal(parseAdjustMode('forward'), 'forward');
  assert.throws(() => parseAdjustMode('backward'), HubError);

  assert.equal(parseMarketParam('hk'), 'HK');
  assert.equal(parseDateParam('2026-11-25', 'begin'), '2026-11-25');
  assert.throws(() => parseDateParam('2026-02-30', 'begin'), HubError);
  assert.equal(parseOptionalDatetimeParam('2026-11-25 09:30:00', 'datetime'), '2026-11-25T09:30:00');
  assert.deepEqual(parseCalcIndexes('last_done,pe_ttm_ratio,last_done'), ['last_done', 'pe_ttm_ratio']);
});
