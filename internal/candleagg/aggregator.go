package candleagg

import "time"

// Aggregator is the V2 production aggregation core, isolated from the V2
// gateway and SDK. It holds volatile display state only. The caller owns
// provider subscription, calendar refresh, seed, repair and stream lifetime.
// V2 local finality is not provider-history verification.
type Aggregator struct {
	core *candlestickAggregator
}

func New() *Aggregator {
	return &Aggregator{core: newCandlestickAggregator("realtime")}
}

func (a *Aggregator) SetCalendar(market MarketCode, from, to string, tradingDays, halfDays []string, fetchedAt time.Time, ttl time.Duration) {
	a.core.setCalendar(market, from, to, tradingDays, halfDays, fetchedAt, ttl)
}

func (a *Aggregator) SetOvernightSynthesis(enabled bool) {
	a.core.setOvernightSynthesis(enabled)
}

// Subscribe replaces the existing symbol/period series. The owner must
// deduplicate identical keys and isolate incompatible session/seed policies.
func (a *Aggregator) Subscribe(symbol string, market MarketCode, period PeriodKey, session SessionMode, board string, initial []NormalizedCandlestick) []NormalizedCandlestick {
	return a.core.subscribeSeries(symbol, market, period, session, board, initial)
}

func (a *Aggregator) Unsubscribe(symbol string, period PeriodKey) bool {
	return a.core.unsubscribeSeries(symbol, period)
}

func (a *Aggregator) CalendarSkipReason(market MarketCode, session TradeSessionName, eventTime, now time.Time) string {
	return a.core.CalendarSkipReason(market, session, eventTime, now)
}

// Bucket uses the installed half-day calendar when checking a session label.
func (a *Aggregator) Bucket(market MarketCode, board string, session TradeSessionName, period PeriodKey, unixSec int64) (int64, bool) {
	a.core.mu.Lock()
	defer a.core.mu.Unlock()
	return CandlestickTime(market, board, session, a.core.halfDays[market], period, unixSec)
}

// ResolveSession preserves the V2 correction for overnight mis-tagged trades.
func (a *Aggregator) ResolveSession(market MarketCode, board string, session TradeSessionName, unixSec int64) TradeSessionName {
	a.core.mu.Lock()
	defer a.core.mu.Unlock()
	return a.core.resolveSessionLocked(market, board, session, unixSec)
}

// CloseAt uses the same half-day and session-clipping rule as FinalizeDue.
func (a *Aggregator) CloseAt(market MarketCode, board string, period PeriodKey, session TradeSessionName, open int64) (time.Time, bool) {
	a.core.mu.Lock()
	defer a.core.mu.Unlock()
	st := &candleSeriesState{market: market, board: board, period: period}
	return candleCloseAt(st, NormalizedCandlestick{Time: open, Session: session}, a.core.halfDays[market])
}

func (a *Aggregator) OnTrades(symbol string, market MarketCode, trades []NormalizedTrade) []NormalizedPushCandlestick {
	return a.core.onTrades(symbol, market, trades)
}

func (a *Aggregator) OnQuote(q NormalizedPushQuote) []NormalizedPushCandlestick {
	return a.core.onQuote(q)
}

func (a *Aggregator) FinalizeDue(now time.Time) []NormalizedPushCandlestick {
	return a.core.FinalizeDue(now)
}

func (a *Aggregator) InvalidateSymbol(symbol, reason string, until int64) []NormalizedPushCandlestick {
	return a.core.InvalidateSymbolWithReason(symbol, reason, until)
}

func (a *Aggregator) InvalidateAll(reason string, until int64) []NormalizedPushCandlestick {
	return a.core.InvalidateAllWithReason(reason, until)
}

func unixToISOUTC(sec int64) string {
	return time.Unix(sec, 0).UTC().Format("2006-01-02T15:04:05.000Z")
}

func nowISOUTC() string {
	return time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
}

// IsIndexBoard exposes the original V2 quote-driven board classifier.
func IsIndexBoard(board string) bool { return isIndexBoard(board) }

// DailyCloseAt returns the end of the last regular span, including its
// exchange-defined closing-auction timeout, using the installed calendar.
func (a *Aggregator) DailyCloseAt(market MarketCode, board string, open int64) (time.Time, bool) {
	a.core.mu.Lock()
	defer a.core.mu.Unlock()
	sched, ok := scheduleFor(market, board)
	if !ok {
		return time.Time{}, false
	}
	at := time.Unix(open, 0).In(sched.location)
	_, half := a.core.halfDays[market][at.Format("2006-01-02")]
	spans := sessionSpansFor(sched, market, TradeSessionIntraday, half, at)
	if len(spans) == 0 {
		return time.Time{}, false
	}
	last := spans[len(spans)-1]
	midnight := time.Date(at.Year(), at.Month(), at.Day(), 0, 0, 0, 0, sched.location)
	return midnight.Add(time.Duration(last.endSec+last.timeoutSec) * time.Second), true
}

// DesktopBoardSupported is the conservative subset of the V2 board table
// with a known regular session schedule. Reject mismatched market/board.
func DesktopBoardSupported(market MarketCode, raw string) bool {
	board := canonicalSecurityBoard(raw)
	switch market {
	case MarketUS:
		switch board {
		case "USMain", "USDJI", "USNSDQ", "USSector", "SPXIndex", "VIXIndex":
			return true
		}
	case MarketHK:
		switch board {
		case "HKEquity", "HKHS", "HKSector":
			return true
		}
	case MarketCN:
		switch board {
		case "SHMainConnect", "SHMainNonConnect", "SHSTAR", "SZMainConnect", "SZMainNonConnect", "SZGEMConnect", "SZGEMNonConnect", "CNIX", "CNSector":
			return true
		}
	}
	return false
}
