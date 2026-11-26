package hub

import (
	"cmp"
	"math"
	"slices"
	"strings"
	"sync"
	"time"
	_ "time/tzdata" // Embed IANA timezone data for CGO_ENABLED=0 static binaries.
)

const maxCandlestickAggBars = 1000

type sessionSpan struct {
	startSec   int
	endSec     int
	inclusive  bool
	timeoutSec int
}

func newSessionSpan(startH, startM, startS, endH, endM, endS int) sessionSpan {
	return sessionSpan{
		startSec: startH*3600 + startM*60 + startS,
		endSec:   endH*3600 + endM*60 + endS,
	}
}

func (s sessionSpan) withTimeoutMinutes(m int) sessionSpan {
	s.timeoutSec = m * 60
	return s
}

func (s sessionSpan) withInclusive() sessionSpan {
	s.inclusive = true
	return s
}

type marketSchedule struct {
	location          *time.Location
	tradeSessions     map[TradeSessionName][]sessionSpan
	halfTradeSessions map[TradeSessionName][]sessionSpan
	lotSize           int64
}

func mustLoadTZ(name string) *time.Location {
	loc, err := time.LoadLocation(name)
	if err != nil {
		panic("longbridge-hub: load timezone " + name + ": " + err.Error())
	}
	return loc
}

var (
	tzNewYork  = mustLoadTZ("America/New_York")
	tzHongKong = mustLoadTZ("Asia/Hong_Kong")
	tzShanghai = mustLoadTZ("Asia/Shanghai")

	schedUS = marketSchedule{
		location: tzNewYork,
		tradeSessions: map[TradeSessionName][]sessionSpan{
			TradeSessionIntraday: {newSessionSpan(9, 30, 0, 16, 0, 0)},
			TradeSessionPre:      {newSessionSpan(4, 0, 0, 9, 30, 0)},
			TradeSessionPost:     {newSessionSpan(16, 0, 0, 20, 0, 0)},
			TradeSessionOvernight: {
				newSessionSpan(0, 0, 0, 4, 0, 0),
				newSessionSpan(20, 0, 0, 23, 59, 59).withInclusive(),
			},
		},
		halfTradeSessions: map[TradeSessionName][]sessionSpan{
			TradeSessionIntraday: {newSessionSpan(9, 30, 0, 13, 0, 0)},
			TradeSessionPre:      {newSessionSpan(4, 0, 0, 9, 30, 0)},
			TradeSessionPost:     {newSessionSpan(13, 0, 0, 17, 0, 0)},
			TradeSessionOvernight: {
				newSessionSpan(0, 0, 0, 4, 0, 0),
				newSessionSpan(20, 0, 0, 23, 59, 59).withInclusive(),
			},
		},
		lotSize: 1,
	}

	schedUSOption = marketSchedule{
		location: tzNewYork,
		tradeSessions: map[TradeSessionName][]sessionSpan{
			TradeSessionIntraday: {newSessionSpan(9, 30, 0, 16, 15, 0)},
		},
		halfTradeSessions: map[TradeSessionName][]sessionSpan{
			TradeSessionIntraday: {newSessionSpan(9, 30, 0, 13, 15, 0)},
		},
		lotSize: 1,
	}

	schedUSVIX = marketSchedule{
		location: tzNewYork,
		tradeSessions: map[TradeSessionName][]sessionSpan{
			TradeSessionIntraday: {
				newSessionSpan(3, 15, 0, 9, 25, 0),
				newSessionSpan(9, 30, 0, 16, 15, 0),
			},
		},
		halfTradeSessions: map[TradeSessionName][]sessionSpan{
			TradeSessionIntraday: {
				newSessionSpan(3, 15, 0, 9, 25, 0),
				newSessionSpan(9, 30, 0, 13, 15, 0),
			},
		},
		lotSize: 1,
	}

	schedHK = marketSchedule{
		location: tzHongKong,
		tradeSessions: map[TradeSessionName][]sessionSpan{
			TradeSessionIntraday: {
				newSessionSpan(9, 30, 0, 12, 0, 0),
				newSessionSpan(13, 0, 0, 16, 0, 0).withTimeoutMinutes(10),
			},
		},
		halfTradeSessions: map[TradeSessionName][]sessionSpan{
			TradeSessionIntraday: {
				newSessionSpan(9, 30, 0, 12, 0, 0).withTimeoutMinutes(10),
			},
		},
		lotSize: 1,
	}

	schedCN = marketSchedule{
		location: tzShanghai,
		tradeSessions: map[TradeSessionName][]sessionSpan{
			TradeSessionIntraday: {
				newSessionSpan(9, 30, 0, 11, 30, 0),
				newSessionSpan(13, 0, 0, 15, 0, 0).withTimeoutMinutes(10),
			},
		},
		halfTradeSessions: map[TradeSessionName][]sessionSpan{},
		lotSize:           100,
	}
)

func scheduleFor(market MarketCode, board string) (marketSchedule, bool) {
	canonicalBoard := canonicalSecurityBoard(board)
	switch market {
	case MarketUS:
		switch canonicalBoard {
		case "USOptionS":
			return schedUSOption, true
		case "VIXIndex":
			return schedUSVIX, true
		default:
			return schedUS, true
		}
	case MarketHK:
		return schedHK, true
	case MarketCN:
		return schedCN, true
	default:
		return marketSchedule{}, false
	}
}

var boardNumericNames = map[string]string{
	"0":  "Unknown",
	"1":  "USMain",
	"2":  "USPink",
	"3":  "USDJI",
	"4":  "USNSDQ",
	"5":  "USSector",
	"6":  "USOption",
	"7":  "USOptionS",
	"8":  "HKEquity",
	"9":  "HKPreIPO",
	"10": "HKWarrant",
	"11": "HKHS",
	"12": "HKSector",
	"13": "SHMainConnect",
	"14": "SHMainNonConnect",
	"15": "SHSTAR",
	"16": "CNIX",
	"17": "CNSector",
	"18": "SZMainConnect",
	"19": "SZMainNonConnect",
	"20": "SZGEMConnect",
	"21": "SZGEMNonConnect",
	"22": "SGMain",
	"23": "STI",
	"24": "SGSector",
	"25": "SPXIndex",
	"26": "VIXIndex",
}

func canonicalSecurityBoard(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if name, ok := boardNumericNames[trimmed]; ok {
		return name
	}
	return trimmed
}

func isIndexBoard(board string) bool {
	switch canonicalSecurityBoard(board) {
	case "USDJI", "USNSDQ", "USSector", "HKHS", "HKSector", "CNIX", "CNSector", "STI", "SGSector", "SPXIndex", "VIXIndex":
		return true
	default:
		return false
	}
}

func periodMinutes(period PeriodKey) int {
	switch period {
	case Period1m:
		return 1
	case Period2m:
		return 2
	case Period3m:
		return 3
	case Period5m:
		return 5
	case Period10m:
		return 10
	case Period15m:
		return 15
	case Period20m:
		return 20
	case Period30m:
		return 30
	case Period45m:
		return 45
	case Period1h:
		return 60
	case Period2h:
		return 120
	case Period3h:
		return 180
	case Period4h:
		return 240
	default:
		return 0
	}
}

func isMinutePeriod(period PeriodKey) bool {
	return periodMinutes(period) > 0
}

type findSessionKind uint8

const (
	sessionBeforeFirst findSessionKind = iota
	sessionBetween
	sessionAfter
)

func findSession(spans []sessionSpan, secOfDay int) (findSessionKind, int) {
	for idx, span := range spans {
		if !span.inclusive {
			if secOfDay < span.startSec {
				if idx == 0 {
					return sessionBeforeFirst, 0
				}
				return sessionAfter, idx - 1
			}
			if secOfDay < span.endSec {
				return sessionBetween, idx
			}
		} else {
			if secOfDay < span.startSec {
				if idx == 0 {
					return sessionBeforeFirst, 0
				}
				return sessionAfter, idx - 1
			}
			if secOfDay <= span.endSec {
				return sessionBetween, idx
			}
		}
	}
	return sessionAfter, len(spans) - 1
}

// CandlestickTime maps an incoming tick/trade unix timestamp into its canonical bar start time.
func CandlestickTime(market MarketCode, board string, ts TradeSessionName, halfDays map[string]struct{}, period PeriodKey, unixSec int64) (int64, bool) {
	if ts != TradeSessionIntraday && !isMinutePeriod(period) {
		return 0, false
	}
	sched, ok := scheduleFor(market, board)
	if !ok {
		return 0, false
	}
	t := time.Unix(unixSec, 0).In(sched.location)
	dateKey := t.Format("2006-01-02")
	_, isHalf := halfDays[dateKey]
	var spans []sessionSpan
	if !isHalf {
		spans = sched.tradeSessions[ts]
	} else {
		spans = sched.halfTradeSessions[ts]
	}
	if len(spans) == 0 {
		return 0, false
	}

	secOfDay := t.Hour()*3600 + t.Minute()*60 + t.Second()
	kind, idx := findSession(spans, secOfDay)
	var effectiveSec int
	switch kind {
	case sessionBeforeFirst:
		return 0, false
	case sessionBetween:
		effectiveSec = secOfDay
	case sessionAfter:
		span := spans[idx]
		if secOfDay >= span.endSec+span.timeoutSec {
			return 0, false
		}
		effectiveSec = span.endSec
	}

	dayMidnight := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, sched.location)
	switch period {
	case Period1m:
		return dayMidnight.Add(time.Duration(effectiveSec/60) * time.Minute).Unix(), true
	case Period2m, Period3m, Period5m, Period10m, Period15m, Period20m, Period30m, Period45m, Period1h, Period2h, Period3h, Period4h:
		mins := periodMinutes(period)
		startMin := spans[idx].startSec / 60
		curMin := effectiveSec / 60
		offsetMin := ((curMin - startMin) / mins) * mins
		return dayMidnight.Add(time.Duration(startMin+offsetMin) * time.Minute).Unix(), true
	case Period1d:
		return dayMidnight.Unix(), true
	case Period1w:
		wd := int(t.Weekday())
		if wd == 0 {
			wd = 7
		}
		mon := dayMidnight.AddDate(0, 0, -(wd - 1))
		return time.Date(mon.Year(), mon.Month(), mon.Day(), 0, 0, 0, 0, sched.location).Unix(), true
	case Period1M:
		return time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, sched.location).Unix(), true
	case Period1Q:
		qMonth := time.Month(((int(t.Month())-1)/3)*3 + 1)
		return time.Date(t.Year(), qMonth, 1, 0, 0, 0, 0, sched.location).Unix(), true
	case Period1y:
		return time.Date(t.Year(), time.January, 1, 0, 0, 0, 0, sched.location).Unix(), true
	default:
		return 0, false
	}
}

type candleMergeType uint8

const (
	mergeNone candleMergeType = iota
	mergeTrade
	mergeQuoteDay
	mergeQuote
)

func candlestickMergeType(board string, ts TradeSessionName, period PeriodKey) candleMergeType {
	if ts != TradeSessionIntraday && !isMinutePeriod(period) {
		return mergeNone
	}
	if isIndexBoard(board) {
		if period == Period1d && ts == TradeSessionIntraday {
			return mergeQuoteDay
		}
		return mergeQuote
	}
	if period == Period1d && ts == TradeSessionIntraday {
		return mergeQuoteDay
	}
	return mergeTrade
}

type tradeUpdateMask uint8

const (
	updatePrice  tradeUpdateMask = 1 << 0
	updateVolume tradeUpdateMask = 1 << 1
	updateAll                    = updatePrice | updateVolume
)

func tradeUpdateFields(market MarketCode, board string, ts TradeSessionName, tradeType string) tradeUpdateMask {
	switch market {
	case MarketHK:
		switch tradeType {
		case "", "U":
			return updateAll
		case "D", "M", "P", "X", "Y":
			return updateVolume
		default:
			return 0
		}
	case MarketUS:
		switch tradeType {
		case "", "A", "B", "D", "E", "F", "K", "S", "X", "1":
			return updateAll
		case "C", "G", "H", "V", "W":
			return updateVolume
		case "I":
			b := canonicalSecurityBoard(board)
			if b == "USOption" || b == "USOptionS" || ts == TradeSessionPre || ts == TradeSessionPost {
				return updateAll
			}
			return updateVolume
		case "P", "M":
			return 0
		default:
			return 0
		}
	case MarketCN:
		return updateAll
	default:
		return 0
	}
}

type candleTail struct {
	index       int
	candle      NormalizedCandlestick
	openUpdated bool
}

type candleSeriesState struct {
	symbol      string
	market      MarketCode
	period      PeriodKey
	sessionMode SessionMode
	board       string
	bars        []NormalizedCandlestick
	tails       map[TradeSessionName]*candleTail
}

func newCandleSeriesState(symbol string, market MarketCode, period PeriodKey, sessionMode SessionMode, board string, initial []NormalizedCandlestick) *candleSeriesState {
	bars := slices.Clone(initial)
	slices.SortFunc(bars, func(a, b NormalizedCandlestick) int {
		return cmp.Compare(a.Time, b.Time)
	})
	if len(bars) > maxCandlestickAggBars {
		bars = slices.Clone(bars[len(bars)-maxCandlestickAggBars:])
	}
	tails := make(map[TradeSessionName]*candleTail)
	for i, bar := range bars {
		tails[bar.Session] = &candleTail{
			index:       i,
			candle:      bar,
			openUpdated: true,
		}
	}
	return &candleSeriesState{
		symbol:      symbol,
		market:      market,
		period:      period,
		sessionMode: sessionMode,
		board:       board,
		bars:        bars,
		tails:       tails,
	}
}

func (s *candleSeriesState) sessionAllowed(ts TradeSessionName) bool {
	if s.sessionMode == SessionAll {
		return true
	}
	return ts == TradeSessionIntraday
}

func (s *candleSeriesState) insertByTime(c NormalizedCandlestick) int {
	idx, found := slices.BinarySearchFunc(s.bars, c.Time, func(bar NormalizedCandlestick, target int64) int {
		return cmp.Compare(bar.Time, target)
	})
	if found {
		s.bars[idx] = c
		return idx
	}
	s.bars = slices.Insert(s.bars, idx, c)
	return idx
}

func (s *candleSeriesState) trim() {
	if len(s.bars) <= maxCandlestickAggBars*2 {
		return
	}
	removeCount := len(s.bars) - maxCandlestickAggBars
	for ts, tail := range s.tails {
		if tail.index >= removeCount {
			tail.index -= removeCount
		} else {
			delete(s.tails, ts)
		}
	}
	s.bars = slices.Clone(s.bars[removeCount:])
}

func (s *candleSeriesState) applyTrade(halfDays map[string]struct{}, pushMode string, trade NormalizedTrade) []NormalizedPushCandlestick {
	if candlestickMergeType(s.board, trade.TradeSession, s.period) != mergeTrade {
		return nil
	}
	fields := tradeUpdateFields(s.market, s.board, trade.TradeSession, trade.TradeType)
	if fields == 0 {
		return nil
	}
	sched, ok := scheduleFor(s.market, s.board)
	if !ok {
		return nil
	}
	turnoverDelta := trade.Price * float64(trade.Volume*sched.lotSize)
	return s.mergeTick(halfDays, pushMode, trade.TradeSession, trade.Time, trade.Price, trade.Volume, turnoverDelta, fields)
}

func (s *candleSeriesState) applyQuote(halfDays map[string]struct{}, pushMode string, q NormalizedPushQuote) []NormalizedPushCandlestick {
	mt := candlestickMergeType(s.board, q.TradeSession, s.period)
	switch mt {
	case mergeQuoteDay:
		return s.mergeQuoteDay(pushMode, q)
	case mergeQuote:
		if q.LastDone == nil {
			return nil
		}
		turnoverDelta := 0.0
		if q.CurrentTurnover != nil {
			turnoverDelta = *q.CurrentTurnover
		}
		return s.mergeTick(halfDays, pushMode, q.TradeSession, q.Time, *q.LastDone, q.CurrentVolume, turnoverDelta, updateAll)
	default:
		return nil
	}
}

func (s *candleSeriesState) mergeQuoteDay(pushMode string, q NormalizedPushQuote) []NormalizedPushCandlestick {
	if q.TradeSession != TradeSessionIntraday || q.LastDone == nil {
		return nil
	}
	sched, ok := scheduleFor(s.market, s.board)
	if !ok {
		return nil
	}
	local := time.Unix(q.Time, 0).In(sched.location)
	barTime := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, sched.location).Unix()
	openVal := *q.LastDone
	if q.Open != nil {
		openVal = *q.Open
	}
	highVal := *q.LastDone
	if q.High != nil {
		highVal = *q.High
	}
	lowVal := *q.LastDone
	if q.Low != nil {
		lowVal = *q.Low
	}
	var turnoverPtr *float64
	if q.Turnover != nil {
		turnoverPtr = new(math.Round(*q.Turnover*1e6) / 1e6)
	}
	bar := NormalizedCandlestick{
		Time:      barTime,
		Timestamp: unixToISOUTC(barTime),
		Open:      openVal,
		High:      highVal,
		Low:       lowVal,
		Close:     *q.LastDone,
		Volume:    q.Volume,
		Turnover:  turnoverPtr,
		Session:   q.TradeSession,
	}

	tail := s.tails[q.TradeSession]
	if tail != nil && barTime == tail.candle.Time {
		s.bars[tail.index] = bar
		tail.candle = bar
		tail.openUpdated = true
		if pushMode == "realtime" && s.sessionAllowed(q.TradeSession) {
			return []NormalizedPushCandlestick{{
				Symbol:      s.symbol,
				Market:      s.market,
				Period:      s.period,
				IsConfirmed: false,
				Candlestick: bar,
			}}
		}
		return nil
	}
	if tail == nil || barTime > tail.candle.Time {
		var confirmed *NormalizedCandlestick
		if tail != nil {
			prev := tail.candle
			confirmed = &prev
		}
		return s.appendNewBar(pushMode, q.TradeSession, bar, true, confirmed)
	}
	return nil
}

func (s *candleSeriesState) mergeTick(
	halfDays map[string]struct{},
	pushMode string,
	ts TradeSessionName,
	tickTime int64,
	price float64,
	volume int64,
	turnoverDelta float64,
	fields tradeUpdateMask,
) []NormalizedPushCandlestick {
	barTime, ok := CandlestickTime(s.market, s.board, ts, halfDays, s.period, tickTime)
	if !ok {
		return nil
	}

	tail := s.tails[ts]
	if tail != nil && barTime == tail.candle.Time {
		bar := tail.candle
		if fields&updatePrice != 0 {
			if !tail.openUpdated {
				bar.Open = price
				tail.openUpdated = true
			}
			if price > bar.High {
				bar.High = price
			}
			if price < bar.Low || bar.Low == 0 {
				bar.Low = price
			}
			bar.Close = price
		}
		if fields&updateVolume != 0 {
			bar.Volume += volume
			var prevTurn float64
			if bar.Turnover != nil {
				prevTurn = *bar.Turnover
			}
			bar.Turnover = new(prevTurn + turnoverDelta)
		}
		s.bars[tail.index] = bar
		tail.candle = bar
		if pushMode == "realtime" && s.sessionAllowed(ts) {
			return []NormalizedPushCandlestick{{
				Symbol:      s.symbol,
				Market:      s.market,
				Period:      s.period,
				IsConfirmed: false,
				Candlestick: bar,
			}}
		}
		return nil
	}

	if tail == nil {
		if fields&updatePrice == 0 {
			return nil
		}
		bar := NormalizedCandlestick{
			Time:      barTime,
			Timestamp: unixToISOUTC(barTime),
			Open:      price,
			High:      price,
			Low:       price,
			Close:     price,
			Volume:    volume,
			Turnover:  new(turnoverDelta),
			Session:   ts,
		}
		return s.appendNewBar(pushMode, ts, bar, true, nil)
	}

	if barTime > tail.candle.Time {
		prev := tail.candle
		bar := NormalizedCandlestick{
			Time:      barTime,
			Timestamp: unixToISOUTC(barTime),
			Open:      prev.Close,
			High:      prev.Close,
			Low:       prev.Close,
			Close:     prev.Close,
			Volume:    0,
			Turnover:  new(0.0),
			Session:   ts,
		}
		openUpdated := false
		if fields&updatePrice != 0 {
			bar.Open = price
			bar.High = price
			bar.Low = price
			bar.Close = price
			openUpdated = true
		}
		if fields&updateVolume != 0 {
			bar.Volume = volume
			bar.Turnover = new(turnoverDelta)
		}
		return s.appendNewBar(pushMode, ts, bar, openUpdated, &prev)
	}

	return nil
}

func (s *candleSeriesState) appendNewBar(
	pushMode string,
	ts TradeSessionName,
	newBar NormalizedCandlestick,
	openUpdated bool,
	confirmed *NormalizedCandlestick,
) []NormalizedPushCandlestick {
	var insertIdx int
	if tail, ok := s.tails[ts]; ok {
		insertIdx = tail.index + 1
		s.bars = slices.Insert(s.bars, insertIdx, newBar)
		tail.index = insertIdx
		tail.candle = newBar
		tail.openUpdated = openUpdated
	} else {
		insertIdx = s.insertByTime(newBar)
		s.tails[ts] = &candleTail{
			index:       insertIdx,
			candle:      newBar,
			openUpdated: openUpdated,
		}
	}
	for sessionKey, t := range s.tails {
		if sessionKey != ts && t.index >= insertIdx {
			t.index++
		}
	}
	s.trim()

	if !s.sessionAllowed(ts) {
		return nil
	}

	var events []NormalizedPushCandlestick
	if confirmed != nil {
		events = append(events, NormalizedPushCandlestick{
			Symbol:      s.symbol,
			Market:      s.market,
			Period:      s.period,
			IsConfirmed: true,
			Candlestick: *confirmed,
		})
	}
	if pushMode == "realtime" {
		events = append(events, NormalizedPushCandlestick{
			Symbol:      s.symbol,
			Market:      s.market,
			Period:      s.period,
			IsConfirmed: false,
			Candlestick: newBar,
		})
	}
	return events
}

// candlestickAggregator synthesizes real-time push candlesticks across subscribed (symbol, period) series
// using live trades and quote updates, matching Longbridge Rust SDK's store semantics.
type candlestickAggregator struct {
	mu       sync.Mutex
	pushMode string
	boards   map[string]string
	halfDays map[MarketCode]map[string]struct{}
	series   map[string]map[PeriodKey]*candleSeriesState
}

func newCandlestickAggregator(pushMode string) *candlestickAggregator {
	if pushMode != "confirmed" {
		pushMode = "realtime"
	}
	return &candlestickAggregator{
		pushMode: pushMode,
		boards:   make(map[string]string),
		halfDays: make(map[MarketCode]map[string]struct{}),
		series:   make(map[string]map[PeriodKey]*candleSeriesState),
	}
}

func (a *candlestickAggregator) setBoard(symbol, board string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.boards[symbol] = board
}

func (a *candlestickAggregator) getBoard(symbol string) (string, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	b, ok := a.boards[symbol]
	return b, ok && b != ""
}

func (a *candlestickAggregator) setHalfDays(market MarketCode, days []string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	set := make(map[string]struct{}, len(days))
	for _, d := range days {
		set[d] = struct{}{}
	}
	a.halfDays[market] = set
}

func (a *candlestickAggregator) hasHalfDays(market MarketCode) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, ok := a.halfDays[market]
	return ok
}

func (a *candlestickAggregator) subscribeSeries(symbol string, market MarketCode, period PeriodKey, session SessionMode, board string, initial []NormalizedCandlestick) []NormalizedCandlestick {
	a.mu.Lock()
	defer a.mu.Unlock()

	if board != "" {
		a.boards[symbol] = board
	}
	byPeriod, ok := a.series[symbol]
	if !ok {
		byPeriod = make(map[PeriodKey]*candleSeriesState)
		a.series[symbol] = byPeriod
	}
	st := newCandleSeriesState(symbol, market, period, session, a.boards[symbol], initial)
	byPeriod[period] = st
	return slices.Clone(st.bars)
}

func (a *candlestickAggregator) unsubscribeSeries(symbol string, period PeriodKey) (stillNeedsBacking bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	byPeriod, ok := a.series[symbol]
	if !ok {
		return false
	}
	delete(byPeriod, period)
	if len(byPeriod) == 0 {
		delete(a.series, symbol)
		return false
	}
	return true
}

func (a *candlestickAggregator) hasSymbol(symbol string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.series[symbol]) > 0
}

func (a *candlestickAggregator) backingSymbols() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]string, 0, len(a.series))
	for sym, periods := range a.series {
		if len(periods) > 0 {
			out = append(out, sym)
		}
	}
	return out
}

func (a *candlestickAggregator) onQuote(q NormalizedPushQuote) []NormalizedPushCandlestick {
	a.mu.Lock()
	defer a.mu.Unlock()
	byPeriod := a.series[q.Symbol]
	if len(byPeriod) == 0 {
		return nil
	}
	half := a.halfDays[q.Market]
	var out []NormalizedPushCandlestick
	for _, st := range byPeriod {
		out = append(out, st.applyQuote(half, a.pushMode, q)...)
	}
	return out
}

func (a *candlestickAggregator) onTrades(symbol string, market MarketCode, trades []NormalizedTrade) []NormalizedPushCandlestick {
	a.mu.Lock()
	defer a.mu.Unlock()
	byPeriod := a.series[symbol]
	if len(byPeriod) == 0 {
		return nil
	}
	half := a.halfDays[market]
	var out []NormalizedPushCandlestick
	for _, trade := range trades {
		for _, st := range byPeriod {
			out = append(out, st.applyTrade(half, a.pushMode, trade)...)
		}
	}
	return out
}
