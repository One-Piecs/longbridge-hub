package hub

import (
	"cmp"
	"crypto/sha256"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"
	_ "time/tzdata" // Embed IANA timezone data for CGO_ENABLED=0 static binaries.
)

const maxCandlestickAggBars = 1000
const maxCandleTradeFingerprints = 4096
const candleFinalizationGrace = 5 * time.Second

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

// US235Cutover is the first US trading day on which the exchange's global session
// (21:00-04:00 ET with a 20:00-21:00 maintenance pause) applies. Until then the
// legacy 16-hour day stands and overnight is 20:00-04:00. The exchange announcement
// is authoritative: 2026-12-06.
//
// Verified against vendor history on 2026-12-07: the 20:00-21:00 ET hour carries only
// zero-volume placeholder bars (flat OHLC at the last post-session price), while real
// volume starts at 21:00 ET (2,973,113 on the first minute). So the pause hour is not
// tradable and must not be bucketed as a session minute.
const US235Cutover = "2026-12-06"

// usOvernightSpans returns the US overnight spans for one trading day. Before the
// cutover the session starts at 20:00 (legacy label), from the cutover at 21:00 with
// 20:00-21:00 reserved for maintenance.
func usOvernightSpans(local time.Time) []sessionSpan {
	if local.Format("2006-01-02") < US235Cutover {
		return []sessionSpan{
			newSessionSpan(0, 0, 0, 4, 0, 0),
			newSessionSpan(20, 0, 0, 23, 59, 59).withInclusive(),
		}
	}
	return []sessionSpan{
		newSessionSpan(0, 0, 0, 4, 0, 0),
		newSessionSpan(21, 0, 0, 23, 59, 59).withInclusive(),
	}
}

// SessionScheduleName reports which US session table a date belongs to, for health
// and for explaining why a bar did or did not appear.
func SessionScheduleName(local time.Time) string {
	if local.Format("2006-01-02") < US235Cutover {
		return "legacy-16h"
	}
	return "235"
}

// sessionSpansFor resolves the spans of one session on one day. US overnight is
// date-gated because the exchange schedule changes at US235Cutover.
func sessionSpansFor(sched marketSchedule, market MarketCode, ts TradeSessionName, isHalf bool, local time.Time) []sessionSpan {
	if market == MarketUS && ts == TradeSessionOvernight {
		return usOvernightSpans(local)
	}
	if isHalf {
		return sched.halfTradeSessions[ts]
	}
	return sched.tradeSessions[ts]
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
			// 23/5 trading from 2026-12-06 21:00 ET: the global session runs
			// 21:00-04:00 and 20:00-21:00 is a maintenance/settlement pause, not
			// part of any session.
			TradeSessionOvernight: {
				newSessionSpan(0, 0, 0, 4, 0, 0),
				newSessionSpan(21, 0, 0, 23, 59, 59).withInclusive(),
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
	spans := sessionSpansFor(sched, market, ts, isHalf, t)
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
	index          int
	candle         NormalizedCandlestick
	openUpdated    bool
	priceTimeKnown bool
	seedOpen bool // vendor opening price; tick cut is not available
	firstPriceTime int64
	lastPriceTime  int64
	trades         map[tradeFingerprint]struct{}
	// revisedTrades deduplicates late trades applied to an already-finalized
	// bar, so a replay cannot inflate Revision indefinitely.
	revisedTrades map[tradeFingerprint]struct{}
	finalized     bool
}

type tradeFingerprint struct {
	time      int64
	priceBits uint64
	volume    int64
	tradeType [32]byte
	direction [32]byte
}

type barRevisionKey struct {
	time    int64
	session TradeSessionName
}

type candleSeriesState struct {
	symbol      string
	market      MarketCode
	period      PeriodKey
	sessionMode SessionMode
	board       string
	bars        []NormalizedCandlestick
	tails       map[TradeSessionName]*candleTail
	// Display-only, bounded by trading sessions; never used for OHLCV.
	pricePreviews map[TradeSessionName]CandlePricePreview
	pending     []NormalizedCandlestick
	// barRevisionFingerprints deduplicates late trades applied to bars that are
	// no longer the tail. Those bars no longer carry tick-order state, so their
	// revisions are conservative and stay flagged ambiguous.
	barRevisionFingerprints map[barRevisionKey]map[tradeFingerprint]struct{}
	// Vendor-repaired closed rows cannot accept additive late trades: the
	// snapshot does not expose the set of trades already included in it.
	vendorSealed map[barRevisionKey]uint64
	// dirtyReason says why synthesis stopped, so health can attribute a dirty
	// series instead of only counting it.
	dirtyReason string
	dirty       bool
}

func newCandleSeriesState(symbol string, market MarketCode, period PeriodKey, sessionMode SessionMode, board string, initial []NormalizedCandlestick) *candleSeriesState {
	bars := slices.Clone(initial)
	slices.SortFunc(bars, compareCandleIdentity)
	if len(bars) > maxCandlestickAggBars {
		bars = slices.Clone(bars[len(bars)-maxCandlestickAggBars:])
	}
	tails := make(map[TradeSessionName]*candleTail)
	for i, bar := range bars {
		tails[bar.Session] = &candleTail{
			index:       i,
			candle:      bar,
			openUpdated: true,
			seedOpen: bar.Open > 0,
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

func compareCandleIdentity(a, b NormalizedCandlestick) int {
	if order := cmp.Compare(a.Time, b.Time); order != 0 {
		return order
	}
	return cmp.Compare(a.Session, b.Session)
}

func (s *candleSeriesState) insertByTime(c NormalizedCandlestick) (int, bool) {
	idx, found := slices.BinarySearchFunc(s.bars, c, compareCandleIdentity)
	if found {
		s.bars[idx] = c
		return idx, false
	}
	s.bars = slices.Insert(s.bars, idx, c)
	return idx, true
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
	for key := range s.vendorSealed {
		if key.time < s.bars[0].Time { delete(s.vendorSealed,key) }
	}
}

// A flat zero-volume seed can be a carry-forward placeholder. This is
// not evidence of an opening trade. Restrict the exception to an untouched
// provisional seed; vendor audit must still verify the eventual closed row.
func flatZeroVolumeCandle(b NormalizedCandlestick) bool {
	return b.Volume == 0 && b.Open > 0 && b.Open == b.High && b.Open == b.Low && b.Open == b.Close
}

func (s *candleSeriesState) applyTrade(halfDays map[string]struct{}, pushMode string, trade NormalizedTrade) []NormalizedPushCandlestick {
	if s.dirty {
		// The series crossed an interval it cannot verify; publishing anything
		// further would synthesize bars across that hole. Recovery is a fresh
		// subscribe after history reconciliation.
		return nil
	}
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
	barTime, ok := CandlestickTime(s.market, s.board, trade.TradeSession, halfDays, s.period, trade.Time)
	if !ok {
		return nil
	}
	if ev, sealed := s.sealedLate(barTime, trade.TradeSession); sealed {
		return ev
	}
	tail := s.tails[trade.TradeSession]
	if tail != nil && barTime < tail.candle.Time {
		return s.reviseEarlierBar(barTime, trade, fields)
	}
	fingerprint := tradeFingerprint{time: trade.Time, priceBits: math.Float64bits(trade.Price), volume: trade.Volume,
		tradeType: sha256.Sum256([]byte(trade.TradeType)), direction: sha256.Sum256([]byte(trade.Direction))}
	if tail != nil && barTime == tail.candle.Time {
		// An ambiguous bar is not a frozen bar: the ambiguity only says the order of
		// prices inside one second is unknown, so every trade of the minute still
		// belongs to it. mergeTick accumulates volume, high/low and a close taken from
		// a later second, and keeps the row flagged. Handling ambiguous bars in a
		// separate path here dropped same-second trades and lost their volume, which
		// made K-lines look like they advanced once per minute while quotes moved.
		if tail.openUpdated && !tail.priceTimeKnown {
			// The bar came from a seed snapshot: it has a price but no event time, so
			// this tick cannot be ordered against the seed and its volume may or may not
			// already be included. Refusing to merge froze the bar for the rest of the
			// minute - the seed row never moved while quotes did, which is what made
			// K-lines look like they advanced once per minute.
			//
			// A realtime tick continues the bar from here: the row is flagged ambiguous
			// (the seed/live volume cut is unprovable) and this tick becomes the first
			// known price time, so later ticks in the minute order correctly. A confirmed
			// push keeps the fail-closed behaviour instead: it is a finished bar whose
			// volume must not be added twice.
			if pushMode == "realtime" {
				tail.candle.Ambiguous = true
				if s.market == MarketUS && isMinutePeriod(s.period) &&
					tail.seedOpen && !tail.finalized && len(tail.trades)==0 &&
					tail.candle.Quality != CandleQualityConfirmed && flatZeroVolumeCandle(tail.candle) &&
					fields&updatePrice!=0 && fields&updateVolume!=0 && trade.Volume>0 {
					// Replace the placeholder range with the first observed
					// eligible trade. Do not assert that the tape is complete.
					tail.candle.Open,tail.candle.High,tail.candle.Low,tail.candle.Close=trade.Price,trade.Price,trade.Price,trade.Price
					tail.candle.Turnover=new(0.0)
					tail.seedOpen=false
				}
				// A volume-only trade says nothing about the ordering of the
				// seed close. Wait for an eligible price trade before establishing
				// a price watermark, otherwise a delayed price can be suppressed.
				if fields&updatePrice!=0{
					tail.priceTimeKnown = true
					tail.firstPriceTime = trade.Time
					tail.lastPriceTime = trade.Time - 1
				}
			} else {
				return s.ambiguousTradeEvent(trade.TradeSession)
			}
		}
		// A finalized bar accepts late trades as a revision (handled in
		// mergeTick) instead of invalidating the whole series. Deduplication for
		// that path lives there; the live-tail fingerprint set is untouched.
		if !tail.finalized {
			if _, exists := tail.trades[fingerprint]; exists || len(tail.trades) >= maxCandleTradeFingerprints {
				return s.ambiguousTradeEvent(trade.TradeSession)
			}
		}
	}
	turnoverDelta := trade.Price * float64(trade.Volume*sched.lotSize)
	events := s.mergeTick(halfDays, pushMode, trade.TradeSession, trade.Time, trade.Price, trade.Volume, turnoverDelta, fields)
	tail = s.tails[trade.TradeSession]
	if tail != nil && tail.candle.Time == barTime && !tail.finalized {
		if tail.trades == nil {
			tail.trades = make(map[tradeFingerprint]struct{})
		}
		tail.trades[fingerprint] = struct{}{}
		if tail.candle.Ambiguous {
			// The bar is unverifiable (same-second price tie), but later bars are not:
			// stopping the whole series here is what killed overnight synthesis on
			// ordinary activity. Mark the row and keep going.
			if len(events) == 0 {
				return s.ambiguousTradeEvent(trade.TradeSession)
			}
		}
	}
	return events
}

// reviseEarlierBar handles a late trade for a bar that is no longer the tail.
// Such a bar no longer carries tick-order state, so the revision only extends
// High/Low and volume and stays flagged ambiguous: event-time Open/Close cannot
// be re-established without the original tick sequence. A bar outside the
// retained window produces a bounded gap instead of silently disappearing.
func (s *candleSeriesState) reviseEarlierBar(barTime int64, trade NormalizedTrade, fields tradeUpdateMask) []NormalizedPushCandlestick {
	session := trade.TradeSession
	if !s.sessionAllowed(session) {
		return nil
	}
	fp := tradeFingerprint{
		time:      trade.Time,
		priceBits: math.Float64bits(trade.Price),
		volume:    trade.Volume,
		tradeType: sha256.Sum256([]byte(trade.TradeType)),
		direction: sha256.Sum256([]byte(trade.Direction)),
	}
	key := barRevisionKey{time: barTime, session: session}
	if s.barRevisionFingerprints == nil {
		s.barRevisionFingerprints = make(map[barRevisionKey]map[tradeFingerprint]struct{})
	}
	seen := s.barRevisionFingerprints[key]
	if seen == nil {
		if len(s.barRevisionFingerprints) >= maxCandleTradeFingerprints {
			return s.lateOutOfWindowGap(barTime)
		}
		seen = make(map[tradeFingerprint]struct{})
		s.barRevisionFingerprints[key] = seen
	}
	if _, duplicate := seen[fp]; duplicate {
		return nil
	}
	if len(seen) >= maxCandleTradeFingerprints {
		return s.lateOutOfWindowGap(barTime)
	}
	seen[fp] = struct{}{}

	for i := range s.bars {
		bar := s.bars[i]
		if bar.Time != barTime || bar.Session != session {
			continue
		}
		if bar.Ambiguous {
			return nil
		}
		if fields&updatePrice != 0 {
			if trade.Price > bar.High {
				bar.High = trade.Price
			}
			if trade.Price < bar.Low || bar.Low == 0 {
				bar.Low = trade.Price
			}
		}
		if fields&updateVolume != 0 {
			bar.Volume += trade.Volume
		}
		bar.Revision++
		bar.Ambiguous = true
		s.bars[i] = bar
		// The pending copy is what FinalizeDue reads; it must stay ambiguous too
		// or a revised bar could still be confirmed on the next tick.
		for j := range s.pending {
			if s.pending[j].Time == barTime && s.pending[j].Session == session {
				s.pending[j].Ambiguous = true
			}
		}
		return []NormalizedPushCandlestick{s.event(bar, false)}
	}

	for i := range s.pending {
		if s.pending[i].Time == barTime && s.pending[i].Session == session {
			s.pending[i].Ambiguous = true
		}
	}
	return s.lateOutOfWindowGap(barTime)
}

func (s *candleSeriesState) lateOutOfWindowGap(at int64) []NormalizedPushCandlestick {
	var oldest int64
	for _, bar := range s.bars {
		if oldest == 0 || bar.Time < oldest {
			oldest = bar.Time
		}
	}
	return []NormalizedPushCandlestick{{
		Symbol: s.symbol, Market: s.market, Period: s.period,
		Candlestick: NormalizedCandlestick{Ambiguous: true, Quality: CandleQualityProvisional, ObservedAt: nowISOUTC()},
		Gap:         &CandleGap{From: oldest, To: at, Reason: "late_out_of_window"},
	}}
}

func (s *candleSeriesState) ambiguousTradeEvent(session TradeSessionName) []NormalizedPushCandlestick {
	tail := s.tails[session]
	if tail == nil || !s.sessionAllowed(session) {
		return nil
	}
	// The ambiguity belongs to this bar: an indistinguishable replay or a
	// same-second price tie makes the bar's volume/OHLC unverifiable, but it does
	// not create a hole in the bars that follow. Dirtying the whole series here
	// stopped synthesis on ordinary activity (overnight prices repeat, so identical
	// fingerprints are common), so the bar is marked unusable and the series
	// continues; the ambiguous bar can never be confirmed.
	tail.candle.Ambiguous = true
	s.bars[tail.index] = tail.candle
	return []NormalizedPushCandlestick{s.event(tail.candle, false)}
}

// event stamps row-level finality on every row leaving the synthesizer. Only a
// row the hub actually finished, for a known trading session, may claim
// CONFIRMED; everything else stays PROVISIONAL so a collector never treats a
// guess as final.
func (s *candleSeriesState) event(bar NormalizedCandlestick, confirmed bool) NormalizedPushCandlestick {
	if !knownTradeSession(bar.Session) {
		confirmed = false
		bar.Ambiguous = true
	}
	bar.Quality = CandleQualityProvisional
	if confirmed {
		bar.Quality = CandleQualityConfirmed
	}
	bar.ObservedAt = nowISOUTC()
	return NormalizedPushCandlestick{
		Symbol:      s.symbol,
		Market:      s.market,
		Period:      s.period,
		IsConfirmed: confirmed,
		Candlestick: bar,
	}
}

// knownTradeSession reports whether a session name maps onto a real trading
// session; anything else must never be presented as final.
func knownTradeSession(session TradeSessionName) bool {
	switch session {
	case TradeSessionIntraday, TradeSessionPre, TradeSessionPost, TradeSessionOvernight:
		return true
	default:
		return false
	}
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
	if s.dirty {
		return nil
	}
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

	if !validAuditCandle(bar){return nil}
	tail := s.tails[q.TradeSession]
	if tail != nil && barTime == tail.candle.Time {
		// Daily quote carries cumulative OHLCV, not a delta.
		if tail.priceTimeKnown&&(q.Time<tail.lastPriceTime||(q.Time==tail.lastPriceTime&&bar.Volume<tail.candle.Volume)){return nil}
		if !tail.priceTimeKnown&&tail.seedOpen&&bar.Volume<tail.candle.Volume{return nil}
		s.bars[tail.index] = bar
		tail.candle = bar
		tail.openUpdated = true
		tail.priceTimeKnown=true
		tail.lastPriceTime=q.Time
		if pushMode == "realtime" && s.sessionAllowed(q.TradeSession) {
			return []NormalizedPushCandlestick{s.event(bar, false)}
		}
		return nil
	}
	if tail == nil || barTime > tail.candle.Time {
		var confirmed *NormalizedCandlestick
		if tail != nil && tail.openUpdated {
			prev := tail.candle
			confirmed = &prev
		}
		events:=s.appendNewBar(pushMode, q.TradeSession, bar, true, confirmed)
		if next:=s.tails[q.TradeSession];next!=nil&&next.candle.Time==barTime{
			next.priceTimeKnown=true
			next.lastPriceTime=q.Time
		}
		return events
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

	if ev, sealed := s.sealedLate(barTime,ts); sealed {
		return ev
	}
	tail := s.tails[ts]
	if tail != nil && barTime == tail.candle.Time {
		revising := tail.finalized
		if revising {
			// A late trade on a confirmed bar is a revision, not a hole. Deduplicate
			// by the tick that produced it so replay does not keep bumping Revision.
			revFP := tradeFingerprint{time: tickTime, priceBits: math.Float64bits(price), volume: volume}
			if tail.revisedTrades == nil {
				tail.revisedTrades = make(map[tradeFingerprint]struct{})
			}
			if _, seen := tail.revisedTrades[revFP]; seen {
				return nil
			}
			if len(tail.revisedTrades) >= maxCandleTradeFingerprints {
				// Dedup state is bounded just like the live-tail set: beyond the
				// cap a late trade can no longer be attributed safely.
				return s.ambiguousTradeEvent(ts)
			}
			tail.revisedTrades[revFP] = struct{}{}
		}
		bar := tail.candle
		if fields&updatePrice != 0 {
			if !tail.openUpdated {
				bar.Open = price
				tail.openUpdated = true
				tail.priceTimeKnown = true
				tail.firstPriceTime, tail.lastPriceTime = tickTime, tickTime
			} else if tail.priceTimeKnown {
				if tickTime < tail.firstPriceTime {
					// A vendor seed already describes the opening trade. The
					// first locally observed event is not the first trade of
					// the bucket. A delayed event cannot rewrite that open.
					if !tail.seedOpen { bar.Open = price }
					tail.firstPriceTime = tickTime
				} else if tickTime == tail.firstPriceTime && bar.Open != price {
					bar.Ambiguous = true
				}
				if tickTime == tail.lastPriceTime && bar.Close != price {
					bar.Ambiguous = true
				}
			} else {
				bar.Ambiguous = true
			}
			if price > bar.High {
				bar.High = price
			}
			if price < bar.Low || bar.Low == 0 {
				bar.Low = price
			}
			if !tail.priceTimeKnown || tickTime >= tail.lastPriceTime {
				bar.Close = price
				tail.lastPriceTime = tickTime
			}
		}
		if fields&updateVolume != 0 {
			bar.Volume += volume
			var prevTurn float64
			if bar.Turnover != nil {
				prevTurn = *bar.Turnover
			}
			bar.Turnover = new(prevTurn + turnoverDelta)
		}
		if revising {
			bar.Revision++
		}
		s.bars[tail.index] = bar
		tail.candle = bar
		if tail.openUpdated && pushMode == "realtime" && s.sessionAllowed(ts) {
			// Both live ticks and post-confirm revisions stay provisional: only
			// FinalizeDue may assert CONFIRMED.
			return []NormalizedPushCandlestick{s.event(bar, false)}
		}
		return nil
	}

	if tail == nil {
		bar := NormalizedCandlestick{
			Time:      barTime,
			Timestamp: unixToISOUTC(barTime),
			Turnover:  new(0.0),
			Session:   ts,
		}
		if fields&updatePrice != 0 {
			bar.Open, bar.High, bar.Low, bar.Close = price, price, price, price
		}
		if fields&updateVolume != 0 {
			bar.Volume, bar.Turnover = volume, new(turnoverDelta)
		}
		events := s.appendNewBar(pushMode, ts, bar, fields&updatePrice != 0, nil)
		if tail := s.tails[ts]; fields&updatePrice != 0 && tail != nil && tail.candle.Time == barTime {
			tail.priceTimeKnown = true
			tail.firstPriceTime, tail.lastPriceTime = tickTime, tickTime
		}
		return events
	}

	if barTime > tail.candle.Time {
		var confirmed *NormalizedCandlestick
		// A bucket that never saw a price cannot be synthesized into a bar. Its
		// volume is still in the feed, so the bucket is published once as an
		// ambiguous row: silence would look like a closed gap to a collector.
		var unpriced *NormalizedCandlestick
		if tail.openUpdated && tail.priceTimeKnown && !tail.candle.Ambiguous && !tail.finalized {
			confirmed = new(tail.candle)
		} else if !tail.finalized && (!tail.openUpdated || !tail.priceTimeKnown || tail.candle.Ambiguous) {
			// The bucket is abandoned exactly once: its tail is replaced below,
			// so this notice cannot repeat for the same bar identity.
			unpriced = new(tail.candle)
		}
		bar := NormalizedCandlestick{
			Time:      barTime,
			Timestamp: unixToISOUTC(barTime),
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
		events := s.appendNewBar(pushMode, ts, bar, openUpdated, confirmed)
		if unpriced != nil && s.sessionAllowed(ts) {
			row := *unpriced
			row.Quality = CandleQualityProvisional
			row.Ambiguous = true
			events = append(events, s.event(row, false))
		}
		if tail := s.tails[ts]; openUpdated && tail != nil && tail.candle.Time == barTime {
			tail.priceTimeKnown = true
			tail.firstPriceTime, tail.lastPriceTime = tickTime, tickTime
		}
		return events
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
	insertIdx, inserted := s.insertByTime(newBar)
	if inserted {
		for sessionKey, tail := range s.tails {
			if sessionKey != ts && tail.index >= insertIdx {
				tail.index++
			}
		}
	}
	s.tails[ts] = &candleTail{index: insertIdx, candle: newBar, openUpdated: openUpdated}
	s.trim()

	if !s.sessionAllowed(ts) {
		return nil
	}

	var events []NormalizedPushCandlestick
	overflowed := false
	if confirmed != nil && !s.dirty {
		if isMinutePeriod(s.period) {
			if len(s.pending) >= maxCandlestickAggBars {
				overflowed = true
				s.pending = nil
				if tail := s.tails[ts]; tail != nil {
					tail.candle.Ambiguous = true
					s.bars[tail.index] = tail.candle
					events = append(events, s.event(tail.candle, false))
				}
			} else {
				s.pending = append(s.pending, *confirmed)
			}
		} else {
			events = append(events, s.event(*confirmed, true))
		}
	}
	if openUpdated && !overflowed && pushMode == "realtime" {
		events = append(events, s.event(newBar, false))
	}
	return events
}

// candlestickAggregator synthesizes real-time push candlesticks across subscribed (symbol, period) series
// using live trades and quote updates, matching Longbridge Rust SDK's store semantics.
type candlestickAggregator struct {
	mu       sync.Mutex
	pushMode string
	// overnightSynthesis turns the 23/5 global session from "quarantine" into a
	// synthesized session. It is off by default because the coverage contract is
	// not agreed yet; see OvernightMode.
	overnightSynthesis bool
	boards             map[string]string
	halfDays           map[MarketCode]map[string]struct{}
	calendars          map[MarketCode]candleCalendar
	series             map[string]map[PeriodKey]*candleSeriesState
}

type candleCalendar struct {
	from, to             string
	fetchedAt, expiresAt time.Time
	tradingDays          map[string]struct{}
}

func newCandlestickAggregator(pushMode string) *candlestickAggregator {
	if pushMode != "confirmed" {
		pushMode = "realtime"
	}
	return &candlestickAggregator{
		pushMode:  pushMode,
		boards:    make(map[string]string),
		halfDays:  make(map[MarketCode]map[string]struct{}),
		calendars: make(map[MarketCode]candleCalendar),
		series:    make(map[string]map[PeriodKey]*candleSeriesState),
	}
}

// Overnight session handling modes. The default is quarantine: overnight ticks are
// real but the hub declares no coverage for them, so they are counted and skipped
// instead of poisoning regular-hours synthesis.
const (
	OvernightModeQuarantine = "quarantine"
	OvernightModeSynthesize = "synthesize"
)

// NormalizeOvernightMode validates LB_HUB_OVERNIGHT_MODE. An unknown value is
// rejected rather than silently falling back to a different coverage claim.
func NormalizeOvernightMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", OvernightModeQuarantine:
		return OvernightModeQuarantine, nil
	case OvernightModeSynthesize:
		return OvernightModeSynthesize, nil
	default:
		return "", fmt.Errorf("invalid LB_HUB_OVERNIGHT_MODE=%q (use %q or %q)", raw, OvernightModeQuarantine, OvernightModeSynthesize)
	}
}

// setOvernightSynthesis enables overnight bar synthesis. Default stays false:
// overnight ticks are then counted and skipped, never poisoning the series.
func (a *candlestickAggregator) setOvernightSynthesis(enabled bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.overnightSynthesis = enabled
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

func (a *candlestickAggregator) setCalendar(market MarketCode, from, to string, tradingDays, halfDays []string, fetchedAt time.Time, ttl time.Duration) {
	days := make(map[string]struct{}, len(tradingDays)+len(halfDays))
	for _, day := range tradingDays {
		days[day] = struct{}{}
	}
	half := make(map[string]struct{}, len(halfDays))
	for _, day := range halfDays {
		half[day] = struct{}{}
		// The vendor lists early-close sessions only in halfTradingDays, not in
		// tradingDays (verified against the live API on 2026-12-05: 2026-11-27
		// had 210 real bars yet appeared only in halfTradingDays). A half day is
		// still a trading day, so it must not be skipped as non_trading_day.
		days[day] = struct{}{}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if existing, ok := a.calendars[market]; ok && fetchedAt.Before(existing.fetchedAt) {
		return
	}
	a.halfDays[market] = half
	a.calendars[market] = candleCalendar{from: from, to: to, fetchedAt: fetchedAt, expiresAt: fetchedAt.Add(ttl), tradingDays: days}
}

// calendarRenewalDue reports whether a market's calendar is missing or has aged
// past its renewal point, so it can be renewed before it expires instead of only
// being noticed once synthesis has already started failing.
func (a *candlestickAggregator) calendarRenewalDue(market MarketCode, now time.Time) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	calendar, ok := a.calendars[market]
	if !ok {
		return true
	}
	lifetime := calendar.expiresAt.Sub(calendar.fetchedAt)
	if lifetime <= 0 {
		return true
	}
	return !now.Before(calendar.expiresAt.Add(-lifetime / 5))
}

// CalendarCoverage is the observability view of one market's calendar: what it
// covers, when it was fetched, when it expires and how many trading days it
// carries. It never upgrades an unverified calendar into a verified one.
type CalendarCoverage struct {
	CoverageFrom string `json:"coverageFrom"`
	CoverageTo   string `json:"coverageTo"`
	FetchedAt    string `json:"fetchedAt"`
	ExpiresAt    string `json:"expiresAt"`
	Stale        bool   `json:"stale"`
	TradingDays  int    `json:"tradingDays"`
}

// CalendarCoverages reports every cached market calendar so a collector can see
// calendar age/range instead of inferring it from skipped pushes.
func (a *candlestickAggregator) CalendarCoverages(now time.Time) map[MarketCode]CalendarCoverage {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make(map[MarketCode]CalendarCoverage, len(a.calendars))
	for market, calendar := range a.calendars {
		out[market] = CalendarCoverage{
			CoverageFrom: calendar.from,
			CoverageTo:   calendar.to,
			FetchedAt:    calendar.fetchedAt.UTC().Format(time.RFC3339),
			ExpiresAt:    calendar.expiresAt.UTC().Format(time.RFC3339),
			Stale:        now.Before(calendar.fetchedAt) || !now.Before(calendar.expiresAt),
			TradingDays:  len(calendar.tradingDays),
		}
	}
	return out
}

// dirtySeriesCount reports series that stopped synthesizing because they crossed
// an unverifiable interval. They stay dirty until the series is recreated; the
// recovery path is a fresh subscribe, not silent re-use.
func (a *candlestickAggregator) dirtySeriesCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	count := 0
	for _, periods := range a.series {
		for _, st := range periods {
			if st.dirty {
				count++
			}
		}
	}
	return count
}

// marketsInUse lists markets that currently have at least one series, so an idle
// hub does not keep refreshing calendars nobody reads.
func (a *candlestickAggregator) marketsInUse() []MarketCode {
	a.mu.Lock()
	defer a.mu.Unlock()
	seen := make(map[MarketCode]struct{}, len(a.series))
	for _, periods := range a.series {
		for _, st := range periods {
			seen[st.market] = struct{}{}
		}
	}
	out := make([]MarketCode, 0, len(seen))
	for market := range seen {
		out = append(out, market)
	}
	slices.SortFunc(out, func(a, b MarketCode) int { return cmp.Compare(a, b) })
	return out
}

func (a *candlestickAggregator) calendarUsable(market MarketCode, session TradeSessionName, eventTime, now time.Time) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.calendarUsableLocked(market, session, eventTime, now)
}

func (a *candlestickAggregator) calendarUsableLocked(market MarketCode, session TradeSessionName, eventTime, now time.Time) bool {
	return a.calendarSkipReasonLocked(market, session, eventTime, now) == ""
}

// CalendarSkipStats breaks the single skipped-push counter into the reasons a
// calendar check can fail, so an operator can tell a stale calendar from a
// missing one, an out-of-range event, or a non-trading day.
type CalendarSkipStats struct {
	Total          int64 `json:"total"`
	Missing        int64 `json:"missing"`
	Stale          int64 `json:"stale"`
	OutOfRange     int64 `json:"outOfRange"`
	NonTradingDay  int64 `json:"nonTradingDay"`
	UnknownSession int64 `json:"unknownSession"`
	// Overnight counts global-session ticks that were quarantined, not failed.
	Overnight int64 `json:"overnight,omitempty"`
}

// calendarSkipReasonLocked returns why a calendar check failed, or "" when the
// event is verifiable. The caller must hold a.mu.
// calendarSkipOvernight marks an overnight event: the session is real (23/5
// trading since 2026-12-06) but outside the coverage this hub declares. Callers
// quarantine it instead of invalidating the series, because one overnight tick
// must not stop regular-hours synthesis.
const calendarSkipOvernight = "overnight"

func (a *candlestickAggregator) calendarSkipReasonLocked(market MarketCode, session TradeSessionName, eventTime, now time.Time) string {
	schedule, ok := scheduleFor(market, "")
	if !ok {
		return "unknown_session"
	}
	var day string
	switch session {
	case TradeSessionIntraday, TradeSessionPre, TradeSessionPost:
		day = eventTime.In(schedule.location).Format("2006-01-02")
	case TradeSessionOvernight:
		if !a.overnightSynthesis {
			return calendarSkipOvernight
		}
		day = overnightBusinessDay(schedule, eventTime)
	case TradeSessionUnknown:
		// The vendor may introduce a session value this build does not know (23/5
		// global trading is new). A mis-tagged regular-hours trade must still fail
		// closed, but an unmapped event outside covered hours is the global session.
		if eventFallsInCoveredSession(schedule, eventTime) {
			return "unknown_session"
		}
		if !a.overnightSynthesis {
			return calendarSkipOvernight
		}
		day = overnightBusinessDay(schedule, eventTime)
	default:
		return "unknown_session"
	}
	calendar, ok := a.calendars[market]
	if !ok {
		return "missing"
	}
	if now.Before(calendar.fetchedAt) || !now.Before(calendar.expiresAt) {
		return "stale"
	}
	if day < calendar.from || day > calendar.to {
		return "out_of_range"
	}
	if _, trading := calendar.tradingDays[day]; !trading {
		return "non_trading_day"
	}
	return ""
}

// CalendarSkipReason reports why a single event failed the calendar check.
func (a *candlestickAggregator) CalendarSkipReason(market MarketCode, session TradeSessionName, eventTime, now time.Time) string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.calendarSkipReasonLocked(market, session, eventTime, now)
}

// overnightBusinessDay returns the trading day an overnight event belongs to.
// The 23/5 trading day runs 21:00 ET of the previous calendar day to 20:00 ET, so
// anything at or after 21:00 local belongs to the next day: Sunday 22:00 is
// Monday's session.
func overnightBusinessDay(schedule marketSchedule, eventTime time.Time) string {
	local := eventTime.In(schedule.location)
	if local.Hour() >= 21 {
		local = local.AddDate(0, 0, 1)
	}
	return local.Format("2006-01-02")
}

// eventFallsInCoveredSession reports whether an instant sits inside intraday,
// pre or post hours for this market, i.e. inside the coverage the hub declares.
func eventFallsInCoveredSession(schedule marketSchedule, eventTime time.Time) bool {
	local := eventTime.In(schedule.location)
	secOfDay := local.Hour()*3600 + local.Minute()*60 + local.Second()
	for _, session := range []TradeSessionName{TradeSessionIntraday, TradeSessionPre, TradeSessionPost} {
		kind, _ := findSession(schedule.tradeSessions[session], secOfDay)
		if kind == sessionBetween {
			return true
		}
	}
	return false
}

func candleCloseAt(st *candleSeriesState, bar NormalizedCandlestick, halfDays map[string]struct{}) (time.Time, bool) {
	minutes := periodMinutes(st.period)
	schedule, ok := scheduleFor(st.market, st.board)
	if !ok || minutes == 0 {
		return time.Time{}, false
	}
	open := time.Unix(bar.Time, 0).In(schedule.location)
	_, half := halfDays[open.Format("2006-01-02")]
	spans := sessionSpansFor(schedule, st.market, bar.Session, half, open)
	sec := open.Hour()*3600 + open.Minute()*60 + open.Second()
	midnight := time.Date(open.Year(), open.Month(), open.Day(), 0, 0, 0, 0, schedule.location)
	for _, span := range spans {
		if sec >= span.startSec && sec < span.endSec {
			end := midnight.Add(time.Duration(span.endSec) * time.Second)
			if span.inclusive && span.endSec >= 86399 {
				// A session that runs to the end of the day (23/5 global session)
				// ends at the next midnight, not one second before it.
				end = midnight.Add(24 * time.Hour)
			}
			closeAt := open.Add(time.Duration(minutes) * time.Minute)
			if closeAt.After(end) {
				closeAt = end
			}
			return closeAt, true
		}
		if sec == span.endSec && span.timeoutSec > 0 {
			return midnight.Add(time.Duration(span.endSec+span.timeoutSec) * time.Second), true
		}
	}
	return time.Time{}, false
}

// FinalizeDue confirms eligible in-memory minute bars after their close and grace period.
func (a *candlestickAggregator) FinalizeDue(now time.Time) []NormalizedPushCandlestick {
	a.mu.Lock()
	defer a.mu.Unlock()
	var events []NormalizedPushCandlestick
	for _, periods := range a.series {
		for _, st := range periods {
			if !isMinutePeriod(st.period) || st.dirty {
				continue
			}
			remaining := st.pending[:0]
			for _, bar := range st.pending {
				if bar.Ambiguous {
					continue
				}
				if !a.calendarUsableLocked(st.market, bar.Session, time.Unix(bar.Time, 0), now) {
					st.dirty = true
					st.dirtyReason = "calendar-unknown"
					bar.Ambiguous = true
					events = append(events, st.event(bar, false))
					break
				}
				closeAt, ok := candleCloseAt(st, bar, a.halfDays[st.market])
				if !ok {
					st.dirty = true
					st.dirtyReason = "close-unknown"
					bar.Ambiguous = true
					events = append(events, st.event(bar, false))
					break
				}
				if now.Before(closeAt.Add(candleFinalizationGrace)) {
					remaining = append(remaining, bar)
					continue
				}
				if st.sessionAllowed(bar.Session) {
					events = append(events, st.event(bar, true))
				}
			}
			if st.dirty {
				st.pending = nil
				continue
			}
			st.pending = remaining
			for session, tail := range st.tails {
				if tail.finalized || tail.candle.Ambiguous || !tail.openUpdated || !tail.priceTimeKnown || !st.sessionAllowed(session) {
					continue
				}
				bar := tail.candle
				if !a.calendarUsableLocked(st.market, session, time.Unix(bar.Time, 0), now) {
					st.dirty = true
					st.dirtyReason = "calendar-unknown"
					tail.candle.Ambiguous = true
					st.bars[tail.index] = tail.candle
					events = append(events, st.event(tail.candle, false))
					break
				}
				closeAt, ok := candleCloseAt(st, bar, a.halfDays[st.market])
				if !ok {
					st.dirty = true
					st.dirtyReason = "close-unknown"
					tail.candle.Ambiguous = true
					st.bars[tail.index] = tail.candle
					events = append(events, st.event(tail.candle, false))
					break
				}
				if now.Before(closeAt.Add(candleFinalizationGrace)) {
					continue
				}
				tail.finalized = true
				events = append(events, st.event(bar, true))
			}
		}
	}
	return events
}

func (a *candlestickAggregator) InvalidateSymbol(symbol string) []NormalizedPushCandlestick {
	return a.InvalidateSymbolWithReason(symbol, "unknown", 0)
}

// InvalidateSymbolWithReason stops a series and reports the interval it could
// not verify, so a collector can bound a resync instead of guessing.
func (a *candlestickAggregator) InvalidateSymbolWithReason(symbol, reason string, until int64) []NormalizedPushCandlestick {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.invalidateLocked(a.series[symbol], reason, until)
}

func (a *candlestickAggregator) InvalidateAll() []NormalizedPushCandlestick {
	return a.InvalidateAllWithReason("unknown", 0)
}

// InvalidateAllWithReason applies the same bounded-gap semantics to every series.
func (a *candlestickAggregator) InvalidateAllWithReason(reason string, until int64) []NormalizedPushCandlestick {
	a.mu.Lock()
	defer a.mu.Unlock()
	var events []NormalizedPushCandlestick
	for _, periods := range a.series {
		events = append(events, a.invalidateLocked(periods, reason, until)...)
	}
	return events
}

// invalidationStats reports how many series each reason stopped. It reads the series
// state itself, so a new stop path cannot silently miss the counter.
func (a *candlestickAggregator) invalidationStats() map[string]int {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out map[string]int
	for _, periods := range a.series {
		for _, st := range periods {
			if !st.dirty {
				continue
			}
			if out == nil {
				out = make(map[string]int, 2)
			}
			reason := st.dirtyReason
			if reason == "" {
				reason = "unknown"
			}
			out[reason]++
		}
	}
	return out
}

func (a *candlestickAggregator) invalidateLocked(periods map[PeriodKey]*candleSeriesState, reason string, until int64) []NormalizedPushCandlestick {
	var events []NormalizedPushCandlestick
	for _, st := range periods {
		if st.dirty {
			continue
		}
		st.dirty = true
		st.dirtyReason = reason
		st.pending = nil
		for _, tail := range st.tails {
			tail.candle.Ambiguous = true
			st.bars[tail.index] = tail.candle
		}
		events = append(events, NormalizedPushCandlestick{
			Symbol: st.symbol, Market: st.market, Period: st.period,
			Candlestick: NormalizedCandlestick{Ambiguous: true, Quality: CandleQualityProvisional, ObservedAt: nowISOUTC()},
			Gap:         &CandleGap{From: st.lastBarTime(), To: until, Reason: reason},
		})
	}
	return events
}

// lastBarTime is the most recent bar still held for this series. It bounds the
// clean side of an invalidation gap.
func (s *candleSeriesState) lastBarTime() int64 {
	var latest int64
	for _, bar := range s.bars {
		if bar.Time > latest {
			latest = bar.Time
		}
	}
	for _, bar := range s.pending {
		if bar.Time > latest {
			latest = bar.Time
		}
	}
	return latest
}

func (a *candlestickAggregator) calendarCovers(market MarketCode, now time.Time) bool {
	schedule, ok := scheduleFor(market, "")
	if !ok {
		return false
	}
	day := now.In(schedule.location).Format("2006-01-02")
	a.mu.Lock()
	defer a.mu.Unlock()
	calendar, ok := a.calendars[market]
	return ok && !now.Before(calendar.fetchedAt) && now.Before(calendar.expiresAt) && day >= calendar.from && day <= calendar.to
}

func (a *candlestickAggregator) CalendarStatus(market MarketCode) (coverageFrom, coverageTo string, stale bool, ok bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	calendar, ok := a.calendars[market]
	if !ok {
		return "", "", true, false
	}
	now := time.Now()
	return calendar.from, calendar.to, now.Before(calendar.fetchedAt) || !now.Before(calendar.expiresAt), true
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

func (a *candlestickAggregator) onQuote(q NormalizedPushQuote) []NormalizedPushCandlestick {
	a.mu.Lock()
	defer a.mu.Unlock()
	byPeriod := a.series[q.Symbol]
	if len(byPeriod) == 0 {
		return nil
	}
	half := a.halfDays[q.Market]
	resolved := a.resolveSessionLocked(q.Market, a.boards[q.Symbol], q.TradeSession, q.Time)
	if resolved == TradeSessionOvernight && !a.overnightSynthesis {
		return nil
	}
	q.TradeSession = resolved
	var out []NormalizedPushCandlestick
	for _, st := range byPeriod {
		out = append(out, st.applyQuote(half, a.pushMode, q)...)
	}
	return out
}

// resolveSessionLocked corrects a session tag whose own span does not contain the
// event time. With 23/5 trading the vendor can tag a global-session tick with the
// regular session (or with no session at all); bucketing that as Intraday fails and
// would be reported as an undatable/ambiguous bar, poisoning the series. Anything
// outside its own span but inside the global window is the overnight session.
//
// A mis-tagged event outside the global window is left alone so it still fails
// closed as undatable.
func (a *candlestickAggregator) resolveSessionLocked(market MarketCode, board string, session TradeSessionName, unixSec int64) TradeSessionName {
	if _, ok := CandlestickTime(market, board, session, a.halfDays[market], Period1m, unixSec); ok {
		return session
	}
	if session != TradeSessionOvernight {
		if _, ok := CandlestickTime(market, board, TradeSessionOvernight, a.halfDays[market], Period1m, unixSec); ok {
			return TradeSessionOvernight
		}
	}
	return session
}

func (a *candlestickAggregator) onTrades(symbol string, market MarketCode, trades []NormalizedTrade) []NormalizedPushCandlestick {
	a.mu.Lock()
	defer a.mu.Unlock()
	byPeriod := a.series[symbol]
	if len(byPeriod) == 0 {
		return nil
	}
	half := a.halfDays[market]
	board := a.boards[symbol]
	var out []NormalizedPushCandlestick
	for _, trade := range trades {
		resolved := a.resolveSessionLocked(market, board, trade.TradeSession, trade.Time)
		if resolved == TradeSessionOvernight && !a.overnightSynthesis {
			// Quarantine: the session is real, its coverage is not declared.
			continue
		}
		trade.TradeSession = resolved
		for _, st := range byPeriod {
			out = append(out, st.applyTrade(half, a.pushMode, trade)...)
		}
	}
	return out
}
