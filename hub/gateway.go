package hub

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

const historyUnsupportedTTL = 6 * time.Hour

func klineTTL(period PeriodKey) time.Duration {
	switch period {
	case Period1m:
		return 3 * time.Second
	case Period2m, Period3m, Period5m:
		return 5 * time.Second
	case Period10m, Period15m, Period20m, Period30m, Period45m:
		return 10 * time.Second
	case Period1h, Period2h, Period3h, Period4h:
		return 20 * time.Second
	default:
		return 60 * time.Second
	}
}

type GatewayCachesHealth struct {
	Quote      CacheStats `json:"quote"`
	StaticInfo CacheStats `json:"staticInfo"`
	Kline      CacheStats `json:"kline"`
}

type GatewayHealth struct {
	Status                  string              `json:"status"`
	AuthRequired            bool                `json:"authRequired"`
	UptimeSec               int64               `json:"uptimeSec"`
	Upstream                UpstreamMeta        `json:"upstream"`
	RateLimiter             RateLimiterStats    `json:"rateLimiter"`
	Subscriptions           SubscriptionStats   `json:"subscriptions"`
	Caches                  GatewayCachesHealth `json:"caches"`
	HistoryUnsupportedUntil *int64              `json:"historyUnsupportedUntil"`
}

type QuotesResponse struct {
	Quotes         []NormalizedQuote `json:"quotes"`
	CacheHitCount  int               `json:"cacheHitCount"`
	StreamHitCount int               `json:"streamHitCount"`
	Coalesced      bool              `json:"coalesced"`
}

type StaticInfoResponse struct {
	Items         []NormalizedStaticInfo `json:"items"`
	CacheHitCount int                    `json:"cacheHitCount"`
	Coalesced     bool                   `json:"coalesced"`
}

type KlineResult struct {
	Candles   []NormalizedCandlestick
	Source    string
	Coalesced bool
}

type HistoryKlineOptions struct {
	Symbol   string
	Period   PeriodKey
	Adjust   AdjustMode
	Session  SessionMode
	Mode     string // date | offset
	Start    string
	End      string
	Forward  bool
	Datetime string
	Count    int
	Priority Priority
}

type MarketGatewayOptions struct {
	Upstream UpstreamQuoteClient
	Config   HubConfig
	Now      func() time.Time
}

// MarketGateway orchestrates caches, micro-batching, singleflight dedup,
// priority rate limiting, 301607 quota isolation, and live subscription fallback.
type MarketGateway struct {
	Limiter       *PriorityRateLimiter
	Subscriptions *SubscriptionHub

	upstream    UpstreamQuoteClient
	config      HubConfig
	now         func() time.Time
	startedAt   time.Time
	quoteTTL    time.Duration
	staticTTL   time.Duration
	quoteCache  *TTLCache[string, NormalizedQuote]
	staticCache *TTLCache[string, NormalizedStaticInfo]
	klineCache  *TTLCache[string, []NormalizedCandlestick]

	quoteBatcher  *SymbolBatcher[NormalizedQuote]
	staticBatcher *SymbolBatcher[NormalizedStaticInfo]

	sfCandles  *Singleflight[[]NormalizedCandlestick]
	sfDepth    *Singleflight[NormalizedDepth]
	sfTrades   *Singleflight[[]NormalizedTrade]
	sfIntraday *Singleflight[[]NormalizedIntradayLine]
	sfCalc     *Singleflight[[]NormalizedCalcIndex]
	sfSession  *Singleflight[[]NormalizedTradingSession]
	sfDays     *Singleflight[NormalizedTradingDays]

	histMu                  sync.Mutex
	historyUnsupportedUntil time.Time
}

func NewMarketGateway(opts MarketGatewayOptions) *MarketGateway {
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	cfg := opts.Config
	limiter := NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec:    cfg.RatePerSec,
		Burst:         cfg.RateBurst,
		MaxConcurrent: cfg.MaxConcurrent,
		MaxQueueSize:  cfg.MaxQueue,
		Now:           nowFn,
	})
	subs := NewSubscriptionHub(SubscriptionHubOptions{
		Upstream:         opts.Upstream,
		Limiter:          limiter,
		MaxSubscriptions: cfg.MaxSubscriptions,
		UnsubGrace:       time.Duration(cfg.UnsubGraceMs) * time.Millisecond,
		Now:              nowFn,
	})

	g := &MarketGateway{
		Limiter:     limiter,
		Subscriptions: subs,
		upstream:    opts.Upstream,
		config:      cfg,
		now:         nowFn,
		startedAt:   nowFn(),
		quoteTTL:    time.Duration(cfg.QuoteTTLMs) * time.Millisecond,
		staticTTL:   time.Duration(cfg.StaticTTLMs) * time.Millisecond,
		quoteCache:  NewTTLCache[string, NormalizedQuote](2000, nowFn),
		staticCache: NewTTLCache[string, NormalizedStaticInfo](4000, nowFn),
		klineCache:  NewTTLCache[string, []NormalizedCandlestick](2000, nowFn),
		sfCandles:   NewSingleflight[[]NormalizedCandlestick](),
		sfDepth:     NewSingleflight[NormalizedDepth](),
		sfTrades:    NewSingleflight[[]NormalizedTrade](),
		sfIntraday:  NewSingleflight[[]NormalizedIntradayLine](),
		sfCalc:      NewSingleflight[[]NormalizedCalcIndex](),
		sfSession:   NewSingleflight[[]NormalizedTradingSession](),
		sfDays:      NewSingleflight[NormalizedTradingDays](),
	}

	g.quoteBatcher = NewSymbolBatcher(SymbolBatcherOptions[NormalizedQuote]{
		Window:       40 * time.Millisecond,
		MaxBatchSize: 500,
		Limiter:      limiter,
		Label:        "quote",
		KeyOf:        func(item NormalizedQuote) string { return item.Symbol },
		FetchBatch:   opts.Upstream.Quote,
	})
	g.staticBatcher = NewSymbolBatcher(SymbolBatcherOptions[NormalizedStaticInfo]{
		Window:       40 * time.Millisecond,
		MaxBatchSize: 500,
		Limiter:      limiter,
		Label:        "staticInfo",
		KeyOf:        func(item NormalizedStaticInfo) string { return item.Symbol },
		FetchBatch:   opts.Upstream.StaticInfo,
	})
	return g
}

func (g *MarketGateway) GetMeta(ctx context.Context) (UpstreamMeta, error) {
	return g.upstream.Meta(ctx)
}

func (g *MarketGateway) GetHealth(ctx context.Context) (GatewayHealth, error) {
	upstream, err := g.upstream.Meta(ctx)
	if err != nil {
		return GatewayHealth{}, err
	}
	status := "error"
	if upstream.Ready && upstream.Status == "connected" {
		status = "ok"
	} else if upstream.Status == "auth_required" {
		status = "auth_required"
	}

	now := g.now()
	g.histMu.Lock()
	var histUntil *int64
	if g.historyUnsupportedUntil.After(now) {
		histUntil = new(g.historyUnsupportedUntil.UnixMilli())
	}
	g.histMu.Unlock()

	return GatewayHealth{
		Status:        status,
		AuthRequired:  status == "auth_required",
		UptimeSec:     int64(now.Sub(g.startedAt).Seconds()),
		Upstream:      upstream,
		RateLimiter:   g.Limiter.Stats(),
		Subscriptions: g.Subscriptions.Stats(),
		Caches: GatewayCachesHealth{
			Quote:      g.quoteCache.Stats(),
			StaticInfo: g.staticCache.Stats(),
			Kline:      g.klineCache.Stats(),
		},
		HistoryUnsupportedUntil: histUntil,
	}, nil
}

func (g *MarketGateway) GetQuotes(ctx context.Context, symbols []string, priority Priority) (QuotesResponse, error) {
	results := make(map[string]NormalizedQuote, len(symbols))
	var missing []string
	cacheHitCount := 0
	streamHitCount := 0

	for _, sym := range symbols {
		if live, ok := g.Subscriptions.GetLiveQuote(sym); ok {
			results[sym] = live
			streamHitCount++
			continue
		}
		if cached, ok := g.quoteCache.Get(sym); ok {
			results[sym] = cached
			cacheHitCount++
			continue
		}
		missing = append(missing, sym)
	}

	coalesced := false
	if len(missing) > 0 {
		fetched, err := g.quoteBatcher.Request(ctx, missing, priority)
		if err != nil {
			return QuotesResponse{}, err
		}
		coalesced = fetched.Coalesced
		for sym, item := range fetched.Items {
			g.quoteCache.Set(sym, item, g.quoteTTL)
			results[sym] = item
		}
	}

	quotes := make([]NormalizedQuote, 0, len(results))
	for _, sym := range symbols {
		if q, ok := results[sym]; ok {
			quotes = append(quotes, q)
		}
	}
	return QuotesResponse{
		Quotes:         quotes,
		CacheHitCount:  cacheHitCount,
		StreamHitCount: streamHitCount,
		Coalesced:      coalesced,
	}, nil
}

func (g *MarketGateway) GetStaticInfo(ctx context.Context, symbols []string, priority Priority) (StaticInfoResponse, error) {
	results := make(map[string]NormalizedStaticInfo, len(symbols))
	var missing []string
	cacheHitCount := 0

	for _, sym := range symbols {
		if cached, ok := g.staticCache.Get(sym); ok {
			results[sym] = cached
			cacheHitCount++
			continue
		}
		missing = append(missing, sym)
	}

	coalesced := false
	if len(missing) > 0 {
		fetched, err := g.staticBatcher.Request(ctx, missing, priority)
		if err != nil {
			return StaticInfoResponse{}, err
		}
		coalesced = fetched.Coalesced
		for sym, item := range fetched.Items {
			g.staticCache.Set(sym, item, g.staticTTL)
			results[sym] = item
		}
	}

	items := make([]NormalizedStaticInfo, 0, len(results))
	for _, sym := range symbols {
		if item, ok := results[sym]; ok {
			items = append(items, item)
		}
	}
	return StaticInfoResponse{
		Items:         items,
		CacheHitCount: cacheHitCount,
		Coalesced:     coalesced,
	}, nil
}

func (g *MarketGateway) GetCandlesticks(ctx context.Context, symbol string, period PeriodKey, count int, adjust AdjustMode, session SessionMode, priority Priority) (KlineResult, error) {
	if liveBars, ok := g.Subscriptions.GetLiveCandlesticks(symbol, period, count, adjust, session); ok {
		return KlineResult{
			Candles:   liveBars,
			Source:    "stream",
			Coalesced: false,
		}, nil
	}

	cacheKey := fmt.Sprintf("%s:%s:%d:%s:%s", symbol, period, count, adjust, session)
	if cached, ok := g.klineCache.Get(cacheKey); ok {
		return KlineResult{
			Candles:   cached,
			Source:    "cache",
			Coalesced: false,
		}, nil
	}

	bars, coalesced, err := g.sfCandles.Do(ctx, cacheKey, func(c context.Context) ([]NormalizedCandlestick, error) {
		return ScheduleTyped(g.Limiter, c, priority, "candlesticks", func(inner context.Context) ([]NormalizedCandlestick, error) {
			return g.upstream.Candlesticks(inner, symbol, period, count, adjust, session)
		})
	})
	if err != nil {
		return KlineResult{}, err
	}

	sorted := sortCandlesCopy(bars)
	g.klineCache.Set(cacheKey, sorted, klineTTL(period))
	return KlineResult{
		Candles:   sorted,
		Source:    "upstream",
		Coalesced: coalesced,
	}, nil
}

func (g *MarketGateway) GetHistoryCandlesticks(ctx context.Context, opts HistoryKlineOptions) ([]NormalizedCandlestick, bool, error) {
	now := g.now()
	g.histMu.Lock()
	unsupported := g.historyUnsupportedUntil.After(now)
	g.histMu.Unlock()
	if unsupported {
		return nil, false, NewUpstreamHubError(
			503,
			"HISTORY_QUOTA_EXCEEDED",
			"Longbridge historical candlestick quota unavailable (cached 301607 guard)",
			301607,
		)
	}

	count := opts.Count
	if count <= 0 {
		count = 200
	}
	priority := opts.Priority
	if priority == "" {
		priority = PriorityHigh
	}

	var key string
	if opts.Mode == "date" {
		key = fmt.Sprintf("hist:date:%s:%s:%s:%s:%s:%s", opts.Symbol, opts.Period, opts.Adjust, opts.Session, opts.Start, opts.End)
	} else {
		key = fmt.Sprintf("hist:offset:%s:%s:%s:%s:%t:%s:%d", opts.Symbol, opts.Period, opts.Adjust, opts.Session, opts.Forward, opts.Datetime, count)
	}

	bars, coalesced, err := g.sfCandles.Do(ctx, key, func(c context.Context) ([]NormalizedCandlestick, error) {
		return ScheduleTyped(g.Limiter, c, priority, "history_candlesticks", func(inner context.Context) ([]NormalizedCandlestick, error) {
			if opts.Mode == "date" {
				return g.upstream.HistoryCandlesticksByDate(inner, opts.Symbol, opts.Period, opts.Adjust, opts.Start, opts.End, opts.Session)
			}
			return g.upstream.HistoryCandlesticksByOffset(inner, opts.Symbol, opts.Period, opts.Adjust, opts.Forward, opts.Datetime, count, opts.Session)
		})
	})
	if err != nil {
		if hubErr, ok := errors.AsType[*HubError](err); ok && hubErr.IsLimitZeroQuotaExceeded() {
			g.histMu.Lock()
			g.historyUnsupportedUntil = g.now().Add(historyUnsupportedTTL)
			g.histMu.Unlock()
		}
		return nil, false, err
	}

	return sortCandlesCopy(bars), coalesced, nil
}

func (g *MarketGateway) GetDepth(ctx context.Context, symbol string, priority Priority) (NormalizedDepth, error) {
	depth, _, err := g.sfDepth.Do(ctx, "depth:"+symbol, func(c context.Context) (NormalizedDepth, error) {
		return ScheduleTyped(g.Limiter, c, priority, "depth", func(inner context.Context) (NormalizedDepth, error) {
			return g.upstream.Depth(inner, symbol)
		})
	})
	if depth.Asks == nil {
		depth.Asks = make([]NormalizedDepthLevel, 0)
	}
	if depth.Bids == nil {
		depth.Bids = make([]NormalizedDepthLevel, 0)
	}
	return depth, err
}

func (g *MarketGateway) GetTrades(ctx context.Context, symbol string, count int, priority Priority) ([]NormalizedTrade, error) {
	key := fmt.Sprintf("trades:%s:%d", symbol, count)
	trades, _, err := g.sfTrades.Do(ctx, key, func(c context.Context) ([]NormalizedTrade, error) {
		return ScheduleTyped(g.Limiter, c, priority, "trades", func(inner context.Context) ([]NormalizedTrade, error) {
			return g.upstream.Trades(inner, symbol, count)
		})
	})
	if trades == nil {
		trades = make([]NormalizedTrade, 0)
	}
	return trades, err
}

func (g *MarketGateway) GetIntraday(ctx context.Context, symbol string, session SessionMode, priority Priority) ([]NormalizedIntradayLine, error) {
	key := fmt.Sprintf("intraday:%s:%s", symbol, session)
	lines, _, err := g.sfIntraday.Do(ctx, key, func(c context.Context) ([]NormalizedIntradayLine, error) {
		return ScheduleTyped(g.Limiter, c, priority, "intraday", func(inner context.Context) ([]NormalizedIntradayLine, error) {
			return g.upstream.Intraday(inner, symbol, session)
		})
	})
	if lines == nil {
		lines = make([]NormalizedIntradayLine, 0)
	}
	return lines, err
}

func (g *MarketGateway) GetCalcIndexes(ctx context.Context, symbols []string, indexes []CalcIndexKey, priority Priority) ([]NormalizedCalcIndex, error) {
	sortedSyms := slices.Clone(symbols)
	slices.Sort(sortedSyms)
	sortedIdxs := make([]string, len(indexes))
	for i, idx := range indexes {
		sortedIdxs[i] = string(idx)
	}
	slices.Sort(sortedIdxs)
	key := "calc:" + strings.Join(sortedSyms, ",") + ":" + strings.Join(sortedIdxs, ",")
	items, _, err := g.sfCalc.Do(ctx, key, func(c context.Context) ([]NormalizedCalcIndex, error) {
		return ScheduleTyped(g.Limiter, c, priority, "calcIndexes", func(inner context.Context) ([]NormalizedCalcIndex, error) {
			return g.upstream.CalcIndexes(inner, symbols, indexes)
		})
	})
	if items == nil {
		items = make([]NormalizedCalcIndex, 0)
	}
	return items, err
}

func (g *MarketGateway) GetTradingSession(ctx context.Context, priority Priority) ([]NormalizedTradingSession, error) {
	sessions, _, err := g.sfSession.Do(ctx, "tradingSession", func(c context.Context) ([]NormalizedTradingSession, error) {
		return ScheduleTyped(g.Limiter, c, priority, "tradingSession", g.upstream.TradingSession)
	})
	if sessions == nil {
		sessions = make([]NormalizedTradingSession, 0)
	}
	return sessions, err
}

func (g *MarketGateway) GetTradingDays(ctx context.Context, market MarketCode, begin, end string, priority Priority) (NormalizedTradingDays, error) {
	key := fmt.Sprintf("tradingDays:%s:%s:%s", market, begin, end)
	days, _, err := g.sfDays.Do(ctx, key, func(c context.Context) (NormalizedTradingDays, error) {
		return ScheduleTyped(g.Limiter, c, priority, "tradingDays", func(inner context.Context) (NormalizedTradingDays, error) {
			return g.upstream.TradingDays(inner, market, begin, end)
		})
	})
	if days.TradingDays == nil {
		days.TradingDays = make([]string, 0)
	}
	if days.HalfTradingDays == nil {
		days.HalfTradingDays = make([]string, 0)
	}
	return days, err
}

func (g *MarketGateway) Close() {
	g.quoteBatcher.Close()
	g.staticBatcher.Close()
	g.Subscriptions.Close()
	g.Limiter.Close()
	g.quoteCache.Clear()
	g.staticCache.Clear()
	g.klineCache.Clear()
}

func sortCandlesCopy(rows []NormalizedCandlestick) []NormalizedCandlestick {
	if len(rows) == 0 {
		return make([]NormalizedCandlestick, 0)
	}
	out := slices.Clone(rows)
	slices.SortFunc(out, func(a, b NormalizedCandlestick) int {
		return cmp.Compare(a.Time, b.Time)
	})
	return out
}
