package hub

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	historyUnsupportedTTL = 6 * time.Hour
	defaultNewsTTL        = 3 * time.Minute
	defaultStockDetailTTL = 30 * time.Minute
)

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

// HistoryGuard reports what the 301607 guard actually knows. The guard is
// process-local: nothing on disk records it, so after a restart the hub can
// claim neither that the vendor quota recovered nor that it is still blocked.
// RestartSemantics stays UNKNOWN until that is settled with a real quota probe.
type HistoryGuard struct {
	Active           bool   `json:"active"`
	UntilMs          *int64 `json:"untilMs"`
	Persisted        bool   `json:"persisted"`
	Source           string `json:"source"`
	RestartSemantics string `json:"restartSemantics"`
}

// HistoryGuardRestartSemanticsUnknown is the fail-closed value reported while
// the post-restart guard behaviour has not been agreed with the vendor contract.
const HistoryGuardRestartSemanticsUnknown = "UNKNOWN"

// HistoryContractHealth reports which cursor contract the deployment declares and
// whether strict history mode may be served under it.
type HistoryContractHealth struct {
	Declared    string `json:"declared"`
	Timezone    string `json:"timezone"`
	Boundary    string `json:"boundary"`
	Version     string `json:"version"`
	StrictReady bool   `json:"strictReady"`
	Evidence    string `json:"evidence,omitempty"`
}

type GatewayHealth struct {
	CandleDiagnostics CandleDiagnosticHealth `json:"candleDiagnostics"`
	NativeCandleDiagnostics *NativeCandleHealth `json:"nativeCandleDiagnostics,omitempty"`
	CandleRequests CandleRequestHealth `json:"candleRequests"`
	Persistence *PersistentCacheHealth `json:"persistence,omitempty"`
	Status                  string                      `json:"status"`
	AuthRequired            bool                        `json:"authRequired"`
	UptimeSec               int64                       `json:"uptimeSec"`
	Upstream                UpstreamMeta                `json:"upstream"`
	RateLimiter             RateLimiterStats            `json:"rateLimiter"`
	Subscriptions           SubscriptionStats           `json:"subscriptions"`
	Caches                  GatewayCachesHealth         `json:"caches"`
	HistoryUnsupportedUntil *int64                      `json:"historyUnsupportedUntil"`
	HistoryGuard            HistoryGuard                `json:"historyGuard"`
	HistoryContract         HistoryContractHealth       `json:"historyContract"`
	PushDroppedCount        int64                       `json:"pushDroppedCount,omitzero"`
	IngressDrops            *IngressDropStats           `json:"ingressDrops,omitempty"`
	StaleEpochDroppedCount  int64                       `json:"staleEpochDroppedCount,omitzero"`
	CalendarSkippedCount    int64                       `json:"calendarSkippedCount,omitzero"`
	CalendarSkipBreakdown   *CalendarSkipStats          `json:"calendarSkipBreakdown,omitempty"`
	DownstreamDroppedCount  int64                       `json:"downstreamDroppedCount,omitzero"`
	DownstreamDrops         *DownstreamDropStats        `json:"downstreamDrops,omitempty"`
	DownstreamOverflowCount int64                       `json:"downstreamOverflowCount,omitzero"`
	DirtyCandleSeriesCount  int                         `json:"dirtyCandleSeriesCount,omitzero"`
	Calendars               map[string]CalendarCoverage `json:"calendars,omitempty"`
	// OvernightMode says whether the 23/5 global session is synthesized or only
	// counted: clients must not infer coverage from the presence of ticks.
	OvernightMode string `json:"overnightMode,omitempty"`
	// USSessionSchedule says which US session table applies today (legacy-16h before
	// the exchange cutover, 235 after), so a missing overnight bar is explainable.
	USSessionSchedule string `json:"usSessionSchedule,omitempty"`
	US235Cutover      string `json:"us235Cutover,omitempty"`
	// CandleInvalidations explains why series stopped synthesizing: without it a
	// non-zero dirtyCandleSeriesCount cannot be diagnosed from health alone.
	CandleInvalidations map[string]int `json:"candleInvalidations,omitempty"`
}

type QuotesResponse struct {
	Fresh          bool              `json:"fresh,omitempty"`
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
	Upstream          UpstreamQuoteClient
	Config            HubConfig
	Now               func() time.Time
	CNFallback        CNFundamentalFallback
	DisableCNFallback bool
}

// MarketGateway orchestrates caches, micro-batching, singleflight dedup,
// priority rate limiting, 301607 quota isolation, and live subscription fallback.
type MarketGateway struct {
	candleDiagnostics candleDiagnosticCounters
	candleRequests candleRequestCounters
	persistent *persistentCache
	Limiter       *PriorityRateLimiter
	Subscriptions *SubscriptionHub

	upstream    UpstreamQuoteClient
	config      HubConfig
	now         func() time.Time
	startedAt   time.Time
	quoteTTL    time.Duration
	staticTTL   time.Duration
	quoteCache       *TTLCache[string, NormalizedQuote]
	staticCache      *TTLCache[string, NormalizedStaticInfo]
	klineCache       *TTLCache[string, []NormalizedCandlestick]
	newsCache        *TTLCache[string, []NormalizedNewsItem]
	stockDetailCache *TTLCache[string, NormalizedStockDetail]
	cnFallback       CNFundamentalFallback

	quoteBatcher  *SymbolBatcher[NormalizedQuote]
	staticBatcher *SymbolBatcher[NormalizedStaticInfo]

	sfCandles  *Singleflight[[]NormalizedCandlestick]
	freshCandles *freshCandleCoordinator
	sfDepth    *Singleflight[NormalizedDepth]
	sfTrades   *Singleflight[[]NormalizedTrade]
	sfIntraday *Singleflight[[]NormalizedIntradayLine]
	sfCalc     *Singleflight[[]NormalizedCalcIndex]
	sfSession  *Singleflight[[]NormalizedTradingSession]
	sfDays        *Singleflight[NormalizedTradingDays]
	sfNews        *Singleflight[[]NormalizedNewsItem]
	sfStockDetail *Singleflight[NormalizedStockDetail]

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
		// History work gets its own slot budget so a history burst cannot
		// occupy the concurrency live subscriptions need.
		HistoryConcurrency: cfg.HistoryConcurrency,
		Now:                nowFn,
	})
	// Quota is charged per wire command at wsDo, not per logical task. Share the
	// limiter with the upstream so refreshes/resubscribes outside the scheduler
	// are billed too; no nested task is created by the charge.
	if setter, ok := opts.Upstream.(interface{ SetWireLimiter(*PriorityRateLimiter) }); ok {
		setter.SetWireLimiter(limiter)
	}
	quoteBatcher := NewSymbolBatcher(SymbolBatcherOptions[NormalizedQuote]{
		Window:       40 * time.Millisecond,
		MaxBatchSize: 500,
		Limiter:      limiter,
		Label:        "quote",
		KeyOf:        func(item NormalizedQuote) string { return item.Symbol },
		FetchBatch:   opts.Upstream.Quote,
	})
	freshCandles:=newFreshCandleCoordinator(opts.Upstream,limiter)
	persistent := newPersistentCache(cfg)
	var auditCache *MarketGateway
	if persistent != nil && persistent.store != nil {
		auditCache = &MarketGateway{persistent:persistent,upstream:opts.Upstream,config:cfg,now:nowFn}
		freshCandles.persistence = auditCache
	}
	subs := NewSubscriptionHub(SubscriptionHubOptions{
		Upstream:         opts.Upstream,
		Limiter:          limiter,
		MaxSubscriptions: cfg.MaxSubscriptions,
		UnifiedUSSessions: cfg.UnifiedUSSessions,
		UnsubGrace:       time.Duration(cfg.UnsubGraceMs) * time.Millisecond,
		Now:              nowFn,
		quoteBatcher: quoteBatcher,
		freshCandles: freshCandles,
		persistentAudit: auditCache,
	})

	var cnFallback CNFundamentalFallback
	if !opts.DisableCNFallback {
		cnFallback = opts.CNFallback
		if cnFallback == nil {
			cnFallback = NewEastmoneyCNFallback(nil)
		}
	}

	g := &MarketGateway{
		candleDiagnostics:candleDiagnosticCounters{freshTask:&freshCandles.diagnostic,freshCoordinator:freshCandles},
		Limiter:       limiter,
		Subscriptions: subs,
		upstream:      opts.Upstream,
		config:        cfg,
		now:           nowFn,
		startedAt:     nowFn(),
		quoteTTL:      time.Duration(cfg.QuoteTTLMs) * time.Millisecond,
		staticTTL:     time.Duration(cfg.StaticTTLMs) * time.Millisecond,
		quoteBatcher: quoteBatcher,
		freshCandles: freshCandles,
		quoteCache:       NewTTLCache[string, NormalizedQuote](2000, nowFn),
		staticCache:      NewTTLCache[string, NormalizedStaticInfo](4000, nowFn),
		klineCache:       NewTTLCache[string, []NormalizedCandlestick](2000, nowFn),
		newsCache:        NewTTLCache[string, []NormalizedNewsItem](1000, nowFn),
		stockDetailCache: NewTTLCache[string, NormalizedStockDetail](500, nowFn),
		cnFallback:       cnFallback,
		sfCandles:        NewSingleflight[[]NormalizedCandlestick](),
		sfDepth:          NewSingleflight[NormalizedDepth](),
		sfTrades:         NewSingleflight[[]NormalizedTrade](),
		sfIntraday:       NewSingleflight[[]NormalizedIntradayLine](),
		sfCalc:           NewSingleflight[[]NormalizedCalcIndex](),
		sfSession:        NewSingleflight[[]NormalizedTradingSession](),
		sfDays:           NewSingleflight[NormalizedTradingDays](),
		sfNews:           NewSingleflight[[]NormalizedNewsItem](),
		sfStockDetail:    NewSingleflight[NormalizedStockDetail](),
	}

	g.staticBatcher = NewSymbolBatcher(SymbolBatcherOptions[NormalizedStaticInfo]{
		Window:       40 * time.Millisecond,
		MaxBatchSize: 500,
		Limiter:      limiter,
		Label:        "staticInfo",
		KeyOf:        func(item NormalizedStaticInfo) string { return item.Symbol },
		FetchBatch:   opts.Upstream.StaticInfo,
	})
	g.persistent = persistent
	return g
}

func (g *MarketGateway) GetMeta(ctx context.Context) (UpstreamMeta, error) {
	return g.upstream.Meta(ctx)
}

// ingressStaleEpochDrops reads the quarantine counter for health without
// forcing every upstream implementation to expose it.
func ingressStaleEpochDrops(upstream UpstreamQuoteClient) int64 {
	if observer, ok := upstream.(interface{ StaleEpochDroppedCount() int64 }); ok {
		return observer.StaleEpochDroppedCount()
	}
	return 0
}

// historyContractHealth projects the cursor contract into health so an operator
// can see whether strict history mode is actually servable.
func historyContractHealth(contract HistoryCursorContract) HistoryContractHealth {
	return HistoryContractHealth{
		Declared:    gDeclared(contract),
		Timezone:    contract.Timezone,
		Boundary:    contract.Boundary,
		Version:     contract.Version,
		StrictReady: contract.Verified(),
		Evidence:    contract.Evidence,
	}
}

func gDeclared(contract HistoryCursorContract) string {
	if contract.Verified() {
		return HistoryContractDeclaredProbed
	}
	return HistoryContractDeclaredUnverified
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
	var pushDropped int64
	var ingressDrops *IngressDropStats
	if observer, ok := g.upstream.(interface{ PushDroppedCount() int64 }); ok {
		pushDropped = observer.PushDroppedCount()
	}
	if observer, ok := g.upstream.(interface{ IngressDropStats() IngressDropStats }); ok {
		stats := observer.IngressDropStats()
		if stats.Total > 0 {
			stats.Total = pushDropped
			ingressDrops = &stats
		}
	}
	staleEpochDropped := ingressStaleEpochDrops(g.upstream)
	var dirtySeries int
	if observer, ok := g.upstream.(interface{ DirtyCandleSeriesCount() int }); ok {
		dirtySeries = observer.DirtyCandleSeriesCount()
	}
	var calendars map[string]CalendarCoverage
	if observer, ok := g.upstream.(interface {
		CalendarCoverages() map[MarketCode]CalendarCoverage
	}); ok {
		coverages := observer.CalendarCoverages()
		if len(coverages) > 0 {
			calendars = make(map[string]CalendarCoverage, len(coverages))
			for market, coverage := range coverages {
				calendars[string(market)] = coverage
			}
		}
	}
	var candleInvalidations map[string]int
	if observer, ok := g.upstream.(interface{ CandleInvalidations() map[string]int }); ok {
		candleInvalidations = observer.CandleInvalidations()
	}
	var overnightMode string
	if observer, ok := g.upstream.(interface{ OvernightMode() string }); ok {
		overnightMode = observer.OvernightMode()
	}
	var calendarSkipped int64
	if observer, ok := g.upstream.(interface{ CalendarSkippedCount() int64 }); ok {
		calendarSkipped = observer.CalendarSkippedCount()
	}
	var skipBreakdown *CalendarSkipStats
	if observer, ok := g.upstream.(interface{ CalendarSkipStats() CalendarSkipStats }); ok {
		stats := observer.CalendarSkipStats()
		if stats.Total > 0 {
			skipBreakdown = &stats
		}
	}

	return GatewayHealth{
		CandleRequests: g.candleRequests.snapshot(),
		CandleDiagnostics:g.candleDiagnostics.snapshot(),
		NativeCandleDiagnostics:nativeCandleHealth(g.upstream),
		Persistence: g.persistent.health(),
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
		HistoryContract:         historyContractHealth(g.HistoryCursorContract("")),
		HistoryGuard: HistoryGuard{
			Active:           histUntil != nil,
			UntilMs:          histUntil,
			Persisted:        false,
			Source:           "process",
			RestartSemantics: HistoryGuardRestartSemanticsUnknown,
		},
		PushDroppedCount:        pushDropped,
		IngressDrops:            ingressDrops,
		StaleEpochDroppedCount:  staleEpochDropped,
		CalendarSkippedCount:    calendarSkipped,
		CalendarSkipBreakdown:   skipBreakdown,
		DownstreamDroppedCount:  g.Subscriptions.DownstreamDroppedCount(),
		DownstreamDrops:         g.Subscriptions.downstreamDropsHealth(),
		DownstreamOverflowCount: g.Subscriptions.DownstreamOverflowCount(),
		DirtyCandleSeriesCount:  dirtySeries,
		Calendars:               calendars,
		OvernightMode:           overnightMode,
		USSessionSchedule:       SessionScheduleName(now.In(tzNewYork)),
		US235Cutover:            US235Cutover,
		CandleInvalidations:     candleInvalidations,
	}, nil
}

func (g *MarketGateway) GetQuotes(ctx context.Context, symbols []string, priority Priority) (QuotesResponse, error) {
	return g.getQuotes(ctx, symbols, priority, false)
}

// GetFreshQuotes bypasses both the live subscription and TTL caches. It
// retains the shared batcher and rate limiter; callers must merge by event time.
func (g *MarketGateway) GetFreshQuotes(ctx context.Context, symbols []string, priority Priority) (QuotesResponse, error) {
	return g.getQuotes(ctx, symbols, priority, true)
}

func (g *MarketGateway) getQuotes(ctx context.Context, symbols []string, priority Priority, fresh bool) (QuotesResponse, error) {
	results := make(map[string]NormalizedQuote, len(symbols))
	var missing []string
	cacheHitCount := 0
	streamHitCount := 0

	for _, sym := range symbols {
		if fresh {
			missing = append(missing, sym)
			continue
		}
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
		Fresh:          fresh,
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
	return g.getCandlesticks(ctx, symbol, period, count, adjust, session, priority, false)
}

// GetFreshCandlesticks returns an upstream snapshot, not the potentially
// incomplete live series. The existing singleflight and limiter still apply.
func (g *MarketGateway) GetFreshCandlesticks(ctx context.Context, symbol string, period PeriodKey, count int, adjust AdjustMode, session SessionMode, priority Priority) (KlineResult, error) {
	return g.getCandlesticks(ctx, symbol, period, count, adjust, session, priority, true)
}

func (g *MarketGateway) getCandlesticks(ctx context.Context, symbol string, period PeriodKey, count int, adjust AdjustMode, session SessionMode, priority Priority, fresh bool) (KlineResult, error) {
	baseKey := fmt.Sprintf("%s:%s:%d:%s:%s", symbol, period, count, adjust, session)
	if !fresh {
		if liveBars, ok := g.Subscriptions.GetLiveCandlesticks(symbol, period, count, adjust, session); ok {
			g.candleDiagnostics.live.Add(1)
			return KlineResult{Candles: liveBars, Source: "stream"}, nil
		}
	}
	scope:=g.requestScope(ctx,symbol,period,adjust,session)
	cacheKey,slot,version,ttlOK:=g.candleTTLKey(ctx,baseKey,symbol,period,adjust,session)
	if !fresh {
		if ttlOK {
			if cached,ok:=g.klineCache.Get(cacheKey);ok && (slot==nil||g.sameCandleTTLKey(ctx,cacheKey,baseKey,symbol,period,adjust,session)){
				g.candleDiagnostics.ttl.Add(1)
				return KlineResult{Candles:cached,Source:"cache"},nil
			}
		}
	}

	var bars []NormalizedCandlestick
	var coalesced bool
	var err error
	if fresh {
		g.candleDiagnostics.freshDispatch.Add(1)
		var result freshCandleResult
		result,coalesced,err=g.freshCandles.fetchHTTP(ctx,symbol,period,count,adjust,session,priority)
		bars=result.rows
		if err==nil{g.compareFreshPage(ctx,result)}
	} else if slot!=nil&&(!ttlOK||!scope.share()){
		g.candleDiagnostics.normalDispatch.Add(1)
		// Unknown permission scope must not join an older scoped request
		// or share unscoped results across an account transition.
		bars,err=g.persistentLatest(ctx,symbol,period,count,adjust,session,priority)
	} else {
		g.candleDiagnostics.normalDispatch.Add(1)
		bars,coalesced,err=g.sfCandles.DoPriority(ctx, cacheKey, priority, func(c context.Context) ([]NormalizedCandlestick, error) {
			return g.persistentLatest(c, symbol, period, count, adjust, session, priority)
		})
	}
	if err != nil {
		return KlineResult{}, err
	}
	if !scope.current(g,ctx,symbol,period,adjust,session){return KlineResult{},changedCandleScope()}

	sorted := sortCandlesCopy(bars)
	if fresh&&slot!=nil{
		// Do not publish a shared snapshot under a new version if another
		// integrity event occurred after this caller started.
		if slot.load()==version{slot.bump()}
		// The response remains fresh; the next ordinary read independently
		// validates its cache. Never republish an old in-flight response.
	}else if ttlOK && (slot==nil||g.sameCandleTTLKey(ctx,cacheKey,baseKey,symbol,period,adjust,session)){
		g.klineCache.Set(cacheKey,sorted,klineTTL(period))
	}
	return KlineResult{
		Candles:   sorted,
		Source:    "upstream",
		Coalesced: coalesced,
	}, nil
}

func (g *MarketGateway) GetHistoryCandlesticks(ctx context.Context, opts HistoryKlineOptions) ([]NormalizedCandlestick, bool, error) {
	return g.getHistoryCandlesticks(ctx, opts, true)
}

// Legacy HTTP history may be an anchored recovery continuation. The client
// does not identify it separately from scrollback. Preserve direct vendor
// reads for that route, but continue observing valid pages for persistence.
func (g *MarketGateway) getHistoryCandlesticks(ctx context.Context, opts HistoryKlineOptions, allowPersistentRead bool) ([]NormalizedCandlestick, bool, error) {
	cacheReads := allowPersistentRead || g.persistent == nil || g.persistent.store == nil
	if cacheReads {
		if rows, ok := g.persistentHistoryRead(ctx, opts); ok {g.candleDiagnostics.historyDense.Add(1);return rows, false, nil }
		if rows,ok:=g.persistentPageRead(ctx,opts);ok{g.candleDiagnostics.historyPage.Add(1);return rows,false,nil}
	}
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

	// Do not join a cache-eligible task: it may return a local or merged page.
	if !cacheReads { key += ":vendor-only";g.candleDiagnostics.legacyDirect.Add(1) }
	scope:=g.requestScope(ctx,opts.Symbol,opts.Period,opts.Adjust,opts.Session)
	work:=func(c context.Context) ([]NormalizedCandlestick, error) {
		if !scope.current(g,c,opts.Symbol,opts.Period,opts.Adjust,opts.Session){return nil,changedCandleScope()}
		obs := g.persistentHistoryBegin(c, opts)
		if cacheReads {
			if rows, ok, err := g.fillPersistentHistory(c, obs, opts, priority); ok || err != nil { return rows, err }
			// A rejected partial fetch may have invalidated coverage. Reserve a new fence before the full fallback.
			if obs != nil { obs = g.persistentHistoryBegin(c, opts) }
		}
		pageObs:=g.persistentPageBegin(c,opts,obs)
		rejectedCut:=g.captureRejectedPage(c,opts.Symbol,opts.Period,opts.Adjust,opts.Session)
		rows, err := diagnoseCandleTask(&g.candleDiagnostics.historyTask,g.Limiter, c, priority, "history_candlesticks", func(inner context.Context) ([]NormalizedCandlestick, error) {
			if opts.Mode == "date" {
				return g.upstream.HistoryCandlesticksByDate(inner, opts.Symbol, opts.Period, opts.Adjust, opts.Start, opts.End, opts.Session)
			}
			return g.upstream.HistoryCandlesticksByOffset(inner, opts.Symbol, opts.Period, opts.Adjust, opts.Forward, opts.Datetime, count, opts.Session)
		})
		if !scope.current(g,c,opts.Symbol,opts.Period,opts.Adjust,opts.Session){return nil,changedCandleScope()}
		g.rejectVendorPage(c,opts.Symbol,opts.Period,opts.Adjust,opts.Session,rejectedCut,err)
		if err == nil {
			if obs!=nil && exactHistoryRows(sortCandlesCopy(rows),obs.wanted,SessionMode(obs.key.Session)){g.persistentHistoryCommit(c,obs,rows)}else if pageObs!=nil{g.persistentPageCommit(c,pageObs,opts,rows)}else{
				g.persistentHistoryCommit(c,obs,rows)
				if obs==nil{g.compareFreshPage(c,freshCandleResult{cut:rejectedCut,wireRows:sortCandlesCopy(rows)})}
			}
		}
		return rows, err
	}
	var bars []NormalizedCandlestick
	var coalesced bool
	var err error
	if scope.share(){bars,coalesced,err=g.sfCandles.DoPriority(ctx,scope.key(key),priority,work)}else{bars,err=work(ctx)}
	if err != nil {
		if hubErr, ok := errors.AsType[*HubError](err); ok && hubErr.IsLimitZeroQuotaExceeded() {
			g.histMu.Lock()
			g.historyUnsupportedUntil = g.now().Add(historyUnsupportedTTL)
			g.histMu.Unlock()
		}
		return nil, false, err
	}

	if !scope.current(g,ctx,opts.Symbol,opts.Period,opts.Adjust,opts.Session){return nil,false,changedCandleScope()}
	return sortCandlesCopy(bars), coalesced, nil
}

// HistoryCursorContract reports the vendor cursor semantics the hub asserts for
// this request. Unverified dimensions stay UNKNOWN rather than being inferred.
func (g *MarketGateway) HistoryCursorContract(datetime string) HistoryCursorContract {
	contract := HistoryCursorContractFor(g.config.HistoryCursorContract, datetime)
	if observer, ok := g.upstream.(interface {
		HistoryCursorTimezone() string
		HistoryCursorBoundary() string
		HistoryContractVersion() string
	}); ok {
		contract.Timezone = observer.HistoryCursorTimezone()
		contract.Boundary = observer.HistoryCursorBoundary()
		contract.Version = observer.HistoryContractVersion()
	}
	return contract
}

func (g *MarketGateway) GetDepth(ctx context.Context, symbol string, priority Priority) (NormalizedDepth, error) {
	depth, _, err := g.sfDepth.DoPriority(ctx, "depth:"+symbol, priority, func(c context.Context) (NormalizedDepth, error) {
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
	trades, _, err := g.sfTrades.DoPriority(ctx, key, priority, func(c context.Context) ([]NormalizedTrade, error) {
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
	lines, _, err := g.sfIntraday.DoPriority(ctx, key, priority, func(c context.Context) ([]NormalizedIntradayLine, error) {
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
	items, _, err := g.sfCalc.DoPriority(ctx, key, priority, func(c context.Context) ([]NormalizedCalcIndex, error) {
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
	sessions, _, err := g.sfSession.DoPriority(ctx, "tradingSession", priority, func(c context.Context) ([]NormalizedTradingSession, error) {
		return ScheduleTyped(g.Limiter, c, priority, "tradingSession", g.upstream.TradingSession)
	})
	if sessions == nil {
		sessions = make([]NormalizedTradingSession, 0)
	}
	return sessions, err
}

func (g *MarketGateway) GetTradingDays(ctx context.Context, market MarketCode, begin, end string, priority Priority) (NormalizedTradingDays, error) {
	key := fmt.Sprintf("tradingDays:%s:%s:%s", market, begin, end)
	days, _, err := g.sfDays.DoPriority(ctx, key, priority, func(c context.Context) (NormalizedTradingDays, error) {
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

// GetNews returns cached or freshly fetched news items for symbol in language.
func (g *MarketGateway) GetNews(ctx context.Context, symbol, language string, refresh bool, priority Priority) ([]NormalizedNewsItem, bool, error) {
	lang, err := ParseNewsLanguage(language, g.config.Language)
	if err != nil {
		return nil, false, err
	}
	cacheKey := fmt.Sprintf("news:%s:%s", symbol, lang)
	if !refresh {
		if cached, ok := g.newsCache.Get(cacheKey); ok {
			return slices.Clone(cached), true, nil
		}
	}
	nc, ok := g.upstream.(UpstreamNewsClient)
	if !ok {
		return nil, false, NewHubError(501, "NEWS_UNSUPPORTED", "Upstream does not support news")
	}
	sfKey := cacheKey
	if refresh {
		sfKey += ":refresh"
	}
	items, _, err := g.sfNews.DoPriority(ctx, sfKey, priority, func(c context.Context) ([]NormalizedNewsItem, error) {
		return ScheduleTyped(g.Limiter, c, priority, "news", func(inner context.Context) ([]NormalizedNewsItem, error) {
			return nc.News(inner, symbol, lang)
		})
	})
	if err != nil {
		return nil, false, err
	}
	if items == nil {
		items = make([]NormalizedNewsItem, 0)
	}
	g.newsCache.Set(cacheKey, slices.Clone(items), defaultNewsTTL)
	return slices.Clone(items), false, nil
}

// GetStockDetail returns cached or freshly aggregated fundamental and reference details for symbol.
func (g *MarketGateway) GetStockDetail(ctx context.Context, symbol, language string, refresh bool, priority Priority) (NormalizedStockDetail, bool, error) {
	lang, err := ParseNewsLanguage(language, g.config.Language)
	if err != nil {
		return NormalizedStockDetail{}, false, err
	}
	market, err := DetectMarket(symbol)
	if err != nil {
		return NormalizedStockDetail{}, false, err
	}
	cacheKey := fmt.Sprintf("detail:%s:%s", symbol, lang)
	if !refresh {
		if cached, ok := g.stockDetailCache.Get(cacheKey); ok {
			return cloneStockDetail(cached), true, nil
		}
	}
	sc, ok := g.upstream.(UpstreamStockDetailClient)
	if !ok {
		return NormalizedStockDetail{}, false, NewHubError(501, "STOCK_DETAIL_UNSUPPORTED", "Upstream does not support stock detail")
	}
	sfKey := cacheKey
	if refresh {
		sfKey += ":refresh"
	}
	detail, _, err := g.sfStockDetail.DoPriority(ctx, sfKey, priority, func(c context.Context) (NormalizedStockDetail, error) {
		res, e := ScheduleTyped(g.Limiter, c, priority, "stockDetail", func(inner context.Context) (NormalizedStockDetail, error) {
			return sc.StockDetail(inner, symbol, lang)
		})
		if e != nil {
			return NormalizedStockDetail{}, e
		}
		if res.Symbol == "" {
			res.Symbol = symbol
		}
		if res.Market == "" {
			res.Market = market
		}
		if res.Language == "" {
			res.Language = lang
		}
		if market == MarketCN && g.cnFallback != nil {
			if fbErr := g.cnFallback.EnrichCNStockDetail(c, symbol, lang, &res); fbErr != nil {
				res.Warnings = append(res.Warnings, fmt.Sprintf("cn_fallback: %v", fbErr))
			}
		}
		return res, nil
	})
	if err != nil {
		return NormalizedStockDetail{}, false, err
	}
	g.stockDetailCache.Set(cacheKey, cloneStockDetail(detail), defaultStockDetailTTL)
	return cloneStockDetail(detail), false, nil
}

func (g *MarketGateway) Close() {
	g.quoteBatcher.Close()
	g.staticBatcher.Close()
	g.Subscriptions.Close()
	g.Limiter.Close()
	g.quoteCache.Clear()
	g.staticCache.Clear()
	g.klineCache.Clear()
	g.newsCache.Clear()
	g.stockDetailCache.Clear()
	g.persistent.close()
}

func sortCandlesCopy(rows []NormalizedCandlestick) []NormalizedCandlestick {
	if len(rows) == 0 {
		return make([]NormalizedCandlestick, 0)
	}
	out := slices.Clone(rows)
	slices.SortFunc(out, compareCandleIdentity)
	return out
}
