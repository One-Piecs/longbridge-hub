package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxBufferedBytes            = 1_048_576
	maxCandleRing               = 1_000
	maxTradeRing                = 200
	defaultQuoteRefreshInterval = time.Minute
	quoteRefreshTimeout         = 10 * time.Second
	quoteRefreshBatchSize       = 50
	rollbackWireTimeout         = 10 * time.Second
	// recoveryRebuildTimeout bounds one series rebuild after an epoch change. It is
	// deliberately shorter than a normal request timeout so Close stays bounded.
	recoveryRebuildTimeout = 10 * time.Second
)

// outboundFrameClass decides what happens to a frame when a client socket is
// under backpressure (see DESIGN.md §4).
type outboundFrameClass uint8

const (
	// outboundReliable covers frames the client cannot reconstruct locally:
	// welcome/ack/snapshot/error/control, confirmed or revised candles and gap
	// notices. These are never silently dropped.
	outboundReliable outboundFrameClass = iota
	// outboundProvisional covers market ticks superseded by a later frame in the
	// same stream. They may be coalesced under backpressure, and each drop is
	// counted so the loss is observable rather than silent.
	outboundProvisional
	// outboundControl covers welcome/ack/error/control/gap/snapshot frames.
	// They share the reliability contract but travel on a separate bounded
	// path so a backlog of market ticks cannot delay a control reply.
	outboundControl
)

// DownstreamDropStats breaks dropped outbound frames down by class so an
// operator can tell coalesced market ticks from lost reliable or control state.
type DownstreamDropStats struct {
	Provisional int64 `json:"provisional"`
	Reliable    int64 `json:"reliable"`
	Control     int64 `json:"control"`
}

func controlFrameType(data []byte) bool {
	var frame struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(data, &frame) != nil {
		return false
	}
	switch frame.Type {
	case "welcome", "ack", "error", "control", "gap", "candlesticks_snapshot",
		// Reliable control plane: these must not be coalesced away, and a recovery
		// frame has to keep its order relative to the gap that follows it.
		"capabilities", "upstream_reconnected", "subscription_recovered":
		return true
	default:
		return false
	}
}

// OutboundSocket abstracts a connected WebSocket client session for hub fan-out.
type OutboundSocket interface {
	IsOpen() bool
	BufferedAmount() int
	Send(data []byte) error
	Close(code int, reason string) error
}

// ClientSession represents one connected /v1/stream WebSocket client.
type ClientSession struct {
	ID int64
	WS OutboundSocket
	// Reliable marks a protocol=reliable-v1 connection. Such a client receives a
	// capabilities frame instead of the legacy welcome, because an unknown frame
	// type would make a strict reliable client fail closed.
	Reliable      bool
	marketKeys    map[string]struct{}
	candleKeys    map[string]SessionMode
	candlePending map[string]*clientCandlePending
}

type clientCandlePending struct {
	notices []map[string]any
	events    []NormalizedPushCandlestick
	overflow  bool
	ambiguous bool
}

type marketSubEntry struct {
	symbol            string
	channel           SubscribeChannel
	refCount          int
	graceTimer        *time.Timer
	graceGeneration   uint64
	lastQuoteAttempt  time.Time
	quoteRefreshing   bool
	sessionGeneration uint64
	lastSession       TradeSessionName
	lastSessionTime   int64
	// lastTransitionTime is the observation that last crossed a session or day
	// boundary. Any refresh snapshot older than it predates the invalidation and
	// must not restore the cleared prevClose references.
	lastTransitionTime int64
}

type candleSubEntry struct {
	symbol            string
	period            PeriodKey
	session           SessionMode
	refCount          int
	graceTimer        *time.Timer
	graceGeneration   uint64
	bootstrap         *candleBootstrap
	ambiguousNotified bool
	lastAudit time.Time
	lastActivity time.Time
	auditMismatch bool
	auditPending map[barRevisionKey]struct{}
	auditOverflow bool
}

type candleBootstrap struct {
	previous  []NormalizedCandlestick
	pending   []NormalizedCandlestick
	uncertain bool
}

type liveQuoteEntry struct {
	quote     NormalizedQuote
	updatedAt time.Time
}

type liveCandleEntry struct {
	session   SessionMode
	bars      []NormalizedCandlestick
	uncertain bool
}

type SubscriptionStats struct {
	ClientsRegistered uint64 `json:"clientsRegistered"`
	ClientsRemoved uint64 `json:"clientsRemoved"`
	PeakClients uint64 `json:"peakClients"`
	CandleSubscribeDecisions uint64 `json:"candleSubscribeDecisions"`
	CandleSeedDecisions uint64 `json:"candleSeedDecisions"`
	CandleReuseDecisions uint64 `json:"candleReuseDecisions"`
	ConnectedClients         int   `json:"connectedClients"`
	UniqueSymbols            int   `json:"uniqueSymbols"`
	MaxSubscriptions         int   `json:"maxSubscriptions"`
	MarketSubscriptions      int   `json:"marketSubscriptions"`
	CandlestickSubscriptions int   `json:"candlestickSubscriptions"`
	LiveQuoteSnapshots       int   `json:"liveQuoteSnapshots"`
	LiveCandleSeries         int   `json:"liveCandleSeries"`
	BootstrapUncertainCount  int64 `json:"bootstrapUncertainCount,omitzero"`
	TransportEpochGapCount   int64 `json:"transportEpochGapCount,omitzero"`
	// StaleCandleMergeCount counts live rows rejected because the cache already
	// held a newer revision or a confirmed version of the same bar.
	StaleCandleMergeCount int64 `json:"staleCandleMergeCount,omitzero"`
	// CandleMergeConflictCount counts two different states claiming the same bar
	// revision. That is not resolvable locally, so the series is marked
	// uncertain and the event is dropped instead of picking a winner.
	CandleMergeConflictCount int64 `json:"candleMergeConflictCount,omitzero"`
	CandleAuditAttempts int64 `json:"candleAuditAttempts,omitzero"`
	CandleAuditFailures int64 `json:"candleAuditFailures,omitzero"`
	CandleAuditMismatches int64 `json:"candleAuditMismatches,omitzero"`
	CandleAuditDirtySeries int `json:"candleAuditDirtySeries,omitzero"`
	// Due counts include work currently waiting for a scheduler slot.
	// Attempt age is scheduler telemetry, not the exchange quote timestamp.
	QuoteRefreshDue int `json:"quoteRefreshDue"`
	QuoteRefreshMissingSnapshots int `json:"quoteRefreshMissingSnapshots"`
	QuoteRefreshOldestAttemptMs int64 `json:"quoteRefreshOldestAttemptMs"`
	CandleAuditDue int `json:"candleAuditDue"`
	CandleAuditOldestAttemptMs int64 `json:"candleAuditOldestAttemptMs"`
}

// SubscriptionHub multiplexes upstream WebSocket subscriptions with refcounting,
// grace-period unsubscribe, snapshot replay, and thread-safe fan-out.
type SubscriptionHub struct {
	upstream             UpstreamQuoteClient
	limiter              *PriorityRateLimiter
	maxSubscriptions     int
	unifiedUSSessions    bool
	unsubGrace           time.Duration
	now                  func() time.Time
	quoteRefreshInterval time.Duration
	quoteBatcher *SymbolBatcher[NormalizedQuote]
	freshCandles *freshCandleCoordinator
	persistentAudit *MarketGateway
	ctx                  context.Context
	cancel               context.CancelFunc
	quoteBroadcastMu     sync.Mutex
	lastQuoteBatch       time.Time
	quoteBatchRunning    bool

	mu sync.Mutex // Protects maps, client set, symbol lanes, and ring buffers.

	nextClientID int64
	clientsRegistered,clientsRemoved,peakClients uint64
	candleSubscribeDecisions,candleSeedDecisions,candleReuseDecisions uint64
	clients      map[*ClientSession]struct{}
	symbolLanes  map[string]chan struct{}
	marketSubs   map[string]*marketSubEntry
	candleSubs   map[string]*candleSubEntry

	liveQuotes  map[string]*liveQuoteEntry
	liveCandles map[string]*liveCandleEntry
	liveDepth   map[string]NormalizedDepth
	liveTrades  map[string][]NormalizedTrade
	liveBrokers map[string]NormalizedBrokers

	closed             bool
	bootstrapUncertain int64
	// Candle rows whose state lost to the cached one (older revision, or a
	// provisional duplicate of a confirmed bar) and rows that contradict the
	// cached row at the same revision are not broadcast.
	staleCandleMerges    int64
	candleMergeConflicts int64

	// Downstream backpressure accounting. Slow clients must never silently lose
	// control, snapshot or confirmed frames; those either get a gap frame or the
	// connection is closed. Provisional market ticks may be coalesced on the
	// wire but every drop is counted.
	downstreamDropped        atomic.Int64
	downstreamDroppedProvis  atomic.Int64
	downstreamDroppedReliab  atomic.Int64
	downstreamDroppedControl atomic.Int64
	downstreamOverflow       atomic.Int64

	// epochGapCount counts live-cache resets announced as gaps on reconnect.
	epochGapCount int64
	// recoveryState and upstreamEpoch are the last values the upstream reported, so
	// recovery frames can carry them without asking the upstream again.
	recoveryState string
	upstreamEpoch int64
	// epochRecovery keeps one series-rebuild pass at a time: an epoch change already
	// dropped the caches, so overlapping passes would only duplicate wire calls.
	// epochRecoveryWG lets Close wait for a pass instead of leaving it running against
	// a closed hub.
	epochRecovery   atomic.Bool
	epochRecoveryWG sync.WaitGroup
	candleAuditWG sync.WaitGroup
	candleAuditAttempts, candleAuditFailures, candleAuditMismatches int64
}

type SubscriptionHubOptions struct {
	Upstream             UpstreamQuoteClient
	Limiter              *PriorityRateLimiter
	MaxSubscriptions     int
	UnifiedUSSessions    bool
	UnsubGrace           time.Duration
	Now                  func() time.Time
	QuoteRefreshInterval time.Duration
	quoteBatcher *SymbolBatcher[NormalizedQuote]
	freshCandles *freshCandleCoordinator
	persistentAudit *MarketGateway
}

func NewSubscriptionHub(opts SubscriptionHubOptions) *SubscriptionHub {
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	maxSubs := opts.MaxSubscriptions
	if maxSubs <= 0 {
		maxSubs = 480
	}
	interval := opts.QuoteRefreshInterval
	if interval < 12*time.Nanosecond {
		interval = defaultQuoteRefreshInterval
	}
	hubCtx, hubCancel := context.WithCancel(context.Background())
	h := &SubscriptionHub{
		upstream:             opts.Upstream,
		limiter:              opts.Limiter,
		maxSubscriptions:     maxSubs,
		unifiedUSSessions:    opts.UnifiedUSSessions,
		unsubGrace:           opts.UnsubGrace,
		now:                  nowFn,
		quoteRefreshInterval: interval,
		quoteBatcher: opts.quoteBatcher,
		freshCandles: opts.freshCandles,
		persistentAudit: opts.persistentAudit,
		ctx:                  hubCtx,
		cancel:               hubCancel,
		nextClientID:         1,
		clients:              make(map[*ClientSession]struct{}),
		symbolLanes:          make(map[string]chan struct{}),
		marketSubs:           make(map[string]*marketSubEntry),
		candleSubs:           make(map[string]*candleSubEntry),
		liveQuotes:           make(map[string]*liveQuoteEntry),
		liveCandles:          make(map[string]*liveCandleEntry),
		liveDepth:            make(map[string]NormalizedDepth),
		liveTrades:           make(map[string][]NormalizedTrade),
		liveBrokers:          make(map[string]NormalizedBrokers),
	}
	h.upstream.SetListeners(UpstreamListeners{
		OnQuote:         h.handleQuotePush,
		OnCandlestick:   h.handleCandlestickPush,
		OnCandlePricePreview: h.handleCandlePricePreview,
		OnDepth:         h.handleDepthPush,
		OnTrades:        h.handleTradesPush,
		OnBrokers:       h.handleBrokersPush,
		OnEpochChange:   h.handleTransportEpochChange,
		OnRecoveryState: h.handleRecoveryStateChange,
	})
	go h.runQuoteRefresh()
	if h.unifiedUSSessions {
		h.candleAuditWG.Go(h.runCandleAudit)
	}
	return h
}

func (h *SubscriptionHub) RegisterClient(ws OutboundSocket) *ClientSession {
	h.mu.Lock()
	_, reliable := reliableSocketOf(ws)
	session := &ClientSession{
		ID:            h.nextClientID,
		WS:            ws,
		Reliable:      reliable,
		marketKeys:    make(map[string]struct{}),
		candleKeys:    make(map[string]SessionMode),
		candlePending: make(map[string]*clientCandlePending),
	}
	h.nextClientID++
	h.clients[session] = struct{}{}
	h.clientsRegistered++
	h.peakClients=max(h.peakClients,uint64(len(h.clients)))
	ts := h.now().UTC().Format("2006-01-02T15:04:05.000Z")
	maxSubs := h.maxSubscriptions
	h.mu.Unlock()

	if reliable {
		// Capabilities owns the first frame on a reliable connection.
		return session
	}
	h.sendJSON(ws, map[string]any{
		"type":             "welcome",
		"clientId":         session.ID,
		"maxSubscriptions": maxSubs,
		"timestamp":        ts,
	})
	return session
}

// MaxSubscriptions reports the per-client subscription cap advertised during
// registration.
func (h *SubscriptionHub) MaxSubscriptions() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.maxSubscriptions
}

func (h *SubscriptionHub) RemoveClient(session *ClientSession) {
	if session == nil {
		return
	}
	h.mu.Lock()
	if _, ok := h.clients[session]; !ok {
		h.mu.Unlock()
		return
	}
	delete(h.clients, session)
	h.clientsRemoved++
	for key := range session.marketKeys {
		delete(session.marketKeys, key)
		h.decrementMarketRefLocked(key)
	}
	for key := range session.candleKeys {
		delete(session.candleKeys, key)
		delete(session.candlePending, key)
		h.decrementCandleRefLocked(key)
	}
	h.mu.Unlock()
}

// TryHandleFastPath answers frames that must never wait behind a slow command
// (today: keepalive) and reports whether the frame was consumed. Everything else
// returns false and is queued for the per-client command worker.
func (h *SubscriptionHub) TryHandleFastPath(session *ClientSession, rawData []byte) bool {
	var rawObj map[string]json.RawMessage
	if err := json.Unmarshal(rawData, &rawObj); err != nil || rawObj == nil {
		return false
	}
	var action string
	if rawAction, ok := rawObj["action"]; ok {
		_ = json.Unmarshal(rawAction, &action)
	}
	if toLowerTrim(action) != "ping" {
		return false
	}
	h.sendJSON(session.WS, map[string]any{
		"type":      "pong",
		"timestamp": h.now().UTC().Format("2006-01-02T15:04:05.000Z"),
	})
	return true
}

func (h *SubscriptionHub) HandleClientMessage(ctx context.Context, session *ClientSession, rawData []byte) {
	var rawObj map[string]json.RawMessage
	if err := json.Unmarshal(rawData, &rawObj); err != nil || rawObj == nil {
		h.sendError(session.WS, "INVALID_JSON", "Message must be a JSON object")
		return
	}

	var action string
	if rawAction, ok := rawObj["action"]; ok {
		_ = json.Unmarshal(rawAction, &action)
	}
	action = toLowerTrim(action)

	var handleErr error
	switch action {
	case "ping":
		h.sendJSON(session.WS, map[string]any{
			"type":      "pong",
			"timestamp": h.now().UTC().Format("2006-01-02T15:04:05.000Z"),
		})
		return
	case "subscribe":
		handleErr = h.handleSubscribe(ctx, session, rawObj)
	case "unsubscribe":
		handleErr = h.handleUnsubscribe(session, rawObj)
	case "subscribe_candlesticks":
		handleErr = h.handleSubscribeCandlesticks(ctx, session, rawObj)
	case "unsubscribe_candlesticks":
		handleErr = h.handleUnsubscribeCandlesticks(session, rawObj)
	default:
		var rawActionStr string
		if rawAction, ok := rawObj["action"]; ok {
			_ = json.Unmarshal(rawAction, &rawActionStr)
		}
		h.sendError(session.WS, "UNKNOWN_ACTION", fmt.Sprintf("Unsupported action %q", rawActionStr))
		return
	}

	if handleErr != nil {
		if hubErr, ok := errors.AsType[*HubError](handleErr); ok {
			h.sendError(session.WS, hubErr.Code, hubErr.Message)
		} else {
			h.sendError(session.WS, "INTERNAL_ERROR", handleErr.Error())
		}
	}
}

func parseSymbolsField(raw map[string]json.RawMessage, maxSubs int) ([]string, error) {
	rawVal, ok := raw["symbols"]
	if !ok {
		return nil, NewHubError(400, "MISSING_SYMBOLS", "symbols must be a non-empty array or comma string")
	}
	var list []string
	if err := json.Unmarshal(rawVal, &list); err == nil {
		return NormalizeSymbolList(list, maxSubs)
	}
	var single string
	if err := json.Unmarshal(rawVal, &single); err == nil {
		return NormalizeSymbols(single, maxSubs)
	}
	return nil, NewHubError(400, "MISSING_SYMBOLS", "symbols must be a non-empty array or comma string")
}

func parseChannelsField(raw map[string]json.RawMessage) ([]SubscribeChannel, error) {
	rawVal, ok := raw["channels"]
	if !ok || string(rawVal) == "null" {
		return ParseChannels(nil, false)
	}
	var list []string
	if err := json.Unmarshal(rawVal, &list); err != nil {
		return nil, NewHubError(400, "INVALID_CHANNELS", "channels must be an array")
	}
	return ParseChannels(list, true)
}

func parseStringField(raw map[string]json.RawMessage, key string) string {
	rawVal, ok := raw[key]
	if !ok || string(rawVal) == "null" {
		return ""
	}
	var val string
	if err := json.Unmarshal(rawVal, &val); err == nil {
		return val
	}
	return ""
}

// acquireSymbolLanes reserves all requested symbols atomically and returns with h.mu held.
func (h *SubscriptionHub) acquireSymbolLanes(ctx context.Context, symbols []string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		h.mu.Lock()
		var pending <-chan struct{}
		for _, sym := range symbols {
			if ch := h.symbolLanes[sym]; ch != nil {
				pending = ch
				break
			}
		}
		if pending == nil && !h.closed {
			return h.reserveSymbolLanesLocked(symbols), nil
		}
		closed := h.closed
		h.mu.Unlock()
		if closed {
			return nil, NewHubError(503, "HUB_SHUTTING_DOWN", "Gateway is shutting down")
		}
		select {
		case <-pending:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-h.ctx.Done():
			return nil, NewHubError(503, "HUB_SHUTTING_DOWN", "Gateway is shutting down")
		}
	}
}

func (h *SubscriptionHub) reserveSymbolLanesLocked(symbols []string) func() {
	reserved := make(map[string]chan struct{}, len(symbols))
	for _, sym := range symbols {
		if _, exists := reserved[sym]; exists {
			continue
		}
		done := make(chan struct{})
		reserved[sym] = done
		h.symbolLanes[sym] = done
	}
	return sync.OnceFunc(func() {
		h.mu.Lock()
		for sym, done := range reserved {
			if h.symbolLanes[sym] == done {
				delete(h.symbolLanes, sym)
			}
			close(done)
		}
		h.mu.Unlock()
	})
}

func (h *SubscriptionHub) releaseSymbolLane(symbol string, done chan struct{}) {
	h.mu.Lock()
	if h.symbolLanes[symbol] == done {
		delete(h.symbolLanes, symbol)
	}
	close(done)
	h.mu.Unlock()
}

// queueSymbolReleaseLocked reserves a symbol's lane before waiting for earlier wire operations.
func (h *SubscriptionHub) queueSymbolReleaseLocked(symbol string, release func()) {
	previous := h.symbolLanes[symbol]
	done := make(chan struct{})
	h.symbolLanes[symbol] = done
	go func() {
		defer h.releaseSymbolLane(symbol, done)
		if previous != nil {
			select {
			case <-previous:
			case <-h.ctx.Done():
				return
			}
		}
		release()
	}()
}

func isRetryableRollbackError(err error) bool {
	hubErr, ok := errors.AsType[*HubError](err)
	return ok && (hubErr.Code == "HUB_QUEUE_FULL" || hubErr.HasUpstreamCode(301606))
}

func isAmbiguousWireError(ctx context.Context, err error) bool {
	return ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func (h *SubscriptionHub) rollbackWire(label string, fn func(context.Context) error) {
	ctx, cancel := context.WithTimeout(h.ctx, rollbackWireTimeout)
	defer cancel()
	const maxAttempts = 3
	for attempt := range maxAttempts {
		_, err, _ := scheduleWireOperation(h.limiter, ctx, PriorityHigh, label, func(c context.Context) (struct{}, error) {
			return struct{}{}, fn(c)
		})
		if err == nil || !isRetryableRollbackError(err) || attempt == maxAttempts-1 {
			return
		}
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (h *SubscriptionHub) clearLiveMarketDataLocked(symbol string, ch SubscribeChannel) {
	switch ch {
	case ChannelQuote:
		delete(h.liveQuotes, symbol)
	case ChannelDepth:
		delete(h.liveDepth, symbol)
	case ChannelTrades:
		delete(h.liveTrades, symbol)
	case ChannelBrokers:
		delete(h.liveBrokers, symbol)
	}
}

func (h *SubscriptionHub) discardCreatedMarketSubLocked(key string, created *marketSubEntry) {
	if h.marketSubs[key] != created {
		return
	}
	if created.graceTimer != nil {
		created.graceTimer.Stop()
		created.graceTimer = nil
	}
	created.graceGeneration++
	delete(h.marketSubs, key)
	h.clearLiveMarketDataLocked(created.symbol, created.channel)
}

func (h *SubscriptionHub) handleSubscribe(ctx context.Context, session *ClientSession, rawObj map[string]json.RawMessage) error {
	symbols, err := parseSymbolsField(rawObj, h.maxSubscriptions)
	if err != nil {
		return err
	}
	channels, err := parseChannelsField(rawObj)
	if err != nil {
		return err
	}

	type channelSyms struct {
		channel SubscribeChannel
		symbols []string
	}
	var newlyActivated []channelSyms
	var newlyActivatedQuote []string
	quoteGenerations := make(map[string]*marketSubEntry)
	quoteEpochs := make(map[string]uint64)
	var seedTransportEpoch int64
	var addedSessionKeys []string
	createdEntries := make(map[string]*marketSubEntry)

	releaseLanes, err := h.acquireSymbolLanes(ctx, symbols)
	if err != nil {
		return err
	}
	defer releaseLanes()

	if _, active := h.clients[session]; !active {
		h.mu.Unlock()
		return context.Canceled
	}
	if err := h.assertWithinSubscriptionLimitLocked(symbols); err != nil {
		h.mu.Unlock()
		return err
	}
	seedTransportEpoch = h.upstreamEpoch
	for _, ch := range channels {
		var activatedForCh []string
		for _, sym := range symbols {
			key := sym + ":" + string(ch)
			if _, exists := session.marketKeys[key]; exists {
				continue
			}
			session.marketKeys[key] = struct{}{}
			addedSessionKeys = append(addedSessionKeys, key)

			entry, exists := h.marketSubs[key]
			if !exists {
				entry = &marketSubEntry{
					symbol:   sym,
					channel:  ch,
					refCount: 1,
				}
				h.marketSubs[key] = entry
				createdEntries[key] = entry
				activatedForCh = append(activatedForCh, sym)
				if ch == ChannelQuote {
					newlyActivatedQuote = append(newlyActivatedQuote, sym)
					quoteGenerations[sym] = entry
					quoteEpochs[sym] = entry.sessionGeneration
					entry.quoteRefreshing = true
					entry.lastQuoteAttempt = h.now()
				}
			} else {
				entry.graceGeneration++
				if entry.graceTimer != nil {
					entry.graceTimer.Stop()
					entry.graceTimer = nil
				}
				entry.refCount++
			}
		}
		if len(activatedForCh) > 0 {
			newlyActivated = append(newlyActivated, channelSyms{channel: ch, symbols: activatedForCh})
		}
	}
	h.mu.Unlock()

	var wireToUndo []channelSyms
	var subErr error
	for _, item := range newlyActivated {
		ch := item.channel
		syms := item.symbols
		_, wireErr, started := scheduleWireOperation(h.limiter, ctx, PriorityHigh, "ws.subscribe."+string(ch), func(c context.Context) (struct{}, error) {
			return struct{}{}, h.upstream.Subscribe(c, syms, []SubscribeChannel{ch})
		})
		if wireErr == nil {
			wireToUndo = append(wireToUndo, item)
			if ctxErr := ctx.Err(); ctxErr != nil {
				subErr = ctxErr
				break
			}
			continue
		}
		if started && isAmbiguousWireError(ctx, wireErr) {
			wireToUndo = append(wireToUndo, item)
		}
		subErr = wireErr
		break
	}
	if subErr != nil {
		h.mu.Lock()
		for _, key := range addedSessionKeys {
			if _, stillInSession := session.marketKeys[key]; !stillInSession {
				continue
			}
			delete(session.marketKeys, key)
			if created := createdEntries[key]; created != nil {
				h.discardCreatedMarketSubLocked(key, created)
			} else {
				h.decrementMarketRefLocked(key)
			}
		}
		for key, created := range createdEntries {
			h.discardCreatedMarketSubLocked(key, created)
		}
		h.mu.Unlock()

		for i := len(wireToUndo) - 1; i >= 0; i-- {
			item := wireToUndo[i]
			h.rollbackWire("ws.rollback_subscribe."+string(item.channel), func(c context.Context) error {
				return h.upstream.Unsubscribe(c, item.symbols, []SubscribeChannel{item.channel})
			})
		}
		return subErr
	}

	if slices.Contains(channels, ChannelQuote) && len(newlyActivatedQuote) > 0 {
		h.mu.Lock()
		missingSnapshot := make([]string, 0, len(newlyActivatedQuote))
		if !h.closed {
			for _, sym := range newlyActivatedQuote {
				generation := quoteGenerations[sym]
				if generation != nil && h.marketSubs[sym+":quote"] == generation && generation.refCount > 0 {
					missingSnapshot = append(missingSnapshot, sym)
				}
			}
		}
		h.mu.Unlock()

		if len(missingSnapshot) > 0 {
			snapshots, err := ScheduleTyped(h.limiter, ctx, PriorityHigh, "ws.seed_quote", func(c context.Context) ([]NormalizedQuote, error) {
				return h.upstream.Quote(c, missingSnapshot)
			})
			h.mu.Lock()
			if err == nil && h.upstreamEpoch == seedTransportEpoch {
				for _, snap := range snapshots {
					generation := quoteGenerations[snap.Symbol]
					if generation != nil && h.marketSubs[snap.Symbol+":quote"] == generation && generation.refCount > 0 && !h.closed {
						h.mergeQuoteSnapshotLocked(snap, h.now(), generation.sessionGeneration == quoteEpochs[snap.Symbol])
					}
				}
			}
			h.mu.Unlock()
		}
		h.mu.Lock()
		for symbol, generation := range quoteGenerations {
			if h.marketSubs[symbol+":quote"] == generation {
				generation.quoteRefreshing = false
				if h.upstreamEpoch != seedTransportEpoch || h.liveQuotes[symbol] == nil {
					generation.lastQuoteAttempt = time.Time{}
				}
			}
		}
		h.scheduleQuoteRefreshLocked(nil)
		h.mu.Unlock()
	}

	releaseLanes()

	h.sendJSON(session.WS, map[string]any{
		"type":     "ack",
		"action":   "subscribe",
		"symbols":  symbols,
		"channels": channels,
	})

	h.quoteBroadcastMu.Lock()
	var quoteSnaps []NormalizedQuote
	var depthSnaps []NormalizedDepth
	h.mu.Lock()
	if slices.Contains(channels, ChannelQuote) {
		for _, sym := range symbols {
			if entry, ok := h.liveQuotes[sym]; ok {
				quoteSnaps = append(quoteSnaps, entry.quote)
			}
		}
	}
	if slices.Contains(channels, ChannelDepth) {
		for _, sym := range symbols {
			if snap, ok := h.liveDepth[sym]; ok {
				depthSnaps = append(depthSnaps, snap)
			}
		}
	}
	h.mu.Unlock()

	for _, snap := range quoteSnaps {
		h.sendJSON(session.WS, map[string]any{
			"type":   "quote_snapshot",
			"symbol": snap.Symbol,
			"data":   snap,
		})
	}
	h.quoteBroadcastMu.Unlock()
	for _, snap := range depthSnaps {
		h.sendJSON(session.WS, map[string]any{
			"type":   "depth",
			"symbol": snap.Symbol,
			"data":   snap,
		})
	}
	return nil
}

func (h *SubscriptionHub) handleUnsubscribe(session *ClientSession, rawObj map[string]json.RawMessage) error {
	symbols, err := parseSymbolsField(rawObj, h.maxSubscriptions)
	if err != nil {
		return err
	}
	channels, err := parseChannelsField(rawObj)
	if err != nil {
		return err
	}

	h.mu.Lock()
	for _, ch := range channels {
		for _, sym := range symbols {
			key := sym + ":" + string(ch)
			if _, ok := session.marketKeys[key]; !ok {
				continue
			}
			delete(session.marketKeys, key)
			h.decrementMarketRefLocked(key)
		}
	}
	h.mu.Unlock()

	h.sendJSON(session.WS, map[string]any{
		"type":     "ack",
		"action":   "unsubscribe",
		"symbols":  symbols,
		"channels": channels,
	})
	return nil
}

func (h *SubscriptionHub) handleSubscribeCandlesticks(ctx context.Context, session *ClientSession, rawObj map[string]json.RawMessage) error {
	symbol, err := NormalizeSymbol(parseStringField(rawObj, "symbol"))
	if err != nil {
		return err
	}
	market, err := DetectMarket(symbol)
	if err != nil {
		return err
	}
	period, err := ParsePeriod(parseStringField(rawObj, "period"), Period1m)
	if err != nil {
		return err
	}
	desiredSession, err := ParseSessionMode(parseStringField(rawObj, "session"), market)
	if err != nil {
		return err
	}

	key := symbol + ":" + string(period)

	releaseLane, err := h.acquireSymbolLanes(ctx, []string{symbol})
	if err != nil {
		return err
	}
	defer releaseLane()

	if _, active := h.clients[session]; !active {
		h.mu.Unlock()
		return context.Canceled
	}
	if err := h.assertWithinSubscriptionLimitLocked([]string{symbol}); err != nil {
		h.mu.Unlock()
		return err
	}

	entry, exists := h.candleSubs[key]
	var prevSession SessionMode
	if exists {
		prevSession = entry.session
	}
	effectiveSession := desiredSession
	if h.unifiedUSSessions && market == MarketUS && isMinutePeriod(period) {
		effectiveSession = SessionAll
	}
	if exists && entry.session == SessionAll {
		effectiveSession = SessionAll
	}
	needsUpstreamCall := !exists || entry.session != effectiveSession
	h.candleSubscribeDecisions++
	if needsUpstreamCall{h.candleSeedDecisions++}else{h.candleReuseDecisions++}
	previousRequested, alreadyInSession := session.candleKeys[key]
	addedToSession := !alreadyInSession
	sessionUpgraded := exists && entry.session != effectiveSession

	session.candleKeys[key] = desiredSession
	if addedToSession {
		session.candlePending[key] = &clientCandlePending{}
	}
	if !exists {
		entry = &candleSubEntry{
			symbol:   symbol,
			period:   period,
			session:  effectiveSession,
			refCount: 1,
		}
		h.candleSubs[key] = entry
	} else {
		if addedToSession {
			entry.graceGeneration++
			if entry.graceTimer != nil {
				entry.graceTimer.Stop()
				entry.graceTimer = nil
			}
			entry.refCount++
		}
		entry.session = effectiveSession
	}
	if needsUpstreamCall {
		entry.bootstrap = &candleBootstrap{}
		if previous := h.liveCandles[key]; previous != nil {
			entry.bootstrap.previous = slices.Clone(previous.bars)
			entry.bootstrap.uncertain = previous.uncertain
		}
	}
	h.mu.Unlock()

	bootstrapUncertain := false
	var affected []OutboundSocket
	if needsUpstreamCall {
		initial, wireErr, started := scheduleWireOperation(h.limiter, ctx, PriorityHigh, "ws.subscribe_candlesticks", func(c context.Context) ([]NormalizedCandlestick, error) {
			return h.upstream.SubscribeCandlesticks(c, symbol, period, effectiveSession)
		})
		subErr := wireErr
		if subErr == nil {
			subErr = ctx.Err()
		}
		if subErr != nil {
			wireMaybeActed := started && (wireErr == nil || isAmbiguousWireError(ctx, wireErr))
			var rollbackWireFn func(context.Context) error

			h.mu.Lock()
			if !addedToSession {
				if _, stillInSession := session.candleKeys[key]; stillInSession {
					session.candleKeys[key] = previousRequested
				}
			}
			if addedToSession {
				delete(session.candlePending, key)
				if _, stillInSession := session.candleKeys[key]; stillInSession {
					delete(session.candleKeys, key)
					if cur := h.candleSubs[key]; cur == entry {
						cur.refCount--
					}
				}
			}
			cur := h.candleSubs[key]
			if cur == entry {
				cur.bootstrap = nil
				if cur.refCount <= 0 {
					cur.graceGeneration++
					if cur.graceTimer != nil {
						cur.graceTimer.Stop()
						cur.graceTimer = nil
					}
					delete(h.candleSubs, key)
					delete(h.liveCandles, key)
					if exists || wireMaybeActed {
						rollbackWireFn = func(c context.Context) error {
							return h.upstream.UnsubscribeCandlesticks(c, symbol, period)
						}
					}
				} else if sessionUpgraded {
					cur.session = prevSession
					if wireMaybeActed {
						rollbackWireFn = func(c context.Context) error {
							_, err := h.upstream.SubscribeCandlesticks(c, symbol, period, prevSession)
							return err
						}
					}
				}
			} else if wireMaybeActed && !h.closed {
				rollbackWireFn = func(c context.Context) error {
					return h.upstream.UnsubscribeCandlesticks(c, symbol, period)
				}
			}
			h.mu.Unlock()

			if rollbackWireFn != nil {
				h.rollbackWire("ws.rollback_candlesticks", rollbackWireFn)
			}
			return subErr
		}
		h.mu.Lock()
		if !h.closed && h.candleSubs[key] == entry && entry.refCount > 0 {
			bars, uncertain := mergeCandleBootstrap(initial, entry.bootstrap)
			bootstrapUncertain = uncertain
			if uncertain {
				h.liveCandles[key] = &liveCandleEntry{session: effectiveSession, uncertain: true}
				h.bootstrapUncertain++
				affected = h.matchingClientsLocked(func(c *ClientSession) bool {
					_, subscribed := c.candleKeys[key]
					return c != session && subscribed
				})
			} else {
				h.liveCandles[key] = &liveCandleEntry{session: effectiveSession, bars: bars}
			}
			entry.bootstrap = nil
		}
		h.mu.Unlock()
	}

	h.mu.Lock()
	var snapBars []NormalizedCandlestick
	var snapSession SessionMode
	var auditNotice map[string]any
	if cached, ok := h.liveCandles[key]; ok {
		bootstrapUncertain = bootstrapUncertain || cached.uncertain
		if !cached.uncertain && len(cached.bars) > 0 {
			for _, bar := range cached.bars {
				if candleSessionMatches(desiredSession, bar.Session) {
					if entry:=h.candleSubs[key]; entry!=nil && h.unifiedUSSessions {
						_,dirty:=entry.auditPending[barRevisionKey{time:bar.Time,session:bar.Session}]
						if dirty || entry.auditOverflow || bar.Ambiguous {continue}
					}
					snapBars = append(snapBars, bar)
				}
			}
			snapSession = cached.session
		}
	}
	if !bootstrapUncertain && len(snapBars) > 0 {
		if pending := session.candlePending[key]; pending != nil && !pending.overflow {
			pending.events = slices.DeleteFunc(pending.events, func(event NormalizedPushCandlestick) bool {
				if event.IsConfirmed {
					return false
				}
				_, inSnapshot := slices.BinarySearchFunc(snapBars, event.Candlestick, compareCandleIdentity)
				return inSnapshot
			})
		}
	}
	if h.unifiedUSSessions && session.Reliable {
		if entry:=h.candleSubs[key]; entry!=nil && entry.auditMismatch {
			auditNotice=entry.auditNotice(desiredSession)
		}
	}
	h.mu.Unlock()
	releaseLane()

	h.sendJSON(session.WS, map[string]any{
		"type":             "ack",
		"action":           "subscribe_candlesticks",
		"symbol":           symbol,
		"period":           period,
		"session":          effectiveSession,
		"requestedSession": desiredSession,
		"effectiveSession": effectiveSession,
	})
	if bootstrapUncertain {
		for _, ws := range affected {
			h.sendError(ws, "CANDLE_BOOTSTRAP_UNCERTAIN", "Candlestick snapshot requires historical reconciliation")
		}
		h.sendError(session.WS, "CANDLE_BOOTSTRAP_UNCERTAIN", "Candlestick snapshot requires historical reconciliation")
		h.flushCandlePending(session, key)
		return nil
	}

	if auditNotice!=nil {
		h.sendJSONClass(session.WS,auditNotice,outboundReliable)
	}
	if len(snapBars) > 0 {
		h.sendJSON(session.WS, candleSnapshotFrame(symbol, period, snapSession, snapBars, session.Reliable))
	}
	h.flushCandlePending(session, key)
	return nil
}

func (h *SubscriptionHub) handleUnsubscribeCandlesticks(session *ClientSession, rawObj map[string]json.RawMessage) error {
	symbol, err := NormalizeSymbol(parseStringField(rawObj, "symbol"))
	if err != nil {
		return err
	}
	period, err := ParsePeriod(parseStringField(rawObj, "period"), Period1m)
	if err != nil {
		return err
	}
	key := symbol + ":" + string(period)

	h.mu.Lock()
	if _, ok := session.candleKeys[key]; ok {
		delete(session.candleKeys, key)
		delete(session.candlePending, key)
		h.decrementCandleRefLocked(key)
	}
	h.mu.Unlock()

	h.sendJSON(session.WS, map[string]any{
		"type":   "ack",
		"action": "unsubscribe_candlesticks",
		"symbol": symbol,
		"period": period,
	})
	return nil
}

func (h *SubscriptionHub) GetLiveQuote(symbol string) (NormalizedQuote, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.marketSubs[symbol+":quote"]; !ok {
		return NormalizedQuote{}, false
	}
	entry, ok := h.liveQuotes[symbol]
	if !ok {
		return NormalizedQuote{}, false
	}
	return entry.quote, true
}

func (h *SubscriptionHub) GetLiveCandlesticks(symbol string, period PeriodKey, count int, adjust AdjustMode, session SessionMode) ([]NormalizedCandlestick, bool) {
	if adjust != AdjustNone {
		return nil, false
	}
	key := symbol + ":" + string(period)
	h.mu.Lock()
	defer h.mu.Unlock()
	entry, ok := h.candleSubs[key]
	if !ok || entry.bootstrap != nil || entry.auditMismatch {
		return nil, false
	}
	cached, ok := h.liveCandles[key]
	if !ok || cached.uncertain || count <= 0 {
		return nil, false
	}
	if cached.session == session && len(cached.bars) >= count {
		return slices.Clone(cached.bars[len(cached.bars)-count:]), true
	}
	// Never return a short RTH page just because the all-session ring
	// contains enough rows. Let the gateway request the correct history.
	if h.unifiedUSSessions && cached.session == SessionAll && session == SessionIntraday &&
		MustDetectMarket(symbol) == MarketUS && isMinutePeriod(period) {
		return projectIntradayCandles(cached.bars, count)
	}
	return nil, false
}

func (h *SubscriptionHub) Stats() SubscriptionStats {
	h.mu.Lock()
	defer h.mu.Unlock()
	dirty := 0
	for _, sub := range h.candleSubs {
		if sub.auditMismatch { dirty++ }
	}
	load := h.schedulerLoadLocked(h.now())
	return SubscriptionStats{
		QuoteRefreshDue: load.quoteDue,
		QuoteRefreshMissingSnapshots: load.quoteMissing,
		QuoteRefreshOldestAttemptMs: load.quoteAge,
		CandleAuditDue: load.candleDue,
		CandleAuditOldestAttemptMs: load.candleAge,
		ClientsRegistered:h.clientsRegistered,ClientsRemoved:h.clientsRemoved,PeakClients:h.peakClients,
		CandleSubscribeDecisions:h.candleSubscribeDecisions,CandleSeedDecisions:h.candleSeedDecisions,CandleReuseDecisions:h.candleReuseDecisions,
		ConnectedClients:         len(h.clients),
		UniqueSymbols:            len(h.activeUniqueSymbolsLocked()),
		MaxSubscriptions:         h.maxSubscriptions,
		MarketSubscriptions:      len(h.marketSubs),
		CandlestickSubscriptions: len(h.candleSubs),
		LiveQuoteSnapshots:       len(h.liveQuotes),
		LiveCandleSeries:         len(h.liveCandles),
		BootstrapUncertainCount:  h.bootstrapUncertain,
		TransportEpochGapCount:   h.epochGapCount,
		StaleCandleMergeCount:    h.staleCandleMerges,
		CandleMergeConflictCount: h.candleMergeConflicts,
		CandleAuditAttempts: h.candleAuditAttempts,
		CandleAuditFailures: h.candleAuditFailures,
		CandleAuditMismatches: h.candleAuditMismatches,
		CandleAuditDirtySeries: dirty,
	}
}

func (h *SubscriptionHub) Close() {
	// A recovery pass must not keep calling the upstream after the hub is gone.
	h.epochRecoveryWG.Wait()
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	h.cancel()
	for _, entry := range h.marketSubs {
		if entry.graceTimer != nil {
			entry.graceTimer.Stop()
			entry.graceTimer = nil
		}
	}
	for _, entry := range h.candleSubs {
		if entry.graceTimer != nil {
			entry.graceTimer.Stop()
			entry.graceTimer = nil
		}
	}
	clear(h.marketSubs)
	clear(h.candleSubs)
	clients := make([]*ClientSession, 0, len(h.clients))
	for c := range h.clients {
		clients = append(clients, c)
	}
	clear(h.clients)
	h.mu.Unlock()

	h.candleAuditWG.Wait()
	for _, client := range clients {
		_ = client.WS.Close(1001, "Server shutting down")
	}
}

func (h *SubscriptionHub) activeUniqueSymbolsLocked() map[string]struct{} {
	unique := make(map[string]struct{}, len(h.marketSubs)+len(h.candleSubs))
	for _, e := range h.marketSubs {
		unique[e.symbol] = struct{}{}
	}
	for _, e := range h.candleSubs {
		unique[e.symbol] = struct{}{}
	}
	return unique
}

func (h *SubscriptionHub) assertWithinSubscriptionLimitLocked(newSymbols []string) error {
	current := h.activeUniqueSymbolsLocked()
	additions := 0
	for _, sym := range newSymbols {
		if _, ok := current[sym]; !ok {
			current[sym] = struct{}{}
			additions++
		}
	}
	if additions > 0 && len(current) > h.maxSubscriptions {
		return NewHubError(
			429,
			"SUBSCRIPTION_LIMIT_REACHED",
			fmt.Sprintf("Active subscriptions (%d) would exceed limit (%d)", len(current), h.maxSubscriptions),
		)
	}
	return nil
}

func (h *SubscriptionHub) decrementMarketRefLocked(key string) {
	entry, ok := h.marketSubs[key]
	if !ok {
		return
	}
	entry.refCount--
	if entry.refCount > 0 {
		return
	}
	entry.graceGeneration++
	generation := entry.graceGeneration

	execRelease := func() {
		h.mu.Lock()
		latest := h.marketSubs[key]
		if latest != entry || latest.graceGeneration != generation || latest.refCount > 0 || h.closed {
			h.mu.Unlock()
			return
		}
		delete(h.marketSubs, key)
		h.clearLiveMarketDataLocked(latest.symbol, latest.channel)
		sym, ch := latest.symbol, latest.channel
		h.mu.Unlock()

		_, _ = h.limiter.Do(h.ctx, PriorityLow, "ws.unsubscribe."+string(ch), func(c context.Context) (any, error) {
			return nil, h.upstream.Unsubscribe(c, []string{sym}, []SubscribeChannel{ch})
		})
	}

	if h.unsubGrace <= 0 {
		h.queueSymbolReleaseLocked(entry.symbol, execRelease)
		return
	}
	entry.graceTimer = time.AfterFunc(h.unsubGrace, func() {
		h.mu.Lock()
		latest := h.marketSubs[key]
		if latest != entry || latest.graceGeneration != generation || latest.refCount > 0 || h.closed {
			h.mu.Unlock()
			return
		}
		h.queueSymbolReleaseLocked(latest.symbol, execRelease)
		h.mu.Unlock()
	})
}

func (h *SubscriptionHub) decrementCandleRefLocked(key string) {
	entry, ok := h.candleSubs[key]
	if !ok {
		return
	}
	entry.refCount--
	if entry.refCount > 0 {
		return
	}
	entry.graceGeneration++
	generation := entry.graceGeneration

	execRelease := func() {
		h.mu.Lock()
		latest := h.candleSubs[key]
		if latest != entry || latest.graceGeneration != generation || latest.refCount > 0 || h.closed {
			h.mu.Unlock()
			return
		}
		delete(h.candleSubs, key)
		delete(h.liveCandles, key)
		sym, period := latest.symbol, latest.period
		h.mu.Unlock()

		_, _ = h.limiter.Do(h.ctx, PriorityLow, "ws.unsubscribe_candlesticks", func(c context.Context) (any, error) {
			return nil, h.upstream.UnsubscribeCandlesticks(c, sym, period)
		})
	}

	if h.unsubGrace <= 0 {
		h.queueSymbolReleaseLocked(entry.symbol, execRelease)
		return
	}
	entry.graceTimer = time.AfterFunc(h.unsubGrace, func() {
		h.mu.Lock()
		latest := h.candleSubs[key]
		if latest != entry || latest.graceGeneration != generation || latest.refCount > 0 || h.closed {
			h.mu.Unlock()
			return
		}
		h.queueSymbolReleaseLocked(latest.symbol, execRelease)
		h.mu.Unlock()
	})
}

func (h *SubscriptionHub) handleQuotePush(event NormalizedPushQuote) {
	h.quoteBroadcastMu.Lock()
	defer h.quoteBroadcastMu.Unlock()
	subKey := event.Symbol + ":quote"

	h.mu.Lock()
	sub := h.marketSubs[subKey]
	if sub != nil && sub.refCount > 0 && h.liveQuotes[event.Symbol] == nil {
		h.liveQuotes[event.Symbol] = &liveQuoteEntry{quote: NormalizedQuote{Symbol: event.Symbol, Market: event.Market}}
	}
	var invalidated *NormalizedQuote
	if sub != nil && sub.refCount > 0 && event.Time > sub.lastSessionTime {
		transition := sub.lastSessionTime == 0 || sub.lastSession != event.TradeSession || quoteDay(event.Market, sub.lastSessionTime) != quoteDay(event.Market, event.Time)
		if transition {
			sub.sessionGeneration++
			if sub.lastSessionTime != 0 {
				// Only a real change between two observations invalidates the
				// references already handed out; the first push is not a change.
				sub.lastTransitionTime = event.Time
			}
			sub.lastQuoteAttempt = time.Time{}
			if entry := h.liveQuotes[event.Symbol]; entry != nil {
				q := entry.quote
				q.PrevClose = nil
				q.PreMarketQuote = clearSessionPrevClose(q.PreMarketQuote)
				q.PostMarketQuote = clearSessionPrevClose(q.PostMarketQuote)
				q.OvernightQuote = clearSessionPrevClose(q.OvernightQuote)
				entry.quote = q
				invalidated = &q
			}
		}
		sub.lastSession, sub.lastSessionTime = event.TradeSession, event.Time
	}
	h.scheduleQuoteRefreshLocked(sub)
	if existingEntry, ok := h.liveQuotes[event.Symbol]; ok {
		q := existingEntry.quote
		switch event.TradeSession {
		case TradeSessionIntraday:
			if event.Time >= q.Time {
				if event.LastDone != nil {
					q.LastDone = new(*event.LastDone)
				}
				if event.Open != nil {
					q.Open = new(*event.Open)
				}
				if event.High != nil {
					q.High = new(*event.High)
				}
				if event.Low != nil {
					q.Low = new(*event.Low)
				}
				q.Volume = event.Volume
				if event.Turnover != nil {
					q.Turnover = new(*event.Turnover)
				} else {
					q.Turnover = nil
				}
				q.Timestamp = event.Timestamp
				q.Time = event.Time
				q.TradeStatus = event.TradeStatus
				existingEntry.quote = q
				existingEntry.updatedAt = h.now()
			}
		case TradeSessionPre:
			if q.PreMarketQuote == nil || q.PreMarketQuote.Time == nil || event.Time >= *q.PreMarketQuote.Time {
				q.PreMarketQuote = mergePrePost(q.PreMarketQuote, event)
				existingEntry.quote = q
				existingEntry.updatedAt = h.now()
			}
		case TradeSessionPost:
			if q.PostMarketQuote == nil || q.PostMarketQuote.Time == nil || event.Time >= *q.PostMarketQuote.Time {
				q.PostMarketQuote = mergePrePost(q.PostMarketQuote, event)
				existingEntry.quote = q
				existingEntry.updatedAt = h.now()
			}
		case TradeSessionOvernight:
			if q.OvernightQuote == nil || q.OvernightQuote.Time == nil || event.Time >= *q.OvernightQuote.Time {
				q.OvernightQuote = mergePrePost(q.OvernightQuote, event)
				existingEntry.quote = q
				existingEntry.updatedAt = h.now()
			}
		}
	}
	targets := h.matchingClientsLocked(func(c *ClientSession) bool {
		_, ok := c.marketKeys[subKey]
		return ok
	})
	h.mu.Unlock()

	if len(targets) == 0 {
		return
	}
	if invalidated != nil {
		h.broadcastTargets(targets, map[string]any{"type": "quote_snapshot", "symbol": event.Symbol, "data": *invalidated})
	}
	h.broadcastProvisionalTargets(targets, map[string]any{
		"type":   "quote",
		"symbol": event.Symbol,
		"data":   event,
	})
}

func (h *SubscriptionHub) runQuoteRefresh() {
	ticker := time.NewTicker(h.quoteRefreshInterval / 12)
	defer ticker.Stop()
	for {
		select {
		case <-h.ctx.Done():
			return
		case <-ticker.C:
			h.mu.Lock()
			h.scheduleQuoteRefreshLocked(nil)
			h.mu.Unlock()
		}
	}
}

func (h *SubscriptionHub) scheduleQuoteRefreshLocked(_ *marketSubEntry) {
	now := h.now()
	if h.closed || h.quoteBatchRunning || (!h.lastQuoteBatch.IsZero() && now.Sub(h.lastQuoteBatch) < h.quoteRefreshInterval/12) {
		return
	}
	var eligible []*marketSubEntry
	for _, sub := range h.marketSubs {
		if sub.channel == ChannelQuote && sub.refCount > 0 && !sub.quoteRefreshing && (sub.lastQuoteAttempt.IsZero() || now.Sub(sub.lastQuoteAttempt) >= h.quoteRefreshInterval) {
			eligible = append(eligible, sub)
		}
	}
	if len(eligible) == 0 {
		return
	}
	slices.SortFunc(eligible, func(a, b *marketSubEntry) int {
		if order := a.lastQuoteAttempt.Compare(b.lastQuoteAttempt); order != 0 { return order }
		if a.symbol < b.symbol { return -1 }
		if a.symbol > b.symbol { return 1 }
		return 0
	})
	if len(eligible) > quoteRefreshBatchSize {
		eligible = eligible[:quoteRefreshBatchSize]
	}
	for _, sub := range eligible {
		sub.quoteRefreshing = true
		sub.lastQuoteAttempt = now
	}
	h.lastQuoteBatch = now
	h.quoteBatchRunning = true
	epochs := make(map[string]uint64, len(eligible))
	for _, sub := range eligible {
		epochs[sub.symbol] = sub.sessionGeneration
	}
	go h.refreshQuoteBatch(eligible, epochs)
}

func (h *SubscriptionHub) refreshQuoteBatch(generations []*marketSubEntry, epochs map[string]uint64) {
	symbols := make([]string, 0, len(generations))
	bySymbol := make(map[string]*marketSubEntry, len(generations))
	for _, sub := range generations {
		symbols = append(symbols, sub.symbol)
		bySymbol[sub.symbol] = sub
	}
	ctx, cancel := context.WithTimeout(h.ctx, quoteRefreshTimeout)
	defer cancel()
	var snapshots []NormalizedQuote
	var err error
	if h.quoteBatcher!=nil{
		var result BatchResult[NormalizedQuote]
		result,err=h.quoteBatcher.Request(ctx,symbols,PriorityLow)
		for _,sym:=range symbols{if q,ok:=result.Items[sym];ok{snapshots=append(snapshots,q)}}
	}else{
		snapshots,err=ScheduleTyped(h.limiter,ctx,PriorityLow,"ws.refresh_quote",func(c context.Context)([]NormalizedQuote,error){
			return h.upstream.Quote(c,symbols)
		})
	}
	h.quoteBroadcastMu.Lock()
	defer h.quoteBroadcastMu.Unlock()
	h.mu.Lock()
	h.quoteBatchRunning = false
	for _, sub := range generations {
		sub.quoteRefreshing = false
	}
	if h.closed || err != nil {
		h.mu.Unlock()
		return
	}
	type delivery struct {
		quote   NormalizedQuote
		targets []OutboundSocket
	}
	var deliveries []delivery
	for _, snapshot := range snapshots {
		generation := bySymbol[snapshot.Symbol]
		if generation == nil || h.marketSubs[snapshot.Symbol+":quote"] != generation || generation.refCount <= 0 {
			continue
		}
		if generation.sessionGeneration != epochs[snapshot.Symbol] {
			// The snapshot was requested before a session or transport generation
			// changed, so it describes the old generation. Applying it would
			// rewrite cleared live state; it is dropped instead.
			continue
		}
		freshRefs := generation.lastTransitionTime == 0 || snapshot.Time >= generation.lastTransitionTime
		h.mergeQuoteSnapshotLocked(snapshot, h.now(), freshRefs)
		q := h.liveQuotes[snapshot.Symbol].quote
		targets := h.matchingClientsLocked(func(c *ClientSession) bool { _, ok := c.marketKeys[snapshot.Symbol+":quote"]; return ok })
		deliveries = append(deliveries, delivery{q, targets})
	}
	h.mu.Unlock()
	for _, d := range deliveries {
		h.broadcastTargets(d.targets, map[string]any{"type": "quote_snapshot", "symbol": d.quote.Symbol, "data": d.quote})
	}
}

func (h *SubscriptionHub) mergeQuoteSnapshotLocked(snapshot NormalizedQuote, now time.Time, freshRefs bool) {
	entry := h.liveQuotes[snapshot.Symbol]
	if entry == nil {
		entry = &liveQuoteEntry{quote: NormalizedQuote{Symbol: snapshot.Symbol}}
		h.liveQuotes[snapshot.Symbol] = entry
	}
	q := entry.quote
	if snapshot.Time > q.Time || (q.Time == 0 && snapshot.Time == 0 && q.LastDone == nil) {
		q.Market, q.LastDone, q.Open, q.High, q.Low = snapshot.Market, snapshot.LastDone, snapshot.Open, snapshot.High, snapshot.Low
		q.Timestamp, q.Time, q.Volume, q.Turnover, q.TradeStatus = snapshot.Timestamp, snapshot.Time, snapshot.Volume, snapshot.Turnover, snapshot.TradeStatus
	}
	if freshRefs {
		q.PrevClose = snapshot.PrevClose
		q.PreMarketQuote = mergeSessionPrevClose(q.PreMarketQuote, snapshot.PreMarketQuote)
		q.PostMarketQuote = mergeSessionPrevClose(q.PostMarketQuote, snapshot.PostMarketQuote)
		q.OvernightQuote = mergeSessionPrevClose(q.OvernightQuote, snapshot.OvernightQuote)
	}
	entry.quote = q
	entry.updatedAt = now
}

func quoteDay(market MarketCode, timestamp int64) string {
	loc := time.UTC
	switch market {
	case MarketUS:
		loc = tzNewYork
	case MarketHK:
		loc = tzHongKong
	case MarketCN:
		loc = tzShanghai
	}
	return time.Unix(timestamp, 0).In(loc).Format("2006-01-02")
}

func clearSessionPrevClose(q *NormalizedPrePostQuote) *NormalizedPrePostQuote {
	if q == nil {
		return nil
	}
	copy := *q
	copy.PrevClose = nil
	return &copy
}

func mergeSessionPrevClose(current, snapshot *NormalizedPrePostQuote) *NormalizedPrePostQuote {
	if snapshot == nil {
		return current
	}
	if current == nil {
		copy := *snapshot
		return &copy
	}
	copy := *current
	if snapshot.Time != nil && (current.Time == nil || *snapshot.Time > *current.Time) {
		copy = *snapshot
	}
	copy.PrevClose = snapshot.PrevClose
	return &copy
}

// uncertainTarget is one client that must be told a series became untrustworthy,
// tagged with the protocol it speaks so the notice uses the right shape.
type uncertainTarget struct {
	ws       OutboundSocket
	reliable bool
}

// notifyCandleUncertain sends the protocol-appropriate reconciliation notice: a
// reliable client gets a gap frame with the affected symbols and, when the hub can
// bound it, the half-open UTC interval; a legacy client keeps the error frame.
func (h *SubscriptionHub) notifyCandleUncertain(targets []uncertainTarget, symbol string, gap *CandleGap, legacyCode, legacyMessage string) {
	for _, target := range targets {
		if target.reliable {
			frame := map[string]any{
				"type":            "gap",
				"reason":          "candlestick_ambiguous",
				"affectedSymbols": []string{symbol},
				"rangeKnown":      false,
				"start":           nil,
				"end":             nil,
			}
			if gap != nil {
				frame["reason"] = gap.Reason
				if gap.From != 0 && gap.To != 0 {
					frame["rangeKnown"] = true
					frame["start"] = unixToISOUTC(gap.From)
					frame["end"] = unixToISOUTC(gap.To)
				}
			}
			h.sendJSON(target.ws, frame)
			continue
		}
		h.sendError(target.ws, legacyCode, legacyMessage)
	}
}

// markCandleUncertainLocked stops trusting a series and returns the clients that
// still need to be told to reconcile. The caller must hold h.mu.
func (h *SubscriptionHub) markCandleUncertainLocked(key string) []uncertainTarget {
	sub := h.candleSubs[key]
	if sub == nil {
		return nil
	}
	if sub.bootstrap != nil {
		sub.bootstrap.uncertain = true
		sub.bootstrap.pending = nil
	}
	if cached := h.liveCandles[key]; cached != nil {
		cached.uncertain = true
	} else if sub.bootstrap == nil {
		h.liveCandles[key] = &liveCandleEntry{session: sub.session, uncertain: true}
	}
	if sub.ambiguousNotified {
		return nil
	}
	sub.ambiguousNotified = true
	targets := make([]uncertainTarget, 0, len(h.clients))
	for client := range h.clients {
		if _, ok := client.candleKeys[key]; !ok {
			continue
		}
		if pending := client.candlePending[key]; pending != nil {
			pending.ambiguous = true
			continue
		}
		targets = append(targets, uncertainTarget{ws: client.WS, reliable: client.Reliable})
	}
	return targets
}

func (h *SubscriptionHub) handleCandlestickPush(event NormalizedPushCandlestick) {
	key := event.Symbol + ":" + string(event.Period)

	if event.Gap!=nil && event.Gap.Reason=="late_after_vendor_repair" {
		h.noteLateRepairedCandle(key,event)
		return
	}
	h.mu.Lock()
	if event.Candlestick.Ambiguous && event.Gap != nil {
		// Native epoch invalidation is handled once by the transport callback,
		// not once per symbol (which could overflow the bounded queue).
		if h.persistentAudit!=nil&&event.Gap.Reason!="epoch"{
			h.persistentAudit.persistent.enqueueCandleGap(event.Symbol,event.Period,event.Gap)
		}
		// A gap-bearing ambiguous event is an invalidation: the series crossed an
		// interval it cannot verify, so every subscriber must resync.
		targets := h.markCandleUncertainLocked(key)
		h.mu.Unlock()
		h.notifyCandleUncertain(targets, event.Symbol, event.Gap, "CANDLE_AMBIGUOUS", "Candlestick requires historical reconciliation")
		return
	}
	// Ambiguity without a gap is row-level only: two trades in the same second at
	// different prices cannot be ordered, but the series itself is fine. Dropping
	// such a row into the invalidation path would dirty a healthy series on normal
	// market activity, so it is forwarded with its ambiguous flag instead.
	// The live cache is the shared truth for already-subscribed clients: an older
	// state must not overwrite a newer one just because it arrived later.
	if existing, ok := h.liveCandles[key]; ok {
		bars, outcome := mergeLiveCandleFrame(existing.bars, event.Candlestick, event.Period)
		existing.bars = bars
		switch outcome {
		case candleMergeStale:
			h.staleCandleMerges++
			h.mu.Unlock()
			return
		case candleMergeConflict:
			h.candleMergeConflicts++
			if h.persistentAudit!=nil{
				at:=event.Candlestick.Time
				h.persistentAudit.persistent.enqueueCandleGap(event.Symbol,event.Period,&CandleGap{From:at,To:at})
			}
			targets := h.markCandleUncertainLocked(key)
			h.mu.Unlock()
			h.notifyCandleUncertain(targets, event.Symbol, nil, "CANDLE_AMBIGUOUS", "Two states claim the same candlestick revision; historical reconciliation required")
			return
		}
	}
 	var rowNotice map[string]any
	if sub := h.candleSubs[key]; sub != nil {
		sub.lastActivity = h.now()
		if h.unifiedUSSessions && event.Gap==nil && event.Candlestick.Ambiguous &&
			sub.session==SessionAll && MustDetectMarket(sub.symbol)==MarketUS && isMinutePeriod(sub.period) &&
			event.Candlestick.Time>0 && sub.markAuditPending(barRevisionKey{time:event.Candlestick.Time,session:event.Candlestick.Session}) {
			rowNotice=map[string]any{
				"type":"candle_reconcile_needed","symbol":event.Symbol,"period":event.Period,
				"reason":"closed_bar_mismatch","from":event.Candlestick.Time,"to":event.Candlestick.Time,
				"pendingTimes":[]int64{event.Candlestick.Time},"pendingOverflow":sub.auditOverflow,
			}
		}
	}
	if sub := h.candleSubs[key]; sub != nil && sub.bootstrap != nil && !sub.bootstrap.uncertain {
		if len(sub.bootstrap.pending) >= maxCandleRing {
			sub.bootstrap.uncertain = true
			sub.bootstrap.pending = nil
		} else {
			sub.bootstrap.pending = append(sub.bootstrap.pending, event.Candlestick)
		}
	}
	targets := h.matchingClientsLocked(func(c *ClientSession) bool {
		requested, ok := c.candleKeys[key]
		if !ok || !candleSessionMatches(requested, event.Candlestick.Session) {
			return false
		}
		if pending := c.candlePending[key]; pending != nil {
			if !pending.overflow {
				if len(pending.events)+len(pending.notices) >= maxCandleRing {
					pending.overflow = true
					pending.events = nil
					pending.notices = nil
				} else {
					pending.events = append(pending.events, event)
				}
			}
			return false
		}
		return true
	})
	var integrityTargets []OutboundSocket
	if rowNotice!=nil {
		integrityTargets=h.matchingClientsLocked(func(c *ClientSession)bool{
			mode,ok:=c.candleKeys[key]
			return c.Reliable && ok && (candleSessionMatches(mode,event.Candlestick.Session) || rowNotice["pendingOverflow"]==true) &&
				h.queueOrSendCandleNoticeLocked(c,key,rowNotice)
		})
	}
	h.mu.Unlock()

	if rowNotice!=nil {
		h.broadcastTargetsClass(integrityTargets,rowNotice,outboundReliable)
	}
	if len(targets) == 0 {
		return
	}
	class := outboundProvisional
	if event.IsConfirmed || event.Candlestick.Revision > 0 || event.Gap != nil {
		// A confirmed bar, a revision or a gap boundary replaces provisional
		// state, so the client cannot rebuild it from later ticks.
		class = outboundReliable
	}
	frame := map[string]any{
		"type":        "candlestick",
		"symbol":      event.Symbol,
		"period":      event.Period,
		"isConfirmed": event.IsConfirmed,
		"candlestick": event.Candlestick,
	}
	if event.Gap != nil {
		frame["gap"] = event.Gap
	}
	h.broadcastTargetsClass(targets, frame, class)
}

func (h *SubscriptionHub) flushCandlePending(session *ClientSession, key string) {
	for {
		h.mu.Lock()
		pending := session.candlePending[key]
		if pending == nil {
			h.mu.Unlock()
			return
		}
		if pending.overflow {
			delete(session.candlePending, key)
			h.mu.Unlock()
			h.sendError(session.WS, "CANDLE_PUBLICATION_OVERFLOW", "Candlestick stream requires historical reconciliation")
			_ = session.WS.Close(1013, "Candlestick publication overflow")
			h.RemoveClient(session)
			return
		}
		if pending.ambiguous {
			pending.ambiguous = false
			h.mu.Unlock()
			h.sendError(session.WS, "CANDLE_AMBIGUOUS", "Candlestick requires historical reconciliation")
			continue
		}
		if len(pending.notices)>0 {
			notices:=pending.notices
			pending.notices=nil
			h.mu.Unlock()
			for _,notice:=range notices {h.sendJSONClass(session.WS,notice,outboundReliable)}
			continue
		}
		if len(pending.events) == 0 {
			delete(session.candlePending, key)
			h.mu.Unlock()
			return
		}
		events := pending.events
		pending.events = nil
		h.mu.Unlock()
		for _, event := range events {
			class := outboundProvisional
			if event.IsConfirmed || event.Candlestick.Revision > 0 || event.Gap != nil {
				class = outboundReliable
			}
			frame := map[string]any{
				"type": "candlestick", "symbol": event.Symbol, "period": event.Period,
				"isConfirmed": event.IsConfirmed, "candlestick": event.Candlestick,
			}
			if event.Gap != nil {
				frame["gap"] = event.Gap
			}
			h.sendJSONClass(session.WS, frame, class)
		}
	}
}

// candleSnapshotFrame builds the snapshot body. On a reliable connection the rows
// carry row-level finality and the frame names its own publication barrier
// (PROTOCOL §3); legacy keeps the bare candlestick array.
func candleSnapshotFrame(symbol string, period PeriodKey, snapSession SessionMode, bars []NormalizedCandlestick, reliable bool) map[string]any {
	frame := map[string]any{
		"type":         "candlesticks_snapshot",
		"symbol":       symbol,
		"period":       period,
		"session":      snapSession,
		"candlesticks": bars,
	}
	if reliable {
		frame["candlesticks"] = reliableSnapshotRows(bars)
		frame["watermark"] = ReliableSelfSequenceSentinel
	}
	return frame
}

// reliableSnapshotRows wraps each snapshot row with row-level finality. A row
// whose finality is unknown stays isConfirmed=false with PROVISIONAL quality:
// the reliable contract never lets an unconfirmed row look final.
func reliableSnapshotRows(bars []NormalizedCandlestick) []map[string]any {
	rows := make([]map[string]any, 0, len(bars))
	for _, bar := range bars {
		finalKnown := bar.Quality == CandleQualityConfirmed
		quality := CandleQualityProvisional
		if finalKnown {
			quality = CandleQualityConfirmed
		}
		var observedAt any
		if bar.ObservedAt != "" {
			observedAt = bar.ObservedAt
		}
		rows = append(rows, map[string]any{
			"candlestick": bar,
			"isConfirmed": finalKnown,
			"revision":    bar.Revision,
			"observedAt":  observedAt,
			"quality":     quality,
			"finalKnown":  finalKnown,
		})
	}
	return rows
}

func candleSessionMatches(requested SessionMode, actual TradeSessionName) bool {
	if actual == TradeSessionIntraday {
		return true
	}
	return requested == SessionAll && (actual == TradeSessionPre || actual == TradeSessionPost || actual == TradeSessionOvernight)
}

func (h *SubscriptionHub) handleDepthPush(event NormalizedDepth) {
	subKey := event.Symbol + ":depth"
	h.mu.Lock()
	h.liveDepth[event.Symbol] = event
	targets := h.matchingClientsLocked(func(c *ClientSession) bool {
		_, ok := c.marketKeys[subKey]
		return ok
	})
	h.mu.Unlock()

	if len(targets) == 0 {
		return
	}
	h.broadcastProvisionalTargets(targets, map[string]any{
		"type":   "depth",
		"symbol": event.Symbol,
		"data":   event,
	})
}

func (h *SubscriptionHub) handleTradesPush(symbol string, trades []NormalizedTrade) {
	subKey := symbol + ":trades"
	h.mu.Lock()
	if len(trades) > 0 {
		merged := append(h.liveTrades[symbol], trades...)
		if len(merged) > maxTradeRing {
			merged = slices.Clone(merged[len(merged)-maxTradeRing:])
		}
		h.liveTrades[symbol] = merged
	}
	targets := h.matchingClientsLocked(func(c *ClientSession) bool {
		_, ok := c.marketKeys[subKey]
		return ok
	})
	h.mu.Unlock()

	if len(targets) == 0 {
		return
	}
	if trades == nil {
		trades = make([]NormalizedTrade, 0)
	}
	h.broadcastProvisionalTargets(targets, map[string]any{
		"type":   "trades",
		"symbol": symbol,
		"trades": trades,
	})
}

func (h *SubscriptionHub) handleBrokersPush(event NormalizedBrokers) {
	subKey := event.Symbol + ":brokers"
	h.mu.Lock()
	h.liveBrokers[event.Symbol] = event
	targets := h.matchingClientsLocked(func(c *ClientSession) bool {
		_, ok := c.marketKeys[subKey]
		return ok
	})
	h.mu.Unlock()

	if len(targets) == 0 {
		return
	}
	h.broadcastProvisionalTargets(targets, map[string]any{
		"type":   "brokers",
		"symbol": event.Symbol,
		"data":   event,
	})
}

// handleTransportEpochChange drops live state derived from a previous upstream
// transport generation and tells every client that it must resync. Without a
// verified upstream sequence the hub cannot bound the lost interval, so all live
// caches are discarded instead of silently mixing generations.
// handleRecoveryStateChange tells reliable clients when transport recovery
// actually completed. READY is only transport normal: MDS still reconciles
// history, so the frame carries the symbols whose live tails were rebuilt.
func (h *SubscriptionHub) handleRecoveryStateChange(state string) {
	h.mu.Lock()
	h.recoveryState = state
	h.mu.Unlock()
	if state != RecoveryStateReady {
		return
	}
	h.mu.Lock()
	symbols := make([]string, 0, len(h.liveCandles))
	for key := range h.liveCandles {
		symbols = append(symbols, key)
	}
	targets := make([]OutboundSocket, 0, len(h.clients))
	for client := range h.clients {
		if client.Reliable {
			targets = append(targets, client.WS)
		}
	}
	h.mu.Unlock()
	if len(targets) == 0 {
		return
	}
	slices.Sort(symbols)
	frame := map[string]any{
		"type":          "subscription_recovered",
		"recoveryState": state,
		"epoch":         h.upstreamEpoch,
		"symbols":       symbols,
	}
	for _, ws := range targets {
		h.sendJSON(ws, frame)
	}
}

// recoverCandleSeriesAfterEpoch rebuilds every live candle subscription from a fresh
// vendor seed. An epoch change invalidates the synthesized tails and clears the live
// caches; without this the series stays dirty and stops producing bars until some
// client unsubscribes and subscribes again.
//
// The rebuild reuses the normal subscribe path on the upstream (fresh seed resets the
// aggregator series), stages whatever deltas arrive meanwhile, and fails closed to an
// uncertain cache when the seed and the staged deltas cannot be reconciled.
func (h *SubscriptionHub) recoverCandleSeriesAfterEpoch() {
	type rebuildTarget struct {
		key     string
		symbol  string
		period  PeriodKey
		session SessionMode
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	targets := make([]rebuildTarget, 0, len(h.candleSubs))
	for key, entry := range h.candleSubs {
		entry.bootstrap = &candleBootstrap{}
		targets = append(targets, rebuildTarget{key, entry.symbol, entry.period, entry.session})
	}
	h.mu.Unlock()

	for _, target := range targets {
		ctx, cancel := context.WithTimeout(context.Background(), recoveryRebuildTimeout)
		seed, err := h.upstream.SubscribeCandlesticks(ctx, target.symbol, target.period, target.session)
		cancel()
		h.finishCandleRecovery(target.key, target.symbol, target.period, seed, err)
	}
}

// finishCandleRecovery publishes the rebuilt series to the clients that were already
// subscribed. Reliable clients are deliberately skipped: the same epoch change sends
// them a gap and closes the connection, so they rebuild through a fresh handshake.
func (h *SubscriptionHub) finishCandleRecovery(key, symbol string, period PeriodKey, seed []NormalizedCandlestick, seedErr error) {
	h.mu.Lock()
	entry := h.candleSubs[key]
	if entry == nil || h.closed {
		h.mu.Unlock()
		return
	}
	bootstrap := entry.bootstrap
	entry.bootstrap = nil
	if seedErr != nil || bootstrap == nil {
		targets := h.markCandleUncertainLocked(key)
		h.mu.Unlock()
		h.notifyCandleUncertain(targets, symbol, nil, "CANDLE_BOOTSTRAP_UNCERTAIN", "Candlestick snapshot requires historical reconciliation")
		return
	}
	bars, uncertain := mergeCandleBootstrap(seed, bootstrap)
	if uncertain {
		h.liveCandles[key] = &liveCandleEntry{session: entry.session, uncertain: true}
		h.bootstrapUncertain++
		targets := h.markCandleUncertainLocked(key)
		h.mu.Unlock()
		h.notifyCandleUncertain(targets, symbol, nil, "CANDLE_BOOTSTRAP_UNCERTAIN", "Candlestick snapshot requires historical reconciliation")
		return
	}
	h.liveCandles[key] = &liveCandleEntry{session: entry.session, bars: bars}

	// Group legacy subscribers by the session they asked for so an intraday-only
	// client never receives an overnight row.
	byMode := make(map[SessionMode][]OutboundSocket)
	for client := range h.clients {
		requested, ok := client.candleKeys[key]
		if !ok || client.Reliable {
			continue
		}
		byMode[requested] = append(byMode[requested], client.WS)
	}
	snapshotBars := make(map[SessionMode][]NormalizedCandlestick, len(byMode))
	for requested := range byMode {
		filtered := make([]NormalizedCandlestick, 0, len(bars))
		for _, bar := range bars {
			if candleSessionMatches(requested, bar.Session) {
				filtered = append(filtered, bar)
			}
		}
		snapshotBars[requested] = filtered
	}
	h.mu.Unlock()

	for requested, sockets := range byMode {
		rows := snapshotBars[requested]
		if len(rows) == 0 {
			continue
		}
		frame := candleSnapshotFrame(symbol, period, entry.session, rows, false)
		for _, ws := range sockets {
			h.sendJSON(ws, frame)
		}
	}
}

func (h *SubscriptionHub) handleTransportEpochChange(epoch int64) {
	h.quoteBroadcastMu.Lock()
	defer h.quoteBroadcastMu.Unlock()

	h.mu.Lock()
	if h.closed{h.mu.Unlock();return}
	if epoch>h.upstreamEpoch && h.persistentAudit!=nil{
		h.persistentAudit.persistent.enqueueTransportDirty()
	}
	h.liveQuotes = make(map[string]*liveQuoteEntry)
	h.liveCandles = make(map[string]*liveCandleEntry)
	h.liveDepth = make(map[string]NormalizedDepth)
	h.liveTrades = make(map[string][]NormalizedTrade)
	h.liveBrokers = make(map[string]NormalizedBrokers)
	// Bumping the session generation invalidates any refresh already in flight:
	// its snapshot belongs to the previous transport generation and must not
	// repopulate the cache that was just cleared.
	for _, sub := range h.marketSubs {
		sub.sessionGeneration++
		sub.lastSession, sub.lastSessionTime, sub.lastTransitionTime = "", 0, 0
	}
	for _, sub := range h.candleSubs {
		sub.lastAudit = time.Time{}
		sub.auditMismatch = false
		sub.auditPending = nil
		sub.auditOverflow = false
		if sub.bootstrap != nil {
			sub.bootstrap.uncertain = true
			sub.bootstrap.pending = nil
		}
	}
	// Frames buffered for a client while its bootstrap was in flight were
	// assembled from the previous generation, so they are dropped rather than
	// replayed; the client gets the gap notice below instead.
	for client := range h.clients {
		for key, pending := range client.candlePending {
			if pending == nil {
				continue
			}
			pending.events = nil
			pending.notices = nil
			pending.overflow = false
			pending.ambiguous = true
			client.candlePending[key] = pending
		}
	}
	h.epochGapCount++
	h.upstreamEpoch = epoch
	recoveryState := h.recoveryState
	if recoveryState == "" {
		recoveryState = RecoveryStateReconnecting
	}
	type epochTarget struct {
		ws       OutboundSocket
		reliable bool
	}
	targets := make([]epochTarget, 0, len(h.clients))
	for client := range h.clients {
		targets = append(targets, epochTarget{ws: client.WS, reliable: client.Reliable})
	}
	h.mu.Unlock()

	// Existing subscriptions would otherwise stay dirty after the invalidation and
	// serve nothing until a client happened to resubscribe.
	if h.epochRecovery.CompareAndSwap(false, true) {
		h.epochRecoveryWG.Add(1)
		go func() {
			defer h.epochRecoveryWG.Done()
			defer h.epochRecovery.Store(false)
			h.recoverCandleSeriesAfterEpoch()
		}()
	}

	for _, target := range targets {
		if target.reliable {
			// PROTOCOL §4: the reconnect itself is a frame, not something the client
			// has to infer from a gap. It goes out before the gap so a collector sees
			// why the generation changed, with the state and the new generation.
			h.sendJSON(target.ws, map[string]any{
				"type":          "upstream_reconnected",
				"recoveryState": recoveryState,
				"epoch":         epoch,
			})
			// PROTOCOL §2: the old reliable connection gets a gap in the reliable
			// shape and is then closed, so the client re-handshakes instead of
			// stitching two epochs together under one sequence scope.
			h.sendJSON(target.ws, map[string]any{
				"type":            "gap",
				"reason":          "transport_epoch_changed",
				"affectedSymbols": []string{},
				"rangeKnown":      false,
				"start":           nil,
				"end":             nil,
				"epoch":           epoch,
			})
			if closer, ok := target.ws.(interface{ CloseAfterFlush(int, string) error }); ok {
				_ = closer.CloseAfterFlush(1011, "stream epoch changed")
			} else {
				_ = target.ws.Close(1011, "stream epoch changed")
			}
			continue
		}
		h.sendJSON(target.ws, map[string]any{
			"type":    "gap",
			"code":    "TRANSPORT_EPOCH_CHANGED",
			"message": "Upstream transport generation changed; live state must be resynced",
			"epoch":   epoch,
		})
	}
}

func (h *SubscriptionHub) matchingClientsLocked(pred func(*ClientSession) bool) []OutboundSocket {
	targets := make([]OutboundSocket, 0, len(h.clients))
	for c := range h.clients {
		if pred(c) {
			targets = append(targets, c.WS)
		}
	}
	return targets
}

func (h *SubscriptionHub) broadcastTargets(targets []OutboundSocket, payload any) {
	h.broadcastTargetsClass(targets, payload, outboundReliable)
}

// broadcastProvisionalTargets fans out supersedable market ticks.
func (h *SubscriptionHub) broadcastProvisionalTargets(targets []OutboundSocket, payload any) {
	h.broadcastTargetsClass(targets, payload, outboundProvisional)
}

func (h *SubscriptionHub) broadcastTargetsClass(targets []OutboundSocket, payload any, class outboundFrameClass) {
	data, err := json.Marshal(payload)
	if err != nil {
		return
	}
	for _, ws := range targets {
		h.sendFrame(ws, data, class)
	}
}

func (h *SubscriptionHub) sendJSON(ws OutboundSocket, payload any) {
	h.sendJSONClass(ws, payload, outboundReliable)
}

func (h *SubscriptionHub) sendJSONClass(ws OutboundSocket, payload any, class outboundFrameClass) {
	data, err := json.Marshal(payload)
	if err != nil {
		return
	}
	h.sendFrame(ws, data, class)
}

func (h *SubscriptionHub) sendError(ws OutboundSocket, code, message string) {
	h.sendJSON(ws, map[string]any{
		"type":    "error",
		"code":    code,
		"message": message,
	})
}

func (h *SubscriptionHub) sendRaw(ws OutboundSocket, data []byte) {
	h.sendFrame(ws, data, outboundReliable)
}

// sendProvisional delivers a frame that a later frame in the same stream
// supersedes (quote/depth/trade ticks). Under backpressure it is dropped and
// counted instead of stalling or killing an otherwise healthy client.
func (h *SubscriptionHub) sendProvisional(ws OutboundSocket, data []byte) {
	h.sendFrame(ws, data, outboundProvisional)
}

func (h *SubscriptionHub) sendFrame(ws OutboundSocket, data []byte, class outboundFrameClass) {
	if class == outboundReliable && controlFrameType(data) {
		class = outboundControl
	}
	if !ws.IsOpen() {
		h.recordDownstreamDrop(class)
		return
	}
	if ws.BufferedAmount() > maxBufferedBytes {
		h.handleDownstreamBackpressure(ws, class)
		return
	}
	var err error
	if classed, ok := ws.(interface {
		SendClass([]byte, outboundFrameClass) error
	}); ok {
		err = classed.SendClass(data, class)
	} else {
		err = ws.Send(data)
	}
	if err != nil {
		h.handleDownstreamBackpressure(ws, class)
	}
}

// handleDownstreamBackpressure keeps the reliable contract: a frame the client
// cannot afford to miss is either announced with an explicit gap or the
// connection is closed. The hub never waits on a slow client.
func (h *SubscriptionHub) recordDownstreamDrop(class outboundFrameClass) {
	h.downstreamDropped.Add(1)
	switch class {
	case outboundProvisional:
		h.downstreamDroppedProvis.Add(1)
	case outboundControl:
		h.downstreamDroppedControl.Add(1)
	default:
		h.downstreamDroppedReliab.Add(1)
	}
}

func (h *SubscriptionHub) handleDownstreamBackpressure(ws OutboundSocket, class outboundFrameClass) {
	h.recordDownstreamDrop(class)
	if class == outboundProvisional {
		return
	}
	h.downstreamOverflow.Add(1)
	gap, err := json.Marshal(map[string]any{
		"type":    "gap",
		"code":    "DOWNSTREAM_OVERFLOW",
		"message": "Downstream backpressure dropped a reliable frame; resync required",
	})
	if err == nil && ws.IsOpen() {
		_ = ws.Send(gap)
	}
	_ = ws.Close(1013, "Downstream overflow")
}

// DownstreamDroppedCount counts frames not written to a client socket.
func (h *SubscriptionHub) DownstreamDroppedCount() int64 {
	return h.downstreamDropped.Load()
}

// DownstreamOverflowCount counts reliable frames that were lost to backpressure.
func (h *SubscriptionHub) DownstreamOverflowCount() int64 {
	return h.downstreamOverflow.Load()
}

// DownstreamDropStats breaks dropped frames down by class.
func (h *SubscriptionHub) DownstreamDropStats() DownstreamDropStats {
	return DownstreamDropStats{
		Provisional: h.downstreamDroppedProvis.Load(),
		Reliable:    h.downstreamDroppedReliab.Load(),
		Control:     h.downstreamDroppedControl.Load(),
	}
}

func (h *SubscriptionHub) downstreamDropsHealth() *DownstreamDropStats {
	stats := h.DownstreamDropStats()
	if stats.Provisional == 0 && stats.Reliable == 0 && stats.Control == 0 {
		return nil
	}
	return &stats
}

func mergePrePost(existing *NormalizedPrePostQuote, push NormalizedPushQuote) *NormalizedPrePostQuote {
	var baseVol int64
	var curTurnover *float64
	var curHigh *float64
	var curLow *float64
	var prevClose *float64

	if existing != nil {
		baseVol = existing.Volume
		curHigh = existing.High
		curLow = existing.Low
		if existing.PrevClose != nil {
			prevClose = existing.PrevClose
		}
		if existing.Turnover != nil && push.CurrentTurnover != nil {
			curTurnover = new(*existing.Turnover + *push.CurrentTurnover)
		} else if existing.Turnover != nil {
			curTurnover = new(*existing.Turnover)
		} else if push.CurrentTurnover != nil {
			curTurnover = new(*push.CurrentTurnover)
		}
	} else if push.CurrentTurnover != nil {
		curTurnover = new(*push.CurrentTurnover)
	}

	nextHigh := maxFloatPtr(curHigh, push.LastDone)
	nextLow := minFloatPtr(curLow, push.LastDone)

	var lastDone *float64
	if push.LastDone != nil {
		lastDone = new(*push.LastDone)
	}
	var prevCloseCopy *float64
	if prevClose != nil {
		prevCloseCopy = new(*prevClose)
	}

	return &NormalizedPrePostQuote{
		LastDone:  lastDone,
		Timestamp: new(push.Timestamp),
		Time:      new(push.Time),
		Volume:    baseVol + push.CurrentVolume,
		Turnover:  curTurnover,
		High:      nextHigh,
		Low:       nextLow,
		PrevClose: prevCloseCopy,
	}
}

func maxFloatPtr(cur, next *float64) *float64 {
	if next == nil {
		if cur == nil {
			return nil
		}
		return new(*cur)
	}
	if cur == nil {
		return new(*next)
	}
	return new(max(*cur, *next))
}

func minFloatPtr(cur, next *float64) *float64 {
	if next == nil {
		if cur == nil {
			return nil
		}
		return new(*cur)
	}
	if cur == nil {
		return new(*next)
	}
	return new(min(*cur, *next))
}

// candleMergeOutcome says what the live cache did with an incoming row. A live
// cache is shared state: arrival order must not let an older state overwrite a
// newer one.
type candleMergeOutcome int

const (
	candleMergeInserted candleMergeOutcome = iota
	candleMergeReplaced
	candleMergeDuplicate
	candleMergeStale
	candleMergeConflict
)

// mergeCandleSeries merges one row into a ring of bars keyed by bar identity.
// Revision wins over arrival order, and a confirmed row is never regressed to a
// provisional one. Two different row bodies claiming the same revision cannot
// be ordered locally, so they report a conflict instead of picking a winner.
// A normal forming minute update is cumulative within a revision. A delayed
// provisional frame must not rewind the shared ring or every client's chart.
 // An explicit higher revision or confirmed row retains the existing repair
// semantics. Price-only trades can change Close without changing Volume.
func mergeLiveCandleFrame(bars []NormalizedCandlestick,incoming NormalizedCandlestick,period PeriodKey)([]NormalizedCandlestick,candleMergeOutcome){
	if isMinutePeriod(period)&&incoming.Quality==CandleQualityProvisional{
		if i,ok:=slices.BinarySearchFunc(bars,incoming,compareCandleIdentity);ok{
			old:=bars[i]
			// A first traded row replacing a flat zero-volume seed can
			// legitimately lose the placeholder extreme. It remains ambiguous.
			firstTrade := flatZeroVolumeCandle(old) && incoming.Volume>0 && incoming.Ambiguous
			if !firstTrade&&old.Quality==CandleQualityProvisional&&old.Revision==incoming.Revision&&validAuditCandle(old)&&validAuditCandle(incoming)&&
				(incoming.Volume<old.Volume||incoming.High<old.High||incoming.Low>old.Low){
				return bars,candleMergeStale
			}
		}
	}
	return mergeCandleSeries(bars,incoming)
}

func mergeCandleSeries(bars []NormalizedCandlestick, incoming NormalizedCandlestick) ([]NormalizedCandlestick, candleMergeOutcome) {
	idx, found := slices.BinarySearchFunc(bars, incoming, compareCandleIdentity)
	if !found {
		next := slices.Insert(slices.Clone(bars), idx, incoming)
		if len(next) > maxCandleRing {
			next = slices.Clone(next[len(next)-maxCandleRing:])
		}
		return next, candleMergeInserted
	}
	existing := bars[idx]
	if reflect.DeepEqual(existing, incoming) {
		return bars, candleMergeDuplicate
	}
	existingFinal := existing.Quality == CandleQualityConfirmed
	incomingFinal := incoming.Quality == CandleQualityConfirmed
	switch {
	case incoming.Revision > existing.Revision:
		// Revision is ordinal progress within an epoch; it wins over arrival.
	case incoming.Revision < existing.Revision:
		return bars, candleMergeStale
	case existingFinal && !incomingFinal:
		return bars, candleMergeStale
	case existingFinal && incomingFinal:
		// Two different bodies claiming the same confirmed revision cannot be
		// ordered locally. Picking arrival order would silently rewrite a final
		// row, so neither is trusted.
		return bars, candleMergeConflict
	default:
		// Legacy rows carry no revision and no finality; the vendor's later
		// body for the same bar is the only state available, so accept it.
	}
	next := slices.Clone(bars)
	next[idx] = incoming
	return next, candleMergeReplaced
}

func mergeCandleBootstrap(initial []NormalizedCandlestick, bootstrap *candleBootstrap) ([]NormalizedCandlestick, bool) {
	if bootstrap == nil || bootstrap.uncertain || len(initial) > maxCandleRing {
		return nil, true
	}
	type identity struct {
		time    int64
		session TradeSessionName
	}
	seen := make(map[identity]NormalizedCandlestick, len(initial)+len(bootstrap.previous)+len(bootstrap.pending))
	var bars []NormalizedCandlestick
	for groupIndex, group := range [][]NormalizedCandlestick{initial, bootstrap.previous, bootstrap.pending} {
		for _, row := range group {
			if !candleSessionMatches(SessionAll, row.Session) {
				return nil, true
			}
			key := identity{time: row.Time, session: row.Session}
			if existing, found := seen[key]; found {
				if groupIndex == 1 && reflect.DeepEqual(existing, row) {
					continue
				}
				return nil, true
			}
			seen[key] = row
			bars = append(bars, row)
		}
	}
	return sortAndTrimCandles(bars), false
}

func sortAndTrimCandles(rows []NormalizedCandlestick) []NormalizedCandlestick {
	sorted := slices.Clone(rows)
	slices.SortFunc(sorted, compareCandleIdentity)
	if len(sorted) > maxCandleRing {
		sorted = slices.Clone(sorted[len(sorted)-maxCandleRing:])
	}
	return sorted
}

func toLowerTrim(s string) string {
	b := []byte(s)
	start := 0
	for start < len(b) && (b[start] == ' ' || b[start] == '\t' || b[start] == '\n' || b[start] == '\r') {
		start++
	}
	end := len(b)
	for end > start && (b[end-1] == ' ' || b[end-1] == '\t' || b[end-1] == '\n' || b[end-1] == '\r') {
		end--
	}
	res := b[start:end]
	for i := range len(res) {
		if res[i] >= 'A' && res[i] <= 'Z' {
			res[i] += 'a' - 'A'
		}
	}
	return string(res)
}
