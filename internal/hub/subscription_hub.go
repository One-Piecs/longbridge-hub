package hub

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
)

const (
	maxBufferedBytes = 1_048_576
	maxCandleRing    = 1_000
	maxTradeRing     = 200
)

// OutboundSocket abstracts a connected WebSocket client session for hub fan-out.
type OutboundSocket interface {
	IsOpen() bool
	BufferedAmount() int
	Send(data []byte) error
	Close(code int, reason string) error
}

// ClientSession represents one connected /v1/stream WebSocket client.
type ClientSession struct {
	ID         int64
	WS         OutboundSocket
	marketKeys map[string]struct{}
	candleKeys map[string]struct{}
}

type marketSubEntry struct {
	symbol     string
	channel    SubscribeChannel
	refCount   int
	graceTimer *time.Timer
}

type candleSubEntry struct {
	symbol     string
	period     PeriodKey
	session    SessionMode
	refCount   int
	graceTimer *time.Timer
}

type liveQuoteEntry struct {
	quote     NormalizedQuote
	updatedAt time.Time
}

type liveCandleEntry struct {
	session SessionMode
	bars    []NormalizedCandlestick
}

type SubscriptionStats struct {
	ConnectedClients         int `json:"connectedClients"`
	UniqueSymbols            int `json:"uniqueSymbols"`
	MaxSubscriptions         int `json:"maxSubscriptions"`
	MarketSubscriptions      int `json:"marketSubscriptions"`
	CandlestickSubscriptions int `json:"candlestickSubscriptions"`
	LiveQuoteSnapshots       int `json:"liveQuoteSnapshots"`
	LiveCandleSeries         int `json:"liveCandleSeries"`
}

// SubscriptionHub multiplexes upstream WebSocket subscriptions with refcounting,
// grace-period unsubscribe, snapshot replay, and thread-safe fan-out.
type SubscriptionHub struct {
	upstream         UpstreamQuoteClient
	limiter          *PriorityRateLimiter
	maxSubscriptions int
	unsubGrace       time.Duration
	now              func() time.Time

	opsMu sync.Mutex // Serializes subscribe/unsubscribe protocol transitions per hub.
	mu    sync.Mutex // Protects maps, client set, and ring buffers.

	nextClientID int64
	clients      map[*ClientSession]struct{}
	marketSubs   map[string]*marketSubEntry
	candleSubs   map[string]*candleSubEntry

	liveQuotes  map[string]*liveQuoteEntry
	liveCandles map[string]*liveCandleEntry
	liveDepth   map[string]NormalizedDepth
	liveTrades  map[string][]NormalizedTrade
	liveBrokers map[string]NormalizedBrokers

	closed bool
}

type SubscriptionHubOptions struct {
	Upstream         UpstreamQuoteClient
	Limiter          *PriorityRateLimiter
	MaxSubscriptions int
	UnsubGrace       time.Duration
	Now              func() time.Time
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
	h := &SubscriptionHub{
		upstream:         opts.Upstream,
		limiter:          opts.Limiter,
		maxSubscriptions: maxSubs,
		unsubGrace:       opts.UnsubGrace,
		now:              nowFn,
		nextClientID:     1,
		clients:          make(map[*ClientSession]struct{}),
		marketSubs:       make(map[string]*marketSubEntry),
		candleSubs:       make(map[string]*candleSubEntry),
		liveQuotes:       make(map[string]*liveQuoteEntry),
		liveCandles:      make(map[string]*liveCandleEntry),
		liveDepth:        make(map[string]NormalizedDepth),
		liveTrades:       make(map[string][]NormalizedTrade),
		liveBrokers:      make(map[string]NormalizedBrokers),
	}
	h.upstream.SetListeners(UpstreamListeners{
		OnQuote:       h.handleQuotePush,
		OnCandlestick: h.handleCandlestickPush,
		OnDepth:       h.handleDepthPush,
		OnTrades:      h.handleTradesPush,
		OnBrokers:     h.handleBrokersPush,
	})
	return h
}

func (h *SubscriptionHub) RegisterClient(ws OutboundSocket) *ClientSession {
	h.mu.Lock()
	session := &ClientSession{
		ID:         h.nextClientID,
		WS:         ws,
		marketKeys: make(map[string]struct{}),
		candleKeys: make(map[string]struct{}),
	}
	h.nextClientID++
	h.clients[session] = struct{}{}
	ts := h.now().UTC().Format("2006-01-02T15:04:05.000Z")
	maxSubs := h.maxSubscriptions
	h.mu.Unlock()

	h.sendJSON(ws, map[string]any{
		"type":             "welcome",
		"clientId":         session.ID,
		"maxSubscriptions": maxSubs,
		"timestamp":        ts,
	})
	return session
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
	for key := range session.marketKeys {
		delete(session.marketKeys, key)
		h.decrementMarketRefLocked(key)
	}
	for key := range session.candleKeys {
		delete(session.candleKeys, key)
		h.decrementCandleRefLocked(key)
	}
	h.mu.Unlock()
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

func (h *SubscriptionHub) handleSubscribe(ctx context.Context, session *ClientSession, rawObj map[string]json.RawMessage) error {
	h.opsMu.Lock()
	defer h.opsMu.Unlock()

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
	var addedSessionKeys []string
	var createdSubs []string
	var incrementedSubs []string

	h.mu.Lock()
	if err := h.assertWithinSubscriptionLimitLocked(symbols); err != nil {
		h.mu.Unlock()
		return err
	}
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
				h.marketSubs[key] = &marketSubEntry{
					symbol:   sym,
					channel:  ch,
					refCount: 1,
				}
				createdSubs = append(createdSubs, key)
				activatedForCh = append(activatedForCh, sym)
				if ch == ChannelQuote {
					newlyActivatedQuote = append(newlyActivatedQuote, sym)
				}
			} else {
				if entry.graceTimer != nil {
					entry.graceTimer.Stop()
					entry.graceTimer = nil
				}
				entry.refCount++
				incrementedSubs = append(incrementedSubs, key)
			}
		}
		if len(activatedForCh) > 0 {
			newlyActivated = append(newlyActivated, channelSyms{channel: ch, symbols: activatedForCh})
		}
	}
	h.mu.Unlock()

	for _, item := range newlyActivated {
		ch := item.channel
		syms := item.symbols
		if _, err := ScheduleTyped(h.limiter, ctx, PriorityHigh, "ws.subscribe."+string(ch), func(c context.Context) (struct{}, error) {
			return struct{}{}, h.upstream.Subscribe(c, syms, []SubscribeChannel{ch})
		}); err != nil {
			h.mu.Lock()
			for _, key := range addedSessionKeys {
				delete(session.marketKeys, key)
			}
			for _, key := range createdSubs {
				delete(h.marketSubs, key)
			}
			for _, key := range incrementedSubs {
				if entry, ok := h.marketSubs[key]; ok && entry.refCount > 1 {
					entry.refCount--
				}
			}
			h.mu.Unlock()
			return err
		}
	}

	if slices.Contains(channels, ChannelQuote) && len(newlyActivatedQuote) > 0 {
		h.mu.Lock()
		var missingSnapshot []string
		for _, s := range newlyActivatedQuote {
			if _, ok := h.liveQuotes[s]; !ok {
				missingSnapshot = append(missingSnapshot, s)
			}
		}
		h.mu.Unlock()

		if len(missingSnapshot) > 0 {
			snapshots, err := ScheduleTyped(h.limiter, ctx, PriorityHigh, "ws.seed_quote", func(c context.Context) ([]NormalizedQuote, error) {
				return h.upstream.Quote(c, missingSnapshot)
			})
			if err == nil {
				stamp := h.now()
				h.mu.Lock()
				for _, snap := range snapshots {
					qCopy := snap
					h.liveQuotes[snap.Symbol] = &liveQuoteEntry{quote: qCopy, updatedAt: stamp}
				}
				h.mu.Unlock()
			}
		}
	}

	h.sendJSON(session.WS, map[string]any{
		"type":     "ack",
		"action":   "subscribe",
		"symbols":  symbols,
		"channels": channels,
	})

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
	h.opsMu.Lock()
	defer h.opsMu.Unlock()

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
	h.opsMu.Lock()
	defer h.opsMu.Unlock()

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

	h.mu.Lock()
	if err := h.assertWithinSubscriptionLimitLocked([]string{symbol}); err != nil {
		h.mu.Unlock()
		return err
	}

	entry, exists := h.candleSubs[key]
	var prevSession SessionMode
	if exists {
		prevSession = entry.session
	}
	needsUpstreamCall := !exists || (entry.session != SessionAll && desiredSession == SessionAll)
	effectiveSession := desiredSession
	if exists && (entry.session == SessionAll || desiredSession == SessionAll) {
		effectiveSession = SessionAll
	}
	_, alreadyInSession := session.candleKeys[key]
	addedToSession := !alreadyInSession
	createdEntry := addedToSession && !exists

	if addedToSession {
		session.candleKeys[key] = struct{}{}
		if !exists {
			entry = &candleSubEntry{
				symbol:   symbol,
				period:   period,
				session:  effectiveSession,
				refCount: 1,
			}
			h.candleSubs[key] = entry
		} else {
			if entry.graceTimer != nil {
				entry.graceTimer.Stop()
				entry.graceTimer = nil
			}
			entry.refCount++
			entry.session = effectiveSession
		}
	}
	h.mu.Unlock()

	if needsUpstreamCall {
		initial, err := ScheduleTyped(h.limiter, ctx, PriorityHigh, "ws.subscribe_candlesticks", func(c context.Context) ([]NormalizedCandlestick, error) {
			return h.upstream.SubscribeCandlesticks(c, symbol, period, effectiveSession)
		})
		if err != nil {
			h.mu.Lock()
			if addedToSession {
				delete(session.candleKeys, key)
				if createdEntry {
					delete(h.candleSubs, key)
				} else if cur, ok := h.candleSubs[key]; ok {
					if cur.refCount > 1 {
						cur.refCount--
					}
					if prevSession != "" {
						cur.session = prevSession
					}
				}
			}
			h.mu.Unlock()
			return err
		}
		h.mu.Lock()
		h.liveCandles[key] = &liveCandleEntry{
			session: effectiveSession,
			bars:    sortAndTrimCandles(initial),
		}
		h.mu.Unlock()
	}

	h.sendJSON(session.WS, map[string]any{
		"type":    "ack",
		"action":  "subscribe_candlesticks",
		"symbol":  symbol,
		"period":  period,
		"session": effectiveSession,
	})

	h.mu.Lock()
	var snapBars []NormalizedCandlestick
	var snapSession SessionMode
	if cached, ok := h.liveCandles[key]; ok && len(cached.bars) > 0 {
		snapBars = slices.Clone(cached.bars)
		snapSession = cached.session
	}
	h.mu.Unlock()

	if len(snapBars) > 0 {
		h.sendJSON(session.WS, map[string]any{
			"type":         "candlesticks_snapshot",
			"symbol":       symbol,
			"period":       period,
			"session":      snapSession,
			"candlesticks": snapBars,
		})
	}
	return nil
}

func (h *SubscriptionHub) handleUnsubscribeCandlesticks(session *ClientSession, rawObj map[string]json.RawMessage) error {
	h.opsMu.Lock()
	defer h.opsMu.Unlock()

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
	if _, ok := h.candleSubs[key]; !ok {
		return nil, false
	}
	cached, ok := h.liveCandles[key]
	if !ok || cached.session != session || len(cached.bars) < count {
		return nil, false
	}
	start := len(cached.bars) - count
	return slices.Clone(cached.bars[start:]), true
}

func (h *SubscriptionHub) Stats() SubscriptionStats {
	h.mu.Lock()
	defer h.mu.Unlock()
	return SubscriptionStats{
		ConnectedClients:         len(h.clients),
		UniqueSymbols:            len(h.activeUniqueSymbolsLocked()),
		MaxSubscriptions:         h.maxSubscriptions,
		MarketSubscriptions:      len(h.marketSubs),
		CandlestickSubscriptions: len(h.candleSubs),
		LiveQuoteSnapshots:       len(h.liveQuotes),
		LiveCandleSeries:         len(h.liveCandles),
	}
}

func (h *SubscriptionHub) Close() {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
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

	release := func() {
		h.mu.Lock()
		latest, exists := h.marketSubs[key]
		if !exists || latest.refCount > 0 || h.closed {
			h.mu.Unlock()
			return
		}
		delete(h.marketSubs, key)
		switch latest.channel {
		case ChannelQuote:
			delete(h.liveQuotes, latest.symbol)
		case ChannelDepth:
			delete(h.liveDepth, latest.symbol)
		case ChannelTrades:
			delete(h.liveTrades, latest.symbol)
		case ChannelBrokers:
			delete(h.liveBrokers, latest.symbol)
		}
		sym := latest.symbol
		ch := latest.channel
		h.mu.Unlock()

		go func() {
			_, _ = h.limiter.Do(context.Background(), PriorityLow, "ws.unsubscribe."+string(ch), func(c context.Context) (any, error) {
				return nil, h.upstream.Unsubscribe(c, []string{sym}, []SubscribeChannel{ch})
			})
		}()
	}

	if h.unsubGrace <= 0 {
		release()
		return
	}
	entry.graceTimer = time.AfterFunc(h.unsubGrace, release)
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

	release := func() {
		h.mu.Lock()
		latest, exists := h.candleSubs[key]
		if !exists || latest.refCount > 0 || h.closed {
			h.mu.Unlock()
			return
		}
		delete(h.candleSubs, key)
		delete(h.liveCandles, key)
		sym := latest.symbol
		period := latest.period
		h.mu.Unlock()

		go func() {
			_, _ = h.limiter.Do(context.Background(), PriorityLow, "ws.unsubscribe_candlesticks", func(c context.Context) (any, error) {
				return nil, h.upstream.UnsubscribeCandlesticks(c, sym, period)
			})
		}()
	}

	if h.unsubGrace <= 0 {
		release()
		return
	}
	entry.graceTimer = time.AfterFunc(h.unsubGrace, release)
}

func (h *SubscriptionHub) handleQuotePush(event NormalizedPushQuote) {
	subKey := event.Symbol + ":quote"

	h.mu.Lock()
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
				q.PreMarketQuote = mergePrePost(q.PreMarketQuote, event, q.PrevClose)
				existingEntry.quote = q
				existingEntry.updatedAt = h.now()
			}
		case TradeSessionPost:
			if q.PostMarketQuote == nil || q.PostMarketQuote.Time == nil || event.Time >= *q.PostMarketQuote.Time {
				q.PostMarketQuote = mergePrePost(q.PostMarketQuote, event, q.PrevClose)
				existingEntry.quote = q
				existingEntry.updatedAt = h.now()
			}
		case TradeSessionOvernight:
			if q.OvernightQuote == nil || q.OvernightQuote.Time == nil || event.Time >= *q.OvernightQuote.Time {
				q.OvernightQuote = mergePrePost(q.OvernightQuote, event, q.PrevClose)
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
	h.broadcastTargets(targets, map[string]any{
		"type":   "quote",
		"symbol": event.Symbol,
		"data":   event,
	})
}

func (h *SubscriptionHub) handleCandlestickPush(event NormalizedPushCandlestick) {
	key := event.Symbol + ":" + string(event.Period)

	h.mu.Lock()
	if existing, ok := h.liveCandles[key]; ok {
		existing.bars = mergeCandleSeries(existing.bars, event.Candlestick)
	}
	targets := h.matchingClientsLocked(func(c *ClientSession) bool {
		_, ok := c.candleKeys[key]
		return ok
	})
	h.mu.Unlock()

	if len(targets) == 0 {
		return
	}
	h.broadcastTargets(targets, map[string]any{
		"type":        "candlestick",
		"symbol":      event.Symbol,
		"period":      event.Period,
		"isConfirmed": event.IsConfirmed,
		"candlestick": event.Candlestick,
	})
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
	h.broadcastTargets(targets, map[string]any{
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
	h.broadcastTargets(targets, map[string]any{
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
	h.broadcastTargets(targets, map[string]any{
		"type":   "brokers",
		"symbol": event.Symbol,
		"data":   event,
	})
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
	data, err := json.Marshal(payload)
	if err != nil {
		return
	}
	for _, ws := range targets {
		h.sendRaw(ws, data)
	}
}

func (h *SubscriptionHub) sendJSON(ws OutboundSocket, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		return
	}
	h.sendRaw(ws, data)
}

func (h *SubscriptionHub) sendError(ws OutboundSocket, code, message string) {
	h.sendJSON(ws, map[string]any{
		"type":    "error",
		"code":    code,
		"message": message,
	})
}

func (h *SubscriptionHub) sendRaw(ws OutboundSocket, data []byte) {
	if !ws.IsOpen() {
		return
	}
	if ws.BufferedAmount() > maxBufferedBytes {
		return
	}
	_ = ws.Send(data)
}

func mergePrePost(existing *NormalizedPrePostQuote, push NormalizedPushQuote, fallbackPrevClose *float64) *NormalizedPrePostQuote {
	var baseVol int64
	var curTurnover *float64
	var curHigh *float64
	var curLow *float64
	var prevClose = fallbackPrevClose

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

func mergeCandleSeries(bars []NormalizedCandlestick, incoming NormalizedCandlestick) []NormalizedCandlestick {
	if len(bars) == 0 {
		return []NormalizedCandlestick{incoming}
	}
	last := bars[len(bars)-1]
	if incoming.Time > last.Time {
		next := append(bars, incoming)
		if len(next) > maxCandleRing {
			next = slices.Clone(next[len(next)-maxCandleRing:])
		}
		return next
	}
	if incoming.Time == last.Time {
		next := slices.Clone(bars)
		next[len(next)-1] = incoming
		return next
	}
	lowerBound := max(0, len(bars)-5)
	for i := len(bars) - 2; i >= lowerBound; i-- {
		if bars[i].Time == incoming.Time {
			next := slices.Clone(bars)
			next[i] = incoming
			return next
		}
	}
	return bars
}

func sortAndTrimCandles(rows []NormalizedCandlestick) []NormalizedCandlestick {
	sorted := slices.Clone(rows)
	slices.SortFunc(sorted, func(a, b NormalizedCandlestick) int {
		return cmp.Compare(a.Time, b.Time)
	})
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
