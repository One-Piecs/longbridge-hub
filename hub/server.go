package hub

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

const (
	// wsCommandQueueDepth bounds per-client pending commands by count.
	wsCommandQueueDepth = 64
	// wsCommandQueueBytes bounds the total bytes of queued commands. A count-only
	// limit still allows 64 * wsReadLimitBytes (16 MiB) per connection, which a
	// flooding client can use to amplify memory use across many connections.
	wsCommandQueueBytes = 1 << 20 // 1 MiB
	wsReadLimitBytes    = 256 * 1024
	wsPingInterval      = 25 * time.Second
	wsPongWait          = 60 * time.Second
	wsWriteWait         = 10 * time.Second
	wsSendQueueDepth    = 256
	wsControlQueueDepth = 32
)

type BoundServerAddress struct {
	Host string `json:"host"`
	Port int    `json:"port"`
}

// HubServer exposes HTTP pull endpoints (/health, /v1/*) and WebSocket streaming (/v1/stream).
type HubServer struct {
	gateway     *MarketGateway
	config      HubConfig
	tokenDigest *[32]byte
	upgrader    websocket.Upgrader

	mu             sync.Mutex
	servers        []*http.Server
	boundAddresses []BoundServerAddress
	serveWG        sync.WaitGroup
}

func NewHubServer(gateway *MarketGateway, config HubConfig) *HubServer {
	var digestPtr *[32]byte
	if config.APIToken != "" {
		sum := sha256.Sum256([]byte(config.APIToken))
		digestPtr = &sum
	}
	return &HubServer{
		gateway:     gateway,
		config:      config,
		tokenDigest: digestPtr,
		upgrader: websocket.Upgrader{
			CheckOrigin: func(*http.Request) bool { return true },
		},
	}
}

func (s *HubServer) Start() ([]BoundServerAddress, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	hosts := s.config.Hosts
	if len(hosts) == 0 {
		hosts = []string{"127.0.0.1"}
	}

	listeners := make([]net.Listener, 0, len(hosts))
	addrs := make([]BoundServerAddress, 0, len(hosts))
	for _, host := range hosts {
		ln, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(s.config.Port)))
		if err != nil {
			for _, prev := range listeners {
				_ = prev.Close()
			}
			return nil, err
		}
		actualPort := ln.Addr().(*net.TCPAddr).Port
		listeners = append(listeners, ln)
		addrs = append(addrs, BoundServerAddress{Host: host, Port: actualPort})
	}

	handler := s.routesHandler()
	for _, ln := range listeners {
		srv := &http.Server{
			Handler:           handler,
			ReadHeaderTimeout: 10 * time.Second,
		}
		s.servers = append(s.servers, srv)
		listener := ln
		s.serveWG.Go(func() {
			err := srv.Serve(listener)
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				// Expected during Stop; ignore unexpected close noise after shutdown.
			}
		})
	}
	s.boundAddresses = addrs
	out := make([]BoundServerAddress, len(addrs))
	copy(out, addrs)
	return out, nil
}

func (s *HubServer) Addresses() []BoundServerAddress {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]BoundServerAddress, len(s.boundAddresses))
	copy(out, s.boundAddresses)
	return out
}

func (s *HubServer) Stop(ctx context.Context) error {
	s.mu.Lock()
	servers := s.servers
	s.servers = nil
	s.boundAddresses = nil
	s.mu.Unlock()

	s.gateway.Close()

	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
	}

	var firstErr error
	for _, srv := range servers {
		if err := srv.Shutdown(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	s.serveWG.Wait()
	return firstErr
}

func (s *HubServer) verifyToken(candidate string) bool {
	if s.tokenDigest == nil {
		return true
	}
	if candidate == "" {
		return false
	}
	sum := sha256.Sum256([]byte(candidate))
	return subtle.ConstantTimeCompare(s.tokenDigest[:], sum[:]) == 1
}

func extractBearerToken(r *http.Request) string {
	auth := r.Header.Get("Authorization")
	if rest, ok := strings.CutPrefix(auth, "Bearer "); ok {
		return strings.TrimSpace(rest)
	}
	return ""
}

func readRequestPriority(r *http.Request) Priority {
	raw := strings.TrimSpace(r.Header.Get("X-Priority"))
	if raw == "" {
		raw = strings.TrimSpace(r.URL.Query().Get("priority"))
	}
	if strings.EqualFold(raw, "low") {
		return PriorityLow
	}
	return PriorityHigh
}

func (s *HubServer) routesHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/stream" {
			s.handleStreamUpgrade(w, r)
			return
		}

		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			s.writeJSON(w, http.StatusMethodNotAllowed, errorEnvelope("METHOD_NOT_ALLOWED", "Only GET and HEAD are supported", nil), false)
			return
		}

		headOnly := r.Method == http.MethodHead

		if r.URL.Path == "/health" {
			health, err := s.gateway.GetHealth(r.Context())
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			s.writeJSON(w, http.StatusOK, health, headOnly)
			return
		}

		if strings.HasPrefix(r.URL.Path, "/v1/") && !s.verifyToken(extractBearerToken(r)) {
			s.writeJSON(w, http.StatusUnauthorized, errorEnvelope("UNAUTHORIZED", "Valid Bearer token required", nil), false)
			return
		}

		priority := readRequestPriority(r)
		q := r.URL.Query()
		ctx := r.Context()

		switch r.URL.Path {
		case "/v1/meta":
			meta, err := s.gateway.GetMeta(ctx)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			s.writeJSON(w, http.StatusOK, meta, headOnly)

		case "/v1/quote":
			symbols, err := NormalizeSymbols(q.Get("symbols"), 500)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			getQuotes := s.gateway.GetQuotes
			if q.Get("fresh") == "1" {
				getQuotes = s.gateway.GetFreshQuotes
			}
			data, err := getQuotes(ctx, symbols, priority)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			s.writeJSON(w, http.StatusOK, data, headOnly)

		case "/v1/static":
			symbols, err := NormalizeSymbols(q.Get("symbols"), 500)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			data, err := s.gateway.GetStaticInfo(ctx, symbols, priority)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			s.writeJSON(w, http.StatusOK, data, headOnly)

		case "/v1/kline":
			symbol, err := NormalizeSymbol(q.Get("symbol"))
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			market, err := DetectMarket(symbol)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			period, err := ParsePeriod(q.Get("period"), Period1m)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			count, err := ParsePositiveInt(q.Get("count"), 200, 1, 1000, "count")
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			adjust, err := ParseAdjustMode(q.Get("adjust"))
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			session, err := ParseSessionMode(q.Get("session"), market)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			getCandles := s.gateway.GetCandlesticks
			if q.Get("fresh") == "1" {
				getCandles = s.gateway.GetFreshCandlesticks
			}
			res, err := getCandles(ctx, symbol, period, count, adjust, session, priority)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			s.writeJSON(w, http.StatusOK, map[string]any{
				"symbol":    symbol,
				"market":    market,
				"period":    period,
				"adjust":    adjust,
				"session":   session,
				"candles":   res.Candles,
				"source":    res.Source,
				"fresh":     q.Get("fresh") == "1" && res.Source == "upstream",
				"coalesced": res.Coalesced,
			}, headOnly)

		case "/v1/kline/http-diagnostic":
			// Explicit, read-only transport probe. Never serves chart caches.
			s.handleHTTPCandleDiagnostic(w,r,headOnly)

		case "/v1/kline/reconstruction-diagnostic":
			s.handleReconstructionDiagnostic(w,r,headOnly)

		case "/v1/kline/cache-capabilities":
			s.handleCacheCapabilities(w,r,headOnly)

		case "/v1/kline/cache-seed":
			s.handleCacheSeed(w,r,headOnly)

		case "/v1/kline/history":
			fresh,err:=parseFreshHistoryQuery(q)
			if err!=nil{s.handleRouteError(w,err);return}
			strict := false
			if contracts, present := q["contract"]; present {
				if len(contracts) != 1 || contracts[0] != "strict-v1" {
					s.handleRouteError(w, NewHubError(400, "UNSUPPORTED_HISTORY_CONTRACT", "unsupported history contract"))
					return
				}
				declared := s.gateway.HistoryCursorContract(q.Get("datetime"))
				if !declared.Verified() {
					s.handleRouteError(w, NewHubError(503, "HISTORY_CONTRACT_UNAVAILABLE",
						fmt.Sprintf("strict history contract requires a verified cursor; timezone=%s boundary=%s version=%s (declare %s only after an authorized probe)",
							declared.Timezone, declared.Boundary, declared.Version, HistoryContractDeclaredProbed)))
					return
				}
				strict = true
			}
			symbol, err := NormalizeSymbol(q.Get("symbol"))
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			market, err := DetectMarket(symbol)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			period, err := ParsePeriod(q.Get("period"), Period1d)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			adjust, err := ParseAdjustMode(q.Get("adjust"))
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			session, err := ParseSessionMode(q.Get("session"), market)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			start, err := ParseOptionalDateParam(q.Get("start"), "start")
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			end, err := ParseOptionalDateParam(q.Get("end"), "end")
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			datetime, err := ParseOptionalDatetimeParam(q.Get("datetime"), "datetime")
			if err != nil {
				s.handleRouteError(w, err)
				return
			}

			mode, err := ValidateHistoryMode(q.Get("mode"), start, end, datetime)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			if strict {
				if err := ValidateStrictHistoryParams(q.Get("mode"), mode, start, end, datetime); err != nil {
					s.handleRouteError(w, err)
					return
				}
			}

			forwardRaw := strings.ToLower(strings.TrimSpace(q.Get("forward")))
			if forwardRaw == "" {
				forwardRaw = "false"
			}
			if forwardRaw != "true" && forwardRaw != "false" {
				s.handleRouteError(w, NewHubError(400, "INVALID_BOOLEAN", "forward must be true or false"))
				return
			}
			forward := forwardRaw == "true"

			count, err := ParsePositiveInt(q.Get("count"), 200, 1, 1000, "count")
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			opts:=HistoryKlineOptions{
				Symbol:   symbol,
				Period:   period,
				Adjust:   adjust,
				Session:  session,
				Mode:     mode,
				Start:    start,
				End:      end,
				Forward:  forward,
				Datetime: datetime,
				Count:    count,
				Priority: priority,
			}
			var candles []NormalizedCandlestick
			var coalesced bool
			var observation FreshHistoryObservation
			if fresh{
				candles,observation,err=s.gateway.GetFreshHistoryCandlesticks(ctx,opts,q.Get("scope"),q.Get("requestId"))
			}else{
				candles,coalesced,err=s.gateway.GetHistoryCandlesticks(ctx,opts)
			}
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			payload := map[string]any{
				"symbol":    symbol,
				"market":    market,
				"period":    period,
				"adjust":    adjust,
				"session":   session,
				"mode":      mode,
				"candles":   candles,
				"coalesced": coalesced,
				// Cursor semantics are reported, not inferred: unverified
				// dimensions stay UNKNOWN for the collector to reconcile.
				"cursor": s.gateway.HistoryCursorContract(datetime),
				// Per-page metadata lets a collector tell a short page from a
				// complete one without assuming unverified cursor semantics.
				"metadata": NewHistoryPageMetadata(count, 1000, candles, s.gateway.HistoryCursorContract(datetime)),
			}
			if strict {
				payload["contract"] = "strict-v1"
			}
			if fresh{
				if !s.gateway.freshHistoryScopeCurrent(ctx,opts,observation.Scope){s.handleRouteError(w,changedCandleScope());return}
				payload["fresh"]=true
				payload["source"]="upstream"
				payload["observation"]=observation
			}
			s.writeJSON(w, http.StatusOK, payload, headOnly)

		case "/v1/depth":
			symbol, err := NormalizeSymbol(q.Get("symbol"))
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			data, err := s.gateway.GetDepth(ctx, symbol, priority)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			s.writeJSON(w, http.StatusOK, data, headOnly)

		case "/v1/trades":
			symbol, err := NormalizeSymbol(q.Get("symbol"))
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			count, err := ParsePositiveInt(q.Get("count"), 50, 1, 1000, "count")
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			trades, err := s.gateway.GetTrades(ctx, symbol, count, priority)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			s.writeJSON(w, http.StatusOK, map[string]any{
				"symbol": symbol,
				"market": MustDetectMarket(symbol),
				"trades": trades,
			}, headOnly)

		case "/v1/intraday":
			symbol, err := NormalizeSymbol(q.Get("symbol"))
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			market, err := DetectMarket(symbol)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			session, err := ParseSessionMode(q.Get("session"), market)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			lines, err := s.gateway.GetIntraday(ctx, symbol, session, priority)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			s.writeJSON(w, http.StatusOK, map[string]any{
				"symbol":  symbol,
				"market":  market,
				"session": session,
				"lines":   lines,
			}, headOnly)

		case "/v1/calc-indexes":
			symbols, err := NormalizeSymbols(q.Get("symbols"), 500)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			indexes, err := ParseCalcIndexes(q.Get("indexes"))
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			items, err := s.gateway.GetCalcIndexes(ctx, symbols, indexes, priority)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			s.writeJSON(w, http.StatusOK, map[string]any{
				"items":   items,
				"indexes": indexes,
			}, headOnly)

		case "/v1/trading-session":
			sessions, err := s.gateway.GetTradingSession(ctx, priority)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			s.writeJSON(w, http.StatusOK, map[string]any{
				"sessions": sessions,
			}, headOnly)

		case "/v1/trading-days":
			market, err := ParseMarketParam(q.Get("market"))
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			begin, err := ParseDateParam(q.Get("begin"), "begin")
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			end, err := ParseDateParam(q.Get("end"), "end")
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			data, err := s.gateway.GetTradingDays(ctx, market, begin, end, priority)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			s.writeJSON(w, http.StatusOK, data, headOnly)

		case "/v1/news":
			symbol, err := NormalizeSymbol(q.Get("symbol"))
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			market, err := DetectMarket(symbol)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			lang, err := ParseNewsLanguage(q.Get("lang"), s.config.Language)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			refresh := q.Get("refresh") == "1" || strings.EqualFold(q.Get("refresh"), "true")
			items, cached, err := s.gateway.GetNews(ctx, symbol, lang, refresh, priority)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			s.writeJSON(w, http.StatusOK, map[string]any{
				"symbol":   symbol,
				"market":   market,
				"language": lang,
				"cached":   cached,
				"items":    items,
			}, headOnly)

		case "/v1/stock-detail":
			symbol, err := NormalizeSymbol(q.Get("symbol"))
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			lang, err := ParseNewsLanguage(q.Get("lang"), s.config.Language)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			refresh := q.Get("refresh") == "1" || strings.EqualFold(q.Get("refresh"), "true")
			detail, cached, err := s.gateway.GetStockDetail(ctx, symbol, lang, refresh, priority)
			if err != nil {
				s.handleRouteError(w, err)
				return
			}
			detail.Cached = cached
			s.writeJSON(w, http.StatusOK, detail, headOnly)

		default:
			s.writeJSON(w, http.StatusNotFound, errorEnvelope("NOT_FOUND", "Unknown route "+r.URL.Path, nil), headOnly)
		}
	})
}

func (s *HubServer) handleStreamUpgrade(w http.ResponseWriter, r *http.Request) {
	token := extractBearerToken(r)
	if token == "" {
		token = strings.TrimSpace(r.URL.Query().Get("token"))
	}
	if !s.verifyToken(token) {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}
	// Reliable v1 is opt-in: an absent protocol keeps the legacy stream byte for
	// byte, an unknown protocol fails closed instead of degrading.
	reliableRequested := false
	switch strings.TrimSpace(r.URL.Query().Get("protocol")) {
	case "":
	case ReliableProtocolVersion:
		reliableRequested = true
	default:
		http.Error(w, "Unsupported stream protocol (supported: "+ReliableProtocolVersion+")", http.StatusBadRequest)
		return
	}

	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}

	base := newGorillaOutboundConn(conn)
	wsConn := OutboundSocket(base)
	var reliableSocket *reliableOutboundSocket
	// The epoch is opaque and process-scoped; a degraded upstream yields 0 but the
	// value is still unique per hub process. Both values also feed the capability
	// frame, which is sent after registration.
	var upstreamEpoch int64
	var recoveryState string
	if reliableRequested {
		if meta, metaErr := s.gateway.GetMeta(r.Context()); metaErr == nil {
			upstreamEpoch = meta.Epoch
			recoveryState = meta.RecoveryState
		}
		connectionID, connErr := NewConnectionID()
		if connErr != nil {
			_ = base.Close(1011, "connection identity unavailable")
			return
		}
		streamEpoch, epochErr := NewStreamEpoch(upstreamEpoch)
		if epochErr != nil {
			_ = base.Close(1011, "stream epoch unavailable")
			return
		}
		reliableSocket = newReliableOutboundSocket(base, connectionID, streamEpoch)
		wsConn = reliableSocket
	}
	session := s.gateway.Subscriptions.RegisterClient(wsConn)

	conn.SetReadLimit(wsReadLimitBytes)
	_ = conn.SetReadDeadline(time.Now().Add(wsPongWait))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(wsPongWait))
	})

	base.startWriter()
	if reliableSocket != nil {
		// Capabilities is the mandatory first frame, so it is sent before any
		// subscription traffic can enqueue behind it and it receives sequence 1.
		var features []string
		if s.gateway.Subscriptions.unifiedUSSessions {
			features = append(features, "candle_price_preview", "candle_reconcile_hint")
		}
		if err := reliableSocket.SendCapabilities(session.ID, s.gateway.Subscriptions.MaxSubscriptions(), recoveryState, upstreamEpoch, features...); err != nil {
			_ = wsConn.Close(1011, "capabilities unavailable")
			s.gateway.Subscriptions.RemoveClient(session)
			return
		}
	}

	// Commands run on one bounded worker instead of the read loop: a slow
	// subscription must never stop the socket from being read, or the client's
	// pong would stop refreshing the read deadline and the connection would drop.
	// A single worker keeps per-client command order intact.
	connCtx, cancelConn := context.WithCancel(context.Background())
	cmdCh := make(chan []byte, wsCommandQueueDepth)
	// Single producer (read loop) adds bytes after a successful enqueue; single
	// consumer (worker) subtracts them on dequeue. The running total is therefore
	// the bytes currently occupying cmdCh (plus at most one in-flight message).
	var pendingCmdBytes atomic.Int64
	workerDone := make(chan struct{})
	s.serveWG.Go(func() {
		defer close(workerDone)
		for {
			select {
			case <-connCtx.Done():
				return
			case data, ok := <-cmdCh:
				if !ok {
					return
				}
				pendingCmdBytes.Add(-int64(len(data)))
				s.gateway.Subscriptions.HandleClientMessage(connCtx, session, data)
			}
		}
	})

	s.serveWG.Go(func() {
		defer func() {
			// Cancel first: in-flight commands then take their existing rollback
			// path, so no command can outlive the client session.
			cancelConn()
			close(cmdCh)
			<-workerDone
			s.gateway.Subscriptions.RemoveClient(session)
			_ = wsConn.Close(websocket.CloseNormalClosure, "")
		}()
		for {
			msgType, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if msgType != websocket.TextMessage && msgType != websocket.BinaryMessage {
				continue
			}
			// Keepalive is answered inline; it must never queue behind a command.
			if s.gateway.Subscriptions.TryHandleFastPath(session, data) {
				continue
			}
			// Enforce both the count and byte budgets. A count-only bound still
			// lets a client queue 16 MiB via max-size frames; the byte budget
			// caps actual memory use per connection.
			if pendingCmdBytes.Load()+int64(len(data)) > wsCommandQueueBytes {
				_ = wsConn.Close(1013, "command queue byte budget exceeded")
				return
			}
			select {
			case cmdCh <- data:
				pendingCmdBytes.Add(int64(len(data)))
			default:
				// Bounded: a client that floods commands is disconnected rather
				// than buffered without limit.
				_ = wsConn.Close(1013, "command queue overflow")
				return
			}
		}
	})
}

func (s *HubServer) handleRouteError(w http.ResponseWriter, err error) {
	if hubErr, ok := errors.AsType[*HubError](err); ok {
		s.writeJSON(w, hubErr.Status, errorEnvelope(hubErr.Code, hubErr.Message, hubErr.UpstreamCode), false)
		return
	}
	s.writeJSON(w, http.StatusInternalServerError, errorEnvelope("INTERNAL_ERROR", err.Error(), nil), false)
}

func errorEnvelope(code, message string, upstreamCode *int) map[string]any {
	errMap := map[string]any{
		"code":    code,
		"message": message,
	}
	if upstreamCode != nil {
		errMap["upstreamCode"] = *upstreamCode
	}
	return map[string]any{"error": errMap}
}

func (s *HubServer) writeJSON(w http.ResponseWriter, status int, payload any, headOnly bool) {
	body, err := json.Marshal(payload)
	if err != nil {
		body = []byte(`{"error":{"code":"INTERNAL_ERROR","message":"failed to encode response"}}`)
		status = http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if !headOnly {
		_, _ = w.Write(body)
	}
}

type outboundFrame struct {
	data  []byte
	class outboundFrameClass
}

// gorillaOutboundConn wraps *websocket.Conn with a single writer goroutine and
// a bounded send queue. Provisional frames with the same identity are coalesced
// in place: a slow client receives the newest tick instead of a stale one.
type gorillaOutboundConn struct {
	conn          *websocket.Conn
	framesMu      sync.Mutex
	frames        []outboundFrame
	controlFrames []outboundFrame
	notify        chan struct{}
	doneCh        chan struct{}
	closeOnce     sync.Once
	closed        atomic.Bool

	// closePending lets a frame that must be delivered (a gap) drain before the
	// socket closes: the writer closes only once both queues are empty.
	closePending       bool
	pendingCloseCode   int
	pendingCloseReason string

	bufferedAmt atomic.Int64
}

func newGorillaOutboundConn(conn *websocket.Conn) *gorillaOutboundConn {
	return &gorillaOutboundConn{
		conn:          conn,
		frames:        make([]outboundFrame, 0, wsSendQueueDepth),
		controlFrames: make([]outboundFrame, 0, wsControlQueueDepth),
		notify:        make(chan struct{}, 1),
		doneCh:        make(chan struct{}),
	}
}

func (g *gorillaOutboundConn) signalLocked() {
	select {
	case g.notify <- struct{}{}:
	default:
	}
}

func (g *gorillaOutboundConn) startWriter() {
	go g.writeLoop()
}

func (g *gorillaOutboundConn) IsOpen() bool {
	return !g.closed.Load()
}

func (g *gorillaOutboundConn) BufferedAmount() int {
	return int(g.bufferedAmt.Load())
}

func (g *gorillaOutboundConn) Send(data []byte) error {
	return g.SendClass(data, outboundReliable)
}

// SendClass enqueues a frame, coalescing provisional frames that a later frame
// of the same identity supersedes. Reliable frames are never merged: a client
// cannot reconstruct them from a newer frame.
func (g *gorillaOutboundConn) SendClass(data []byte, class outboundFrameClass) error {
	if g.closed.Load() {
		return errors.New("socket closed")
	}
	n := int64(len(data))
	g.framesMu.Lock()
	defer g.framesMu.Unlock()
	if g.closed.Load() {
		return errors.New("socket closed")
	}
	if class == outboundControl {
		if len(g.controlFrames) >= wsControlQueueDepth || g.bufferedAmt.Load()+n > maxBufferedBytes {
			return errors.New("control queue full")
		}
		g.controlFrames = append(g.controlFrames, outboundFrame{data: data, class: class})
		g.bufferedAmt.Add(n)
		g.signalLocked()
		return nil
	}
	if class == outboundProvisional {
		id := outboundFrameIdentity(data)
		if id != "" {
			for i, queued := range g.frames {
				if queued.class == outboundProvisional && outboundFrameIdentity(queued.data) == id {
					g.bufferedAmt.Add(n - int64(len(queued.data)))
					g.frames[i] = outboundFrame{data: data, class: class}
					g.signalLocked()
					return nil
				}
			}
		}
	}
	if len(g.frames) >= wsSendQueueDepth || g.bufferedAmt.Load()+n > maxBufferedBytes {
		return errors.New("send queue full")
	}
	g.frames = append(g.frames, outboundFrame{data: data, class: class})
	g.bufferedAmt.Add(n)
	g.signalLocked()
	return nil
}

// outboundFrameIdentity groups provisional ticks that supersede one another.
// An empty identity means the frame cannot be safely coalesced.
func outboundFrameIdentity(data []byte) string {
	var frame struct {
		Type    string `json:"type"`
		Symbol  string `json:"symbol"`
		Period  string `json:"period"`
		Channel string `json:"channel"`
	}
	if json.Unmarshal(data, &frame) != nil || frame.Type == "" {
		return ""
	}
	return frame.Type + "|" + frame.Symbol + "|" + frame.Period + "|" + frame.Channel
}

// CloseAfterFlush closes the socket only after every queued frame has been
// written. A reliable client must receive its epoch gap before the connection
// goes away, otherwise the gap is lost with the buffer.
func (g *gorillaOutboundConn) CloseAfterFlush(code int, reason string) error {
	g.framesMu.Lock()
	g.closePending = true
	g.pendingCloseCode = code
	g.pendingCloseReason = reason
	g.signalLocked()
	g.framesMu.Unlock()
	return nil
}

func (g *gorillaOutboundConn) takePendingClose() (int, string, bool) {
	g.framesMu.Lock()
	defer g.framesMu.Unlock()
	if !g.closePending {
		return 0, "", false
	}
	code, reason := g.pendingCloseCode, g.pendingCloseReason
	g.closePending = false
	return code, reason, true
}

func (g *gorillaOutboundConn) Close(code int, reason string) error {
	g.closeOnce.Do(func() {
		g.closed.Store(true)
		close(g.doneCh)
		if code > 0 {
			msg := websocket.FormatCloseMessage(code, reason)
			_ = g.conn.WriteControl(websocket.CloseMessage, msg, time.Now().Add(time.Second))
		}
		_ = g.conn.Close()
	})
	return nil
}

// nextFrame drains the control queue before market data so a backlog of ticks
// cannot delay a welcome, ack, gap or error the client is waiting on.
func (g *gorillaOutboundConn) nextFrame() ([]byte, bool) {
	g.framesMu.Lock()
	defer g.framesMu.Unlock()
	var queue *[]outboundFrame
	switch {
	case len(g.controlFrames) > 0:
		queue = &g.controlFrames
	case len(g.frames) > 0:
		queue = &g.frames
	default:
		// Reset to fresh buffers instead of retaining slices we sliced past
		// during a long-lived connection.
		g.controlFrames = make([]outboundFrame, 0, wsControlQueueDepth)
		g.frames = make([]outboundFrame, 0, wsSendQueueDepth)
		return nil, false
	}
	msg := (*queue)[0].data
	(*queue)[0].data = nil
	*queue = (*queue)[1:]
	return msg, true
}

func (g *gorillaOutboundConn) writeLoop() {
	ticker := time.NewTicker(wsPingInterval)
	defer func() {
		ticker.Stop()
		_ = g.Close(websocket.CloseGoingAway, "")
	}()

	for {
		select {
		case <-g.doneCh:
			return
		case <-g.notify:
			for {
				msg, ok := g.nextFrame()
				if !ok {
					if code, reason, pending := g.takePendingClose(); pending {
						_ = g.Close(code, reason)
						return
					}
					break
				}
				g.bufferedAmt.Add(-int64(len(msg)))
				_ = g.conn.SetWriteDeadline(time.Now().Add(wsWriteWait))
				if err := g.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
					return
				}
			}
		case <-ticker.C:
			_ = g.conn.SetWriteDeadline(time.Now().Add(wsWriteWait))
			if err := g.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}
