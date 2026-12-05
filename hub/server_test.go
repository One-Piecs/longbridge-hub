package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type mockServerUpstream struct {
	mu                sync.Mutex
	listeners         UpstreamListeners
	meta              UpstreamMeta
	failHistory301607 bool
	quoteCalls        atomic.Int32
	staticCalls       atomic.Int32
	candlestickCalls  atomic.Int32
	historyCalls      atomic.Int32
	// subscribeStarted/subscribeGate let a test hold a subscribe command open.
	subscribeStarted chan struct{}
	subscribeGate    chan struct{}
}

func (m *mockServerUpstream) SetListeners(l UpstreamListeners) {
	m.mu.Lock()
	m.listeners = l
	m.mu.Unlock()
}

func (m *mockServerUpstream) getListeners() UpstreamListeners {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.listeners
}

func (m *mockServerUpstream) Meta(context.Context) (UpstreamMeta, error) {
	return m.meta, nil
}

func (m *mockServerUpstream) Quote(_ context.Context, symbols []string) ([]NormalizedQuote, error) {
	m.quoteCalls.Add(1)
	time.Sleep(15 * time.Millisecond)
	out := make([]NormalizedQuote, 0, len(symbols))
	for _, sym := range symbols {
		price := 230.0
		switch sym {
		case "700.HK":
			price = 405.0
		case "600519.SH":
			price = 1520.0
		}
		out = append(out, NormalizedQuote{
			Symbol:      sym,
			Market:      MustDetectMarket(sym),
			LastDone:    new(price),
			PrevClose:   new(220.0),
			Open:        new(221.0),
			High:        new(235.0),
			Low:         new(219.0),
			Timestamp:   "2026-11-25T14:30:00.000Z",
			Time:        1795617000,
			Volume:      10000,
			Turnover:    new(2300000.0),
			TradeStatus: "Normal",
		})
	}
	return out, nil
}

func (m *mockServerUpstream) StaticInfo(_ context.Context, symbols []string) ([]NormalizedStaticInfo, error) {
	m.staticCalls.Add(1)
	out := make([]NormalizedStaticInfo, 0, len(symbols))
	for _, sym := range symbols {
		ex := "SSE"
		cur := "CNY"
		if strings.HasSuffix(sym, ".HK") {
			ex = "SEHK"
			cur = "HKD"
		} else if strings.HasSuffix(sym, ".US") {
			ex = "NASD"
			cur = "USD"
		}
		out = append(out, NormalizedStaticInfo{
			Symbol:            sym,
			Market:            MustDetectMarket(sym),
			NameCn:            sym,
			NameEn:            sym,
			NameHk:            sym,
			Exchange:          ex,
			Currency:          cur,
			LotSize:           100,
			TotalShares:       1_000_000,
			CirculatingShares: 900_000,
			Eps:               new(5.0),
			EpsTtm:            new(5.2),
			Bps:               new(20.0),
			DividendYield:     new(0.5),
			Board:             "Main",
		})
	}
	return out, nil
}

func (m *mockServerUpstream) Candlesticks(_ context.Context, symbol string, _ PeriodKey, _ int, _ AdjustMode, _ SessionMode) ([]NormalizedCandlestick, error) {
	m.candlestickCalls.Add(1)
	time.Sleep(20 * time.Millisecond)
	sess := TradeSessionIntraday
	if strings.HasSuffix(symbol, ".US") {
		sess = TradeSessionOvernight
	}
	return []NormalizedCandlestick{{
		Time:      1795617000,
		Timestamp: "2026-11-25T14:30:00.000Z",
		Open:      100,
		High:      101,
		Low:       99,
		Close:     100.5,
		Volume:    1000,
		Turnover:  new(100500.0),
		Session:   sess,
	}}, nil
}

func (m *mockServerUpstream) HistoryCandlesticksByDate(context.Context, string, PeriodKey, AdjustMode, string, string, SessionMode) ([]NormalizedCandlestick, error) {
	m.historyCalls.Add(1)
	if m.failHistory301607 {
		return nil, NewUpstreamHubError(
			503,
			"HISTORY_QUOTA_EXCEEDED",
			"history candlestick symbol count out of limit, requested:0/limit:0 (301607)",
			301607,
		)
	}
	return []NormalizedCandlestick{{
		Time:      1795530600,
		Timestamp: "2026-11-24T14:30:00.000Z",
		Open:      98,
		High:      99,
		Low:       97,
		Close:     98.5,
		Volume:    900,
		Turnover:  new(88650.0),
		Session:   TradeSessionIntraday,
	}}, nil
}

func (m *mockServerUpstream) HistoryCandlesticksByOffset(context.Context, string, PeriodKey, AdjustMode, bool, string, int, SessionMode) ([]NormalizedCandlestick, error) {
	return make([]NormalizedCandlestick, 0), nil
}

func (m *mockServerUpstream) Depth(_ context.Context, symbol string) (NormalizedDepth, error) {
	return NormalizedDepth{
		Symbol:    symbol,
		Market:    MustDetectMarket(symbol),
		Asks:      []NormalizedDepthLevel{{Position: 1, Price: new(101.0), Volume: 100, OrderNum: 2}},
		Bids:      []NormalizedDepthLevel{{Position: 1, Price: new(100.0), Volume: 200, OrderNum: 3}},
		Timestamp: "2026-11-25T14:30:00.000Z",
	}, nil
}

func (m *mockServerUpstream) Trades(context.Context, string, int) ([]NormalizedTrade, error) {
	return []NormalizedTrade{{
		Price:        100.5,
		Volume:       10,
		Timestamp:    "2026-11-25T14:30:00.000Z",
		Time:         1795617000,
		TradeType:    "",
		Direction:    "Up",
		TradeSession: TradeSessionIntraday,
	}}, nil
}

func (m *mockServerUpstream) Intraday(context.Context, string, SessionMode) ([]NormalizedIntradayLine, error) {
	return []NormalizedIntradayLine{{
		Time:      1795617000,
		Timestamp: "2026-11-25T14:30:00.000Z",
		Price:     100.5,
		Volume:    100,
		Turnover:  new(10050.0),
		AvgPrice:  new(100.2),
	}}, nil
}

func (m *mockServerUpstream) CalcIndexes(_ context.Context, symbols []string, _ []CalcIndexKey) ([]NormalizedCalcIndex, error) {
	out := make([]NormalizedCalcIndex, 0, len(symbols))
	for _, sym := range symbols {
		out = append(out, NormalizedCalcIndex{
			Symbol:                sym,
			Market:                MustDetectMarket(sym),
			LastDone:              new(100.0),
			ChangeValue:           new(1.0),
			ChangeRate:            new(0.01),
			Volume:                new(int64(1000)),
			Turnover:              new(100000.0),
			YtdChangeRate:         new(0.1),
			TurnoverRate:          new(0.02),
			TotalMarketValue:      new(1_000_000.0),
			CapitalFlow:           new(5000.0),
			Amplitude:             new(0.03),
			VolumeRatio:           new(1.2),
			PeTtmRatio:            new(20.0),
			PbRatio:               new(3.0),
			DividendRatioTtm:      new(1.5),
			FiveDayChangeRate:     new(0.02),
			TenDayChangeRate:      new(0.04),
			HalfYearChangeRate:    new(0.15),
			FiveMinutesChangeRate: new(0.001),
		})
	}
	return out, nil
}

func (m *mockServerUpstream) TradingSession(context.Context) ([]NormalizedTradingSession, error) {
	return []NormalizedTradingSession{{
		Market:   "US",
		Sessions: []NormalizedTradingSessionPeriod{{BeginTime: "09:30:00", EndTime: "16:00:00", TradeSession: TradeSessionIntraday}},
	}}, nil
}

func (m *mockServerUpstream) TradingDays(_ context.Context, market MarketCode, _, _ string) (NormalizedTradingDays, error) {
	return NormalizedTradingDays{Market: market, TradingDays: []string{"2026-11-25"}, HalfTradingDays: make([]string, 0)}, nil
}

func (m *mockServerUpstream) Subscribe(ctx context.Context, _ []string, _ []SubscribeChannel) error {
	if m.subscribeStarted != nil {
		select {
		case m.subscribeStarted <- struct{}{}:
		default:
		}
	}
	if m.subscribeGate != nil {
		select {
		case <-m.subscribeGate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
func (m *mockServerUpstream) Unsubscribe(context.Context, []string, []SubscribeChannel) error {
	return nil
}
func (m *mockServerUpstream) SubscribeCandlesticks(_ context.Context, symbol string, _ PeriodKey, _ SessionMode) ([]NormalizedCandlestick, error) {
	sess := TradeSessionIntraday
	if strings.HasSuffix(symbol, ".US") {
		sess = TradeSessionOvernight
	}
	return []NormalizedCandlestick{{
		Time:      1795617000,
		Timestamp: "2026-11-25T14:30:00.000Z",
		Open:      150,
		High:      151,
		Low:       149,
		Close:     150.5,
		Volume:    800,
		Turnover:  new(120400.0),
		Session:   sess,
	}}, nil
}
func (m *mockServerUpstream) UnsubscribeCandlesticks(context.Context, string, PeriodKey) error {
	return nil
}
func (m *mockServerUpstream) Close() error { return nil }

func makeTestConfig(apiToken string) HubConfig {
	return HubConfig{
		Hosts:               []string{"127.0.0.1"},
		Port:                0,
		APIToken:            apiToken,
		RatePerSec:          100,
		RateBurst:           20,
		MaxConcurrent:       4,
		MaxQueue:            100,
		MaxSubscriptions:    480,
		UnsubGraceMs:        0,
		QuoteTTLMs:          2500,
		StaticTTLMs:         60_000,
		AuthMode:            "auto",
		OAuthConfigPath:     "/tmp/nonexistent-oauth.json",
		OAuthCallbackPort:   60355,
		PushCandlestickMode: "realtime",
		Language:            "zh-CN",
	}
}

func doAuthGET(t *testing.T, url, token string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("NewRequest(%s): %v", url, err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	return resp
}

func readJSONBody(t *testing.T, resp *http.Response, dst any) {
	t.Helper()
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if err := json.Unmarshal(data, dst); err != nil {
		t.Fatalf("unmarshal %s: %v", string(data), err)
	}
}

func TestHubServerFullIntegration(t *testing.T) {
	mock := &mockServerUpstream{
		failHistory301607: true,
		meta: UpstreamMeta{
			Ready:      true,
			Status:     "connected",
			AuthMode:   "oauth",
			MemberID:   new(int64(23332130)),
			QuoteLevel: "US_QBBO",
			Packages: []UpstreamPackageInfo{{
				Key:         "US_QBBO_OpenAPI",
				Name:        "LV1 Real-time Quotes (OpenAPI)",
				Description: "US quotes incl overnight",
				StartAt:     "2026-01-01T00:00:00.000Z",
				EndAt:       "2026-12-24T00:00:00.000Z",
			}},
		},
	}
	cfg := makeTestConfig("secret-hub-token")
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: mock, Config: cfg})
	srv := NewHubServer(gw, cfg)
	addrs, err := srv.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		_ = srv.Stop(context.Background())
	}()

	baseURL := fmt.Sprintf("http://127.0.0.1:%d", addrs[0].Port)
	const tok = "secret-hub-token"

	// 1. /health and HEAD /health
	hResp := doAuthGET(t, baseURL+"/health", "")
	if hResp.StatusCode != 200 {
		t.Fatalf("/health status = %d", hResp.StatusCode)
	}
	var health map[string]any
	readJSONBody(t, hResp, &health)
	if health["status"] != "ok" {
		t.Fatalf("health.status = %v", health["status"])
	}
	if _, hasNullHist := health["historyUnsupportedUntil"]; !hasNullHist || health["historyUnsupportedUntil"] != nil {
		t.Fatalf("expected historyUnsupportedUntil=null, got %v", health["historyUnsupportedUntil"])
	}

	headReq, _ := http.NewRequestWithContext(t.Context(), http.MethodHead, baseURL+"/health", nil)
	headResp, err := http.DefaultClient.Do(headReq)
	if err != nil {
		t.Fatalf("HEAD /health: %v", err)
	}
	headBytes, _ := io.ReadAll(headResp.Body)
	headResp.Body.Close()
	if headResp.StatusCode != 200 || len(headBytes) != 0 {
		t.Fatalf("HEAD /health status=%d bodyLen=%d", headResp.StatusCode, len(headBytes))
	}

	// 2. Bearer auth check on /v1/* and method check
	unauth := doAuthGET(t, baseURL+"/v1/quote?symbols=AAPL.US", "")
	unauth.Body.Close()
	if unauth.StatusCode != 401 {
		t.Fatalf("unauthenticated /v1/quote status=%d, want 401", unauth.StatusCode)
	}

	postReq, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, baseURL+"/v1/quote?symbols=AAPL.US", nil)
	postResp, err := http.DefaultClient.Do(postReq)
	if err != nil {
		t.Fatalf("POST /v1/quote: %v", err)
	}
	var methodErr map[string]map[string]any
	readJSONBody(t, postResp, &methodErr)
	if postResp.StatusCode != 405 || methodErr["error"]["code"] != "METHOD_NOT_ALLOWED" {
		t.Fatalf("POST status=%d body=%v", postResp.StatusCode, methodErr)
	}

	// 3. Concurrent /v1/quote micro-batching across US, HK (00700.HK -> 700.HK), and CN
	var q1Resp, q2Resp *http.Response
	var wg sync.WaitGroup
	wg.Go(func() { q1Resp = doAuthGET(t, baseURL+"/v1/quote?symbols=AAPL.US,00700.HK", tok) })
	wg.Go(func() { q2Resp = doAuthGET(t, baseURL+"/v1/quote?symbols=700.HK,600519.SH", tok) })
	wg.Wait()

	var q1, q2 QuotesResponse
	readJSONBody(t, q1Resp, &q1)
	readJSONBody(t, q2Resp, &q2)
	if q1Resp.StatusCode != 200 || q2Resp.StatusCode != 200 {
		t.Fatalf("quote statuses: %d, %d", q1Resp.StatusCode, q2Resp.StatusCode)
	}
	if len(q1.Quotes) != 2 || q1.Quotes[0].Symbol != "AAPL.US" || q1.Quotes[1].Symbol != "700.HK" {
		t.Fatalf("unexpected q1 quotes: %+v", q1.Quotes)
	}
	if len(q2.Quotes) != 2 || q2.Quotes[0].Symbol != "700.HK" || q2.Quotes[1].Symbol != "600519.SH" {
		t.Fatalf("unexpected q2 quotes: %+v", q2.Quotes)
	}
	if !q1.Coalesced || mock.quoteCalls.Load() != 1 {
		t.Fatalf("expected coalesced batch (coalesced=%v calls=%d)", q1.Coalesced, mock.quoteCalls.Load())
	}

	// 4. Static cache hit
	s1 := doAuthGET(t, baseURL+"/v1/static?symbols=00700.HK,600519.SH", tok)
	s1.Body.Close()
	s2 := doAuthGET(t, baseURL+"/v1/static?symbols=700.HK,600519.SH", tok)
	var staticRes StaticInfoResponse
	readJSONBody(t, s2, &staticRes)
	if staticRes.CacheHitCount != 2 || mock.staticCalls.Load() != 1 {
		t.Fatalf("static cacheHitCount=%d staticCalls=%d", staticRes.CacheHitCount, mock.staticCalls.Load())
	}

	// 5. Concurrent /v1/kline Singleflight deduplication
	var k1, k2 *http.Response
	wg.Go(func() { k1 = doAuthGET(t, baseURL+"/v1/kline?symbol=AAPL.US&period=1m&count=1", tok) })
	wg.Go(func() { k2 = doAuthGET(t, baseURL+"/v1/kline?symbol=AAPL.US&period=1m&count=1", tok) })
	wg.Wait()
	k1.Body.Close()
	k2.Body.Close()
	if k1.StatusCode != 200 || k2.StatusCode != 200 || mock.candlestickCalls.Load() != 1 {
		t.Fatalf("kline singleflight statuses=(%d,%d) calls=%d", k1.StatusCode, k2.StatusCode, mock.candlestickCalls.Load())
	}

	// 6. 301607 history error triggers cached 503 guard without breaking live quote/kline
	hist1 := doAuthGET(t, baseURL+"/v1/kline/history?symbol=AAPL.US&period=1d&start=2026-11-20&end=2026-11-25", tok)
	hist1.Body.Close()
	hist2 := doAuthGET(t, baseURL+"/v1/kline/history?symbol=700.HK&period=1d&start=2026-11-20&end=2026-11-25", tok)
	hist2.Body.Close()
	if hist1.StatusCode != 503 || hist2.StatusCode != 503 || mock.historyCalls.Load() != 1 {
		t.Fatalf("history guard statuses=(%d,%d) calls=%d", hist1.StatusCode, hist2.StatusCode, mock.historyCalls.Load())
	}
	liveAfter := doAuthGET(t, baseURL+"/v1/kline?symbol=AAPL.US&period=1m&count=1", tok)
	liveAfter.Body.Close()
	if liveAfter.StatusCode != 200 {
		t.Fatalf("expected live /v1/kline 200 after 301607, got %d", liveAfter.StatusCode)
	}

	// 7. Depth, Trades, Intraday, CalcIndexes, TradingSession, TradingDays
	for _, path := range []string{
		"/v1/depth?symbol=700.HK",
		"/v1/trades?symbol=AAPL.US&count=5",
		"/v1/intraday?symbol=600519.SH",
		"/v1/calc-indexes?symbols=700.HK,600519.SH",
		"/v1/trading-session",
		"/v1/trading-days?market=HK&begin=2026-11-01&end=2026-11-30",
	} {
		r := doAuthGET(t, baseURL+path, tok)
		r.Body.Close()
		if r.StatusCode != 200 {
			t.Fatalf("GET %s status=%d, want 200", path, r.StatusCode)
		}
	}

	// 8. WebSocket auth rejection + live streaming + candlestick buffer hit
	wsBase := fmt.Sprintf("ws://127.0.0.1:%d/v1/stream", addrs[0].Port)
	if _, resp, err := websocket.DefaultDialer.Dial(wsBase+"?token=wrong", nil); err == nil || (resp != nil && resp.StatusCode != 401) {
		t.Fatalf("expected 401 on wrong WS token, err=%v resp=%v", err, resp)
	}

	conn, _, err := websocket.DefaultDialer.Dial(wsBase+"?token="+tok, nil)
	if err != nil {
		t.Fatalf("Dial WS: %v", err)
	}
	defer conn.Close()

	var msgMu sync.Mutex
	var wsMessages []map[string]any
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		for {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var m map[string]any
			if json.Unmarshal(raw, &m) == nil {
				msgMu.Lock()
				wsMessages = append(wsMessages, m)
				msgMu.Unlock()
			}
		}
	}()

	_ = conn.WriteJSON(map[string]any{"action": "subscribe", "symbols": []string{"AAPL.US", "00700.HK"}, "channels": []string{"quote"}})
	_ = conn.WriteJSON(map[string]any{"action": "subscribe_candlesticks", "symbol": "NVDA.US", "period": "1m", "session": "all"})

	// Wait until candlesticks_snapshot is received.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		msgMu.Lock()
		hasSnap := hasWSMessage(wsMessages, "candlesticks_snapshot", "NVDA.US") &&
			hasWSMessage(wsMessages, "quote_snapshot", "700.HK")
		msgMu.Unlock()
		if hasSnap {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	// HTTP /v1/kline should hit live WS candlestick buffer ('stream').
	streamRes := doAuthGET(t, baseURL+"/v1/kline?symbol=NVDA.US&period=1m&count=1&session=all", tok)
	var streamBody struct {
		Source  string                  `json:"source"`
		Candles []NormalizedCandlestick `json:"candles"`
	}
	readJSONBody(t, streamRes, &streamBody)
	if streamBody.Source != "stream" || len(streamBody.Candles) != 1 || streamBody.Candles[0].Close != 150.5 {
		t.Fatalf("expected stream candle close=150.5, got %+v", streamBody)
	}

	// Simulate live OnQuote push.
	mock.getListeners().OnQuote(NormalizedPushQuote{
		Symbol:          "700.HK",
		Market:          MarketHK,
		LastDone:        new(406.2),
		Open:            new(400.0),
		High:            new(407.0),
		Low:             new(399.0),
		Timestamp:       "2026-11-25T14:31:00.000Z",
		Time:            1795617060,
		Volume:          20000,
		Turnover:        new(8000000.0),
		TradeStatus:     "Normal",
		TradeSession:    TradeSessionIntraday,
		CurrentVolume:   500,
		CurrentTurnover: new(203100.0),
	})

	deadline = time.Now().Add(time.Second)
	gotLiveQuote := false
	for time.Now().Before(deadline) {
		msgMu.Lock()
		gotLiveQuote = hasWSMessage(wsMessages, "welcome", "") &&
			hasWSMessage(wsMessages, "quote_snapshot", "700.HK") &&
			hasWSMessage(wsMessages, "quote", "700.HK") &&
			hasWSMessage(wsMessages, "candlesticks_snapshot", "NVDA.US")
		msgMu.Unlock()
		if gotLiveQuote {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !gotLiveQuote {
		t.Fatalf("missing expected WS events; got: %v", wsMessages)
	}

	_ = conn.Close()
	<-readDone
}

func TestHubServerAuthRequiredDegradedMode(t *testing.T) {
	mock := &mockServerUpstream{
		meta: UpstreamMeta{
			Ready:    false,
			Status:   "auth_required",
			AuthMode: "none",
			Reason:   "OAuth not configured; run longbridge-hub auth",
			Packages: make([]UpstreamPackageInfo, 0),
		},
	}
	cfg := makeTestConfig("")
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: mock, Config: cfg})
	srv := NewHubServer(gw, cfg)
	addrs, err := srv.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		_ = srv.Stop(context.Background())
	}()

	res := doAuthGET(t, fmt.Sprintf("http://127.0.0.1:%d/health", addrs[0].Port), "")
	var body GatewayHealth
	readJSONBody(t, res, &body)
	if res.StatusCode != 200 || body.Status != "auth_required" || !body.AuthRequired {
		t.Fatalf("unexpected degraded health: status=%d body=%+v", res.StatusCode, body)
	}
	if body.Upstream.Packages == nil {
		t.Fatal("expected non-nil empty slice for Upstream.Packages so JSON encodes []")
	}
}

func hasWSMessage(msgs []map[string]any, msgType, symbol string) bool {
	for _, m := range msgs {
		if m["type"] != msgType {
			continue
		}
		if symbol == "" || m["symbol"] == symbol {
			return true
		}
	}
	return false
}
