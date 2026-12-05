package hub

// R0 缺陷复现测试（审查基线 8901898748f66d278f2ef680bc9fc1d8748c13d7）。
//
// 本文件只做一件事：在不修改生产代码的前提下，用可观测行为或能力探测证明
// H01–H15 在当前基线真实存在。每个用例在基线上都必须失败（红灯）；整改阶段
// 实现对应能力后转绿。所有数据均为合成数据，仅使用内存 stub / mock，禁止外网。
//
// 对于“当前完全没有对应 API”的契约缺口，用测试侧期望接口（r0* 前缀）做能力
// 探测；修复落地真实方法/字段后，这些断言改为对接真实实现。命名在 R1–R4 允许
// 随最终设计对齐，但断言意图（不静默丢帧、可观测、可恢复、行级质量）保持不变。

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
	protocol "github.com/longbridge/openapi-protocol/go"
	lbclient "github.com/longbridge/openapi-protocol/go/client"
)

// --- 测试侧期望能力接口（基线上均无人实现，用于表达契约缺口） ---

type r0CandleFinalizer interface {
	FinalizeDue(now time.Time) []NormalizedPushCandlestick
}

type r0OverflowObserver interface {
	PushDroppedCount() int64
}

type r0RecoveryObserver interface {
	UpstreamEpoch() int64
	RecoveryState() string
}

type r0CursorTimezone interface {
	HistoryCursorTimezone() string
}

type r0CalendarStatus interface {
	CalendarStatus(market MarketCode) (coverageFrom, coverageTo string, stale bool, ok bool)
}

type r0WireMeter interface {
	WireRequestCount() int64
}

func r0BarHasQualityField() bool {
	t := reflect.TypeOf(NormalizedCandlestick{})
	for _, name := range []string{"Quality", "Revision", "ObservedAt", "Epoch"} {
		if _, ok := t.FieldByName(name); ok {
			return true
		}
	}
	return false
}

// H01(P0): 尾盘最后一根 bar 在没有后续成交时永远无法确认（确认只依赖同 session 下一根）。
func TestR0_H01_TailBarNotConfirmedWithoutNextTick(t *testing.T) {
	agg := newCandlestickAggregator("realtime")
	agg.setHalfDays(MarketUS, nil)
	agg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)

	// 美股 RTH 最后一分钟 15:59 的唯一一笔成交，之后再无任何成交。
	last := time.Date(2026, 11, 25, 15, 59, 30, 0, tzNewYork)
	events := agg.onTrades("SOXL.US", MarketUS, []NormalizedTrade{{
		Price: 45.1, Volume: 100, Time: last.Unix(),
		TradeSession: TradeSessionIntraday,
	}})
	if len(events) != 1 || events[0].IsConfirmed {
		t.Fatalf("baseline setup: expected single unconfirmed tail bar, got %+v", events)
	}

	// 推进到收盘之后：基线上没有任何定时 finalize 入口，尾根只能继续保持未确认。
	if _, ok := any(agg).(r0CandleFinalizer); !ok {
		t.Fatal("H01: aggregator has no FinalizeDue clock-driven close; 15:59 tail bar can never confirm without a next tick")
	}
}

// H02(P0): 上游 pushCh 饱和时 enqueuePush 走 select default 静默丢弃新 packet，无计数无 latch。
func TestR0_H02_UpstreamPushOverflowSilentlyDropped(t *testing.T) {
	u := NewLongbridgeUpstream(HubConfig{})
	capacity := cap(u.pushCh)

	for i := 0; i < capacity; i++ {
		u.enqueuePush(uint32(quotev1.Command_PushQuoteData), &protocol.Packet{})
	}
	if got := len(u.pushCh); got != capacity {
		t.Fatalf("baseline setup: pushCh len=%d want cap=%d", got, capacity)
	}

	// Worker 未启动，队列已满；以下 packet 全部命中 default 分支被静默丢弃。
	const extra = 8
	for i := 0; i < extra; i++ {
		u.enqueuePush(uint32(quotev1.Command_PushTradeData), &protocol.Packet{})
	}
	if got := len(u.pushCh); got != capacity {
		t.Fatalf("baseline assumption broken: overflow changed queue len to %d", got)
	}

	if observer, ok := any(u).(r0OverflowObserver); !ok {
		t.Fatalf("H02: %d overflow packets dropped with no counter/latch/gap signal observable", extra)
	} else if got := observer.PushDroppedCount(); got != extra {
		t.Fatalf("H02: overflow count = %d, want %d", got, extra)
	}
	gateway := NewMarketGateway(MarketGatewayOptions{Upstream: u})
	defer gateway.Close()
	health, err := gateway.GetHealth(t.Context())
	if err != nil || health.PushDroppedCount != extra {
		t.Fatalf("H02: health overflow count = %d, err=%v; want %d", health.PushDroppedCount, err, extra)
	}
}

// r0BlockedSocket 模拟一个发送缓冲已超限的慢下游。
type r0BlockedSocket struct {
	mu        sync.Mutex
	sendCalls int
	closed    bool
}

func (s *r0BlockedSocket) IsOpen() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.closed
}
func (s *r0BlockedSocket) BufferedAmount() int { return maxBufferedBytes + 1 }
func (s *r0BlockedSocket) Send([]byte) error {
	s.mu.Lock()
	s.sendCalls++
	s.mu.Unlock()
	return nil
}
func (s *r0BlockedSocket) Close(int, string) error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}

// H03(P0): 下游缓冲超限时 sendRaw 直接 return，ACK/confirmed 等关键帧静默丢失，连接既不送达也不断开。
func TestR0_H03_SlowClientCriticalFrameSilentlyDropped(t *testing.T) {
	up := &stubSubUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()

	sock := &r0BlockedSocket{}
	c := h.RegisterClient(sock)
	h.HandleClientMessage(t.Context(), c, []byte(
		`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))

	// 一帧已确认的关键控制/数据帧：缓冲超限下既无法入队也不应被静默吞掉。
	up.getListeners().OnCandlestick(NormalizedPushCandlestick{
		Symbol: "SOXL.US", Market: MarketUS, Period: Period1m, IsConfirmed: true,
		Candlestick: NormalizedCandlestick{Time: 1795617000, Session: TradeSessionIntraday, Close: 45.1},
	})

	sock.mu.Lock()
	delivered := sock.sendCalls
	disconnected := sock.closed
	sock.mu.Unlock()
	if delivered == 0 && !disconnected {
		t.Fatal("H03: confirmed critical frame was silently dropped; reliable mode must deliver an explicit gap or close the connection")
	}
}

// H04(P0): AfterReconnected -> resubscribeAll 丢弃所有 wsDo 错误，无 epoch、无恢复状态机、无失败重试信号。
func TestR0_H04_ReconnectHasNoEpochOrFailureState(t *testing.T) {
	u := NewLongbridgeUpstream(HubConfig{})
	u.client = &mockLBClient{
		onDo: func(context.Context, *lbclient.Request) (*protocol.Packet, error) {
			return nil, context.Canceled
		},
	}
	u.authStatus = "connected"
	u.subMu.Lock()
	u.directSubs["SOXL.US"] = map[SubscribeChannel]bool{ChannelQuote: true}
	u.subMu.Unlock()

	// 所有重订阅 wire 调用都失败；基线 resubscribeAll 无返回值、无状态、无告警，外部无法感知恢复失败。
	u.resubscribeAll()

	if _, ok := any(u).(r0RecoveryObserver); !ok {
		t.Fatal("H04: reconnect only re-issues subscriptions with no epoch/state/failure visibility; failed resubscribe is indistinguishable from READY")
	}
}

// H05(P0): 同分钟乱序成交使 Close 倒退；重放成交盲目累加 volume，且无任何质量/dirty 标记。
func TestR0_H05_OutOfOrderCloseAndReplayedVolume(t *testing.T) {
	t.Run("out-of-order close regresses", func(t *testing.T) {
		st := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
		base := time.Date(2026, 11, 25, 9, 30, 0, 0, tzNewYork)

		st.mergeTick(nil, "realtime", TradeSessionIntraday, base.Add(50*time.Second).Unix(), 101, 1, 101, updateAll)
		st.mergeTick(nil, "realtime", TradeSessionIntraday, base.Add(10*time.Second).Unix(), 100, 1, 100, updateAll)

		bar := st.bars[0]
		// 按 event time，100 发生更早，收盘应为时间最晚的 101，而不是后到者。
		if bar.Close != 101 {
			t.Fatalf("H05: close=%v regressed to arrival order; want event-time close 101", bar.Close)
		}
	})

	t.Run("replayed trade doubles volume with no quality marker", func(t *testing.T) {
		st := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
		when := time.Date(2026, 11, 25, 9, 30, 0, 0, tzNewYork).Unix()
		trade := NormalizedTrade{Time: when, Price: 100, Volume: 10, TradeSession: TradeSessionIntraday}
		st.applyTrade(nil, "realtime", trade)
		st.applyTrade(nil, "realtime", trade)

		if st.bars[0].Volume != 10 {
			t.Fatalf("H05: replayed identical trade inflated volume to %d (want 10 or explicit dirty/gap)", st.bars[0].Volume)
		}
		if !st.bars[0].Ambiguous {
			t.Fatal("H05: indistinguishable events were not marked ambiguous for reconciliation")
		}
		if !r0BarHasQualityField() {
			t.Fatal("H05: NormalizedCandlestick has no Quality/Revision/ObservedAt/Epoch field to flag ambiguous replay")
		}
	})
}

// H06(P0): intraday 客户在共享订阅被另一客户升级为 all 后，会收到非 RTH（Pre/Post/Overnight）行。
func TestR0_H06_IntradayClientReceivesExtendedSession(t *testing.T) {
	up := &stubSubUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()

	wsIntraday, wsAll := newFakeSocket(), newFakeSocket()
	cIntraday := h.RegisterClient(wsIntraday)
	cAll := h.RegisterClient(wsAll)
	h.HandleClientMessage(t.Context(), cIntraday, []byte(
		`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))
	h.HandleClientMessage(t.Context(), cAll, []byte(
		`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"all"}`))

	up.getListeners().OnCandlestick(NormalizedPushCandlestick{
		Symbol: "SOXL.US", Market: MarketUS, Period: Period1m, IsConfirmed: false,
		Candlestick: NormalizedCandlestick{Time: 1795530600, Session: TradeSessionPre, Close: 44.0},
	})

	wsIntraday.mu.Lock()
	defer wsIntraday.mu.Unlock()
	for _, msg := range wsIntraday.sent {
		if msg["type"] != "candlestick" {
			continue
		}
		if candle, ok := msg["candlestick"].(map[string]any); ok && candle["session"] != string(TradeSessionIntraday) {
			t.Fatalf("H06: intraday client received %s row; requested-session filtering is missing", candle["session"])
		}
	}
}

// H07(P0): recent/snapshot 行缺少行级 final/observed/revision 状态，未完成或陈旧 bar 无法与最终数据区分。
func TestR0_H07_SnapshotRowsLackRowLevelFinality(t *testing.T) {
	if r0BarHasQualityField() {
		return
	}
	t.Fatal("H07: NormalizedCandlestick exposes no row-level IsConfirmed/Quality/Revision/ObservedAt; stream/recent rows cannot be marked provisional vs final")
}

// r0BarrierUpstream 让 seed（SubscribeCandlesticks）阻塞，便于在 bootstrap 期间注入实时 delta。
type r0BarrierUpstream struct {
	stubSubUpstream
	once        sync.Once
	seedStarted chan struct{}
	releaseSeed chan struct{}
	seedBars    []NormalizedCandlestick
}

func (u *r0BarrierUpstream) SubscribeCandlesticks(context.Context, string, PeriodKey, SessionMode) ([]NormalizedCandlestick, error) {
	u.once.Do(func() { close(u.seedStarted) })
	<-u.releaseSeed
	return u.seedBars, nil
}

// H08(P0): seed 返回前到达的实时 delta 不进 live cache，seed 完成后用旧快照整体覆盖，更新丢失且无切点/barrier。
func TestR0_H08_SeedSnapshotOverwritesLiveDelta(t *testing.T) {
	up := &r0BarrierUpstream{
		seedStarted: make(chan struct{}),
		releaseSeed: make(chan struct{}),
		seedBars: []NormalizedCandlestick{{
			Time: 100, Timestamp: unixToISOUTC(100), Open: 10, High: 10, Low: 10, Close: 10,
			Volume: 1, Session: TradeSessionIntraday,
		}},
	}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()

	c := h.RegisterClient(newFakeSocket())
	done := make(chan struct{})
	go func() {
		h.HandleClientMessage(t.Context(), c, []byte(
			`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))
		close(done)
	}()

	select {
	case <-up.seedStarted:
	case <-time.After(time.Second):
		t.Fatal("seed did not reach barrier")
	}

	// seed 尚未返回，注入一笔时间更新的实时 delta（基线只广播、不写入 liveCandles）。
	up.getListeners().OnCandlestick(NormalizedPushCandlestick{
		Symbol: "SOXL.US", Market: MarketUS, Period: Period1m,
		Candlestick: NormalizedCandlestick{Time: 200, Session: TradeSessionIntraday, Close: 11},
	})

	close(up.releaseSeed)
	<-done

	h.mu.Lock()
	cached := h.liveCandles["SOXL.US:"+string(Period1m)]
	var times []int64
	if cached != nil {
		for _, b := range cached.bars {
			times = append(times, b.Time)
		}
	}
	h.mu.Unlock()

	for _, ts := range times {
		if ts == 200 {
			return // delta 在 seed 切点被保留
		}
	}
	t.Fatalf("H08: live delta (time=200) lost when seed snapshot (time=100) overwrote cache; cached=%v, want staging/watermark barrier", times)
}

// H09(P0): wsDo 在期望响应却收到 nil packet 时返回 nil，业务层把解码/缺包误判为成功空页。
func TestR0_H09_NilPacketTreatedAsSuccessfulEmptyPage(t *testing.T) {
	u := NewLongbridgeUpstream(HubConfig{})
	u.client = &mockLBClient{
		onDo: func(context.Context, *lbclient.Request) (*protocol.Packet, error) {
			return nil, nil // SDK 返回 (nil packet, nil error)
		},
	}
	u.authStatus = "connected"

	bars, err := u.HistoryCandlesticksByOffset(t.Context(), "SOXL.US", Period1m, AdjustNone, false, "2026-11-25T14:30:00", 100, SessionIntraday)
	if err == nil {
		t.Fatalf("H09: nil response packet returned nil error and %d bars; must distinguish upstream-empty from decode/missing-packet", len(bars))
	}
}

// H10(P0): 历史游标直接截取日期与 HH:mm，秒被丢弃且无时区标注，UTC 与交易所时区口径无法区分。
func TestR0_H10_CursorHasNoTimezoneAndTruncatesSeconds(t *testing.T) {
	date, minute := compactDateAndMinute("2026-11-25T14:30:45")
	if minute == "1430" && date == "20261125" {
		// 基线确实静默截断秒；但缺少时区感知游标契约，无法证明该时间属于哪个交易所时区。
		u := NewLongbridgeUpstream(HubConfig{})
		if _, ok := any(u).(r0CursorTimezone); !ok {
			t.Fatal("H10: history cursor drops seconds and carries no cursorTimezone/boundary contract; UTC vs exchange-time semantics are unprovable")
		}
	}
}

// H11(P0): 半日历只有 map 是否存在的判断，无 coverage/version/expiresAt，长期运行过期也不会标记 stale/UNKNOWN。
func TestR0_H11_CalendarNeverExpiresAndHasNoVersion(t *testing.T) {
	agg := newCandlestickAggregator("realtime")
	agg.setHalfDays(MarketUS, []string{"2026-11-27"})
	if !agg.hasHalfDays(MarketUS) {
		t.Fatal("baseline setup: half-day map should be present after set")
	}
	// 没有任何途径表达覆盖范围或到期；运行超过 now+30 天窗口后仍被当作有效日历。
	if _, ok := any(agg).(r0CalendarStatus); !ok {
		t.Fatal("H11: calendar has no coverage/version/expiry; stale calendar cannot be surfaced as UNKNOWN")
	}
}

// H12(P1): 一次逻辑订阅在 wire 上展开为 static info + calendar + seed + subscribe 多个命令，限流却只计一次逻辑任务。
func TestR0_H12_LogicalTaskCountNotEqualToWireCount(t *testing.T) {
	cl := &mockLBClient{
		onDo: func(_ context.Context, req *lbclient.Request) (*protocol.Packet, error) {
			switch quotev1.Command(req.Cmd) {
			case quotev1.Command_QuerySecurityStaticInfo:
				return mustPacketResponse(t, req.Cmd, &quotev1.SecurityStaticInfoResponse{
					SecuStaticInfo: []*quotev1.StaticInfo{{Symbol: "AAPL.US", Board: "USMain"}},
				}), nil
			case quotev1.Command_QueryMarketTradeDay:
				return mustPacketResponse(t, req.Cmd, &quotev1.MarketTradeDayResponse{}), nil
			case quotev1.Command_QueryCandlestick:
				return mustPacketResponse(t, req.Cmd, &quotev1.SecurityCandlestickResponse{}), nil
			default:
				return &protocol.Packet{}, nil
			}
		},
	}
	u := NewLongbridgeUpstream(HubConfig{})
	u.client = cl
	u.authStatus = "connected"

	if _, err := u.SubscribeCandlesticks(t.Context(), "AAPL.US", Period1m, SessionIntraday); err != nil {
		t.Fatalf("baseline setup: subscribe failed: %v", err)
	}
	wireCalls := len(cl.reqs)
	if wireCalls <= 1 {
		t.Fatalf("baseline assumption broken: expected multiple wire calls per logical subscribe, got %d", wireCalls)
	}
	if _, ok := any(u).(r0WireMeter); !ok {
		t.Fatalf("H12: one logical subscribe issued %d wire commands but no unified wire metering/quota accounting exists", wireCalls)
	}
}

// H13(P1): singleflight 共享 leader 的 ctx；leader 取消会让使用健康 ctx 的 waiter 一起收到 canceled。
func TestR0_H13_LeaderCancelPropagatesToActiveWaiter(t *testing.T) {
	sf := NewSingleflight[string]()
	leaderCtx, cancelLeader := context.WithCancel(t.Context())
	started := make(chan struct{})
	release := make(chan struct{})

	// 模拟共享任务在发起者取消后继续执行，直到任务完成或共享 context 被取消。
	fn := func(c context.Context) (string, error) {
		close(started)
		select {
		case <-release:
			return "ok", nil
		case <-c.Done():
			return "", c.Err()
		}
	}

	leaderErr := make(chan error, 1)
	go func() {
		_, _, err := sf.Do(leaderCtx, "k", fn)
		leaderErr <- err
	}()
	<-started

	waiterErr := make(chan error, 1)
	go func() {
		waiterCtx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, _, err := sf.Do(waiterCtx, "k", fn)
		waiterErr <- err
	}()

	// 等待 waiter 真正加入共享调用后，再取消发起者。
	deadline := time.After(time.Second)
	for {
		sf.mu.Lock()
		call := sf.inflight["k"]
		joined := call != nil && call.waiters == 2
		sf.mu.Unlock()
		if joined {
			break
		}
		select {
		case <-deadline:
			t.Fatal("in-flight call disappeared before waiter joined")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	cancelLeader()
	if err := <-leaderErr; err != context.Canceled {
		t.Fatalf("leader cancellation: got %v", err)
	}
	close(release)
	select {
	case err := <-waiterErr:
		if err != nil {
			t.Fatalf("H13: healthy waiter inherited leader cancellation (%v); shared call needs an independent context", err)
		}
	case <-time.After(time.Second):
		t.Fatal("H13: waiter did not return after leader completion")
	}
}

// H14(P1): 共享队列满时高优先级控制面任务同样被 429 拒绝，没有为控制面预留容量。
func TestR0_H14_ControlPlaneRejectedWhenQueueFull(t *testing.T) {
	limiter := NewPriorityRateLimiter(RateLimiterOptions{
		RatePerSec: 100, Burst: 10, MaxConcurrent: 1, MaxQueueSize: 1,
	})
	defer limiter.Close()

	gate := make(chan struct{})
	running := make(chan struct{})
	go func() {
		_, _ = limiter.Do(t.Context(), PriorityHigh, "running", func(context.Context) (any, error) {
			close(running)
			<-gate
			return "ok", nil
		})
	}()
	<-running

	// 占满唯一队列槽位。
	queued := make(chan struct{})
	go func() {
		_, _ = limiter.Do(t.Context(), PriorityLow, "low-backfill", func(context.Context) (any, error) {
			return nil, nil
		})
		close(queued)
	}()
	deadline := time.After(time.Second)
	for limiter.Stats().QueuedLow == 0 {
		select {
		case <-deadline:
			t.Fatal("low task never queued")
		default:
			time.Sleep(time.Millisecond)
		}
	}

	// 控制面高优先级任务在队列满时应仍有预留容量，而不是与历史任务一起被拒。
	controlErr := make(chan error, 1)
	go func() {
		_, err := limiter.Do(t.Context(), PriorityHigh, "ws.control_resubscribe", func(context.Context) (any, error) {
			return "ctrl", nil
		})
		controlErr <- err
	}()
	deadline = time.After(time.Second)
	for limiter.Stats().QueuedHigh == 0 {
		select {
		case err := <-controlErr:
			close(gate)
			<-queued
			t.Fatalf("H14: control-plane task rejected with %v while queue saturated by low-priority work", err)
		case <-deadline:
			close(gate)
			<-queued
			t.Fatal("H14: control-plane task did not enter queue")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	close(gate)
	if err := <-controlErr; err != nil {
		t.Fatalf("H14: control-plane task failed: %v", err)
	}
	<-queued
}

// H15(P1): 未识别的 proto session 在 default 分支被映射成 Intraday；volume-only 新 bar 用上根收盘价伪造 OHLC。
func TestR0_H15_UnknownSessionAndPlaceholderOHLC(t *testing.T) {
	t.Run("unknown proto session must not map to Intraday", func(t *testing.T) {
		got := mapProtoTradeSession(quotev1.TradeSession(999))
		if got == TradeSessionIntraday {
			t.Fatal("H15: unknown proto TradeSession(999) collapsed to Intraday; must be isolated/counted as unknown instead")
		}
	})

	t.Run("volume-only new bar must not invent OHLC from prev close", func(t *testing.T) {
		st := newCandleSeriesState("SOXL.US", MarketUS, Period1m, SessionAll, "USMain", []NormalizedCandlestick{{
			Time: time.Date(2026, 11, 25, 9, 30, 0, 0, tzNewYork).Unix(),
			Open: 100, High: 100, Low: 100, Close: 100, Volume: 5, Session: TradeSessionIntraday,
		}})
		next := time.Date(2026, 11, 25, 9, 31, 5, 0, tzNewYork).Unix()
		// 美股 tradeType "C" 仅更新成交量，不带真实价格。
		events := st.mergeTick(nil, "realtime", TradeSessionIntraday, next, 0, 7, 0, updateVolume)
		newBar := st.tails[TradeSessionIntraday].candle
		for _, ev := range events {
			if ev.Candlestick.Time == newBar.Time {
				t.Fatal("H15: volume-only bar was published without a valid price")
			}
		}
		if newBar.High != 0 || newBar.Low != 0 || newBar.Open != 0 {
			t.Fatalf("H15: volume-only bar invented placeholder OHLC=%v/%v/%v from prev close; want zero/marked placeholder", newBar.Open, newBar.High, newBar.Low)
		}
	})
}
