package hub

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
	protocol "github.com/longbridge/openapi-protocol/go"
	lbclient "github.com/longbridge/openapi-protocol/go/client"
)

func TestPushProcessingDoesNotWaitForCalendarRequest(t *testing.T) {
	calendarStarted := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	var releaseOnce sync.Once
	releaseCalendar := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseCalendar()
	client := &mockLBClient{onDo: func(ctx context.Context, req *lbclient.Request) (*protocol.Packet, error) {
		once.Do(func() { close(calendarStarted) })
		select {
		case <-release:
			return mustPacketResponse(t, req.Cmd, &quotev1.MarketTradeDayResponse{}), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	u := NewLongbridgeUpstream(HubConfig{})
	u.client = client
	u.candleAgg.subscribeSeries("SOXL.US", MarketUS, Period1m, SessionIntraday, "USMain", nil)
	u.directSubs["SOXL.US"] = map[SubscribeChannel]bool{ChannelTrades: true}
	delivered := make(chan struct{}, 1)
	candles := make(chan NormalizedPushCandlestick, 1)
	u.SetListeners(UpstreamListeners{OnTrades: func(string, []NormalizedTrade) { delivered <- struct{}{} }, OnCandlestick: func(c NormalizedPushCandlestick) { candles <- c }})
	cmd := uint32(quotev1.Command_PushTradeData)
	pkt := mustPacketResponse(t, cmd, &quotev1.PushTrade{Symbol: "SOXL.US", Trade: []*quotev1.Trade{{Price: "100", Volume: 1, Timestamp: time.Date(2026, 11, 25, 10, 0, 0, 0, tzNewYork).Unix()}}})
	done := make(chan struct{})
	go func() {
		u.handlePushPacket(incomingPush{cmd: cmd, packet: pkt})
		close(done)
	}()
	select {
	case <-calendarStarted:
	case <-time.After(time.Second):
		releaseCalendar()
		t.Fatal("calendar request did not start")
	}
	select {
	case <-delivered:
	case <-time.After(100 * time.Millisecond):
		releaseCalendar()
		<-done
		t.Fatal("direct trade delivery waited for calendar request")
	}
	select {
	case candle := <-candles:
		if !candle.Candlestick.Ambiguous || candle.IsConfirmed {
			t.Fatalf("unknown calendar did not produce an ambiguity signal: %+v", candle)
		}
	default:
		t.Fatal("unknown calendar did not produce an ambiguity signal")
	}
	if got := u.CalendarSkippedCount(); got != 1 {
		t.Fatalf("skipped-candle-input count = %d, want 1", got)
	}
	releaseCalendar()
	<-done
	u.mu.Lock()
	u.client = nil
	u.mu.Unlock()
	_ = u.Close()
}

func TestCalendarRefreshDeduplicatesAndStopsOnClose(t *testing.T) {
	started := make(chan struct{})
	var calls atomic.Int64
	client := &mockLBClient{onDo: func(ctx context.Context, _ *lbclient.Request) (*protocol.Packet, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	u := NewLongbridgeUpstream(HubConfig{})
	u.client = client
	u.requestHalfDaysRefresh(MarketUS)
	<-started
	for range 20 {
		u.requestHalfDaysRefresh(MarketUS)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("concurrent refresh calls = %d, want 1", got)
	}
	u.mu.Lock()
	u.client = nil
	u.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- u.Close() }()
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("close: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("close did not cancel calendar refresh")
	}
	u.requestHalfDaysRefresh(MarketUS)
	if got := calls.Load(); got != 1 {
		t.Fatalf("refresh started after close: %d", got)
	}
}

func TestFailedCalendarRefreshIsThrottled(t *testing.T) {
	var calls atomic.Int64
	started := make(chan struct{})
	u := NewLongbridgeUpstream(HubConfig{})
	u.client = &mockLBClient{onDo: func(context.Context, *lbclient.Request) (*protocol.Packet, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		return nil, errors.New("calendar unavailable")
	}}
	u.requestHalfDaysRefresh(MarketUS)
	<-started
	deadline := time.Now().Add(time.Second)
	for {
		u.mu.RLock()
		state := u.calendarRefresh[MarketUS]
		finished := state.cancel == nil && !state.nextRetry.IsZero()
		u.mu.RUnlock()
		if finished {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("failed refresh did not schedule a retry delay")
		}
		time.Sleep(time.Millisecond)
	}
	for range 20 {
		u.requestHalfDaysRefresh(MarketUS)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("failure caused immediate retry storm: %d requests", got)
	}
	u.mu.Lock()
	u.client = nil
	u.mu.Unlock()
	_ = u.Close()
}
