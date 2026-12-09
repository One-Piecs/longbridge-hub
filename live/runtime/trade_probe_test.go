package runtime

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/longbridge/openapi-go/quote"
)

func TestTradeProbeRequiresExplicitBoundedAuthorization(t *testing.T) {
	for _, args := range [][]string{
		{}, {"-symbol", "AAPL.US"}, {"-allow-provider", "-symbol", "700.HK"}, {"-allow-provider", "-symbol", "AAPL.US", "-duration", "3m"}, {"-allow-provider", "-symbol", "AAPL.US", "-max-batches", "257"},
	} {
		if _, e := parseTradeProbe(args); e == nil {
			t.Fatal(args)
		}
	}
	c, e := parseTradeProbe([]string{"-allow-provider", "-symbol", "AAPL.US", "-max-batches", "8"})
	if e != nil || c.maxBatches != 8 {
		t.Fatal(c, e)
	}
	p := newTradeProbe(c)
	now := time.UnixMilli(1800000001000)
	x := &quote.Trade{Price: "100", Volume: 3, Timestamp: 1800000000, TradeSession: quote.TradeSessionNormal}
	push := &quote.PushTrade{Symbol: "AAPL.US", Sequence: 1, Trade: []*quote.Trade{x, x}}
	p.attempt()
	p.observe(push, now)
	p.ackAtTime(now)
	p.observe(push, now)
	p.observe(push, now)
	push.Sequence = 4
	p.observe(push, now)
	y := *x
	y.TradeType = "I"
	push.Trade = []*quote.Trade{&y}
	p.observe(push, now)
	push.Sequence = 2
	p.observe(push, now)
	p.reconnect(true)
	p.observe(push, now)
	var out bytes.Buffer
	if e = p.write(&out); e != nil {
		t.Fatal(e)
	}
	var v tradeProbeReport
	if e = json.Unmarshal(out.Bytes(), &v); e != nil || v.Batches != 6 || v.BeforeACK != 1 || v.ExactReplays != 1 || v.ConflictingSequences != 1 || v.UnknownOlderSequences != 1 || v.SequenceJumps != 1 || v.SamePayloadOtherSequence != 2 || v.EqualEntriesWithinBatch != 3 || v.RegularSaleTypes["I"] != 2 || !v.ReconnectObserved || v.IdentityCertified || v.CoverageCertified || v.ProductionEnabled || v.RawRetained || v.StopReason != "sdk_reconnect_observed" {
		t.Fatal(v, e)
	}
}
func TestTradeProbeStopsAtBatchLimit(t *testing.T) {
	p := newTradeProbe(tradeProbeConfig{symbol: "AAPL.US", maxBatches: 1})
	p.observe(nil, time.Now())
	p.observe(nil, time.Now())
	select {
	case <-p.done:
	default:
		t.Fatal("not stopped")
	}
	if p.report.Batches != 1 || p.report.StopReason != "batch_limit" {
		t.Fatal(p.report)
	}
}

func TestTradeProbeReconnectObservationDoesNotCertifyGeneration(t *testing.T) {
	c, e := parseTradeProbe([]string{"-allow-provider", "-symbol", "AAPL.US", "-observe-reconnect", "-max-batches", "8"})
	if e != nil || !c.observeReconnect {
		t.Fatal(c, e)
	}
	p := newTradeProbe(c)
	at := time.UnixMilli(1800000000000)
	p.origin = at
	p.ackAtTime(at.Add(time.Second))
	push := &quote.PushTrade{Symbol: "AAPL.US", Sequence: 1, Trade: []*quote.Trade{{Price: "100", Volume: 3, Timestamp: at.Unix(), TradeSession: quote.TradeSessionNormal}}}
	p.observe(push, at.Add(time.Millisecond))
	p.observe(push, at.Add(2*time.Second))
	p.reconnectAt(true, at.Add(3*time.Second))
	p.observe(push, at.Add(2500*time.Millisecond))
	p.observe(push, at.Add(4*time.Second))
	if p.stopped || p.report.DelayedPreACK != 1 || p.report.BeforeACK != 1 || p.report.AfterReconnectHook != 1 || p.report.CallbackBeforeHookAfterLock != 1 || p.report.ReconnectHooks != 1 || p.report.ConnectionGenerationVerified || p.report.IdentityCertified || p.report.RegularSaleTypes["empty"] != 3 {
		t.Fatal(p.report)
	}
	p.reconnectAt(true, at.Add(5*time.Second))
	p.observe(push, at.Add(6*time.Second))
	if !p.stopped || p.report.StopReason != "sdk_reconnect_terminal" || p.report.AfterStopCallbacks != 1 || p.report.Batches != 4 {
		t.Fatal(p.report)
	}
}
func TestTradeProbeReconnectObservationStopsOnFailureOrWindow(t *testing.T) {
	for _, ok := range []bool{false, true} {
		p := newTradeProbe(tradeProbeConfig{symbol: "AAPL.US", maxBatches: 8, observeReconnect: true})
		at := time.Now()
		p.ackAtTime(at)
		p.reconnectAt(ok, at)
		if ok {
			p.observe(nil, at.Add(10*time.Second))
			if p.report.StopReason != "post_hook_window" {
				t.Fatal(p.report)
			}
		} else if p.report.StopReason != "sdk_reconnect_terminal" {
			t.Fatal(p.report)
		}
		if !p.stopped {
			t.Fatal("not stopped")
		}
	}
}
