package realtime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestTradeProducerACKAndReplacement(t *testing.T) {
	in, c, _ := minuteFixture(t)
	in.Dataset.Source = "longbridge"
	at := in.OpenAt
	now := func(ms int64) time.Time { return time.UnixMilli(at + ms) }
	p, e := NewTradeProducer(in.Dataset, c, StreamConfig{RetainMinutes: 3, MaxTrades: 10}, 1, 3)
	if e != nil {
		t.Fatal(e)
	}
	defer p.Close()
	r := refFixture(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		return storage.CacheView{}, nil
	})
	bad := func() (TradeBatch, error) { t.Fatal("unadmitted conversion"); return TradeBatch{}, nil }
	a, e := p.Start(now(1))
	if e != nil {
		t.Fatal(e)
	}
	if _, e = p.Start(now(2)); !errors.Is(e, ErrStreamExists) {
		t.Fatal(e)
	}
	if e = p.Ingest(a, now(2), now(2), bad); !errors.Is(e, ErrProducerPending) {
		t.Fatal(e)
	}
	if _, _, e = p.Handlers(a, "synthetic-contract-token", func() time.Time { return now(2) }); !errors.Is(e, ErrProducerPending) {
		t.Fatal(e)
	}
	if e = p.LoadSeed(context.Background(), a, r, now(2)); !errors.Is(e, ErrProducerPending) {
		t.Fatal(e)
	}
	if e = p.Acknowledge(a, now(3)); e != nil {
		t.Fatal(e)
	}
	if e = p.Acknowledge(a, now(4)); !errors.Is(e, ErrStreamExists) {
		t.Fatal(e)
	}
	if e = p.Ingest(a, now(2), now(4), bad); !errors.Is(e, ErrProducerPending) {
		t.Fatal(e)
	}
	if e = p.LoadSeed(context.Background(), a, r, now(60001)); e != nil {
		t.Fatal(e)
	}
	batch := func(receipt int64, size int64) func() (TradeBatch, error) {
		return func() (TradeBatch, error) {
			return TradeBatch{Symbol: "AAPL.US", Sequence: 1, ReceivedAt: at + receipt, Trades: []BatchTrade{{EventAt: at + receipt - 1, Price: "100", Size: size, Session: "regular"}}}, nil
		}
	}
	if e = p.Ingest(a, now(60002), now(60002), batch(60002, 3)); e != nil {
		t.Fatal(e)
	}
	clock := now(60003)
	h, _, e := p.Handlers(a, "synthetic-contract-token", func() time.Time { return clock })
	if e != nil {
		t.Fatal(e)
	}
	get := func(h http.Handler) ProvisionalEnvelope {
		t.Helper()
		w := httptest.NewRecorder()
		req := httptest.NewRequest("GET", "/v3/provisional-minute?symbol=AAPL.US", nil)
		req.Header.Set("Authorization", "Bearer synthetic-contract-token")
		h.ServeHTTP(w, req)
		var v ProvisionalEnvelope
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &v) != nil {
			t.Fatal(w.Code, w.Body.String())
		}
		return v
	}
	old := get(h)
	if old.Status != "active" || len(old.Candles) != 1 || old.Candles[0].Volume != "3" {
		t.Fatal(old)
	}
	if e = p.End(a); e != nil {
		t.Fatal(e)
	}
	b, e := p.Start(now(60004))
	if e != nil {
		t.Fatal(e)
	}
	if e = p.Acknowledge(a, now(60005)); !errors.Is(e, ErrEpoch) {
		t.Fatal(e)
	}
	if e = p.Ingest(a, now(60005), now(60005), bad); !errors.Is(e, ErrEpoch) {
		t.Fatal(e)
	}
	if e = p.End(a); !errors.Is(e, ErrEpoch) {
		t.Fatal(e)
	}
	if e = p.Acknowledge(b, now(60005)); e != nil {
		t.Fatal(e)
	}
	if e = p.LoadSeed(context.Background(), b, r, now(120001)); e != nil {
		t.Fatal(e)
	}
	if e = p.Ingest(b, now(120002), now(120002), batch(120002, 4)); e != nil {
		t.Fatal(e)
	}
	clock = now(120003)
	h2, _, e := p.Handlers(b, "synthetic-contract-token", func() time.Time { return clock })
	if e != nil {
		t.Fatal(e)
	}
	next := get(h2)
	if next.Status != "active" || next.StreamID == old.StreamID || next.Epoch != "2" || len(next.Candles) != 1 || next.Candles[0].Volume != "4" {
		t.Fatal(next)
	}
	if v := get(h); v.Status != "revoked" || len(v.Candles) != 0 || v.StreamID != old.StreamID {
		t.Fatal(v)
	}
	if e = p.Ingest(b, now(120004), now(120004), func() (TradeBatch, error) { return TradeBatch{}, hub.ErrInvalid }); !errors.Is(e, hub.ErrInvalid) {
		t.Fatal(e)
	}
	clock = now(120004)
	if v := get(h2); v.Status != "revoked" {
		t.Fatal(v)
	}
	last, e := p.Start(now(120005))
	if e != nil {
		t.Fatal(e)
	}
	if e = p.End(last); e != nil {
		t.Fatal(e)
	}
	if _, e = p.Start(now(120006)); !errors.Is(e, hub.ErrCapacity) {
		t.Fatal(e)
	}
}
func TestTradeProducerRejectsUnboundACKAndReceipt(t *testing.T) {
	in, c, _ := minuteFixture(t)
	in.Dataset.Source = "longbridge"
	at := in.OpenAt
	p, e := NewTradeProducer(in.Dataset, c, StreamConfig{RetainMinutes: 2, MaxTrades: 2}, 1, 3)
	if e != nil {
		t.Fatal(e)
	}
	defer p.Close()
	now := time.UnixMilli(at + 100)
	a, e := p.Start(now)
	if e != nil {
		t.Fatal(e)
	}
	if e = p.Acknowledge(a, now.Add(-time.Millisecond)); !errors.Is(e, ErrClock) {
		t.Fatal(e)
	}
	if e = p.Acknowledge(a, now); !errors.Is(e, ErrEpoch) {
		t.Fatal(e)
	}
	b, e := p.Start(now)
	if e != nil {
		t.Fatal(e)
	}
	if e = p.Acknowledge(b, now); e != nil {
		t.Fatal(e)
	}
	if e = p.Ingest(b, now, now, func() (TradeBatch, error) { return TradeBatch{ReceivedAt: now.UnixMilli() - 1}, nil }); !errors.Is(e, hub.ErrInvalid) {
		t.Fatal(e)
	}
	if e = p.End(b); !errors.Is(e, ErrEpoch) {
		t.Fatal(e)
	}
}

func TestTradeProducerDisconnectDuringSeedKeepsReplacementIsolated(t *testing.T) {
	in, c, _ := minuteFixture(t)
	in.Dataset.Source = "longbridge"
	at := in.OpenAt
	now := func(ms int64) time.Time { return time.UnixMilli(at + ms) }
	p, e := NewTradeProducer(in.Dataset, c, StreamConfig{RetainMinutes: 3, MaxTrades: 10}, 1, 2)
	if e != nil {
		t.Fatal(e)
	}
	defer p.Close()
	a, e := p.Start(now(1))
	if e != nil {
		t.Fatal(e)
	}
	if e = p.Acknowledge(a, now(2)); e != nil {
		t.Fatal(e)
	}
	entered, done := make(chan struct{}), make(chan error, 1)
	r := refFixture(func(ctx context.Context, _ storage.Dataset, _ storage.Interval, _ int) (storage.CacheView, error) {
		close(entered)
		<-ctx.Done()
		return storage.CacheView{}, ctx.Err()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	go func() { done <- p.LoadSeed(ctx, a, r, now(60001)) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("seed not started")
	}
	if e = p.End(a); e != nil {
		t.Fatal(e)
	}
	b, e := p.Start(now(60002))
	if e != nil {
		t.Fatal(e)
	}
	if e = p.Acknowledge(b, now(60003)); e != nil {
		t.Fatal(e)
	}
	select {
	case e = <-done:
		if !errors.Is(e, ErrEpoch) {
			t.Fatal(e)
		}
	case <-ctx.Done():
		t.Fatal("seed not canceled")
	}
	if _, _, e = p.Handlers(b, "synthetic-contract-token", func() time.Time { return now(60004) }); e != nil {
		t.Fatal("old read changed replacement", e)
	}
}
