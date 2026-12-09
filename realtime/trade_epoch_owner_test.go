package realtime

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestTradeEpochOwnerRevokesOldHandlersAndRejectsStaleCallbacks(t *testing.T) {
	in, c, _ := minuteFixture(t)
	in.Dataset.Source = "longbridge"
	at := in.OpenAt
	var now atomic.Int64
	now.Store(at + 1)
	clock := func() time.Time { return time.UnixMilli(now.Load()) }
	var o TradeEpochOwner
	defer o.Close()
	cfg := StreamConfig{RetainMinutes: 3, MaxTrades: 10}
	a, e := o.Begin(in.Dataset, c, cfg, clock(), 1)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = o.Begin(in.Dataset, c, cfg, clock(), 1); !errors.Is(e, ErrStreamExists) {
		t.Fatal(e)
	}
	id, epoch := a.Identity()
	h, s, e := o.Handlers(a, "synthetic-contract-token", clock)
	if e != nil {
		t.Fatal(e)
	}
	if _, _, e = o.Handlers(a, "synthetic-contract-token", clock); !errors.Is(e, ErrStreamExists) {
		t.Fatal("duplicate handler factory", e)
	}
	var foreign TradeEpochOwner
	if e = foreign.Disconnect(a); !errors.Is(e, ErrEpoch) {
		t.Fatal("foreign owner", e)
	}
	r := refFixture(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		return storage.CacheView{}, nil
	})
	now.Store(at + 60001)
	if e = o.LoadSeed(context.Background(), a, r, clock()); e != nil {
		t.Fatal(e)
	}
	p := TradeBatch{Symbol: "AAPL.US", Sequence: 1, ReceivedAt: at + 60002, Trades: []BatchTrade{{EventAt: at + 60001, Price: "100", Size: 3, Session: "regular"}}}
	now.Store(at + 60003)
	if e = o.Apply(a, p, clock()); e != nil {
		t.Fatal(e)
	}
	srv := httptest.NewServer(s)
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL+"/v3/provisional-minute/events?symbol=AAPL.US", nil)
	req.Header.Set("Authorization", "Bearer synthetic-contract-token")
	resp, e := srv.Client().Do(req)
	if e != nil {
		t.Fatal(e)
	}
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	next := func() ProvisionalEnvelope {
		t.Helper()
		var v ProvisionalEnvelope
		for i := 0; i < 4; i++ {
			if !sc.Scan() {
				t.Fatal(sc.Err())
			}
			if i == 2 {
				if e := json.Unmarshal([]byte(strings.TrimPrefix(sc.Text(), "data: ")), &v); e != nil {
					t.Fatal(e)
				}
			}
		}
		return v
	}
	if v := next(); v.Status != "active" || len(v.Candles) != 1 || v.StreamID != id {
		t.Fatal(v)
	}
	if e = o.Disconnect(a); e != nil {
		t.Fatal(e)
	}
	b, e := o.Begin(in.Dataset, c, cfg, clock(), 1)
	if e != nil {
		t.Fatal(e)
	}
	id2, epoch2 := b.Identity()
	if id2 == id || epoch2 != epoch+1 {
		t.Fatal(id2, epoch2)
	}
	if e = o.Apply(a, p, clock()); !errors.Is(e, ErrEpoch) {
		t.Fatal(e)
	}
	if e = o.Disconnect(a); !errors.Is(e, ErrEpoch) {
		t.Fatal(e)
	}
	if v := next(); v.Status != "revoked" || v.StreamID != id || len(v.Candles) != 0 {
		t.Fatal(v)
	}
	if sc.Scan() || sc.Err() != nil {
		t.Fatal("old SSE still open", sc.Err())
	}
	w := httptest.NewRecorder()
	q := httptest.NewRequest("GET", "/v3/provisional-minute?symbol=AAPL.US", nil)
	q.Header.Set("Authorization", "Bearer synthetic-contract-token")
	h.ServeHTTP(w, q)
	var old ProvisionalEnvelope
	if e = json.Unmarshal(w.Body.Bytes(), &old); e != nil || old.Status != "revoked" || old.StreamID != id {
		t.Fatal(old, e)
	}
	if _, _, e = o.Handlers(b, "synthetic-contract-token", clock); e != nil {
		t.Fatal("new epoch affected", e)
	}
	o.Close()
	if _, e = o.Begin(in.Dataset, c, cfg, clock(), 1); !errors.Is(e, hub.ErrClosed) {
		t.Fatal(e)
	}
}
func TestTradeEpochOwnerCancelsInFlightSeedOnDisconnect(t *testing.T) {
	in, c, _ := minuteFixture(t)
	in.Dataset.Source = "longbridge"
	at := in.OpenAt
	var o TradeEpochOwner
	defer o.Close()
	cfg := StreamConfig{RetainMinutes: 3, MaxTrades: 10}
	a, e := o.Begin(in.Dataset, c, cfg, time.UnixMilli(at+1), 1)
	if e != nil {
		t.Fatal(e)
	}
	entered := make(chan struct{})
	r := refFixture(func(ctx context.Context, _ storage.Dataset, _ storage.Interval, _ int) (storage.CacheView, error) {
		close(entered)
		<-ctx.Done()
		return storage.CacheView{}, ctx.Err()
	})
	done := make(chan error, 1)
	go func() { done <- o.LoadSeed(context.Background(), a, r, time.UnixMilli(at+60001)) }()
	<-entered
	if e = o.Disconnect(a); e != nil {
		t.Fatal(e)
	}
	b, e := o.Begin(in.Dataset, c, cfg, time.UnixMilli(at+60002), 1)
	if e != nil {
		t.Fatal(e)
	}
	select {
	case e = <-done:
		if !errors.Is(e, ErrEpoch) {
			t.Fatal(e)
		}
	case <-time.After(time.Second):
		t.Fatal("seed not canceled")
	}
	if _, _, e = o.Handlers(b, "synthetic-contract-token", time.Now); e != nil {
		t.Fatal(e)
	}
}
func TestDuplicateBatchCannotBypassSeedRevocation(t *testing.T) {
	in, c, _ := minuteFixture(t)
	in.Dataset.Source = "longbridge"
	at := in.OpenAt
	b, e := NewBatchHandoff(in.Dataset, c, 1, StreamConfig{RetainMinutes: 3, MaxTrades: 10}, time.UnixMilli(at+1), 1)
	if e != nil {
		t.Fatal(e)
	}
	p := TradeBatch{Symbol: "AAPL.US", Sequence: 1, ReceivedAt: at + 60002, Trades: []BatchTrade{{EventAt: at + 60001, Price: "100", Size: 3, Session: "regular"}}}
	now := time.UnixMilli(at + 60002)
	if e = b.Apply(1, p, now); e != nil {
		t.Fatal(e)
	}
	r := refFixture(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		return storage.CacheView{}, errors.New("fixture read failure")
	})
	if e = b.LoadSeed(context.Background(), r, 1, now); e == nil {
		t.Fatal("seed accepted")
	}
	if e = b.Apply(1, p, now); !errors.Is(e, ErrHandoff) {
		t.Fatal(e)
	}
	if v := b.Snapshot(now); !v.Revoked || v.DuplicateBatches != 0 || len(v.Handoff.Provisional.Minutes) != 0 {
		t.Fatal(v)
	}
}
func TestSeedCutoffCannotPublishEarlierAsOf(t *testing.T) {
	in, c, _ := minuteFixture(t)
	in.Dataset.Source = "longbridge"
	at := in.OpenAt
	h, e := NewHandoff(in.Dataset, c, 1, StreamConfig{RetainMinutes: 3, MaxTrades: 10}, time.UnixMilli(at+1), 1)
	if e != nil {
		t.Fatal(e)
	}
	r := refFixture(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		return storage.CacheView{}, nil
	})
	if e = h.LoadSeed(context.Background(), r, 1, time.UnixMilli(at+60010)); e != nil {
		t.Fatal(e)
	}
	v := h.Snapshot(time.UnixMilli(at + 60009))
	if !v.Revoked || v.Provisional.AsOf != at+60010 {
		t.Fatal(v)
	}
}
