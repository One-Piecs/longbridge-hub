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

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestProducerRouterFixedPathReplacement(t *testing.T) {
	in, c, _ := minuteFixture(t)
	in.Dataset.Source = "longbridge"
	at := in.OpenAt
	var ms atomic.Int64
	ms.Store(at + 1)
	clock := func() time.Time { return time.UnixMilli(ms.Load()) }
	p, e := NewTradeProducer(in.Dataset, c, StreamConfig{RetainMinutes: 3, MaxTrades: 10}, 1, 3)
	if e != nil {
		t.Fatal(e)
	}
	defer p.Close()
	router, e := p.NewRouter("synthetic-contract-token", clock)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = p.NewRouter("synthetic-contract-token", clock); !errors.Is(e, ErrStreamExists) {
		t.Fatal(e)
	}
	srv := httptest.NewServer(router)
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	path := "/v3/provisional-minute?symbol=AAPL.US"
	events := "/v3/provisional-minute/events?symbol=AAPL.US"
	get := func(path, token, last string, want int) *http.Response {
		t.Helper()
		q, e := http.NewRequestWithContext(ctx, "GET", srv.URL+path, nil)
		if e != nil {
			t.Fatal(e)
		}
		q.Header.Set("Authorization", "Bearer "+token)
		if last != "" {
			q.Header.Set("Last-Event-ID", last)
		}
		resp, e := srv.Client().Do(q)
		if e != nil {
			t.Fatal(e)
		}
		if resp.StatusCode != want {
			resp.Body.Close()
			t.Fatal(path, resp.StatusCode, want)
		}
		return resp
	}
	status := func(path string, want int) { get(path, "synthetic-contract-token", "", want).Body.Close() }
	status(path, 503)
	get(path, "wrong", "", 401).Body.Close()
	status("/v3/provisional-minute?symbol=MSFT.US", 400)
	get(events, "synthetic-contract-token", "1", 400).Body.Close()
	a, e := p.Start(clock())
	if e != nil {
		t.Fatal(e)
	}
	status(path, 503)
	status(events, 503)
	if e = p.Acknowledge(a, clock()); e != nil {
		t.Fatal(e)
	}
	if _, _, e = p.Handlers(a, "synthetic-contract-token", clock); !errors.Is(e, ErrStreamExists) {
		t.Fatal(e)
	}
	snapshot := func() ProvisionalEnvelope {
		r := get(path, "synthetic-contract-token", "", 200)
		defer r.Body.Close()
		var v ProvisionalEnvelope
		if e := json.NewDecoder(r.Body).Decode(&v); e != nil {
			t.Fatal(e)
		}
		return v
	}
	if v := snapshot(); v.Status != "waiting" {
		t.Fatal(v)
	}
	seed := refFixture(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		return storage.CacheView{}, nil
	})
	load := func(a *ProducerAttempt, base, size int64) {
		t.Helper()
		ms.Store(base + 60001)
		if e = p.LoadSeed(ctx, a, seed, clock()); e != nil {
			t.Fatal(e)
		}
		ms.Store(base + 60002)
		if e = p.Ingest(a, clock(), clock(), func() (TradeBatch, error) {
			return TradeBatch{Symbol: "AAPL.US", Sequence: 1, ReceivedAt: ms.Load(), Trades: []BatchTrade{{EventAt: base + 60001, Price: "100", Size: size, Session: "regular"}}}, nil
		}); e != nil {
			t.Fatal(e)
		}
	}
	load(a, at, 3)
	old := snapshot()
	r := get(events, "synthetic-contract-token", "", 200)
	defer r.Body.Close()
	sc := bufio.NewScanner(r.Body)
	next := func(sc *bufio.Scanner) ProvisionalEnvelope {
		t.Helper()
		var v ProvisionalEnvelope
		for j := 0; j < 4; j++ {
			if !sc.Scan() {
				t.Fatal(sc.Err())
			}
			if j == 2 && json.Unmarshal([]byte(strings.TrimPrefix(sc.Text(), "data: ")), &v) != nil {
				t.Fatal(sc.Text())
			}
		}
		return v
	}
	if v := next(sc); v.StreamID != old.StreamID || v.Status != "active" {
		t.Fatal(v)
	}
	status(events, 429)
	if e = p.End(a); e != nil {
		t.Fatal(e)
	}
	status(path, 503)
	ms.Store(at + 120001)
	b, e := p.Start(clock())
	if e != nil {
		t.Fatal(e)
	}
	status(path, 503)
	if e = p.Acknowledge(b, clock()); e != nil {
		t.Fatal(e)
	}
	load(b, at+120000, 4)
	current := snapshot()
	if current.StreamID == old.StreamID || current.Epoch != "2" || len(current.Candles) != 1 || current.Candles[0].Volume != "4" {
		t.Fatal(current)
	}
	// The first connection stays attached to the old epoch.
	if v := next(sc); v.StreamID != old.StreamID || v.Status != "revoked" || len(v.Candles) != 0 {
		t.Fatal(v)
	}
	if sc.Scan() || sc.Err() != nil {
		t.Fatal(sc.Err())
	}
	// HTTP handler completion and client EOF can race; retry only a
	// synthetic local request to observe release of the global slot.
	var fresh *http.Response
	for i := 0; i < 100; i++ {
		q, _ := http.NewRequestWithContext(ctx, "GET", srv.URL+events, nil)
		q.Header.Set("Authorization", "Bearer synthetic-contract-token")
		resp, err := srv.Client().Do(q)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode == 200 {
			fresh = resp
			break
		}
		resp.Body.Close()
		if resp.StatusCode != 429 {
			t.Fatal(resp.StatusCode)
		}
		time.Sleep(time.Millisecond)
	}
	if fresh == nil {
		t.Fatal("stream slot not released")
	}
	defer fresh.Body.Close()
	if v := next(bufio.NewScanner(fresh.Body)); v.StreamID != current.StreamID || v.Status != "active" {
		t.Fatal(v)
	}
	p.Close()
	status(path, 503)
}
