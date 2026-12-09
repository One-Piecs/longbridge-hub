package realtime

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

// Export real fixed-route HTTP frames, with distinct producer identities.
// All times and trades are synthetic; no provider or production route.
func TestOpenBarOwnedEpochSSEContract(t *testing.T) {
	in, c, _ := minuteFixture(t)
	in.Dataset.Source = "longbridge"
	at := in.OpenAt
	var now atomic.Int64
	clock := func() time.Time { return time.UnixMilli(now.Load()) }
	cfg := StreamConfig{RetainMinutes: 3, MaxTrades: 10}
	producer, e := NewTradeProducer(in.Dataset, c, cfg, 1, 2)
	if e != nil {
		t.Fatal(e)
	}
	defer producer.Close()
	handler, e := producer.NewRouter("synthetic-contract-token", clock)
	if e != nil {
		t.Fatal(e)
	}
	srv := httptest.NewServer(handler)
	defer srv.Close()
	checkUnavailable := func() {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		req, e := http.NewRequestWithContext(ctx, "GET", srv.URL+"/v3/provisional-minute?symbol=AAPL.US", nil)
		if e != nil {
			t.Fatal(e)
		}
		req.Header.Set("Authorization", "Bearer synthetic-contract-token")
		resp, e := srv.Client().Do(req)
		if e != nil {
			t.Fatal(e)
		}
		defer resp.Body.Close()
		if resp.StatusCode != 503 {
			t.Fatal("unacknowledged route", resp.StatusCode)
		}
	}
	reader := refFixture(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		return storage.CacheView{}, nil
	})
	var streams []string
	var previous *ProducerAttempt
	checkUnavailable()
	for i := 0; i < 2; i++ {
		// Replacement starts from a fresh accumulator and its own boundary.
		base := at + int64(i)*120000
		now.Store(base + 1)
		attempt, e := producer.Start(clock())
		if e != nil {
			t.Fatal(e)
		}
		checkUnavailable()
		if e = producer.Acknowledge(attempt, clock()); e != nil {
			t.Fatal(e)
		}
		now.Store(base + 60001)
		if e = producer.LoadSeed(context.Background(), attempt, reader, clock()); e != nil {
			t.Fatal(e)
		}
		p := TradeBatch{Symbol: "AAPL.US", Sequence: 1, ReceivedAt: base + 60002, Trades: []BatchTrade{{EventAt: base + 60001, Price: "100", Size: int64(3 + i), Session: "regular"}}}
		now.Store(base + 60003)
		received := time.UnixMilli(p.ReceivedAt)
		convert := func() (TradeBatch, error) { return p, nil }
		if previous != nil {
			if e = producer.Ingest(previous, received, clock(), func() (TradeBatch, error) {
				t.Fatal("stale conversion")
				return TradeBatch{}, nil
			}); e != ErrEpoch {
				t.Fatal("stale callback", e)
			}
		}
		if e = producer.Ingest(attempt, received, clock(), convert); e != nil {
			t.Fatal(e)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		req, e := http.NewRequestWithContext(ctx, "GET", srv.URL+"/v3/provisional-minute/events?symbol=AAPL.US", nil)
		if e != nil {
			cancel()
			t.Fatal(e)
		}
		req.Header.Set("Authorization", "Bearer synthetic-contract-token")
		resp, e := srv.Client().Do(req)
		if e != nil {
			cancel()
			t.Fatal(e)
		}
		// A completed old SSE may still be releasing its global reader slot.
		for j := 0; resp.StatusCode == 429 && j < 100; j++ {
			resp.Body.Close()
			time.Sleep(time.Millisecond)
			resp, e = srv.Client().Do(req.Clone(ctx))
			if e != nil {
				cancel()
				t.Fatal(e)
			}
		}
		func() {
			defer cancel()
			defer resp.Body.Close()
			if resp.StatusCode != 200 {
				t.Fatal(resp.StatusCode)
			}
			sc := bufio.NewScanner(resp.Body)
			sc.Buffer(make([]byte, 1024), 128<<10)
			var raw strings.Builder
			next := func() ProvisionalEnvelope {
				t.Helper()
				var v ProvisionalEnvelope
				for j := 0; j < 4; j++ {
					if !sc.Scan() {
						t.Fatal("missing frame", sc.Err())
					}
					line := sc.Text()
					raw.WriteString(line + "\n")
					if j == 2 && json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &v) != nil {
						t.Fatal(line)
					}
				}
				return v
			}
			v := next()
			id := v.StreamID
			if v.Status != "active" || id == "" || len(v.Candles) != 1 {
				t.Fatal(v)
			}
			if e = producer.End(attempt); e != nil {
				t.Fatal(e)
			}
			v = next()
			if v.Status != "revoked" || v.StreamID != id || len(v.Candles) != 0 {
				t.Fatal(v)
			}
			if sc.Scan() || sc.Err() != nil {
				t.Fatal("old stream did not end", sc.Err())
			}
			streams = append(streams, raw.String())
		}()
		previous = attempt
		checkUnavailable()
	}
	if path := os.Getenv("HUB_SYNTHETIC_OWNED_EPOCH_OUT"); path != "" {
		raw, e := json.Marshal(streams)
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(path, raw, 0600); e != nil {
			t.Fatal(e)
		}
	}
}
