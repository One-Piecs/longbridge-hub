package realtime

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestOpenBarProvisionalSSEContract(t *testing.T) {
	in, c, _ := minuteFixture(t)
	in.Dataset.Source = "longbridge"
	at := in.OpenAt
	b, e := NewBatchHandoff(in.Dataset, c, 1, StreamConfig{RetainMinutes: 3, MaxTrades: 10}, time.UnixMilli(at+1), 1)
	if e != nil {
		t.Fatal(e)
	}
	var now atomic.Int64
	now.Store(at + 1)
	h, e := newProvisionalSSEHandler(b, strings.Repeat("a", 32), "synthetic-contract-token", func() time.Time { return time.UnixMilli(now.Load()) }, 20*time.Millisecond, 2*time.Second, 240)
	if e != nil {
		t.Fatal(e)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	get := func(token, last string) *http.Response {
		req, e := http.NewRequest("GET", srv.URL+"/v3/provisional-minute/events?symbol=AAPL.US", nil)
		if e != nil {
			t.Fatal(e)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if last != "" {
			req.Header.Set("Last-Event-ID", last)
		}
		resp, e := srv.Client().Do(req)
		if e != nil {
			t.Fatal(e)
		}
		return resp
	}
	for _, v := range []struct {
		token, last string
		status      int
	}{{"bad", "", 401}, {"synthetic-contract-token", "1", 400}} {
		r := get(v.token, v.last)
		r.Body.Close()
		if r.StatusCode != v.status {
			t.Fatal(r.StatusCode)
		}
	}
	resp := get("synthetic-contract-token", "")
	defer resp.Body.Close()
	if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatal(resp.StatusCode)
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 1024), 128<<10)
	var transcript strings.Builder
	var seq int
	next := func() ProvisionalEnvelope {
		t.Helper()
		var v ProvisionalEnvelope
		for j := 0; j < 4; j++ {
			if !sc.Scan() {
				t.Fatal("short SSE", sc.Err())
			}
			line := sc.Text()
			transcript.WriteString(line + "\n")
			switch j {
			case 0:
				seq++
				if line != "id: "+fmt.Sprint(seq) {
					t.Fatal(line)
				}
			case 1:
				if line != "event: provisional" {
					t.Fatal(line)
				}
			case 2:
				if !strings.HasPrefix(line, "data: ") || json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &v) != nil {
					t.Fatal(line)
				}
			case 3:
				if line != "" {
					t.Fatal(line)
				}
			}
		}
		return v
	}
	if v := next(); v.Status != "waiting" {
		t.Fatal(v)
	}
	busy := get("synthetic-contract-token", "")
	busy.Body.Close()
	if busy.StatusCode != 429 {
		t.Fatal(busy.StatusCode)
	}
	now.Store(at + 60001)
	r := refFixture(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		return storage.CacheView{}, nil
	})
	if e = b.LoadSeed(context.Background(), r, 1, time.UnixMilli(now.Load())); e != nil {
		t.Fatal(e)
	}
	now.Store(at + 60003)
	p := TradeBatch{Symbol: "AAPL.US", Sequence: 1, ReceivedAt: at + 60002, Trades: []BatchTrade{{EventAt: at + 60001, Price: "100", Size: 3, Session: "regular"}}}
	if e = b.Apply(1, p, time.UnixMilli(now.Load())); e != nil {
		t.Fatal(e)
	}
	for {
		v := next()
		if v.Status == "active" && len(v.Candles) == 1 {
			if v.Candles[0].Volume != "3" {
				t.Fatal(v)
			}
			break
		}
	}
	now.Store(at + 60004)
	if e = b.MarkGap(1, "disconnect"); e != nil {
		t.Fatal(e)
	}
	for {
		if v := next(); v.Status == "revoked" {
			if len(v.Candles) != 0 {
				t.Fatal(v)
			}
			break
		}
	}
	if sc.Scan() || sc.Err() != nil {
		t.Fatal("revocation must terminate", sc.Err())
	}
	if out := os.Getenv("HUB_SYNTHETIC_PROVISIONAL_SSE_OUT"); out != "" {
		if e = os.WriteFile(out, []byte(transcript.String()), 0600); e != nil {
			t.Fatal(e)
		}
	}
}
