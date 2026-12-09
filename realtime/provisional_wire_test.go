package realtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestOpenBarProvisionalWireContract(t *testing.T) {
	in, c, _ := minuteFixture(t)
	in.Dataset.Source = "longbridge"
	at := in.OpenAt
	now := time.UnixMilli(at + 1)
	b, e := NewBatchHandoff(in.Dataset, c, 1, StreamConfig{RetainMinutes: 3, MaxTrades: 10}, now, 1)
	if e != nil {
		t.Fatal(e)
	}
	id := strings.Repeat("a", 32)
	h, e := NewProvisionalHandler(b, id, "synthetic-contract-token", func() time.Time { return now })
	if e != nil {
		t.Fatal(e)
	}
	request := func(method, path, token string, want int) json.RawMessage {
		r := httptest.NewRequest(method, path, nil)
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatal(w.Code, w.Body.String())
		}
		return append(json.RawMessage(nil), w.Body.Bytes()...)
	}
	path := "/v3/provisional-minute?symbol=AAPL.US"
	get := func() json.RawMessage { return request(http.MethodGet, path, "synthetic-contract-token", 200) }
	request("GET", path, "wrong", 401)
	request("POST", path, "synthetic-contract-token", 405)
	request("GET", path+"&symbol=AAPL.US", "synthetic-contract-token", 400)
	request("GET", "/v3/provisional-minute?symbol=MSFT.US", "synthetic-contract-token", 400)
	waiting := get()
	now = time.UnixMilli(at + 60001)
	r := refFixture(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		return storage.CacheView{}, nil
	})
	if e = b.LoadSeed(context.Background(), r, 1, now); e != nil {
		t.Fatal(e)
	}
	now = time.UnixMilli(at + 60003)
	p := TradeBatch{Symbol: "AAPL.US", Sequence: 1, ReceivedAt: at + 60002, Trades: []BatchTrade{{EventAt: at + 60001, Price: "100", Size: 3, Session: "regular"}}}
	if e = b.Apply(1, p, now); e != nil {
		t.Fatal(e)
	}
	first := get()
	now = time.UnixMilli(at + 60005)
	p.Sequence = 2
	p.ReceivedAt = at + 60004
	p.Trades[0].Price = "105"
	p.Trades[0].Size = 4
	if e = b.Apply(1, p, now); e != nil {
		t.Fatal(e)
	}
	second := get()
	now = time.UnixMilli(at + 60006)
	if e = b.MarkGap(1, "disconnect"); e != nil {
		t.Fatal(e)
	}
	revoked := get()
	for i, raw := range []json.RawMessage{waiting, first, second, revoked} {
		var v ProvisionalEnvelope
		if e = json.Unmarshal(raw, &v); e != nil || v.Contract != ProvisionalContract || v.StreamID != id || v.ProviderVerified || v.CoverageCertified {
			t.Fatal(v, e)
		}
		switch i {
		case 0:
			if v.Status != "waiting" || len(v.Candles) != 0 {
				t.Fatal(v)
			}
		case 1:
			if v.Status != "active" || len(v.Candles) != 1 || v.Candles[0].Volume != "3" || v.Candles[0].LocalRevision != "1" {
				t.Fatal(v)
			}
		case 2:
			if len(v.Candles) != 1 || v.Candles[0].Volume != "7" || v.Candles[0].High != "105" || v.Candles[0].LocalRevision != "2" {
				t.Fatal(v)
			}
		case 3:
			if v.Status != "revoked" || len(v.Candles) != 0 {
				t.Fatal(v)
			}
		}
	}
	if out := os.Getenv("HUB_SYNTHETIC_PROVISIONAL_OUT"); out != "" {
		raw, e := json.Marshal([]json.RawMessage{waiting, first, second, revoked})
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(out, raw, 0600); e != nil {
			t.Fatal(e)
		}
	}
}
