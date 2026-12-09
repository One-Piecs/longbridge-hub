package historyapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type factorFunc func(context.Context, storage.Dataset, string, string, time.Time) (adjustment.Record, error)

func (f factorFunc) SelectRecord(c context.Context, d storage.Dataset, s, b string, t time.Time) (adjustment.Record, error) {
	return f(c, d, s, b, t)
}

func TestFactorRouteFixedIdentity(t *testing.T) {
	reads := 0
	r := readFunc(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		t.Fatal("market read")
		return storage.CacheView{}, nil
	})
	f := factorFunc(func(_ context.Context, d storage.Dataset, source, basis string, at time.Time) (adjustment.Record, error) {
		reads++
		if d.Scope != cfg.Scope || d.Symbol != "AAPL.US" || source != "fixture" || d.Period != "1m" {
			t.Fatal(d, source)
		}
		return adjustment.Record{}, adjustment.ErrFactorUnavailable
	})
	h, e := NewWithFactors(r, nil, cfg, nil, f, "fixture")
	if e != nil {
		t.Fatal(e)
	}
	for _, tc := range []struct {
		method, path, token string
		status              int
	}{
		{"GET", "/v3/factors?symbol=AAPL.US", "", 401},
		{"GET", "/v3/factors?symbol=AAPL.US&scope=other", cfg.Token, 400},
		{"GET", "/v3/factors?symbol=AAPL.US&factor-source=x", cfg.Token, 400},
		{"GET", "/v3/factors?symbol=AAPL.US&symbol=MSFT.US", cfg.Token, 400},
		{"POST", "/v3/factors?symbol=AAPL.US", cfg.Token, 405},
		{"GET", "/v3/factors?symbol=AAPL.US", cfg.Token, 404},
	} {
		if w := call(h, tc.method, tc.path, "", tc.token); w.Code != tc.status {
			t.Fatal(tc, w.Code, w.Body)
		}
	}
	if reads != 1 {
		t.Fatal(reads)
	}
	h, e = New(r, nil, cfg)
	if e != nil {
		t.Fatal(e)
	}
	if w := call(h, "GET", "/v3/factors?symbol=AAPL.US", "", cfg.Token); w.Code != 501 {
		t.Fatal(w.Code)
	}
}
func TestFactorRouteExactRecord(t *testing.T) {
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: cfg.Source, Scope: cfg.Scope, Basis: cfg.Basis}
	i := storage.Interval{Start: 60000, End: 180000}
	f := adjustment.FactorSet{Raw: d, Interval: i, KnownAt: 200000, Source: "fixture", Evidence: "synthetic", Bands: []adjustment.Band{{Interval: i, Factor: "1"}}}
	raw, _ := json.Marshal(f)
	sum := sha256.Sum256(raw)
	rec := adjustment.Record{ID: 1, Basis: "forward-factor-v1:" + hex.EncodeToString(sum[:]), RegisteredAt: 300000, Factors: f}
	r := readFunc(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		t.Fatal("market read")
		return storage.CacheView{}, nil
	})
	h, e := NewWithFactors(r, nil, cfg, nil, factorFunc(func(context.Context, storage.Dataset, string, string, time.Time) (adjustment.Record, error) {
		return rec, nil
	}), "fixture")
	if e != nil {
		t.Fatal(e)
	}
	w := call(h, "GET", "/v3/factors?symbol=AAPL.US", "", cfg.Token)
	hash := sha256.Sum256(w.Body.Bytes())
	if w.Code != 200 || w.Header().Get("X-Factor-SHA256") != hex.EncodeToString(hash[:]) || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal(w.Code, w.Body)
	}
	rec.Factors.Raw.Scope = "other"
	if w = call(h, "GET", "/v3/factors?symbol=AAPL.US", "", cfg.Token); w.Code != 503 {
		t.Fatal(w.Code)
	}
}

func TestFactorRouteDailyPeriodIsolation(t *testing.T) {
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1d", Session: "regular", Adjustment: "none", Source: cfg.Source, Scope: cfg.Scope, Basis: cfg.Basis}
	i := storage.Interval{Start: 86400000, End: 259200000}
	f := adjustment.FactorSet{Raw: d, Interval: i, KnownAt: i.End + 1, Source: "fixture", Evidence: "daily synthetic", Bands: []adjustment.Band{{Interval: i, Factor: "1"}}}
	raw, _ := json.Marshal(f)
	sum := sha256.Sum256(raw)
	rec := adjustment.Record{ID: 1, Basis: "forward-factor-v1:" + hex.EncodeToString(sum[:]), RegisteredAt: i.End + 2, Factors: f}
	reads := 0
	r := readFunc(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		t.Fatal("market read")
		return storage.CacheView{}, nil
	})
	h, e := NewWithFactors(r, nil, cfg, nil, factorFunc(func(_ context.Context, got storage.Dataset, _, _ string, _ time.Time) (adjustment.Record, error) {
		reads++
		if got != d {
			return adjustment.Record{}, adjustment.ErrFactorUnavailable
		}
		return rec, nil
	}), "fixture")
	if e != nil {
		t.Fatal(e)
	}
	for _, tc := range []struct {
		path   string
		status int
	}{
		{"/v3/factors?symbol=AAPL.US&period=1h", 400},
		{"/v3/factors?symbol=AAPL.US&period=1d&period=1m", 400},
		{"/v3/factors?symbol=AAPL.US&period=", 400},
		{"/v3/factors?symbol=AAPL.US", 404},
		{"/v3/factors?symbol=AAPL.US&period=1d", 200},
	} {
		w := call(h, "GET", tc.path, "", cfg.Token)
		if w.Code != tc.status {
			t.Fatal(tc, w.Code, w.Body)
		}
	}
	if reads != 2 {
		t.Fatal(reads)
	}
}
