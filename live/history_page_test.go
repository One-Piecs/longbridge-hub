package main

import (
	"context"
	"errors"
	"math"
	"os"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"github.com/longbridge/openapi-go/quote"
	"github.com/shopspring/decimal"
)

func TestHistoryObservations(t *testing.T) {
	v := decimal.RequireFromString("10.125")
	b := &quote.Candlestick{Timestamp: 1796072400, Open: &v, High: &v, Low: &v, Close: &v, Volume: 5}
	received := int64(1796076000000)
	got, err := historyObservations([]*quote.Candlestick{b}, received)
	if err != nil || len(got) != 1 || got[0].Bar.OpenAt != b.Timestamp*1000 || got[0].Bar.Close != "10.125" || got[0].Bar.Confirmed != nil || got[0].Bar.CloseAt != nil || got[0].ReceivedAt != received {
		t.Fatalf("%+v %v", got, err)
	}
	for _, invalid := range []*quote.Candlestick{nil, {Timestamp: math.MaxInt64}, {Timestamp: 1796072400}} {
		if _, err := historyObservations([]*quote.Candlestick{b, invalid}, received); !errors.Is(err, historysync.ErrInvalidPage) {
			t.Fatal(err)
		}
	}
	if _, err := (&provider{}).historyPageSource("test", "v1"); !errors.Is(err, hub.ErrInvalid) {
		t.Fatal(err)
	}
}

// TestLiveHistoryDatePage is read-only, uses a fixed historical trading day
// and never persists market data. Stop any other account owner before running.
// In addition to LB_HUB_LIVE and LB_CLIENT_ID, explicitly opt into history quota.
func TestLiveHistoryDatePage(t *testing.T) {
	if os.Getenv("LB_HUB_HISTORY_SMOKE") != "1" {
		t.Skip("set LB_HUB_HISTORY_SMOKE=1 to spend historical symbol quota")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	p := liveProvider(t, ctx)
	defer p.Close()
	source, err := p.historyPageSource("smoke", "date-v1")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ symbol, zone string }{{"AAPL.US", "America/New_York"}, {"700.HK", "Asia/Hong_Kong"}, {"600519.SH", "Asia/Shanghai"}} {
		loc, err := time.LoadLocation(tc.zone)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Date(2026, 12, 1, 0, 0, 0, 0, loc)
		want := storage.Interval{Start: start.UnixMilli(), End: start.AddDate(0, 0, 1).UnixMilli()}
		for _, period := range []string{"1d", "1m"} {
			d := storage.Dataset{Symbol: tc.symbol, Period: period, Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "smoke", Basis: "date-v1"}
			page, err := source.FetchPage(ctx, d, want, 1000)
			if err != nil {
				t.Errorf("%s %s: %v", tc.symbol, period, err)
				continue
			}
			if len(page.Bars) == 0 || page.Coverage.Status != storage.CoverageUnknown || page.Coverage.Interval != want {
				t.Errorf("%s %s: unexpected page, bars=%d status=%s", tc.symbol, period, len(page.Bars), page.Coverage.Status)
			}
			t.Logf("%s %s bars=%d coverage=%s", tc.symbol, period, len(page.Bars), page.Coverage.Status)
		}
	}
}
