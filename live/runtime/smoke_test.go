package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	lbprovider "github.com/One-Piecs/longbridge-hub/v3/internal/provider/longbridge"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/longbridge/openapi-go"
	"github.com/longbridge/openapi-go/config"
	"github.com/longbridge/openapi-go/oauth"
	"github.com/longbridge/openapi-go/quote"
)

// TestLiveSmoke talks to the real Longbridge service. It is read-only and runs
// only with LB_HUB_LIVE=1 and LB_CLIENT_ID. Stop any other process that owns
// the account's quote connection first. The SDK keeps the OAuth token under
// ~/.longbridge/openapi/tokens; this test never prints or copies it.
func liveProvider(t *testing.T, ctx context.Context) *lbprovider.Provider {
	t.Helper()
	id := os.Getenv("LB_CLIENT_ID")
	if os.Getenv("LB_HUB_LIVE") != "1" || id == "" {
		t.Skip("set LB_HUB_LIVE=1 and LB_CLIENT_ID to run against the real service")
	}
	o := oauth.New(id).OnOpenURL(func(u string) { fmt.Fprintln(os.Stderr, "Authorize in a browser:", u) })
	if e := o.Build(ctx); e != nil {
		t.Fatalf("oauth: %v", e)
	}
	cfg, e := config.New(config.WithOAuthClient(o))
	if e != nil {
		t.Fatalf("config: %v", e)
	}
	q, e := quote.NewFromCfg(cfg)
	if e != nil {
		t.Fatalf("quote context: %v", e)
	}
	return lbprovider.NewProvider(q, false)
}

// TestLiveSubscribeSmoke checks that repeating Subscribe for the same symbol
// succeeds (Hub.Reconcile relies on it), that a push arrives, and that
// unsubscribe then subscribe works again. Run while the symbol's market is open.
func TestLiveSubscribeSmoke(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	p := liveProvider(t, ctx)
	defer p.Close()
	pushed := make(chan string, 64)
	p.OnQuote(func(v hub.Quote) {
		select {
		case pushed <- v.Symbol:
		default:
		}
	})
	symbols := []string{"700.HK", "600519.SH"}
	for _, s := range symbols {
		for i := 1; i <= 2; i++ {
			if e := p.Subscribe(ctx, s); e != nil {
				t.Fatalf("subscribe %s attempt %d: %v", s, i, e)
			}
		}
	}
	select {
	case s := <-pushed:
		t.Logf("first push: %s", s)
	case <-time.After(60 * time.Second):
		t.Error("no push within 60s (market may be closed)")
	}
	for _, s := range symbols {
		if e := p.Unsubscribe(ctx, s); e != nil {
			t.Fatalf("unsubscribe %s: %v", s, e)
		}
		if e := p.Subscribe(ctx, s); e != nil {
			t.Fatalf("resubscribe %s: %v", s, e)
		}
		if e := p.Unsubscribe(ctx, s); e != nil {
			t.Fatalf("final unsubscribe %s: %v", s, e)
		}
	}
}

func TestLiveSmoke(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	p := liveProvider(t, ctx)
	defer p.Close()

	symbols := []string{"AAPL.US", "700.HK", "600519.SH"}
	got, e := p.Quotes(ctx, symbols)
	if e != nil {
		t.Fatalf("quotes: %v", e)
	}
	for _, v := range got {
		t.Logf("quote %s last=%q prev_close=%q event_at=%d session=%s quality=%s", v.Symbol, v.Last, v.PrevClose, v.EventAt, v.Session, v.Quality)
		if v.Quality != "unknown" || v.Session != "unknown" {
			t.Errorf("%s: quality %q session %q claimed without upstream evidence", v.Symbol, v.Quality, v.Session)
		}
	}
	if len(got) == 0 {
		t.Error("no quotes returned")
	}
	for _, s := range symbols {
		series, e := p.History(ctx, hub.Query{Symbol: s, Period: "1d", Adjustment: "none", Session: "regular", Count: 5})
		if e != nil {
			t.Errorf("history %s: %v", s, e)
			continue
		}
		t.Logf("history %s bars=%d", s, len(series.Bars))
		if len(series.Bars) == 0 {
			t.Errorf("history %s: no bars", s)
		}
		for _, b := range series.Bars {
			if b.CloseAt != nil || b.Confirmed != nil {
				t.Errorf("history %s: bar claims close/confirmation without calendar evidence", s)
			}
		}
	}
}

// TestLiveCalendarSnapshot fetches provider calendars for 2026. With
// LB_HUB_CALENDAR_OUT=<dir> it also writes the snapshots there as fixtures.
func TestLiveCalendarSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	p := liveProvider(t, ctx)
	defer p.Close()
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	for _, m := range []struct {
		m    openapi.Market
		zone string
	}{{openapi.MarketUS, "America/New_York"}, {openapi.MarketHK, "Asia/Hong_Kong"}, {openapi.MarketCN, "Asia/Shanghai"}} {
		snap, e := p.CalendarSnapshot(ctx, m.m, m.zone, from, to)
		if e != nil {
			t.Fatalf("%s: %v", m.m, e)
		}
		if _, e = calendar.New(snap); e != nil {
			t.Fatalf("%s: invalid snapshot: %v", m.m, e)
		}
		t.Logf("%s trade_days=%d half_days=%d periods=%+v", m.m, len(snap.TradeDays), len(snap.HalfDays), snap.Periods)
		for _, d := range snap.TradeDays {
			if wd, _ := time.Parse("2006-01-02", d); wd.Weekday() == time.Saturday || wd.Weekday() == time.Sunday {
				t.Errorf("%s: weekend trade day %s", m.m, d)
			}
		}
		if dir := os.Getenv("LB_HUB_CALENDAR_OUT"); dir != "" {
			b, _ := json.MarshalIndent(snap, "", "  ")
			if e = os.WriteFile(filepath.Join(dir, string(m.m)+"-2026.json"), append(b, '\n'), 0o644); e != nil {
				t.Fatal(e)
			}
		}
	}
}
