package main

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/longbridge/openapi-go/config"
	"github.com/longbridge/openapi-go/oauth"
	"github.com/longbridge/openapi-go/quote"
)

// TestLiveSmoke talks to the real Longbridge service. It is read-only and runs
// only with LB_HUB_LIVE=1 and LB_CLIENT_ID. Stop any other process that owns
// the account's quote connection first. The SDK keeps the OAuth token under
// ~/.longbridge/openapi/tokens; this test never prints or copies it.
func TestLiveSmoke(t *testing.T) {
	id := os.Getenv("LB_CLIENT_ID")
	if os.Getenv("LB_HUB_LIVE") != "1" || id == "" {
		t.Skip("set LB_HUB_LIVE=1 and LB_CLIENT_ID to run against the real service")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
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
	p := &provider{q}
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
