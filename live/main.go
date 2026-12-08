package main

import (
	"context"
	"fmt"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/owner"
	"github.com/longbridge/openapi-go/config"
	"github.com/longbridge/openapi-go/oauth"
	"github.com/longbridge/openapi-go/quote"
	"github.com/shopspring/decimal"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

type provider struct{ q *quote.QuoteContext }

func price(d *decimal.Decimal) string {
	if d == nil {
		return ""
	}
	return d.String()
}
func session(v quote.TradeSessionType) string {
	switch quote.TradeSession(v) {
	case quote.TradeSessionNormal:
		return "regular"
	case quote.TradeSessionPreTrade:
		return "pre"
	case quote.TradeSessionPostTrade:
		return "post"
	case quote.TradeSessionOvernight:
		return "overnight"
	default:
		return "unknown"
	}
}
func (p *provider) Subscribe(c context.Context, s string) error {
	return p.q.Subscribe(c, []string{s}, []quote.SubType{quote.SubTypeQuote}, true)
}
func (p *provider) Unsubscribe(c context.Context, s string) error {
	return p.q.Unsubscribe(c, false, []string{s}, []quote.SubType{quote.SubTypeQuote})
}
func (p *provider) Close() error { return p.q.Close() }

// quoteFrom converts a pulled quote. SecurityQuote carries no trade session,
// so Session stays "unknown" instead of being guessed.
func quoteFrom(q *quote.SecurityQuote, receivedAt int64) hub.Quote {
	return hub.Quote{Symbol: q.Symbol, Last: price(q.LastDone), PrevClose: price(q.PrevClose), EventAt: q.Timestamp * 1000, ReceivedAt: receivedAt, Source: "longbridge", Quality: "unknown", Session: "unknown"}
}
func (p *provider) Quotes(c context.Context, ss []string) ([]hub.Quote, error) {
	qs, e := p.q.Quote(c, ss)
	if e != nil {
		return nil, e
	}
	out := []hub.Quote{}
	for _, q := range qs {
		if q != nil {
			out = append(out, quoteFrom(q, time.Now().UnixMilli()))
		}
	}
	return out, nil
}
func (p *provider) History(c context.Context, q hub.Query) (hub.Series, error) {
	periods := map[string]quote.Period{"1m": quote.PeriodOneMinute, "5m": quote.PeriodFiveMinute, "15m": quote.PeriodFifteenMinute, "30m": quote.PeriodThirtyMinute, "1h": quote.PeriodSixtyMinute, "1d": quote.PeriodDay, "1w": quote.PeriodWeek, "1M": quote.PeriodMonth}
	a := quote.AdjustTypeNo
	if q.Adjustment == "forward" {
		a = quote.AdjustTypeForward
	}
	if q.Session != "regular" {
		return hub.Series{}, hub.ErrUnsupported
	}
	bs, e := p.q.Candlesticks(c, q.Symbol, periods[q.Period], int32(q.Count), a)
	if e != nil {
		return hub.Series{}, e
	}
	r := hub.Series{Symbol: q.Symbol, Period: q.Period, Adjustment: q.Adjustment, Session: q.Session, Source: "longbridge", Quality: "unknown", Bars: []hub.Bar{}}
	for _, b := range bs {
		if b != nil {
			r.Bars = append(r.Bars, hub.Bar{OpenAt: b.Timestamp * 1000, Open: price(b.Open), High: price(b.High), Low: price(b.Low), Close: price(b.Close), Volume: b.Volume})
		}
	}
	return r, nil
}
func main() {
	token, id := os.Getenv("LB_HUB_TOKEN"), os.Getenv("LB_CLIENT_ID")
	if token == "" || id == "" {
		log.Fatal("set LB_HUB_TOKEN and LB_CLIENT_ID")
	}
	dir := os.Getenv("LB_HUB_DATA")
	if dir == "" {
		base, e := os.UserConfigDir()
		if e != nil {
			log.Fatal("no data directory: set LB_HUB_DATA")
		}
		dir = filepath.Join(base, "longbridge-hub-v3")
	}
	lock, e := owner.Acquire(dir)
	if e != nil {
		log.Fatalf("another owner process holds %s: %v", dir, e)
	}
	defer lock.Release()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	o := oauth.New(id).OnOpenURL(func(u string) { fmt.Println("Authorize:", u) })
	if e := o.Build(ctx); e != nil {
		log.Fatal("OAuth failed")
	}
	cfg, e := config.New(config.WithOAuthClient(o))
	if e != nil {
		log.Fatal("config failed")
	}
	q, e := quote.NewFromCfg(cfg)
	if e != nil {
		log.Fatal("quote context failed")
	}
	p := &provider{q}
	h := hub.New(p, 480, 64)
	go h.Supervise(ctx, time.Second, 30*time.Second)
	q.OnQuote(func(v *quote.PushQuote) {
		if v == nil {
			return
		}
		h.Publish(hub.Quote{Symbol: v.Symbol, Last: price(v.LastDone), EventAt: v.Timestamp * 1000, Source: "longbridge", Quality: "unknown", Session: session(v.TradeSession), SourceSequence: v.Sequence})
	})
	srv := &http.Server{Addr: "127.0.0.1:44131", Handler: hub.Handler(h, token), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		_ = h.Close()
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(c)
	}()
	if e := srv.ListenAndServe(); e != http.ErrServerClosed {
		_ = h.Close()
		log.Fatal("HTTP server failed")
	}
}
