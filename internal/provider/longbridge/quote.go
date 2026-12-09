package longbridge

import (
	"context"
	"errors"
	"fmt"
	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/longbridge/openapi-go"
	"github.com/longbridge/openapi-go/quote"
	protocol "github.com/longbridge/openapi-protocol/go"
	"github.com/shopspring/decimal"
	"sort"
	"time"
)

type Provider struct {
	q       *quote.QuoteContext
	probeWS bool
	trades  *tradeDispatcher
}

func NewProvider(q *quote.QuoteContext, probeWS bool) *Provider {
	return &Provider{q: q, probeWS: probeWS}
}

// OnQuote maps push data once at the provider boundary.
func (p *Provider) OnQuote(publish func(hub.Quote)) {
	p.q.OnQuote(func(v *quote.PushQuote) {
		if v == nil {
			return
		}
		publish(hub.Quote{Symbol: v.Symbol, Last: Price(v.LastDone), EventAt: v.Timestamp * 1000, Source: "longbridge", Quality: "unknown", Session: Session(v.TradeSession), SourceSequence: v.Sequence})
	})
}

func Price(d *decimal.Decimal) string {
	if d == nil {
		return ""
	}
	return d.String()
}
func Session(v quote.TradeSessionType) string {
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
func (p *Provider) Subscribe(c context.Context, s string) error {
	return p.q.Subscribe(c, []string{s}, []quote.SubType{quote.SubTypeQuote}, true)
}
func (p *Provider) Unsubscribe(c context.Context, s string) error {
	return p.q.Unsubscribe(c, false, []string{s}, []quote.SubType{quote.SubTypeQuote})
}
func (p *Provider) Close() error { return p.q.Close() }

// QuoteFrom converts a pulled quote. SecurityQuote carries no trade Session,
// so Session stays "unknown" instead of being guessed.
func QuoteFrom(q *quote.SecurityQuote, receivedAt int64) hub.Quote {
	return hub.Quote{Symbol: q.Symbol, Last: Price(q.LastDone), PrevClose: Price(q.PrevClose), EventAt: q.Timestamp * 1000, ReceivedAt: receivedAt, Source: "longbridge", Quality: "unknown", Session: "unknown"}
}
func (p *Provider) Quotes(c context.Context, ss []string) ([]hub.Quote, error) {
	qs, e := p.q.Quote(c, ss)
	if e != nil {
		return nil, e
	}
	out := []hub.Quote{}
	for _, q := range qs {
		if q != nil {
			out = append(out, QuoteFrom(q, time.Now().UnixMilli()))
		}
	}
	return out, nil
}

// Restrict active diagnostics to the already connected WS transport;
// SDK HTTP retry behavior is not covered by the one-attempt local budget.
func (p *Provider) SupportsQuoteProbe() bool { return p.probeWS }
func (p *Provider) ProbeQuote(ctx context.Context, s string) ([]hub.Quote, error) {
	if !p.probeWS {
		return nil, hub.ErrUnsupported
	}
	rows, e := p.Quotes(ctx, []string{s})
	return rows, ClassifyPermissionProbeError(e)
}
func ClassifyPermissionProbeError(e error) error {
	var upstream *protocol.LBError
	if errors.As(e, &upstream) {
		switch upstream.Code {
		case 301603:
			return hub.ErrQuoteSymbolNotFound
		case 301604:
			return hub.ErrQuotePermissionDenied
		}
	}
	return e
}
func (p *Provider) History(c context.Context, q hub.Query) (hub.Series, error) {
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
			r.Bars = append(r.Bars, hub.Bar{OpenAt: b.Timestamp * 1000, Open: Price(b.Open), High: Price(b.High), Low: Price(b.Low), Close: Price(b.Close), Volume: b.Volume})
		}
	}
	return r, nil
}

// calendarSnapshot builds a calendar snapshot from the Provider's trading
// days and sessions. Times are the Provider's local HHMM values.
func (p *Provider) CalendarSnapshot(ctx context.Context, m openapi.Market, zone string, from, to time.Time) (calendar.Snapshot, error) {
	snap := calendar.Snapshot{Version: "longbridge-openapi-go-v0.33.0@" + time.Now().UTC().Format("2006-01-02"), Market: calendar.Market(m), Zone: zone, From: from.Format("2006-01-02"), To: to.Format("2006-01-02"), TradeDays: []string{}, HalfDays: []string{}}
	seen := map[string]bool{}
	half := map[string]bool{}
	// Query in windows; the API limits the range of one request.
	for b := from; !b.After(to); b = b.AddDate(0, 0, 28) {
		end := b.AddDate(0, 0, 27)
		if end.After(to) {
			end = to
		}
		days, e := p.q.TradingDays(ctx, m, &b, &end)
		if e != nil {
			return snap, e
		}
		for _, d := range days.TradeDay {
			s := d.Format("2006-01-02") // the SDK parsed the Provider date; do not shift its zone
			if !seen[s] {
				seen[s] = true
				snap.TradeDays = append(snap.TradeDays, s)
			}
		}
		for _, d := range days.HalfTradeDay {
			half[d.Format("2006-01-02")] = true
		}
	}
	// Observed 2026-12-08: the Provider lists half days only in HalfTradeDay,
	// not in TradeDay. A half day is still a trading day.
	for d := range half {
		snap.HalfDays = append(snap.HalfDays, d)
		if !seen[d] {
			snap.TradeDays = append(snap.TradeDays, d)
		}
	}
	sort.Strings(snap.TradeDays)
	sort.Strings(snap.HalfDays)
	ss, e := p.q.TradingSession(ctx)
	if e != nil {
		return snap, e
	}
	for _, s := range ss {
		if s == nil || s.Market != m {
			continue
		}
		for _, p := range s.TradeSession {
			if p == nil {
				continue
			}
			snap.Periods = append(snap.Periods, calendar.PeriodSpec{Begin: clock(p.BegTime), End: clock(p.EndTime), Session: Session(quote.TradeSessionType(p.TradeSession))})
		}
	}
	return snap, nil
}

func clock(hhmm int32) string { return fmt.Sprintf("%02d:%02d", hhmm/100, hhmm%100) }
