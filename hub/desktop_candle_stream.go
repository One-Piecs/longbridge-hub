package hub

import (
	"context"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/internal/candleagg"
)

// DesktopCandleMetadata is volatile provider metadata for the display path.
// No research dataset, calendar registration or durable cache is required.
type DesktopCandleMetadata struct {
	Board, From, To     string
	TradeDays, HalfDays []string
	FetchedAt           time.Time
}

type DesktopCandleMetadataProvider interface {
	DesktopCandleMetadata(context.Context, string) (DesktopCandleMetadata, error)
}

// DesktopCandleEvent is an ordered display event. A snapshot replaces the
// whole series; a bar replaces one open-time label. LocalClosed is not
// provider confirmation. Never persist these float-derived display rows
// as exact research observations.
type DesktopCandleEvent struct {
	Kind        string // snapshot, bar, bootstrap
	Series      *Series
	Bar         *Bar
	Source      string
	Quality     string
	LocalClosed bool
	Ambiguous   bool
	BoundaryMS  int64
}

// DesktopCandleStream joins the shared native trade stream to the ported V2
// aggregation core. The initial supported scope is raw USMain regular 1m.
// Adjusted history, ETH and quote-driven periods must not silently enter
// this raw regular series. The caller reconnects after a discontinuity.
func (s *QuoteService) DesktopCandleStream(ctx context.Context, q Query, consume func(DesktopCandleEvent) error) error {
	q, err := Validate(q)
	if err != nil || consume == nil {
		return ErrInvalid
	}
	if q.Period != "1m" || q.Adjustment != "none" || q.Session != "regular" || !strings.HasSuffix(q.Symbol, ".US") {
		return ErrUnsupported
	}
	p, ok := s.hub.p.(DesktopCandleMetadataProvider)
	if !ok {
		return ErrUnsupported
	}
	if _, ok := s.hub.p.(DesktopTradeProvider); !ok {
		return ErrUnsupported
	}
	call, finish, err := s.admit(ctx)
	if err != nil {
		return err
	}
	defer finish()
	if !s.candles.take(false) {
		return ErrCapacity
	}
	metaCtx, cancel := context.WithTimeout(call, 15*time.Second)
	meta, err := p.DesktopCandleMetadata(metaCtx, q.Symbol)
	cancel()
	s.candles.release(false)
	if err != nil {
		return err
	}
	state, err := newDesktopCandleState(q, meta, time.Now())
	if err != nil {
		return err
	}
	seed, err := s.DesktopHistory(call, q, 0)
	if err != nil {
		return err
	}
	if err = consume(DesktopCandleEvent{Kind: "snapshot", Series: &seed, Source: seed.Source, Quality: "provider_history"}); err != nil {
		return err
	}
	return s.DesktopTrades(call, q.Symbol, func(batch TradeBatch) error {
		now := time.Now()
		if state.boundary == 0 {
			// No sequence identifies which live trades are already included
			// in a historical snapshot. Start at a disjoint full minute.
			state.boundary = time.UnixMilli(batch.ReceivedAt).Truncate(time.Minute).Add(time.Minute).UnixMilli()
			if err := consume(DesktopCandleEvent{Kind: "bootstrap", Source: "longbridge", Quality: "overlap_unverified", BoundaryMS: state.boundary}); err != nil {
				return err
			}
		}
		if batch.ReceivedAt < state.boundary {
			return nil
		}
		if !state.seeded {
			// Pull again once the boundary is reached. Replace history,
			// exclude the live range, then merge only post-boundary trades.
			// This is a bounded repair attempt, not proof of coverage.
			repaired, err := s.DesktopHistory(call, q, 0)
			if err != nil {
				return err
			}
			repaired.Bars = append([]Bar(nil), repaired.Bars...)
			for len(repaired.Bars) > 0 && repaired.Bars[len(repaired.Bars)-1].OpenAt >= state.boundary {
				repaired.Bars = repaired.Bars[:len(repaired.Bars)-1]
			}
			if err := state.seed(repaired); err != nil {
				return err
			}
			if err := consume(DesktopCandleEvent{Kind: "snapshot", Series: &repaired, Source: repaired.Source, Quality: "provider_history", BoundaryMS: state.boundary}); err != nil {
				return err
			}
		}
		events, err := state.apply(batch, now)
		if err != nil {
			return err
		}
		for _, event := range events {
			if err := call.Err(); err != nil {
				return err
			}
			if err := consume(event); err != nil {
				return err
			}
		}
		return nil
	})
}

type desktopCandleState struct {
	q        Query
	board    string
	agg      *candleagg.Aggregator
	boundary int64
	seeded   bool
}

func newDesktopCandleState(q Query, m DesktopCandleMetadata, now time.Time) (*desktopCandleState, error) {
	if m.Board != "USMain" && m.Board != "1" {
		return nil, ErrUnsupported
	}
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		return nil, err
	}
	today := now.In(loc).Format("2006-01-02")
	from, e1 := time.Parse("2006-01-02", m.From)
	to, e2 := time.Parse("2006-01-02", m.To)
	if e1 != nil || e2 != nil || from.After(to) || today < m.From || today > m.To ||
		m.FetchedAt.IsZero() || m.FetchedAt.After(now) || now.Sub(m.FetchedAt) >= time.Hour ||
		len(m.TradeDays) == 0 || len(m.TradeDays) > 31 {
		return nil, ErrInvalid
	}
	days := make(map[string]bool, len(m.TradeDays))
	for _, day := range m.TradeDays {
		if _, err := time.Parse("2006-01-02", day); err != nil || day < m.From || day > m.To {
			return nil, ErrInvalid
		}
		days[day] = true
	}
	for _, day := range m.HalfDays {
		if !days[day] {
			return nil, ErrInvalid
		}
	}
	a := candleagg.New()
	a.SetCalendar(candleagg.MarketUS, m.From, m.To, m.TradeDays, m.HalfDays, m.FetchedAt, time.Hour)
	return &desktopCandleState{q: q, board: m.Board, agg: a}, nil
}

func displayPrice(s string) (float64, error) {
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, ErrInvalid
	}
	return v, nil
}

func (s *desktopCandleState) seed(series Series) error {
	if len(series.Bars) == 0 {
		return ErrTradeInterrupted
	}
	rows := make([]candleagg.NormalizedCandlestick, 0, len(series.Bars))
	for _, bar := range series.Bars {
		o, e1 := displayPrice(bar.Open)
		h, e2 := displayPrice(bar.High)
		l, e3 := displayPrice(bar.Low)
		c, e4 := displayPrice(bar.Close)
		if e1 != nil || e2 != nil || e3 != nil || e4 != nil ||
			h < math.Max(o, c) || l > math.Min(o, c) || bar.Volume < 0 ||
			bar.OpenAt%60000 != 0 || bar.OpenAt >= s.boundary {
			return ErrInvalid
		}
		rows = append(rows, candleagg.NormalizedCandlestick{
			Time: bar.OpenAt / 1000, Open: o, High: h, Low: l, Close: c,
			Volume: bar.Volume, Session: candleagg.TradeSessionIntraday,
		})
	}
	s.agg.Subscribe(s.q.Symbol, candleagg.MarketUS, candleagg.Period1m, candleagg.SessionIntraday, s.board, rows)
	s.seeded = true
	return nil
}

func (s *desktopCandleState) apply(batch TradeBatch, now time.Time) ([]DesktopCandleEvent, error) {
	if !s.seeded {
		return nil, ErrInvalid
	}
	trades := make([]candleagg.NormalizedTrade, 0, len(batch.Trades))
	for _, t := range batch.Trades {
		if t.Session != "regular" {
			continue
		}
		if t.EventAt < s.boundary {
			// A late trade before the disjoint boundary belongs to the
			// history layer. Do not add it to an already pulled bar.
			continue
		}
		at := time.UnixMilli(t.EventAt)
		if s.agg.CalendarSkipReason(candleagg.MarketUS, candleagg.TradeSessionIntraday, at, now) != "" {
			return nil, ErrTradeInterrupted
		}
		price, err := displayPrice(t.Price)
		if err != nil {
			return nil, err
		}
		trades = append(trades, candleagg.NormalizedTrade{
			Time: t.EventAt / 1000, Price: price, Volume: t.Size,
			TradeType: t.TradeType, Direction: strconv.FormatInt(int64(t.Direction), 10),
			TradeSession: candleagg.TradeSessionIntraday,
		})
	}
	updates := s.agg.OnTrades(s.q.Symbol, candleagg.MarketUS, trades)
	updates = append(updates, s.agg.FinalizeDue(now)...)
	out := make([]DesktopCandleEvent, 0, len(updates))
	for _, u := range updates {
		if u.Gap != nil {
			return nil, ErrTradeInterrupted
		}
		b := u.Candlestick
		if b.Time*1000 < s.boundary {
			continue
		}
		str := func(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }
		// Even the V2 aggregator's local finality is not an authoritative
		// provider repair. Keep Confirmed nil until the correction layer.
		bar := Bar{OpenAt: b.Time * 1000, Open: str(b.Open), High: str(b.High), Low: str(b.Low), Close: str(b.Close), Volume: b.Volume}
		out = append(out, DesktopCandleEvent{Kind: "bar", Bar: &bar, Source: "longbridge", Quality: "provisional", LocalClosed: u.IsConfirmed, Ambiguous: b.Ambiguous})
	}
	return out, nil
}
