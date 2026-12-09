package hub

import (
	"context"
	"errors"
	"math"
	"strconv"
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
	Kind        string // snapshot, bar, bootstrap, reconnecting, gap
	Series      *Series
	Bar         *Bar
	Source      string
	Quality     string
	LocalClosed bool
	Ambiguous   bool
	BoundaryMS  int64
	Generation  uint64 // owner-local reconnect generation; zero is unset
	GapFromMS   int64  // inclusive missing label, for gap events
	GapToMS     int64  // exclusive
}

// DesktopCandleStream joins the shared native trade stream to the ported V2
// aggregation core. USMain supported intraday periods support raw and guarded forward display.
// The aggregator always consumes raw history and trades; forward display
// is admitted only after a same-day completed-bar price comparison.
func (s *QuoteService) desktopCandleAttempt(ctx context.Context, q Query, consume func(DesktopCandleEvent) error) error {
	q, err := validateDesktopQuery(q)
	if err != nil || consume == nil {
		return ErrInvalid
	}
	market, _, supported := desktopMarket(q.Symbol)
	if !supported || (q.Session == "all" && market != candleagg.MarketUS) {
		return ErrUnsupported
	}
	if q.Period == "1w" || q.Period == "1M" {
		if q.Session != "regular" {
			return ErrUnsupported
		}
		return s.desktopCalendarCandleAttempt(ctx, q, consume)
	}
	if desktopCandlePeriod(q.Period) == 0 && q.Period != "1d" {
		return ErrUnsupported
	}
	p, ok := s.hub.p.(DesktopCandleMetadataProvider)
	if !ok {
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
	if q.Period == "1d" || candleagg.IsIndexBoard(meta.Board) {
		if q.Session != "regular" {
			return ErrUnsupported
		}
		return s.desktopQuoteCandleAttempt(call, q, state, consume)
	}
	if _, ok := s.hub.p.(DesktopTradeProvider); !ok {
		return ErrUnsupported
	}
	seed, raw, err := s.desktopCandleSeeds(call, q, state)
	if err != nil {
		return err
	}
	// The display consumer owns its snapshot copy, never our seed rows.
	initial := raw
	initial.Bars = append([]Bar(nil), raw.Bars...)
	seedAt := time.Now()
	lastOvernightTrade := seedAt
	if err = consume(DesktopCandleEvent{Kind: "snapshot", Series: &seed, Source: seed.Source, Quality: "provider_history"}); err != nil {
		return err
	}
	// Keep the provider callback bounded; a single owner serializes updates,
	// idle finalization and repair. Always join the stream on return.
	life, stop := context.WithCancel(call)
	batches := make(chan TradeBatch, 32)
	done := make(chan struct{})
	invalid := make(chan struct{})
	var streamErr error
	go func() {
		defer close(done)
		streamErr = s.DesktopTrades(life, q.Symbol, func(batch TradeBatch) error {
			select {
			case <-life.Done():
				return life.Err()
			case batches <- batch:
				return nil
			default:
				close(invalid)
				return ErrTradeInterrupted
			}
		})
	}()
	defer func() { stop(); <-done }()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	emit := func(events []DesktopCandleEvent) error {
		for _, event := range events {
			if err := life.Err(); err != nil {
				return err
			}
			select {
			case <-done:
				return ErrTradeInterrupted
			case <-invalid:
				return ErrTradeInterrupted
			default:
			}
			if err := consume(event); err != nil {
				return err
			}
		}
		return nil
	}
	for {
		select {
		case <-life.Done():
			return life.Err()
		case <-invalid:
			return ErrTradeInterrupted
		case <-done:
			if streamErr != nil {
				return streamErr
			}
			return ErrTradeInterrupted
		case batch := <-batches:
			select {
			case <-done:
				return ErrTradeInterrupted
			default:
			}
			if err := life.Err(); err != nil {
				return err
			}
			now := time.Now()
			for _, trade := range batch.Trades {
				_, session, ok := state.tradeBucket(trade)
				if ok && session == candleagg.TradeSessionOvernight && now.Sub(time.UnixMilli(trade.EventAt)) <= 10*time.Second {
					lastOvernightTrade = now
					break
				}
			}
			if q.Adjustment == "forward" && state.tradingDate(seedAt) != state.tradingDate(now) {
				return ErrTradeInterrupted
			}
			if !state.seeded {
				boundary, ok := state.bootstrapBoundary(batch)
				if !ok {
					continue
				}
				// Show the first live minute immediately, following the V2
				// overlapping-tail policy. Its volume is not authoritative.
				state.boundary = boundary
				if seedAt.UnixMilli() < state.boundary {
					seed, initial, err = s.desktopCandleSeeds(life, q, state)
					if err != nil {
						return err
					}
					initial.Bars = append([]Bar(nil), initial.Bars...)
				}
				for len(initial.Bars) > 0 && initial.Bars[len(initial.Bars)-1].OpenAt > state.boundary {
					initial.Bars = initial.Bars[:len(initial.Bars)-1]
				}
				if err := state.seed(initial); err != nil {
					return err
				}
				// Refresh only when the original snapshot was too old.
				if seedAt.UnixMilli() < state.boundary {
					copySeries := seed
					copySeries.Bars = append([]Bar(nil), seed.Bars...)
					if err := emit([]DesktopCandleEvent{{Kind: "snapshot", Series: &copySeries, Source: initial.Source, Quality: "provider_history"}}); err != nil {
						return err
					}
				}
				if err := emit([]DesktopCandleEvent{{Kind: "bootstrap", Source: "longbridge", Quality: "overlap_unverified", BoundaryMS: state.boundary}}); err != nil {
					return err
				}
			}
			events, err := state.apply(batch, now)
			if err != nil {
				return err
			}
			if err := emit(events); err != nil {
				return err
			}
		case now := <-ticker.C:
			if state.overnightActive(now) && now.Sub(lastOvernightTrade) >= 10*time.Second {
				// Provider-forward polling takes over with a fresh snapshot.
				// Do not synthesize OHLCV from an isolated overnight quote.
				return ErrDesktopOvernightIdle
			}
			if q.Adjustment == "forward" && state.tradingDate(seedAt) != state.tradingDate(now) {
				return ErrTradeInterrupted
			}
			if !state.seeded {
				continue
			}
			events, err := state.finalize(now)
			if err != nil {
				return err
			}
			if err := emit(events); err != nil {
				return err
			}
			due := state.dueRepairs(now)
			if len(due) == 0 {
				continue
			}
			repairQuery := q
			repairQuery.Count = 32
			rows, pullErr := s.desktopCandleRepairRows(life, repairQuery, due, state)
			if err := life.Err(); err != nil {
				return err
			}
			if errors.Is(pullErr, ErrCandleBasis) {
				return pullErr
			}
			events, err = state.repair(due, rows, pullErr, time.Now())
			if err != nil {
				return err
			}
			if err := emit(events); err != nil {
				return err
			}
		}
	}
}

type desktopCandleState struct {
	q          Query
	board      string
	agg        *candleagg.Aggregator
	boundary   int64
	seeded     bool
	pending    map[int64]candleRepair
	repaired   map[int64]bool
	ledger     candleBatchLedger
	lastMinute int64
}

func newDesktopCandleState(q Query, m DesktopCandleMetadata, now time.Time) (*desktopCandleState, error) {
	market, zone, ok := desktopMarket(q.Symbol)
	if !ok || !candleagg.DesktopBoardSupported(market, m.Board) || (market != candleagg.MarketUS && q.Session == "all") {
		return nil, ErrUnsupported
	}
	loc, err := time.LoadLocation(zone)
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
	a.SetOvernightSynthesis(q.Session == "all")
	a.SetCalendar(market, m.From, m.To, m.TradeDays, m.HalfDays, m.FetchedAt, time.Hour)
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
			bar.OpenAt%60000 != 0 || bar.OpenAt > s.boundary {
			return ErrInvalid
		}
		if bar.OpenAt != s.boundary {
			continue
		}
		session, ok := s.labelSession(bar.OpenAt)
		if !ok {
			return ErrTradeInterrupted
		}
		rows = append(rows, candleagg.NormalizedCandlestick{
			Time: bar.OpenAt / 1000, Open: o, High: h, Low: l, Close: c,
			Volume: bar.Volume, Session: session,
		})
	}
	s.agg.Subscribe(s.q.Symbol, s.market(), s.period(), s.sessionMode(), s.board, rows)
	s.seeded = true
	s.pending = make(map[int64]candleRepair)
	s.repaired = make(map[int64]bool)
	// Even if no price event is emitted, the first minute needs repair.
	s.scheduleRepair(s.boundary)
	s.lastMinute = s.boundary
	return nil
}

func (s *desktopCandleState) apply(batch TradeBatch, now time.Time) ([]DesktopCandleEvent, error) {
	if !s.seeded {
		return nil, ErrInvalid
	}
	duplicate, err := s.ledger.accept(batch)
	if err != nil || duplicate {
		return nil, err
	}
	trades := make([]candleagg.NormalizedTrade, 0, len(batch.Trades))
	for _, t := range batch.Trades {
		open, session, ok := s.tradeBucket(t)
		if !ok || open < s.boundary {
			// A late trade before the disjoint boundary belongs to the
			// history layer. Do not add it to an already pulled bar.
			continue
		}
		minute := open
		if s.repaired[minute] {
			// A late trade must not overwrite a provider-corrected row.
			continue
		}
		at := time.UnixMilli(t.EventAt)
		if s.agg.CalendarSkipReason(s.market(), session, at, now) != "" {
			return nil, ErrTradeInterrupted
		}
		if err := s.observeMinute(minute); err != nil {
			return nil, err
		}
		s.scheduleRepair(minute)
		if len(s.pending) > maxCandleRepairs {
			return nil, ErrTradeInterrupted
		}
		price, err := displayPrice(t.Price)
		if err != nil {
			return nil, err
		}
		trades = append(trades, candleagg.NormalizedTrade{
			Time: t.EventAt / 1000, Price: price, Volume: t.Size,
			TradeType: t.TradeType, Direction: strconv.FormatInt(int64(t.Direction), 10),
			TradeSession: session,
		})
	}
	updates := s.agg.OnTrades(s.q.Symbol, s.market(), trades)
	updates = append(updates, s.agg.FinalizeDue(now)...)
	return s.events(updates)
}

func (s *desktopCandleState) finalize(now time.Time) ([]DesktopCandleEvent, error) {
	return s.events(s.agg.FinalizeDue(now))
}

func (s *desktopCandleState) events(updates []candleagg.NormalizedPushCandlestick) ([]DesktopCandleEvent, error) {
	out := make([]DesktopCandleEvent, 0, len(updates))
	for _, u := range updates {
		if u.Gap != nil {
			return nil, ErrTradeInterrupted
		}
		b := u.Candlestick
		if b.Time*1000 < s.boundary || s.repaired[b.Time*1000] {
			continue
		}
		s.scheduleRepair(b.Time * 1000)
		if len(s.pending) > maxCandleRepairs {
			return nil, ErrTradeInterrupted
		}
		if b.Open <= 0 || b.High <= 0 || b.Low <= 0 || b.Close <= 0 || b.Volume < 0 {
			// A volume-only bucket without a price is repaired, not displayed as zero.
			continue
		}
		str := func(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }
		// Even the V2 aggregator's local finality is not an authoritative
		// provider repair. Keep Confirmed nil until the correction layer.
		bar := Bar{OpenAt: b.Time * 1000, Open: str(b.Open), High: str(b.High), Low: str(b.Low), Close: str(b.Close), Volume: b.Volume}
		out = append(out, DesktopCandleEvent{Kind: "bar", Bar: &bar, Source: "longbridge", Quality: "provisional", LocalClosed: u.IsConfirmed && b.Time*1000 != s.boundary, Ambiguous: b.Ambiguous || b.Time*1000 == s.boundary || s.q.Adjustment == "forward"})
	}
	return out, nil
}
