package longbridge

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"github.com/longbridge/openapi-go/quote"
)

// HistoryPageSource reuses the existing owner QuoteContext. It does not open
// another connection or turn on extended sessions. Scope and basis are
// assigned by the owner, not by clients.
func (p *Provider) HistoryPageSource(scope, basis string) (*historysync.DateSource, error) {
	if p == nil || p.q == nil {
		return nil, hub.ErrInvalid
	}
	return historysync.NewDateSource(p.fetchHistoryDates, scope, basis)
}

// ForwardCapture is an explicit owner-side factory, not a startup hook or HTTP route.
func (p *Provider) ForwardCapture(cfg historysync.GuardConfig, ledger historysync.BudgetLedger) (*historysync.ForwardCapture, error) {
	if p == nil || p.q == nil {
		return nil, hub.ErrInvalid
	}
	return historysync.NewForwardCapture(p.fetchForwardDates, cfg, ledger)
}

func (p *Provider) fetchForwardDates(ctx context.Context, d storage.Dataset, from, to time.Time) ([]storage.Observation, error) {
	if d.Adjustment != "forward" {
		return nil, hub.ErrUnsupported
	}
	return p.fetchHistoryDatesAdjusted(ctx, d, from, to, quote.AdjustTypeForward)
}

func (p *Provider) fetchHistoryDates(ctx context.Context, d storage.Dataset, from, to time.Time) ([]storage.Observation, error) {
	if d.Adjustment != "none" {
		return nil, hub.ErrUnsupported
	}
	return p.fetchHistoryDatesAdjusted(ctx, d, from, to, quote.AdjustTypeNo)
}

func (p *Provider) fetchHistoryDatesAdjusted(ctx context.Context, d storage.Dataset, from, to time.Time, adjust quote.AdjustType) ([]storage.Observation, error) {
	periods := map[string]quote.Period{
		"1m": quote.PeriodOneMinute, "5m": quote.PeriodFiveMinute,
		"15m": quote.PeriodFifteenMinute, "30m": quote.PeriodThirtyMinute,
		"1h": quote.PeriodSixtyMinute, "1d": quote.PeriodDay,
	}
	period, ok := periods[d.Period]
	if !ok || d.Session != "regular" {
		return nil, hub.ErrUnsupported
	}
	rows, err := p.q.HistoryCandlesticksByDate(ctx, d.Symbol, period, adjust, &from, &to, quote.CandlestickRequestTradeSession(0))
	if err != nil {
		return nil, err
	}
	return HistoryObservations(rows, time.Now().UnixMilli())
}

func HistoryObservations(rows []*quote.Candlestick, received int64) ([]storage.Observation, error) {
	out := make([]storage.Observation, 0, len(rows))
	for i, b := range rows {
		if b == nil || b.Timestamp <= 0 || b.Timestamp > math.MaxInt64/1000 {
			return nil, fmt.Errorf("%w: invalid SDK row %d", historysync.ErrInvalidPage, i)
		}
		o := storage.Observation{Bar: hub.Bar{
			OpenAt: b.Timestamp * 1000, Open: Price(b.Open), High: Price(b.High),
			Low: Price(b.Low), Close: Price(b.Close), Volume: b.Volume,
		}, ReceivedAt: received}
		if err := o.Validate(); err != nil {
			return nil, fmt.Errorf("%w: invalid SDK observation %d", historysync.ErrInvalidPage, i)
		}
		out = append(out, o)
	}
	return out, nil
}
