package hub

import (
	"math"
	"strconv"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/internal/candleagg"
)

// DesktopQuoteFields retain the provider push payload in memory only.
// Native denotes the patched SDK projection, not realtime entitlement,
// completeness, or authoritative finality. An empty amount is missing,
// not zero. Value fields avoid aliasing between shared quote listeners.
type DesktopQuoteFields struct {
	Open, High, Low string
	Volume          int64
	Turnover        string

	CurrentVolume   int64
	CurrentTurnover string

	TradeStatus, Tag int32
	Native           bool
}

// quoteCandleInput adapts one complete native quote to the existing V2
// aggregator. Daily candles use cumulative OHLCV; intraday index candles
// need the actual incremental volume/turnover. Never synthesize either
// from samples of Last. The caller must still fence the socket epoch,
// replay sequence, calendar and adjustment basis before aggregation.
func quoteCandleInput(q Quote, market candleagg.MarketCode, daily bool, now time.Time) (candleagg.NormalizedPushQuote, error) {
	d := q.Candle
	if !d.Native || q.Source != "longbridge" {
		return candleagg.NormalizedPushQuote{}, ErrUnsupported
	}
	symbol, err := Normalize(q.Symbol)
	if err != nil || symbol != q.Symbol || q.SourceSequence <= 0 || q.EventAt <= 0 ||
		q.EventAt%1000 != 0 || q.ReceivedAt < q.EventAt || q.ReceivedAt > now.UnixMilli() ||
		d.Volume < 0 || d.CurrentVolume < 0 || (d.Tag != 0 && d.Tag != 1) {
		return candleagg.NormalizedPushQuote{}, ErrInvalid
	}
	var session candleagg.TradeSessionName
	switch q.Session {
	case "regular":
		session = candleagg.TradeSessionIntraday
	case "pre":
		session = candleagg.TradeSessionPre
	case "post":
		session = candleagg.TradeSessionPost
	case "overnight":
		session = candleagg.TradeSessionOvernight
	default:
		return candleagg.NormalizedPushQuote{}, ErrUnsupported
	}
	if daily && session != candleagg.TradeSessionIntraday {
		return candleagg.NormalizedPushQuote{}, ErrUnsupported
	}
	last, err := displayPrice(q.Last)
	if err != nil {
		return candleagg.NormalizedPushQuote{}, err
	}
	optional := func(raw string, price bool) (*float64, error) {
		if raw == "" {
			return nil, nil
		}
		v, err := strconv.ParseFloat(raw, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || (price && v <= 0) {
			return nil, ErrInvalid
		}
		return &v, nil
	}
	o, e1 := optional(d.Open, true)
	h, e2 := optional(d.High, true)
	l, e3 := optional(d.Low, true)
	turnover, e4 := optional(d.Turnover, false)
	delta, e5 := optional(d.CurrentTurnover, false)
	if e1 != nil || e2 != nil || e3 != nil || e4 != nil || e5 != nil {
		return candleagg.NormalizedPushQuote{}, ErrInvalid
	}
	if daily {
		if o == nil || h == nil || l == nil || turnover == nil ||
			*h < math.Max(*o, last) || *l > math.Min(*o, last) {
			return candleagg.NormalizedPushQuote{}, ErrInvalid
		}
	} else if delta == nil {
		return candleagg.NormalizedPushQuote{}, ErrInvalid
	}
	return candleagg.NormalizedPushQuote{
		Symbol: symbol, Market: market, LastDone: &last,
		Open: o, High: h, Low: l, Time: q.EventAt / 1000,
		Timestamp: time.UnixMilli(q.EventAt).UTC().Format(time.RFC3339Nano),
		Volume:    d.Volume, Turnover: turnover, TradeSession: session,
		TradeStatus:   strconv.FormatInt(int64(d.TradeStatus), 10),
		CurrentVolume: d.CurrentVolume, CurrentTurnover: delta,
	}, nil
}
