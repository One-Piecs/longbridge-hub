package longbridge

import (
	"math"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/longbridge/openapi-go/quote"
)

// DesktopTradeBatch maps the exact SDK shape without inferring sale eligibility,
// completeness or an execution identity. Nil is an invalid native push.
func DesktopTradeBatch(p *quote.PushTrade, received time.Time) (hub.TradeBatch, error) {
	if p == nil || p.Sequence <= 0 || len(p.Trade) == 0 || len(p.Trade) > hub.MaxBatchTrades {
		return hub.TradeBatch{}, hub.ErrInvalid
	}
	s, err := hub.Normalize(p.Symbol)
	if err != nil {
		return hub.TradeBatch{}, err
	}
	out := hub.TradeBatch{Symbol: s, Sequence: p.Sequence, ReceivedAt: received.UnixMilli(), Trades: make([]hub.BatchTrade, 0, len(p.Trade))}
	for _, t := range p.Trade {
		if t == nil || t.Timestamp <= 0 || t.Timestamp > math.MaxInt64/1000 {
			return hub.TradeBatch{}, hub.ErrInvalid
		}
		session := ""
		switch t.TradeSession {
		case quote.TradeSessionNormal:
			session = "regular"
		case quote.TradeSessionPreTrade:
			session = "pre"
		case quote.TradeSessionPostTrade:
			session = "post"
		case quote.TradeSessionOvernight:
			session = "overnight"
		default:
			return hub.TradeBatch{}, hub.ErrUnsupported
		}
		out.Trades = append(out.Trades, hub.BatchTrade{EventAt: t.Timestamp * 1000, Price: t.Price, Size: t.Volume, TradeType: t.TradeType, Session: session, Direction: t.Direction})
	}
	return out, nil
}
