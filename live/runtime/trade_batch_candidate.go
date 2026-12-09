package runtime

import (
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/realtime"
	"github.com/longbridge/openapi-go/quote"
	"math"
	"time"
)

// Conversion only. No subscription or callback is installed. Trade timestamps
// are seconds in the pinned SDK; batch sequence is not an execution ID.
func candidateTradeBatch(p *quote.PushTrade, received time.Time) (realtime.TradeBatch, error) {
	var out realtime.TradeBatch
	if p == nil || p.Sequence <= 0 || len(p.Trade) == 0 || len(p.Trade) > realtime.MaxBatchTrades {
		return out, hub.ErrInvalid
	}
	s, e := hub.Normalize(p.Symbol)
	if e != nil {
		return out, e
	}
	out = realtime.TradeBatch{Symbol: s, Sequence: p.Sequence, ReceivedAt: received.UnixMilli(), Trades: make([]realtime.BatchTrade, 0, len(p.Trade))}
	for _, t := range p.Trade {
		if t == nil || t.Timestamp <= 0 || t.Timestamp > math.MaxInt64/1000 {
			return realtime.TradeBatch{}, hub.ErrInvalid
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
			return realtime.TradeBatch{}, hub.ErrUnsupported
		}
		out.Trades = append(out.Trades, realtime.BatchTrade{EventAt: t.Timestamp * 1000, Price: t.Price, Size: t.Volume, TradeType: t.TradeType, Session: session, Direction: t.Direction})
	}
	return out, nil
}

// Offline SDK-shape adapter. No callback is installed on a real client.
// The caller must capture the attempt at callback registration, never
// read a mutable "current attempt" variable when a delayed callback fires.
func ingestCandidateTrade(p *realtime.TradeProducer, a *realtime.ProducerAttempt, raw *quote.PushTrade, received, now time.Time) error {
	if p == nil {
		return hub.ErrInvalid
	}
	return p.Ingest(a, received, now, func() (realtime.TradeBatch, error) { return candidateTradeBatch(raw, received) })
}
