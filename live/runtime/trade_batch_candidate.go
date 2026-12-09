package runtime

import (
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	lbprovider "github.com/One-Piecs/longbridge-hub/v3/internal/provider/longbridge"
	"github.com/One-Piecs/longbridge-hub/v3/realtime"
	"github.com/longbridge/openapi-go/quote"
	"time"
)

// Conversion only. No subscription or callback is installed. Trade timestamps
// are seconds in the pinned SDK; batch sequence is not an execution ID.
func candidateTradeBatch(p *quote.PushTrade, received time.Time) (realtime.TradeBatch, error) {
	return lbprovider.DesktopTradeBatch(p, received)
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
