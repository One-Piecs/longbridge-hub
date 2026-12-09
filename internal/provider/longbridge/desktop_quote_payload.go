package longbridge

import (
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/longbridge/openapi-go/quote"
)

func pushQuote(v *quote.PushQuote) hub.Quote {
	q := hub.Quote{Symbol: v.Symbol, Last: Price(v.LastDone), EventAt: v.Timestamp * 1000, Source: "longbridge", Quality: "unknown", Session: Session(v.TradeSession), SourceSequence: v.Sequence}
	q.Candle = hub.DesktopQuoteFields{
		Open: Price(v.Open), High: Price(v.High), Low: Price(v.Low),
		Volume: v.Volume, Turnover: Price(v.Turnover), TradeStatus: int32(v.TradeStatus),
	}
	attachNativeQuoteFields(v, &q.Candle)
	return q
}
