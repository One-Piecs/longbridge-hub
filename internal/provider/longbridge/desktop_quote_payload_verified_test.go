//go:build hub_native_sdk

package longbridge

import (
	"testing"

	"github.com/longbridge/openapi-go/quote"
	"github.com/shopspring/decimal"
)

func TestNativeQuotePushPreservesCandlePayload(t *testing.T) {
	open := decimal.NewFromInt(100)
	turnover := decimal.RequireFromString("123456.25")
	q := pushQuote(&quote.PushQuote{
		Symbol: "AAPL.US", Sequence: 5, Timestamp: 1796828400,
		LastDone: &open, Open: &open, High: &open, Low: &open,
		Volume: 1200, Turnover: &turnover, TradeSession: quote.TradeSessionType(quote.TradeSessionNormal),
		HubCandleFields: true, HubCurrentVolume: 9, HubCurrentTurnover: "918.25", HubQuoteTag: 1,
	})
	if !q.Candle.Native || q.Candle.Open != "100" || q.Candle.Volume != 1200 || q.Candle.Turnover != "123456.25" ||
		q.Candle.CurrentVolume != 9 || q.Candle.CurrentTurnover != "918.25" || q.Candle.Tag != 1 {
		t.Fatal(q)
	}
}
