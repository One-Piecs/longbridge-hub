package hub

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/internal/candleagg"
)

func TestDesktopQuotePayloadStaysOffWireAndPreservesV2Inputs(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	q := Quote{Symbol: "AAPL.US", Last: "102", Source: "longbridge", Session: "regular", EventAt: now.UnixMilli(), ReceivedAt: now.UnixMilli(), SourceSequence: 1,
		Candle: DesktopQuoteFields{Native: true, Open: "100", High: "103", Low: "99", Volume: 1200, Turnover: "123456.25", CurrentVolume: 9, CurrentTurnover: "918"}}
	raw, err := json.Marshal(q)
	if err != nil || strings.Contains(string(raw), "Candle") || strings.Contains(string(raw), "123456") {
		t.Fatal(string(raw), err)
	}
	for _, daily := range []bool{true, false} {
		v, err := quoteCandleInput(q, candleagg.MarketUS, daily, now)
		if err != nil || v.Volume != 1200 || v.CurrentVolume != 9 || *v.Open != 100 || *v.High != 103 || *v.Low != 99 || *v.Turnover != 123456.25 || *v.CurrentTurnover != 918 {
			t.Fatal(v, err)
		}
	}
	q.Candle.CurrentTurnover = ""
	if _, err := quoteCandleInput(q, candleagg.MarketUS, false, now); !errors.Is(err, ErrInvalid) {
		t.Fatal("missing delta accepted", err)
	}
	q.Candle.Open = ""
	if _, err := quoteCandleInput(q, candleagg.MarketUS, true, now); !errors.Is(err, ErrInvalid) {
		t.Fatal("missing daily OHLC accepted", err)
	}
	q.Candle.Native = false
	if _, err := quoteCandleInput(q, candleagg.MarketUS, true, now); !errors.Is(err, ErrUnsupported) {
		t.Fatal("stock SDK accepted", err)
	}
}
