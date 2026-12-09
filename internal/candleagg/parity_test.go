package candleagg

import (
	"testing"
	"time"
)

func TestV2PortTradeEligibility(t *testing.T) {
	for _, c := range []struct {
		market  MarketCode
		board   string
		session TradeSessionName
		sale    string
		want    tradeUpdateMask
	}{
		{MarketUS, "USMain", TradeSessionIntraday, "", updateAll},
		{MarketUS, "USMain", TradeSessionIntraday, "I", updateVolume},
		{MarketUS, "USMain", TradeSessionPre, "I", updateAll},
		{MarketUS, "USMain", TradeSessionPost, "I", updateAll},
		{MarketUS, "6", TradeSessionIntraday, "I", updateAll},
		{MarketUS, "USMain", TradeSessionIntraday, "P", 0},
		{MarketHK, "HKEquity", TradeSessionIntraday, "D", updateVolume},
		{MarketHK, "HKEquity", TradeSessionIntraday, "U", updateAll},
		{MarketCN, "SHMainConnect", TradeSessionIntraday, "", updateAll},
	} {
		if got := tradeUpdateFields(c.market, c.board, c.session, c.sale); got != c.want {
			t.Errorf("rule %+v: got %v", c, got)
		}
	}
}

func TestV2PortUS235Maintenance(t *testing.T) {
	for _, c := range []struct {
		at   time.Time
		want bool
	}{
		{time.Date(2026, 12, 3, 20, 15, 0, 0, tzNewYork), true},
		{time.Date(2026, 12, 7, 20, 15, 0, 0, tzNewYork), false},
		{time.Date(2026, 12, 7, 21, 15, 0, 0, tzNewYork), true},
	} {
		if _, ok := CandlestickTime(MarketUS, "USMain", TradeSessionOvernight, nil, Period1m, c.at.Unix()); ok != c.want {
			t.Errorf("time %s: got %v, want %v", c.at, ok, c.want)
		}
	}
}
