package hub

import (
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/internal/candleagg"
)

func TestDesktopAsiaSessionAndTradeDate(t *testing.T) {
	for _, c := range []struct {
		symbol, board, zone string
		market              candleagg.MarketCode
	}{
		{"700.HK", "HKEquity", "Asia/Hong_Kong", candleagg.MarketHK},
		{"600519.SH", "SHMainConnect", "Asia/Shanghai", candleagg.MarketCN},
		{"000001.SZ", "SZMainConnect", "Asia/Shanghai", candleagg.MarketCN},
	} {
		loc, err := time.LoadLocation(c.zone)
		if err != nil {
			t.Fatal(err)
		}
		now := time.Date(2026, 12, 9, 10, 1, 5, 0, loc)
		q := Query{Symbol: c.symbol, Period: "1m", Session: "regular", Adjustment: "none", Count: 10}
		m := DesktopCandleMetadata{Board: c.board, From: "2026-12-08", To: "2026-12-10", TradeDays: []string{"2026-12-09"}, FetchedAt: now.Add(-time.Minute)}
		s, err := newDesktopCandleState(q, m, now)
		if err != nil || s.market() != c.market || s.tradingDate(now) != "2026-12-09" {
			t.Fatal(c, err)
		}
		open, _, ok := s.tradeBucket(BatchTrade{Session: "regular", EventAt: now.UnixMilli()})
		if !ok || open != now.Truncate(time.Minute).UnixMilli() {
			t.Fatal(c, open, ok)
		}
		if _, _, ok := s.tradeBucket(BatchTrade{Session: "regular", EventAt: time.Date(2026, 12, 9, 12, 30, 0, 0, loc).UnixMilli()}); ok {
			t.Fatal("lunch break admitted", c)
		}
		q.Session = "all"
		if _, err := newDesktopCandleState(q, m, now); err == nil {
			t.Fatal("US ETH leaked into Asian market", c)
		}
	}
}

func TestDesktopMarketRejectsMismatchedBoard(t *testing.T) {
	if candleagg.DesktopBoardSupported(candleagg.MarketHK, "USMain") ||
		!candleagg.DesktopBoardSupported(candleagg.MarketHK, "8") ||
		!candleagg.DesktopBoardSupported(candleagg.MarketCN, "16") {
		t.Fatal("board mapping mismatch")
	}
}
