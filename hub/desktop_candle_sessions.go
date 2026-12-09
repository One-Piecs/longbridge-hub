package hub

import (
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/internal/candleagg"
)

// Only periods with native provider history and V2 trade-driven bucketing
// are admitted. Daily/index candles require the separate quote event path.
func desktopCandlePeriod(period string) time.Duration {
	switch period {
	case "1m", "":
		return time.Minute
	case "2m":
		return 2 * time.Minute
	case "3m":
		return 3 * time.Minute
	case "5m":
		return 5 * time.Minute
	case "10m":
		return 10 * time.Minute
	case "15m":
		return 15 * time.Minute
	case "20m":
		return 20 * time.Minute
	case "30m":
		return 30 * time.Minute
	case "45m":
		return 45 * time.Minute
	case "1h":
		return time.Hour
	case "2h":
		return 2 * time.Hour
	case "3h":
		return 3 * time.Hour
	case "4h":
		return 4 * time.Hour
	default:
		return 0
	}
}

func (s *desktopCandleState) period() candleagg.PeriodKey {
	if s.q.Period == "" {
		return candleagg.Period1m
	}
	return candleagg.PeriodKey(s.q.Period)
}

func (s *desktopCandleState) sessionMode() candleagg.SessionMode {
	if s.q.Session == "all" {
		return candleagg.SessionAll
	}
	return candleagg.SessionIntraday
}

func (s *desktopCandleState) tradeBucket(t BatchTrade) (int64, candleagg.TradeSessionName, bool) {
	var session candleagg.TradeSessionName
	switch t.Session {
	case "regular":
		session = candleagg.TradeSessionIntraday
	case "pre":
		session = candleagg.TradeSessionPre
	case "post":
		session = candleagg.TradeSessionPost
	case "overnight":
		session = candleagg.TradeSessionOvernight
	default:
		return 0, "", false
	}
	session = s.agg.ResolveSession(s.market(), s.board, session, t.EventAt/1000)
	if s.q.Session != "all" && session != candleagg.TradeSessionIntraday {
		return 0, "", false
	}
	open, ok := s.agg.Bucket(s.market(), s.board, session, s.period(), t.EventAt/1000)
	return open * 1000, session, ok
}

// The SDK history projection does not expose the upstream session tag.
// Only a uniquely matching, session-aligned label can seed a live bucket.
// Earlier provider rows remain untouched in the display snapshot.
func (s *desktopCandleState) labelSession(open int64) (candleagg.TradeSessionName, bool) {
	if s.q.Period == "1d" {
		_, zone, _ := desktopMarket(s.q.Symbol)
		loc, err := time.LoadLocation(zone)
		if err != nil {
			return "", false
		}
		at := time.UnixMilli(open).In(loc)
		if at.Hour() == 0 && at.Minute() == 0 && at.Second() == 0 && at.Nanosecond() == 0 {
			return candleagg.TradeSessionIntraday, true
		}
		return "", false
	}
	candidates := []candleagg.TradeSessionName{candleagg.TradeSessionIntraday}
	if s.q.Session == "all" {
		candidates = append(candidates, candleagg.TradeSessionPre, candleagg.TradeSessionPost, candleagg.TradeSessionOvernight)
	}
	var result candleagg.TradeSessionName
	for _, session := range candidates {
		if label, ok := s.agg.Bucket(s.market(), s.board, session, s.period(), open/1000); ok && label*1000 == open {
			if result != "" {
				return "", false
			}
			result = session
		}
	}
	return result, result != ""
}

func (s *desktopCandleState) bucketClose(open int64) time.Time {
	if s.agg != nil {
		if s.q.Period == "1d" {
			if end, ok := s.agg.DailyCloseAt(s.market(), s.board, open/1000); ok {
				return end
			}
		}
		if session, ok := s.labelSession(open); ok {
			if end, ok := s.agg.CloseAt(s.market(), s.board, s.period(), session, open/1000); ok {
				return end
			}
		}
	}
	return time.UnixMilli(open).Add(desktopCandlePeriod(s.q.Period))
}

func (s *desktopCandleState) repairAt(open int64) time.Time {
	return s.bucketClose(open).Add(5 * time.Second)
}

// Bootstrap only from a trade in the bucket that is active when received.
// Old delayed pushes must not initialize the current display.
func (s *desktopCandleState) bootstrapBoundary(batch TradeBatch) (int64, bool) {
	for _, t := range batch.Trades {
		open, session, ok := s.tradeBucket(t)
		if !ok {
			continue
		}
		received, ok := s.agg.Bucket(s.market(), s.board, session, s.period(), batch.ReceivedAt/1000)
		if ok && received*1000 == open {
			return open, true
		}
	}
	return 0, false
}

func candleTradingDate(session string, at time.Time) string {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		return ""
	}
	at = at.In(loc)
	if session == "all" {
		// Before the date-gated 23/5 cutover, the global session began at
		// 20:00. Later dates reserve 20:00-21:00 for maintenance.
		start := 20
		if at.Format("2006-01-02") >= candleagg.US235Cutover {
			start = 21
		}
		if at.Hour() >= start {
			at = at.AddDate(0, 0, 1)
		}
	}
	return at.Format("2006-01-02")
}

// desktopMarket selects the exchange clock from the normalized symbol.
// The provider's static board is verified independently before aggregation.
func desktopMarket(symbol string) (candleagg.MarketCode, string, bool) {
	switch {
	case strings.HasSuffix(symbol, ".US"):
		return candleagg.MarketUS, "America/New_York", true
	case strings.HasSuffix(symbol, ".HK"):
		return candleagg.MarketHK, "Asia/Hong_Kong", true
	case strings.HasSuffix(symbol, ".SH"), strings.HasSuffix(symbol, ".SZ"):
		return candleagg.MarketCN, "Asia/Shanghai", true
	default:
		return "", "", false
	}
}

func (s *desktopCandleState) market() candleagg.MarketCode {
	m, _, _ := desktopMarket(s.q.Symbol)
	return m
}

func desktopTradingDate(symbol, session string, at time.Time) string {
	m, zone, ok := desktopMarket(symbol)
	if !ok {
		return ""
	}
	if m == candleagg.MarketUS {
		return candleTradingDate(session, at)
	}
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return ""
	}
	return at.In(loc).Format("2006-01-02")
}

func (s *desktopCandleState) tradingDate(at time.Time) string {
	return desktopTradingDate(s.q.Symbol, s.q.Session, at)
}
