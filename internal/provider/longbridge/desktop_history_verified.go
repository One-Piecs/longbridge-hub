//go:build hub_native_sdk

package longbridge

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/longbridge/openapi-go/quote"
)

func (p *Provider) DesktopHistory(ctx context.Context, q hub.Query, endMS int64) (hub.Series, error) {
	periods := map[string]quote.Period{"1m": quote.PeriodOneMinute, "5m": quote.PeriodFiveMinute, "15m": quote.PeriodFifteenMinute, "30m": quote.PeriodThirtyMinute, "1h": quote.PeriodSixtyMinute, "1d": quote.PeriodDay, "1w": quote.PeriodWeek, "1M": quote.PeriodMonth}
	period, ok := periods[q.Period]
	if !ok {
		return hub.Series{}, hub.ErrUnsupported
	}
	adjust := quote.AdjustTypeNo
	if q.Adjustment == "forward" {
		adjust = quote.AdjustTypeForward
	}
	var session int32
	if q.Session == "all" {
		session = 100
	}
	var rows []*quote.Candlestick
	var err error
	if endMS == 0 {
		rows, err = p.q.HubCandlesticks(ctx, q.Symbol, period, int32(q.Count), adjust, session)
	} else {
		zone := "Asia/Shanghai"
		if strings.HasSuffix(q.Symbol, ".US") {
			zone = "America/New_York"
		} else if strings.HasSuffix(q.Symbol, ".HK") {
			zone = "Asia/Hong_Kong"
		}
		loc, e := time.LoadLocation(zone)
		if e != nil {
			return hub.Series{}, e
		}
		at := time.UnixMilli(endMS).In(loc)
		rows, err = p.q.HistoryCandlesticksByOffset(ctx, q.Symbol, period, adjust, false, &at, int32(q.Count), quote.CandlestickRequestTradeSession(quote.CandlestickTradeSession(session)))
	}
	if err != nil {
		return hub.Series{}, err
	}
	observations, err := HistoryObservations(rows, time.Now().UnixMilli())
	if err != nil {
		return hub.Series{}, err
	}
	out := hub.Series{Symbol: q.Symbol, Period: q.Period, Session: q.Session, Adjustment: q.Adjustment, Source: "longbridge", Quality: "unknown", Bars: []hub.Bar{}}
	for _, o := range observations {
		if endMS == 0 || o.Bar.OpenAt <= endMS {
			out.Bars = append(out.Bars, o.Bar)
		}
	}
	slices.SortFunc(out.Bars, func(a, b hub.Bar) int {
		if a.OpenAt < b.OpenAt {
			return -1
		}
		if a.OpenAt > b.OpenAt {
			return 1
		}
		return 0
	})
	return out, nil
}
