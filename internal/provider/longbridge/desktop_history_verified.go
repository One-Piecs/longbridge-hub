//go:build hub_native_sdk

package longbridge

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/longbridge/openapi-go/quote"
	quotev1 "github.com/longbridge/openapi-protobufs/gen/go/quote"
)

func (p *Provider) DesktopHistory(ctx context.Context, q hub.Query, endMS int64) (hub.Series, error) {
	period, ok := desktopHistoryPeriod(q.Period)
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

// The SDK exports only some enum aliases. The remaining V2 periods are
// present in the pinned protobuf API and use the same native request.
func desktopHistoryPeriod(period string) (quote.Period, bool) {
	values := map[string]quotev1.Period{
		"1m":  quotev1.Period_ONE_MINUTE,
		"2m":  quotev1.Period_TWO_MINUTE,
		"3m":  quotev1.Period_THREE_MINUTE,
		"5m":  quotev1.Period_FIVE_MINUTE,
		"10m": quotev1.Period_TEN_MINUTE,
		"15m": quotev1.Period_FIFTEEN_MINUTE,
		"20m": quotev1.Period_TWENTY_MINUTE,
		"30m": quotev1.Period_THIRTY_MINUTE,
		"45m": quotev1.Period_FORTY_FIVE_MINUTE,
		"1h":  quotev1.Period_SIXTY_MINUTE,
		"2h":  quotev1.Period_TWO_HOUR,
		"3h":  quotev1.Period_THREE_HOUR,
		"4h":  quotev1.Period_FOUR_HOUR,
		"1d":  quotev1.Period_DAY,
		"1w":  quotev1.Period_WEEK,
		"1M":  quotev1.Period_MONTH,
	}
	v, ok := values[period]
	return quote.Period(v), ok
}
