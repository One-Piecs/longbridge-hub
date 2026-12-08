package historyapi

import (
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/One-Piecs/longbridge-hub/v3/compat"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

// Only the explicit cache-v3 date subset is supported. Do not implement V2's
// market defaults, offset cursor or implicit upstream pull under this route.
func compatHistory(reader Reader, c Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q, e := url.ParseQuery(r.URL.RawQuery)
		if e != nil {
			fail(w, 400, "invalid_request")
			return
		}
		for k, v := range q {
			switch k {
			case "symbol", "period", "adjust", "session", "mode", "start", "end", "count", "contract":
			default:
				fail(w, 400, "invalid_request")
				return
			}
			if len(v) != 1 || v[0] == "" {
				fail(w, 400, "invalid_request")
				return
			}
		}
		if q.Get("contract") != "cache-v3" || q.Get("mode") != "date" || q.Get("adjust") != "none" || q.Get("session") != "intraday" || c.Source != "longbridge" || c.Basis != "date-v1" {
			fail(w, 501, "compat_unsupported")
			return
		}
		switch q.Get("period") {
		case "1m", "5m", "15m", "30m", "1h", "1d":
		default:
			fail(w, 501, "compat_unsupported")
			return
		}
		symbol, e := hub.Normalize(q.Get("symbol"))
		if e != nil {
			fail(w, 400, "invalid_request")
			return
		}
		market, zone := "CN", "Asia/Shanghai"
		if strings.HasSuffix(symbol, ".US") {
			market, zone = "US", "America/New_York"
		} else if strings.HasSuffix(symbol, ".HK") {
			market, zone = "HK", "Asia/Hong_Kong"
		}
		loc, e := time.LoadLocation(zone)
		if e != nil {
			fail(w, 503, "calendar_unavailable")
			return
		}
		start, e1 := time.ParseInLocation("2006-01-02", q.Get("start"), loc)
		end, e2 := time.ParseInLocation("2006-01-02", q.Get("end"), loc)
		if e1 != nil || e2 != nil || end.Before(start) || end.Year() >= 9999 {
			fail(w, 400, "invalid_request")
			return
		}
		d, i, e := (request{Symbol: symbol, Period: q.Get("period"), Session: "regular", Adjustment: "none", From: start.UnixMilli(), To: end.AddDate(0, 0, 1).UnixMilli()}).dataset(c)
		count := 1000
		if q.Has("count") {
			count, e1 = strconv.Atoi(q.Get("count"))
		}
		if e != nil || e1 != nil || count < 1 || count > 1000 {
			fail(w, 400, "invalid_request")
			return
		}
		v, e := reader.View(r.Context(), d, i, count)
		if e != nil {
			fail(w, 503, "storage_unavailable")
			return
		}
		// Legacy pagination is not interchangeable with the V3 range cursor.
		if v.NextFrom != nil || len(v.Bars) > count {
			fail(w, 422, "compat_truncated")
			return
		}
		missing, e := storage.MissingRanges(i, v.Coverage)
		if e != nil {
			fail(w, 503, "storage_unavailable")
			return
		}
		candles := make([]compat.Candle, 0, len(v.Bars))
		var prev int64
		for _, o := range v.Bars {
			if o.Bar.OpenAt <= prev || o.Bar.OpenAt < i.Start || o.Bar.OpenAt >= i.End {
				fail(w, 503, "storage_unavailable")
				return
			}
			b, e := compat.V2Candle(o)
			if e != nil {
				fail(w, 422, "compat_unrepresentable")
				return
			}
			candles = append(candles, b)
			prev = o.Bar.OpenAt
		}
		send(w, 200, map[string]any{"symbol": symbol, "market": market, "period": d.Period, "adjust": "none", "session": "intraday", "mode": "date", "contract": "cache-v3", "source": "cache", "coalesced": false, "dataset": d, "interval": i, "candles": candles, "coverage_complete": len(missing) == 0, "unverified_ranges": missing, "metadata": map[string]any{"requestedCount": count, "returnedCount": len(candles), "atCap": len(candles) == count, "truncated": false, "verified": false, "volumeUnit": "provider_raw"}})
	}
}
