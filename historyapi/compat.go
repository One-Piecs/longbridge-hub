package historyapi

import (
	"errors"
	"net/http"
	"net/url"
	"strconv"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/internal/marketcontract"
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
		count := 1000
		if q.Has("count") {
			count, e = strconv.Atoi(q.Get("count"))
			if e != nil {
				fail(w, 400, "invalid_request")
				return
			}
		}
		v, e := marketcontract.ReadCompatHistory(r.Context(), reader, marketcontract.Identity{Source: c.Source, Scope: c.Scope, Basis: c.Basis}, marketcontract.CompatQuery{Symbol: q.Get("symbol"), Period: q.Get("period"), Start: q.Get("start"), End: q.Get("end"), Count: count})
		switch {
		case e == nil:
			send(w, 200, v)
		case errors.Is(e, hub.ErrInvalid):
			fail(w, 400, "invalid_request")
		case errors.Is(e, hub.ErrUnsupported):
			fail(w, 501, "compat_unsupported")
		case errors.Is(e, marketcontract.ErrCalendarUnavailable):
			fail(w, 503, "calendar_unavailable")
		case errors.Is(e, marketcontract.ErrCompatTruncated):
			fail(w, 422, "compat_truncated")
		case errors.Is(e, marketcontract.ErrCompatUnrepresentable):
			fail(w, 422, "compat_unrepresentable")
		default:
			fail(w, 503, "storage_unavailable")
		}
	}
}
