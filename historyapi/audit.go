package historyapi

import (
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/internal/marketcontract"
)

// auditHandler compares current stored observations to an explicitly selected
// diagnostic snapshot. It cannot fill gaps or change coverage.
func auditHandler(reader Reader, c Config, now func() time.Time) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			fail(w, 400, "invalid_request")
			return
		}
		for k, v := range q {
			switch k {
			case "symbol", "period", "session", "adjustment", "from", "to", "calendar_version":
			default:
				fail(w, 400, "invalid_request")
				return
			}
			if len(v) != 1 || v[0] == "" {
				fail(w, 400, "invalid_request")
				return
			}
		}
		from, e1 := strconv.ParseInt(q.Get("from"), 10, 64)
		to, e2 := strconv.ParseInt(q.Get("to"), 10, 64)
		d, i, err := (request{Symbol: q.Get("symbol"), Period: q.Get("period"), Session: q.Get("session"), Adjustment: q.Get("adjustment"), From: from, To: to}).dataset(c)
		version := q.Get("calendar_version")
		if e1 != nil || e2 != nil || err != nil || version == "" || len(version) > 128 {
			fail(w, 400, "invalid_request")
			return
		}
		v, err := marketcontract.Audit(r.Context(), reader, d, i, version, now())
		switch {
		case err == nil:
			send(w, 200, v)
		case errors.Is(err, calendar.ErrOutOfCoverage):
			fail(w, 404, "calendar_version_unavailable")
		case errors.Is(err, marketcontract.ErrCalendarUnavailable):
			fail(w, 503, "calendar_unavailable")
		case errors.Is(err, hub.ErrInvalid):
			fail(w, 400, "invalid_request")
		case errors.Is(err, hub.ErrUnsupported):
			fail(w, 501, "audit_unsupported")
		case errors.Is(err, historysync.ErrAuditTruncated):
			fail(w, 422, "audit_truncated")
		default:
			fail(w, 503, "audit_unavailable")
		}
	}
}
