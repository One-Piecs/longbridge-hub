package historyapi

import (
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/internal/marketcontract"
)

type coverageReader = marketcontract.CoverageReader
type SyncPlan = marketcontract.SyncPlan

// A local evidence sample, never a reservation or a calendar gap claim.
// The sync engine independently replans at admission; this read cannot fill.
func syncPlanHandler(reader Reader, c Config, now func() time.Time) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q, e := url.ParseQuery(r.URL.RawQuery)
		if e != nil || len(q) != 7 {
			fail(w, 400, "invalid_request")
			return
		}
		for _, k := range []string{"symbol", "period", "session", "adjustment", "from", "to", "max_age_seconds"} {
			if len(q[k]) != 1 || q.Get(k) == "" {
				fail(w, 400, "invalid_request")
				return
			}
		}
		from, e1 := strconv.ParseInt(q.Get("from"), 10, 64)
		to, e2 := strconv.ParseInt(q.Get("to"), 10, 64)
		age, e3 := strconv.ParseInt(q.Get("max_age_seconds"), 10, 64)
		d, i, e := (request{Symbol: q.Get("symbol"), Period: q.Get("period"), Session: q.Get("session"), Adjustment: q.Get("adjustment"), From: from, To: to}).dataset(c)
		at := now()
		if e != nil || e1 != nil || e2 != nil || e3 != nil || marketcontract.ValidatePlan(d, i, age, at) != nil {
			fail(w, 400, "invalid_request")
			return
		}
		cr, ok := reader.(coverageReader)
		if !ok {
			fail(w, 501, "coverage_plan_disabled")
			return
		}
		plan, e := marketcontract.Plan(r.Context(), cr, d, i, age, at)
		if e != nil {
			fail(w, 503, "coverage_plan_unavailable")
			return
		}
		send(w, 200, plan)
	}
}
