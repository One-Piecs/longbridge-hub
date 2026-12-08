package historyapi

import (
	"context"
	"net/http"
	"net/url"
	"strconv"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type repairReader interface {
	RepairsForDataset(context.Context, storage.Dataset, int64, int) (storage.RepairPage, error)
}

func repairsHandler(reader Reader, c Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			fail(w, 400, "invalid_request")
			return
		}
		for k, v := range q {
			switch k {
			case "symbol", "after", "limit":
			default:
				fail(w, 400, "invalid_request")
				return
			}
			if len(v) != 1 || v[0] == "" {
				fail(w, 400, "invalid_request")
				return
			}
		}
		symbol, err := hub.Normalize(q.Get("symbol"))
		if err != nil {
			fail(w, 400, "invalid_request")
			return
		}
		var after int64
		limit := 100
		if q.Has("after") {
			after, err = strconv.ParseInt(q.Get("after"), 10, 64)
			if err != nil || after < 0 {
				fail(w, 400, "invalid_request")
				return
			}
		}
		if q.Has("limit") {
			limit, err = strconv.Atoi(q.Get("limit"))
			if err != nil || limit < 1 || limit > 1000 {
				fail(w, 400, "invalid_request")
				return
			}
		}
		rr, ok := reader.(repairReader)
		if !ok || c.Source != "longbridge" || c.Basis != "date-v1" {
			fail(w, 501, "repairs_disabled")
			return
		}
		d := storage.Dataset{Symbol: symbol, Period: "1m", Session: "regular", Adjustment: "none", Source: c.Source, Scope: c.Scope, Basis: c.Basis}
		v, err := rr.RepairsForDataset(r.Context(), d, after, limit)
		if err != nil || len(v.Tasks) > limit {
			fail(w, 503, "repairs_unavailable")
			return
		}
		// Protect the API boundary even if an injected reader is misconfigured.
		prev := after
		key, _ := d.Key()
		for _, t := range v.Tasks {
			k, e := t.Dataset.Key()
			if e != nil || k != key || t.ID <= prev {
				fail(w, 503, "repairs_unavailable")
				return
			}
			prev = t.ID
		}
		if v.NextAfter != nil && (len(v.Tasks) != limit || *v.NextAfter != prev) {
			fail(w, 503, "repairs_unavailable")
			return
		}
		if v.Tasks == nil {
			v.Tasks = []storage.RepairTask{}
		}
		send(w, 200, struct {
			Dataset storage.Dataset `json:"dataset"`
			storage.RepairPage
		}{d, v})
	}
}
