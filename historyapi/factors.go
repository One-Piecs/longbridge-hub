package historyapi

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/internal/marketcontract"
)

type FactorReader = marketcontract.FactorReader

// Owner config fixes raw identity and factor source; no registration or
// provider access on this route. Only the existing registry is consulted.
func factorHandler(c Config, reader FactorReader, source string) http.HandlerFunc {
	slots := make(chan struct{}, 4)
	return func(w http.ResponseWriter, r *http.Request) {
		q, e := url.ParseQuery(r.URL.RawQuery)
		if e != nil {
			fail(w, 400, "invalid_request")
			return
		}
		for k, v := range q {
			if (k != "symbol" && k != "basis" && k != "period" && k != "session") || len(v) != 1 || v[0] == "" {
				fail(w, 400, "invalid_request")
				return
			}
		}
		period := q.Get("period")
		if period == "" {
			period = "1m"
		}
		session := q.Get("session")
		if session == "" {
			session = "regular"
		}
		d, e := (marketcontract.Identity{Source: c.Source, Scope: c.Scope, Basis: c.Basis}).Dataset(q.Get("symbol"), period, session, "none")
		if e != nil || marketcontract.ValidateFactor(d, q.Get("basis")) != nil {
			fail(w, 400, "invalid_request")
			return
		}
		if reader == nil {
			fail(w, 501, "factors_disabled")
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			fail(w, 429, "factors_busy")
			return
		}
		_, raw, e := marketcontract.ReadFactor(r.Context(), reader, d, source, q.Get("basis"), time.Now())
		if errors.Is(e, adjustment.ErrFactorUnavailable) {
			fail(w, 404, "factors_unavailable")
			return
		}
		if errors.Is(e, hub.ErrCapacity) {
			fail(w, 429, "factors_busy")
			return
		}
		if e != nil {
			fail(w, 503, "factors_read_failed")
			return
		}
		h := sha256.Sum256(raw)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Factor-SHA256", hex.EncodeToString(h[:]))
		w.WriteHeader(200)
		_, _ = w.Write(raw)
	}
}
