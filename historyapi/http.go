// Package historyapi exposes local-only history reads and explicit synchronous fills.
package historyapi

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/internal/marketcontract"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type Reader interface {
	View(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error)
}
type Filler interface {
	Fill(context.Context, storage.Dataset, storage.Interval) (historysync.Result, error)
}
type priorityFiller interface {
	FillWithPriority(context.Context, storage.Dataset, storage.Interval, time.Duration, historysync.Priority) (historysync.Result, error)
}
type recentFiller interface {
	FillWithMaxAge(context.Context, storage.Dataset, storage.Interval, time.Duration) (historysync.Result, error)
}

// Config is owner-selected identity. Clients cannot choose a different scope,
// provider or basis. A nil Filler makes the server strictly offline.
type Config struct{ Token, Source, Scope, Basis string }

type request struct {
	Symbol        string `json:"symbol"`
	Period        string `json:"period"`
	Session       string `json:"session"`
	Adjustment    string `json:"adjustment"`
	From          int64  `json:"from"`
	To            int64  `json:"to"`
	MaxAgeSeconds int64  `json:"max_age_seconds,omitempty"`
	Priority      string `json:"priority,omitempty"`
}

const maxSpan = marketcontract.MaxSpanMS

// Daily snapshots are cache-only; no expanded provider sync or legacy reads.
const maxDailySnapshotSpan = marketcontract.MaxDailySnapshotSpanMS

func (q request) dataset(c Config) (storage.Dataset, storage.Interval, error) {
	return q.datasetWithSpan(c, maxSpan)
}

func (q request) datasetWithSpan(c Config, span int64) (storage.Dataset, storage.Interval, error) {
	d, err := (marketcontract.Identity{Source: c.Source, Scope: c.Scope, Basis: c.Basis}).Dataset(q.Symbol, q.Period, q.Session, q.Adjustment)
	if err != nil {
		return d, storage.Interval{}, err
	}
	i, err := marketcontract.Range(q.From, q.To, span)
	return d, i, err
}

type QuotaReader func(context.Context) (storage.BudgetView, error)

func New(reader Reader, filler Filler, c Config) (http.Handler, error) {
	return NewWithQuota(reader, filler, c, nil)
}

func NewWithQuota(reader Reader, filler Filler, c Config, quota QuotaReader) (http.Handler, error) {
	return NewWithFactors(reader, filler, c, quota, nil, "")
}

func NewWithFactors(reader Reader, filler Filler, c Config, quota QuotaReader, factors FactorReader, factorSource string) (http.Handler, error) {
	if (factors == nil) != (factorSource == "") || len(factorSource) > 64 || (factors != nil && (c.Source != "longbridge" || c.Basis != "date-v1")) {
		return nil, hub.ErrInvalid
	}
	if reader == nil || len(c.Token) < 16 || c.Source == "" || len(c.Source) > 64 || c.Scope == "" || len(c.Scope) > 128 || c.Basis == "" || len(c.Basis) > 128 {
		return nil, hub.ErrInvalid
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		send(w, 200, map[string]string{"status": "running"})
	})
	mux.HandleFunc("GET /v3/capabilities", capabilityHandler(c, filler != nil, factors != nil, quota != nil))
	mux.HandleFunc("GET /v3/factors", factorHandler(c, factors, factorSource))
	mux.HandleFunc("GET /v3/sync-plan", syncPlanHandler(reader, c, time.Now))
	mux.HandleFunc("GET /v3/compat/v2/history", compatHistory(reader, c))
	mux.HandleFunc("GET /v3/snapshot", cursorHandler(reader, c, true))
	mux.HandleFunc("GET /v3/revisions", cursorHandler(reader, c, false))
	mux.HandleFunc("GET /v3/revision-stream", revisionStreamHandler(reader, c, marketcontract.RevisionPoll, marketcontract.RevisionLifetime, marketcontract.RevisionMaxClients, marketcontract.RevisionMaxPages))
	mux.HandleFunc("GET /v3/revision-ws", revisionWSHandler(reader, c, marketcontract.RevisionPoll, marketcontract.RevisionLifetime, marketcontract.RevisionMaxClients, marketcontract.RevisionMaxPages))
	mux.HandleFunc("GET /v3/repairs", repairsHandler(reader, c))
	mux.HandleFunc("GET /v3/audit", auditHandler(reader, c, time.Now))
	mux.HandleFunc("GET /v3/cache", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			fail(w, 400, "invalid_request")
			return
		}
		stats, ok := reader.(interface{ ViewCacheStats() storage.ViewCacheStats })
		if !ok {
			fail(w, 501, "cache_diagnostics_disabled")
			return
		}
		send(w, 200, stats.ViewCacheStats())
	})
	mux.HandleFunc("GET /v3/quota", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			fail(w, 400, "invalid_request")
			return
		}
		if quota == nil {
			fail(w, 501, "quota_disabled")
			return
		}
		v, err := quota(r.Context())
		if err != nil {
			fail(w, 503, "quota_unavailable")
			return
		}
		if v.Scope != c.Scope {
			fail(w, 503, "quota_unavailable")
			return
		}
		var stats *historysync.FlightStats
		if f, ok := filler.(interface {
			Stats() historysync.FlightStats
		}); ok {
			x := f.Stats()
			stats = &x
		}
		send(w, 200, struct {
			Mode string `json:"mode"`
			storage.BudgetView
			Sync *historysync.FlightStats `json:"sync,omitempty"`
		}{"local_safety_budget", v, stats})
	})
	mux.HandleFunc("GET /v3/kline", func(w http.ResponseWriter, r *http.Request) {
		fail(w, 501, "use_explicit_sync")
	})
	mux.HandleFunc("GET /v3/history", func(w http.ResponseWriter, r *http.Request) {
		q, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			fail(w, 400, "invalid_request")
			return
		}
		for k, v := range q {
			switch k {
			case "symbol", "period", "session", "adjustment", "from", "to", "limit":
			default:
				fail(w, 400, "invalid_request")
				return
			}
			if len(v) != 1 {
				fail(w, 400, "invalid_request")
				return
			}
		}
		from, e1 := strconv.ParseInt(q.Get("from"), 10, 64)
		to, e2 := strconv.ParseInt(q.Get("to"), 10, 64)
		limit := 1000
		var e3 error
		if q.Has("limit") {
			limit, e3 = strconv.Atoi(q.Get("limit"))
		}
		d, i, e := (request{q.Get("symbol"), q.Get("period"), q.Get("session"), q.Get("adjustment"), from, to, 0, ""}).dataset(c)
		if e1 != nil || e2 != nil || e3 != nil || e != nil || limit < 1 || limit > 1000 {
			fail(w, 400, "invalid_request")
			return
		}
		v, e := reader.View(r.Context(), d, i, limit)
		if e != nil {
			fail(w, 503, "storage_unavailable")
			return
		}
		send(w, 200, struct {
			Dataset storage.Dataset `json:"dataset"`
			Mode    string          `json:"mode"`
			storage.CacheView
		}{d, "cache_only", v})
	})
	mux.HandleFunc("POST /v3/sync", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			fail(w, 400, "invalid_request")
			return
		}
		// Optional for legacy callers; new clients require this precondition
		// before any filler admission or provider request.
		if scopes := r.Header.Values("X-Hub-Expected-Scope"); len(scopes) > 0 {
			if len(scopes) != 1 || scopes[0] != c.Scope {
				fail(w, 409, "scope_mismatch")
				return
			}
		}
		if filler == nil {
			fail(w, 501, "sync_disabled")
			return
		}
		var q request
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		dec.DisallowUnknownFields()
		if e := dec.Decode(&q); e != nil {
			fail(w, 400, "invalid_request")
			return
		}
		if e := dec.Decode(new(any)); e != io.EOF {
			fail(w, 400, "invalid_request")
			return
		}
		d, i, e := q.dataset(c)
		if e != nil || q.MaxAgeSeconds < 0 || q.MaxAgeSeconds > 86400 || (q.Priority != "" && q.Priority != string(historysync.PriorityInteractive) && q.Priority != string(historysync.PriorityPrefetch)) {
			fail(w, 400, "invalid_request")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		var result historysync.Result
		if q.Priority != "" {
			f, ok := filler.(priorityFiller)
			if !ok {
				fail(w, 501, "priority_unsupported")
				return
			}
			result, e = f.FillWithPriority(ctx, d, i, time.Duration(q.MaxAgeSeconds)*time.Second, historysync.Priority(q.Priority))
		} else if q.MaxAgeSeconds > 0 {
			f, ok := filler.(recentFiller)
			if !ok {
				fail(w, 501, "refresh_policy_unsupported")
				return
			}
			result, e = f.FillWithMaxAge(ctx, d, i, time.Duration(q.MaxAgeSeconds)*time.Second)
		} else {
			result, e = filler.Fill(ctx, d, i)
		}
		status, code := 200, ""
		var rate *historysync.RateLimitError
		switch {
		case e == nil:
		case errors.Is(e, historysync.ErrPageBudget):
			code = "page_budget_exhausted"
		case errors.As(e, &rate):
			status, code = 429, "rate_limited"
			n := rate.RetryAfter / time.Second
			if rate.RetryAfter%time.Second != 0 {
				n++
			}
			w.Header().Set("Retry-After", strconv.FormatInt(int64(max(n, 1)), 10))
		case errors.Is(e, historysync.ErrSymbolBudget):
			status, code = 429, "symbol_budget_exhausted"
		case errors.Is(e, historysync.ErrBusy):
			status, code = 429, "busy"
		case errors.Is(e, hub.ErrInvalid):
			status, code = 400, "invalid_request"
		case errors.Is(e, hub.ErrUnsupported):
			status, code = 501, "unsupported"
		case errors.Is(e, context.DeadlineExceeded), errors.Is(e, context.Canceled):
			status, code = 504, "sync_cancelled"
		default:
			status, code = 502, "sync_failed"
		}
		// A partial result never implies that the missing list is known on error.
		send(w, status, struct {
			Dataset        storage.Dataset    `json:"dataset"`
			Pages          int                `json:"pages"`
			Missing        []storage.Interval `json:"unverified_ranges"`
			Complete       bool               `json:"coverage_complete"`
			Error          string             `json:"error,omitempty"`
			RefreshPending []storage.Interval `json:"refresh_pending_ranges"`
			Joined         bool               `json:"joined,omitempty"`
		}{d, result.Pages, result.Missing, result.Complete && e == nil, code, result.RefreshPending, result.Joined})
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+c.Token)) != 1 {
			fail(w, 401, "unauthorized")
			return
		}
		mux.ServeHTTP(w, r)
	}), nil
}
func send(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func fail(w http.ResponseWriter, status int, code string) {
	send(w, status, map[string]string{"error": code})
}
