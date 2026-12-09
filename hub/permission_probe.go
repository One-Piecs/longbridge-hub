package hub

import (
	"context"
	"errors"
	"math/big"
	"net/http"
	"net/url"
	"time"
)

// Opt-in provider method, for a single current quote RPC on an existing
// owner session. No subscription, history, cache fallback or extra owner.
type permissionProber interface {
	ProbeQuote(context.Context, string) ([]Quote, error)
}

type PermissionProbe struct {
	Symbol            string `json:"symbol"`
	State             string `json:"state"`
	ObservedAt        string `json:"observed_at"`
	QuoteEventAt      int64  `json:"quote_event_at,omitempty"`
	ProviderAttempted bool   `json:"provider_attempted"`
	RealtimeVerified  bool   `json:"realtime_verified"`
}

func servePermissionProbe(service *QuoteService, w http.ResponseWriter, r *http.Request) {
	// The local LAN gateway separately denies this POST. Reject malformed
	// requests before taking the shared ordinary quote budget.
	q, e := url.ParseQuery(r.URL.RawQuery)
	if e != nil || len(r.URL.RawQuery) > 128 || len(q) != 1 || len(q["symbol"]) != 1 || r.URL.RawPath != "" || r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
		respond(w, nil, ErrInvalid)
		return
	}
	if r.Context().Err() != nil {
		return
	}
	v, e := service.Probe(r.Context(), q.Get("symbol"))
	respond(w, v, e)
}

// Probe uses the ordinary pull budget, independent of its caller's transport.
func (svc *QuoteService) Probe(parent context.Context, symbol string) (PermissionProbe, error) {
	s, e := Normalize(symbol)
	if e != nil {
		return PermissionProbe{}, e
	}
	admitted, finish, e := svc.admit(parent)
	if e != nil {
		return PermissionProbe{}, e
	}
	defer finish()
	h, g := svc.hub, svc.gate
	p, ok := h.p.(permissionProber)
	if !ok {
		return PermissionProbe{}, ErrUnsupported
	}
	if support, ok := h.p.(interface{ SupportsQuoteProbe() bool }); ok && !support.SupportsQuoteProbe() {
		return PermissionProbe{}, ErrUnsupported
	}
	h.mu.Lock()
	closed := h.closed || h.uncertain
	h.mu.Unlock()
	if closed {
		return PermissionProbe{}, ErrClosed
	}
	if e = admitted.Err(); e != nil {
		return PermissionProbe{}, e
	}
	if !g.take(false) {
		return PermissionProbe{}, ErrCapacity
	}
	defer g.release(false)
	ctx, cancel := context.WithTimeout(admitted, 5*time.Second)
	defer cancel()
	rows, e := p.ProbeQuote(ctx, s)
	if errors.Is(e, ErrUnsupported) {
		return PermissionProbe{}, ErrUnsupported
	}
	v := PermissionProbe{Symbol: s, State: "unknown", ObservedAt: time.Now().UTC().Format(time.RFC3339Nano), ProviderAttempted: true}
	switch {
	case ctx.Err() != nil: // canceled/timed out: never report a denial
	case errors.Is(e, ErrQuotePermissionDenied):
		v.State = "permission_denied"
	case errors.Is(e, ErrQuoteSymbolNotFound):
		v.State = "symbol_not_found"
	case e == nil && len(rows) == 1:
		row := rows[0]
		n, err := Normalize(row.Symbol)
		price, valid := new(big.Rat).SetString(row.Last)
		if err == nil && n == s && valid && price.Sign() > 0 && row.EventAt > 0 && row.EventAt <= time.Now().Add(time.Minute).UnixMilli() {
			v.State = "quote_access_observed"
			v.QuoteEventAt = row.EventAt
		}
	}
	// A successful quote may be delayed or historical; it is not proof
	// of realtime, historical or streaming entitlement. No prices returned.
	return v, nil
}
