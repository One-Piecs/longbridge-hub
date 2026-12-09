package hub

import (
	"context"
	"math/big"
	"errors"
	"net/http"
	"net/url"
	"time"
)

// Opt-in provider method, for a single current quote RPC on an existing
// owner session. No subscription, history, cache fallback or extra owner.
type permissionProber interface {
	ProbeQuote(context.Context,string)([]Quote,error)
}

type PermissionProbe struct {
	Symbol string `json:"symbol"`
	State string `json:"state"`
	ObservedAt string `json:"observed_at"`
	QuoteEventAt int64 `json:"quote_event_at,omitempty"`
	ProviderAttempted bool `json:"provider_attempted"`
	RealtimeVerified bool `json:"realtime_verified"`
}

func servePermissionProbe(h *Hub,g *quoteGate,w http.ResponseWriter,r *http.Request){
	// The local LAN gateway separately denies this POST. Reject malformed
	// requests before taking the shared ordinary quote budget.
	q,e:=url.ParseQuery(r.URL.RawQuery)
	if e!=nil||len(r.URL.RawQuery)>128||len(q)!=1||len(q["symbol"])!=1||r.URL.RawPath!=""||r.ContentLength!=0||len(r.TransferEncoding)!=0{
		respond(w,nil,ErrInvalid);return
	}
	s,e:=Normalize(q.Get("symbol"));if e!=nil{respond(w,nil,e);return}
	p,ok:=h.p.(permissionProber);if !ok{respond(w,nil,ErrUnsupported);return}
	if support,ok:=h.p.(interface{SupportsQuoteProbe()bool});ok&&!support.SupportsQuoteProbe(){respond(w,nil,ErrUnsupported);return}
	h.mu.Lock();closed:=h.closed||h.uncertain;h.mu.Unlock()
	if closed{respond(w,nil,ErrClosed);return}
	if r.Context().Err()!=nil{return}
	if !g.take(false){respond(w,nil,ErrCapacity);return}
	defer g.release(false)
	ctx,cancel:=context.WithTimeout(r.Context(),5*time.Second);defer cancel()
	rows,e:=p.ProbeQuote(ctx,s)
	if errors.Is(e,ErrUnsupported){respond(w,nil,ErrUnsupported);return}
	v:=PermissionProbe{Symbol:s,State:"unknown",ObservedAt:time.Now().UTC().Format(time.RFC3339Nano),ProviderAttempted:true}
	switch{
	case ctx.Err()!=nil: // canceled/timed out: never report a denial
	case errors.Is(e,ErrQuotePermissionDenied):v.State="permission_denied"
	case errors.Is(e,ErrQuoteSymbolNotFound):v.State="symbol_not_found"
	case e==nil&&len(rows)==1:
		row:=rows[0]
		n,err:=Normalize(row.Symbol)
		price,valid:=new(big.Rat).SetString(row.Last)
		if err==nil&&n==s&&valid&&price.Sign()>0&&row.EventAt>0&&row.EventAt<=time.Now().Add(time.Minute).UnixMilli(){
			v.State="quote_access_observed"
			v.QuoteEventAt=row.EventAt
		}
	}
	// A successful quote may be delayed or historical; it is not proof
	// of realtime, historical or streaming entitlement. No prices returned.
	write(w,200,v)
}
