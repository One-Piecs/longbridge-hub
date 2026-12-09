package hub

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type probeFixture struct {
	fake
	calls int
	rows  []Quote
	err   error
}

func (f *probeFixture) ProbeQuote(ctx context.Context, s string) ([]Quote, error) {
	f.calls++
	return f.rows, f.err
}
func TestPermissionProbeSharedBudget(t *testing.T) {
	now := time.Now()
	p := DefaultQuotePolicy()
	p.PullsPerWindow = 2
	g := newQuoteGate(p, func() time.Time { return now })
	f := &probeFixture{rows: []Quote{{Symbol: "AAPL.US", Last: "123.45", EventAt: now.UnixMilli()}}}
	h := New(f, 2, 2)
	defer h.Close()
	handler := guardedHandler(h, "token", g)
	call := func(method, path, token, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}
	for _, tc := range []struct {
		method, path, token, body string
		code                      int
	}{
		{"GET", "/v3/permissions/probe?symbol=AAPL.US", "token", "", 405},
		{"POST", "/v3/permissions/probe?symbol=AAPL.US", "wrong", "", 401},
		{"POST", "/v3/permissions/probe?symbol=AAPL.US&symbol=MSFT.US", "token", "", 400},
		{"POST", "/v3/permissions/probe?symbol=AAPL.US", "token", "{}", 400},
	} {
		if w := call(tc.method, tc.path, tc.token, tc.body); w.Code != tc.code {
			t.Fatal(tc, w.Code)
		}
	}
	if f.calls != 0 {
		t.Fatal("invalid request touched provider")
	}
	w := call("POST", "/v3/permissions/probe?symbol=US:AAPL", "token", "")
	var v PermissionProbe
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &v) != nil || v.State != "quote_access_observed" || v.Symbol != "AAPL.US" || !v.ProviderAttempted || v.RealtimeVerified || strings.Contains(w.Body.String(), "123.45") {
		t.Fatal(w.Body.String())
	}
	if w := call("GET", "/v3/quote?symbols=AAPL.US", "token", ""); w.Code != 200 {
		t.Fatal(w.Code)
	}
	if w := call("POST", "/v3/permissions/probe?symbol=AAPL.US", "token", ""); w.Code != 429 || f.calls != 1 {
		t.Fatal(w.Code, f.calls)
	}
	p.PullsPerWindow = 10
	g.policy = p
	now = now.Add(time.Minute)
	for _, tc := range []struct {
		rows  []Quote
		err   error
		state string
	}{
		{nil, ErrQuotePermissionDenied, "permission_denied"},
		{nil, ErrQuoteSymbolNotFound, "symbol_not_found"},
		{nil, errors.New("secret transport error"), "unknown"},
		{nil, nil, "unknown"},
		{[]Quote{{Symbol: "MSFT.US", Last: "1", EventAt: now.UnixMilli()}}, nil, "unknown"},
	} {
		f.rows, f.err = tc.rows, tc.err
		w = call("POST", "/v3/permissions/probe?symbol=AAPL.US", "token", "")
		v = PermissionProbe{}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &v) != nil || v.State != tc.state || v.RealtimeVerified || strings.Contains(w.Body.String(), "secret") {
			t.Fatal(tc, w.Body.String())
		}
	}
	if f.sub != 0 || f.unsub != 0 {
		t.Fatal("probe changed subscriptions")
	}
}
