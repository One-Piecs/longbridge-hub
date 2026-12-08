package main

import (
	"context"
	"errors"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/longbridge/openapi-go/quote"
	"github.com/shopspring/decimal"
)

func TestPriceKeepsMissingAndPrecision(t *testing.T) {
	if got := price(nil); got != "" {
		t.Fatalf("nil price must stay empty, got %q", got)
	}
	d := decimal.RequireFromString("123.4500")
	if got := price(&d); got != "123.45" {
		t.Fatalf("got %q", got)
	}
}

func TestSessionMapsUnknownExplicitly(t *testing.T) {
	cases := map[quote.TradeSession]string{
		quote.TradeSessionNormal:    "regular",
		quote.TradeSessionPreTrade:  "pre",
		quote.TradeSessionPostTrade: "post",
		quote.TradeSessionOvernight: "overnight",
		quote.TradeSession(99):      "unknown",
	}
	for in, want := range cases {
		if got := session(quote.TradeSessionType(in)); got != want {
			t.Fatalf("session %d: got %q want %q", in, got, want)
		}
	}
}

func TestHistoryRefusesNonRegularSessionWithoutUpstreamCall(t *testing.T) {
	p := &provider{} // nil QuoteContext: any upstream call would panic
	_, e := p.History(context.Background(), hub.Query{Symbol: "AAPL.US", Period: "1m", Adjustment: "none", Session: "all", Count: 10})
	if !errors.Is(e, hub.ErrUnsupported) {
		t.Fatalf("got %v, want ErrUnsupported", e)
	}
}
