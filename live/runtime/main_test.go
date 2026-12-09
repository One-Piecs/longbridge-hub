package runtime

import (
	"context"
	"errors"
	lbprovider "github.com/One-Piecs/longbridge-hub/v3/internal/provider/longbridge"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/longbridge/openapi-go/quote"
	"github.com/shopspring/decimal"
)

func TestPriceKeepsMissingAndPrecision(t *testing.T) {
	if got := lbprovider.Price(nil); got != "" {
		t.Fatalf("nil price must stay empty, got %q", got)
	}
	d := decimal.RequireFromString("123.4500")
	if got := lbprovider.Price(&d); got != "123.45" {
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
		if got := lbprovider.Session(quote.TradeSessionType(in)); got != want {
			t.Fatalf("session %d: got %q want %q", in, got, want)
		}
	}
}

func TestQuoteFromDoesNotGuessSession(t *testing.T) {
	last := decimal.RequireFromString("349.46")
	got := lbprovider.QuoteFrom(&quote.SecurityQuote{Symbol: "AAPL.US", LastDone: &last, Timestamp: 1796677201}, 5)
	if got.Session != "unknown" || got.Quality != "unknown" || got.Last != "349.46" || got.PrevClose != "" || got.EventAt != 1796677201000 || got.ReceivedAt != 5 {
		t.Fatalf("%+v", got)
	}
}

func TestHistoryRefusesNonRegularSessionWithoutUpstreamCall(t *testing.T) {
	p := &lbprovider.Provider{} // nil QuoteContext: any upstream call would panic
	_, e := p.History(context.Background(), hub.Query{Symbol: "AAPL.US", Period: "1m", Adjustment: "none", Session: "all", Count: 10})
	if !errors.Is(e, hub.ErrUnsupported) {
		t.Fatalf("got %v, want ErrUnsupported", e)
	}
}
