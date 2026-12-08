package calendar

import (
	"errors"
	"testing"
	"time"
)

func TestBundledDiagnosticVersionAndMarket(t *testing.T) {
	const version = "longbridge-openapi-go-v0.31.0@2026-12-08"
	for _, tc := range []struct {
		symbol  string
		market  Market
		minutes int
	}{{"AAPL.US", US, 390}, {"700.HK", HK, 330}, {"600519.SH", CN, 237}, {"000001.SZ", CN, 237}} {
		c, e := BundledDiagnostic(tc.symbol, version)
		if e != nil || c.Market() != tc.market || c.Version() != version {
			t.Fatal(tc, e)
		}
		day := c.RegularDayAt(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
		m := 0
		for _, w := range day.Windows {
			m += int(w.End.Sub(w.Start) / time.Minute)
		}
		if day.State != Open || m != tc.minutes {
			t.Fatal(tc, day, m)
		}
		if day = c.RegularDayAt(time.Date(2027, 1, 5, 12, 0, 0, 0, time.UTC)); day.State != Unknown {
			t.Fatal(day)
		}
	}
	if _, e := BundledDiagnostic("AAPL.US", "latest"); !errors.Is(e, ErrOutOfCoverage) {
		t.Fatal(e)
	}
}
