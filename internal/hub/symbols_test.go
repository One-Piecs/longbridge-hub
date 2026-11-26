package hub

import (
	"errors"
	"reflect"
	"testing"
)

func TestNormalizeSymbol(t *testing.T) {
	cases := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{in: " aapl.us ", want: "AAPL.US"},
		{in: "brk.b.us", want: "BRK.B.US"},
		{in: "00700.hk", want: "700.HK"},
		{in: "09988.HK", want: "9988.HK"},
		{in: "600519.sh", want: "600519.SH"},
		{in: "000001.sz", want: "000001.SZ"},
		{in: "AAPL", wantErr: true},
		{in: "00000.HK", wantErr: true},
		{in: "6005.SH", wantErr: true},
		{in: "BTCUSD.HAS", wantErr: true},
	}

	for _, tc := range cases {
		got, err := NormalizeSymbol(tc.in)
		if tc.wantErr {
			if err == nil {
				t.Fatalf("NormalizeSymbol(%q) expected error, got %q", tc.in, got)
			}
			if _, ok := errors.AsType[*HubError](err); !ok {
				t.Fatalf("NormalizeSymbol(%q) expected *HubError, got %T", tc.in, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("NormalizeSymbol(%q) unexpected error: %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("NormalizeSymbol(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestNormalizeSymbolsAndLists(t *testing.T) {
	got, err := NormalizeSymbols("00700.HK, aapl.us, 700.hk, 600519.sh", 500)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"700.HK", "AAPL.US", "600519.SH"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("NormalizeSymbols got %v, want %v", got, want)
	}

	if _, err := NormalizeSymbols("   ", 500); err == nil {
		t.Fatal("expected error for blank symbols")
	}
	if _, err := NormalizeSymbolList([]string{"AAPL.US", "NVDA.US", "TSLA.US"}, 2); err == nil {
		t.Fatal("expected TOO_MANY_SYMBOLS error")
	}
}

func TestParsersAcrossMarkets(t *testing.T) {
	for _, tc := range []struct {
		sym  string
		want MarketCode
	}{
		{"AAPL.US", MarketUS},
		{"700.HK", MarketHK},
		{"600519.SH", MarketCN},
		{"000001.SZ", MarketCN},
	} {
		m, err := DetectMarket(tc.sym)
		if err != nil || m != tc.want {
			t.Fatalf("DetectMarket(%q) = (%q, %v), want %q", tc.sym, m, err, tc.want)
		}
	}

	if p, err := ParsePeriod("1m", Period1m); err != nil || p != Period1m {
		t.Fatalf("ParsePeriod(1m) = (%q, %v)", p, err)
	}
	if p, err := ParsePeriod("Min_60", Period1m); err != nil || p != Period1h {
		t.Fatalf("ParsePeriod(Min_60) = (%q, %v)", p, err)
	}
	if p, err := ParsePeriod("1M", Period1m); err != nil || p != Period1M {
		t.Fatalf("ParsePeriod(1M) = (%q, %v)", p, err)
	}
	if p, err := ParsePeriod("day", Period1m); err != nil || p != Period1d {
		t.Fatalf("ParsePeriod(day) = (%q, %v)", p, err)
	}
	if _, err := ParsePeriod("99m", Period1m); err == nil {
		t.Fatal("expected error for invalid period 99m")
	}

	if s, err := ParseSessionMode("", MarketUS); err != nil || s != SessionAll {
		t.Fatalf("US default session = (%q, %v), want all", s, err)
	}
	if s, err := ParseSessionMode("", MarketHK); err != nil || s != SessionIntraday {
		t.Fatalf("HK default session = (%q, %v), want intraday", s, err)
	}
	if s, err := ParseSessionMode("", MarketCN); err != nil || s != SessionIntraday {
		t.Fatalf("CN default session = (%q, %v), want intraday", s, err)
	}
	if s, err := ParseSessionMode("all", MarketHK); err != nil || s != SessionIntraday {
		t.Fatalf("HK all session = (%q, %v), want intraday", s, err)
	}
	if s, err := ParseSessionMode("intraday", MarketUS); err != nil || s != SessionIntraday {
		t.Fatalf("US intraday session = (%q, %v), want intraday", s, err)
	}

	if a, err := ParseAdjustMode(""); err != nil || a != AdjustNone {
		t.Fatalf("ParseAdjustMode('') = (%q, %v)", a, err)
	}
	if a, err := ParseAdjustMode("forward"); err != nil || a != AdjustForward {
		t.Fatalf("ParseAdjustMode('forward') = (%q, %v)", a, err)
	}
	if _, err := ParseAdjustMode("backward"); err == nil {
		t.Fatal("expected error for backward adjust")
	}

	if m, err := ParseMarketParam("hk"); err != nil || m != MarketHK {
		t.Fatalf("ParseMarketParam('hk') = (%q, %v)", m, err)
	}
	if d, err := ParseDateParam("2026-11-25", "begin"); err != nil || d != "2026-11-25" {
		t.Fatalf("ParseDateParam valid = (%q, %v)", d, err)
	}
	if _, err := ParseDateParam("2026-02-30", "begin"); err == nil {
		t.Fatal("expected error for impossible calendar date 2026-02-30")
	}
	if dt, err := ParseOptionalDatetimeParam("2026-11-25 09:30:00", "datetime"); err != nil || dt != "2026-11-25T09:30:00" {
		t.Fatalf("ParseOptionalDatetimeParam = (%q, %v)", dt, err)
	}

	idxs, err := ParseCalcIndexes("last_done,pe_ttm_ratio,last_done")
	if err != nil {
		t.Fatalf("ParseCalcIndexes unexpected err: %v", err)
	}
	wantIdxs := []CalcIndexKey{CalcLastDone, CalcPeTtmRatio}
	if !reflect.DeepEqual(idxs, wantIdxs) {
		t.Fatalf("ParseCalcIndexes = %v, want %v", idxs, wantIdxs)
	}
}
