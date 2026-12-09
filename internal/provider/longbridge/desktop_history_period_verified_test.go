//go:build hub_native_sdk

package longbridge

import "testing"

func TestDesktopHistoryPeriodMatchesV2Wire(t *testing.T) {
	for period, want := range map[string]int32{
		"1m": 1, "2m": 2, "3m": 3, "5m": 5, "10m": 10, "15m": 15, "20m": 20,
		"30m": 30, "45m": 45, "1h": 60, "2h": 120, "3h": 180, "4h": 240,
		"1d": 1000, "1w": 2000, "1M": 3000,
	} {
		got, ok := desktopHistoryPeriod(period)
		if !ok || int32(got) != want {
			t.Fatal(period, got, ok)
		}
	}
	if _, ok := desktopHistoryPeriod("7m"); ok {
		t.Fatal("unsupported period accepted")
	}
}
