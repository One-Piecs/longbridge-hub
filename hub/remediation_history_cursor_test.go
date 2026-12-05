package hub

import "testing"

// H10: the vendor offset cursor takes a date plus HH:mm. The hub must not infer
// the unverified timezone/boundary, and it must not pretend a second-precision
// cursor survived rounding into a minute.
func TestHistoryCursorContractStaysUnknown(t *testing.T) {
	g := &MarketGateway{}
	contract := g.HistoryCursorContract("2026-11-25T14:30:00")
	if contract.Timezone != HistoryCursorTimezoneUnknown {
		t.Fatalf("timezone = %q, want %q until a real probe verifies it", contract.Timezone, HistoryCursorTimezoneUnknown)
	}
	if contract.Boundary != HistoryCursorBoundaryUnknown {
		t.Fatalf("boundary = %q, want %q", contract.Boundary, HistoryCursorBoundaryUnknown)
	}
	if contract.Version != HistoryContractVersion {
		t.Fatalf("version = %q, want %q", contract.Version, HistoryContractVersion)
	}
	if contract.SecondsDropped {
		t.Fatal("a minute-aligned cursor must not be reported as truncated")
	}
	if contract.Input != "2026-11-25T14:30:00" {
		t.Fatalf("cursor input = %q, want the caller value echoed back", contract.Input)
	}
}

func TestHistoryCursorReportsDroppedSeconds(t *testing.T) {
	g := &MarketGateway{}
	contract := g.HistoryCursorContract("2026-11-25T14:30:45")
	if !contract.SecondsDropped {
		t.Fatal("a second-precision cursor cannot be addressed by the vendor and must be reported as truncated")
	}
}

func TestHistoryCursorRejectsOutOfRangeClock(t *testing.T) {
	for _, raw := range []string{"2026-11-25T24:00:00", "2026-11-25T14:60:00", "2026-11-25T14:30:60"} {
		if _, err := ParseOptionalDatetimeParam(raw, "datetime"); err == nil {
			t.Fatalf("%q must be rejected instead of being silently rewritten into another minute", raw)
		}
	}
	if got, err := ParseOptionalDatetimeParam("2026-11-25T14:30:45", "datetime"); err != nil || got != "2026-11-25T14:30:45" {
		t.Fatalf("valid datetime: got %q err %v", got, err)
	}
}
