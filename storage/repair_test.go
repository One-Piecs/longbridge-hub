package storage

import (
	"errors"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

func TestRepairKeyRejectsUnknownOrUnboundedRange(t *testing.T) {
	d := Dataset{Symbol: "US:AAPL", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "test", Basis: "date-v1"}
	now := time.UnixMilli(300000)
	i := Interval{60000, 120000}
	key, e := repairKey(d, i, RepairDisconnect, now)
	if e != nil {
		t.Fatal(e)
	}
	d.Symbol = "AAPL.US"
	if k, e := repairKey(d, i, RepairLateTrade, now); e != nil || k != key {
		t.Fatal(k, e)
	}
	for _, bad := range []Interval{{0, 60000}, {1, 60000}, {60000, 120001}, {120000, 60000}, {60000, 360000}, {60000, 60000 + 32*24*60*60000}} {
		if _, e := repairKey(d, bad, RepairDisconnect, time.UnixMilli(300000)); !errors.Is(e, hub.ErrInvalid) {
			t.Fatal(bad, e)
		}
	}
	if _, e := repairKey(d, i, "raw message", now); !errors.Is(e, hub.ErrInvalid) {
		t.Fatal(e)
	}
	d.Basis = "trade-minute-v1:x"
	if _, e := repairKey(d, i, RepairDisconnect, now); !errors.Is(e, hub.ErrUnsupported) {
		t.Fatal(e)
	}
}
