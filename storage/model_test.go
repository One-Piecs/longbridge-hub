package storage

import (
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"testing"
)

func TestDatasetIsolation(t *testing.T) {
	d := Dataset{Symbol: "HKEX:00700", Period: "1m", Session: "regular", Adjustment: "none", Source: "demo", Scope: "local", Basis: "v1"}
	a, e := d.Key()
	if e != nil {
		t.Fatal(e)
	}
	d.Symbol = "700.HK"
	b, e := d.Key()
	if e != nil || a != b {
		t.Fatal("alias")
	}
	d.Session = "all"
	b, _ = d.Key()
	if a == b {
		t.Fatal("session mixed")
	}
	d.Session = "regular"
	d.Scope = "another"
	b, _ = d.Key()
	if a == b {
		t.Fatal("scope mixed")
	}
}
func TestObservationValidation(t *testing.T) {
	b := Observation{Bar: hub.Bar{OpenAt: 1, Open: "10.01", High: "11", Low: "9", Close: "10", Volume: 3}, ReceivedAt: 100}
	if e := b.Validate(); e != nil {
		t.Fatal(e)
	}
	b.Bar.High = "9"
	if b.Validate() == nil {
		t.Fatal("bad high")
	}
	b.Bar.High = "11"
	yes := true
	b.Bar.Confirmed = &yes
	if b.Validate() == nil {
		t.Fatal("confirmation without close time")
	}
}
