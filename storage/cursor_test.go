package storage

import "testing"

func TestCursorIdentity(t *testing.T) {
	for _, id := range []string{"", "ABCDEFABCDEFABCDEFABCDEFABCDEFABCD", "0000000000000000000000000000000g", "0011"} {
		if validDatabaseID(id) {
			t.Fatal(id)
		}
	}
	if !validDatabaseID("0123456789abcdef0123456789abcdef") {
		t.Fatal("valid identity rejected")
	}
	d := Dataset{Symbol: "US:AAPL", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "one", Basis: "date-v1"}
	a, e := d.Key()
	if e != nil {
		t.Fatal(e)
	}
	d.Symbol = "AAPL.US"
	b, _ := d.Key()
	if datasetHash(a) != datasetHash(b) {
		t.Fatal("alias mismatch")
	}
	d.Scope = "two"
	c, _ := d.Key()
	if datasetHash(a) == datasetHash(c) {
		t.Fatal("scope collision")
	}
}
