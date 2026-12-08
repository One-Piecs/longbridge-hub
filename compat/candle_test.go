package compat

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func fixture() storage.Observation {
	end := int64(61000)
	return storage.Observation{Bar: hub.Bar{OpenAt: 1000, CloseAt: &end, Open: "00010.000000000000001", High: "11", Low: "9", Close: "10", Volume: 2}, ReceivedAt: 62000, Revision: 1, CommitID: 1}
}
func TestProjectionPreservesUnknownAndExactSource(t *testing.T) {
	o := fixture()
	o.CommitID = 9007199254740993
	b, e := V2Candle(o)
	if e != nil || b.Quality != "UNKNOWN" || b.Session != "Unknown" || b.Time != 1 || b.Turnover != nil {
		t.Fatal(b, e)
	}
	raw, e := json.Marshal(b)
	if e != nil || !strings.Contains(string(raw), `"open":10.000000000000001`) || !strings.Contains(string(raw), `"commit_id":"9007199254740993"`) {
		t.Fatal(string(raw), e)
	}
	*b.Observation.Bar.CloseAt = 0
	if *o.Bar.CloseAt != 61000 {
		t.Fatal("shared pointer")
	}
	d := storage.Dataset{Symbol: "US:AAPL", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "local", Basis: "date-v1"}
	v, e := OpenBarMinutes(d, []storage.Observation{o})
	if e != nil || v.Dataset.Symbol != "AAPL.US" || v.Bars[0].T != 1000 || v.Bars[0].Finality != 0 || v.Bars[0].Observation.Bar.Open != o.Bar.Open || v.VolumeUnit != "provider_raw" {
		t.Fatal(v, e)
	}
	yes := true
	o.Bar.Confirmed = &yes
	v, e = OpenBarMinutes(d, []storage.Observation{o})
	if e != nil || v.Bars[0].Finality != 2 {
		t.Fatal(v, e)
	}
	*v.Bars[0].Observation.Bar.Confirmed = false
	if !*o.Bar.Confirmed {
		t.Fatal("shared finality")
	}
	d.Symbol = "600519.SH"
	if _, e = OpenBarMinutes(d, []storage.Observation{o}); !errors.Is(e, hub.ErrUnsupported) {
		t.Fatal(e)
	}
	o.Bar.Volume = maxSafeInteger + 1
	if _, e = V2Candle(o); !errors.Is(e, hub.ErrUnsupported) {
		t.Fatal(e)
	}
	o = fixture()
	o.Bar.OpenAt++
	if _, e = V2Candle(o); !errors.Is(e, hub.ErrUnsupported) {
		t.Fatal(e)
	}
}
