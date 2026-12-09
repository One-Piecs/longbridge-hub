package adjustment

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func fixture() (FactorSet, []storage.Observation) {
	f := FactorSet{Raw: storage.Dataset{Symbol: "US:AAPL", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "test", Basis: "date-v1"}, Interval: storage.Interval{Start: 60000, End: 180000}, KnownAt: 200000, Source: "synthetic", Evidence: "fixture", Bands: []Band{{storage.Interval{Start: 60000, End: 120000}, "0.500"}, {storage.Interval{Start: 120000, End: 180000}, "1.0"}}}
	end, yes := int64(120000), true
	o := storage.Observation{Bar: hub.Bar{OpenAt: 60000, CloseAt: &end, Open: "10.000000000000002", High: "12", Low: "9", Close: "11", Volume: 10, Confirmed: &yes}, ReceivedAt: 120001, Revision: 1, CommitID: 7}
	return f, []storage.Observation{o}
}
func TestForwardExactAndVersioned(t *testing.T) {
	f, rows := fixture()
	now := time.UnixMilli(200000)
	v, err := ProjectForward(f, f.Raw, f.Interval, rows, now)
	if err != nil || len(v.Bars) != 1 || v.Dataset.Adjustment != "forward" || v.Dataset.Symbol != "AAPL.US" || !strings.HasPrefix(v.Dataset.Basis, "forward-factor-v1:") {
		t.Fatal(v, err)
	}
	b := v.Bars[0]
	if b.Bar.Open != "5.000000000000001" || b.Bar.High != "6" || b.Bar.Low != "4.5" || b.Bar.Close != "5.5" || b.Bar.Volume != 10 || b.Bar.Confirmed != nil || b.Raw.Bar.Open != rows[0].Bar.Open || !*b.Raw.Bar.Confirmed || b.KnownAt != f.KnownAt || b.Raw.CommitID != 7 {
		t.Fatal(b)
	}
	*b.Bar.CloseAt = 1
	*b.Raw.Bar.Confirmed = false
	if *rows[0].Bar.CloseAt != 120000 || !*rows[0].Bar.Confirmed || *b.Raw.Bar.CloseAt != 120000 || f.Bands[0].Factor != "0.500" {
		t.Fatal("mutable sharing")
	}
	f.Raw.Symbol = "AAPL.US"
	f.Bands[0].Factor = "00.50"
	w, err := ProjectForward(f, f.Raw, f.Interval, rows, now)
	if err != nil || w.Dataset != v.Dataset {
		t.Fatal(w, err)
	}
	f.Bands[0].Factor = "0.4"
	w, err = ProjectForward(f, f.Raw, f.Interval, rows, now)
	if err != nil || w.Dataset.Basis == v.Dataset.Basis || w.Bars[0].Bar.Close != "4.4" {
		t.Fatal(w, err)
	}
}
func TestForwardRejectsHindsightAndIncompleteFactors(t *testing.T) {
	f, rows := fixture()
	now := time.UnixMilli(f.KnownAt)
	if _, err := ProjectForward(f, f.Raw, f.Interval, rows, now.Add(-time.Millisecond)); !errors.Is(err, hub.ErrInvalid) {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		edit func(*FactorSet)
	}{{"gap", func(f *FactorSet) { f.Bands[1].Interval.Start++ }}, {"overlap", func(f *FactorSet) { f.Bands[1].Interval.Start-- }}, {"anchor", func(f *FactorSet) { f.Bands[1].Factor = "2" }}, {"future anchor", func(f *FactorSet) { f.KnownAt = 179999 }}, {"zero", func(f *FactorSet) { f.Bands[0].Factor = "00.00" }}, {"negative", func(f *FactorSet) { f.Bands[0].Factor = "-1" }}} {
		t.Run(tc.name, func(t *testing.T) {
			f, rows := fixture()
			tc.edit(&f)
			if _, err := ProjectForward(f, f.Raw, f.Interval, rows, now); !errors.Is(err, hub.ErrInvalid) {
				t.Fatal(err)
			}
		})
	}
	rows[0].ReceivedAt = f.KnownAt + 1
	if _, err := ProjectForward(f, f.Raw, f.Interval, rows, now); !errors.Is(err, hub.ErrInvalid) {
		t.Fatal(err)
	}
	f, rows = fixture()
	*rows[0].Bar.CloseAt = 120001
	if _, err := ProjectForward(f, f.Raw, f.Interval, rows, now); !errors.Is(err, hub.ErrUnsupported) {
		t.Fatal(err)
	}
	f, rows = fixture()
	f.Raw.Adjustment = "forward"
	if _, err := ProjectForward(f, f.Raw, f.Interval, rows, now); !errors.Is(err, hub.ErrUnsupported) {
		t.Fatal(err)
	}
	f, rows = fixture()
	other := f.Raw
	other.Scope = "other"
	if _, err := ProjectForward(f, other, f.Interval, rows, now); !errors.Is(err, hub.ErrInvalid) {
		t.Fatal(err)
	}
	f, _ = fixture()
	v, err := ProjectForward(f, f.Raw, f.Interval, nil, now)
	if err != nil || v.Bars == nil || len(v.Bars) != 0 {
		t.Fatal(v, err)
	}
}

func TestLongPeriodFactorNeedsWholeBarBoundary(t *testing.T) {
	for _, period := range []string{"1w", "1M"} {
		t.Run(period, func(t *testing.T) {
			f, rows := fixture()
			f.Raw.Period = period
			now := time.UnixMilli(f.KnownAt)
			if v, e := ProjectForward(f, f.Raw, f.Interval, rows, now); e != nil || len(v.Bars) != 1 || v.Bars[0].Bar.High != "6" {
				t.Fatal(v, e)
			}
			for _, kind := range []string{"missing", "cross", "unclosed", "overlap"} {
				f, rows = fixture()
				f.Raw.Period = period
				switch kind {
				case "missing":
					rows[0].Bar.CloseAt = nil
					rows[0].Bar.Confirmed = nil
				case "cross":
					*rows[0].Bar.CloseAt = 120001
				case "unclosed":
					rows[0].ReceivedAt = 119999
					rows[0].Bar.Confirmed = nil
				case "overlap":
					o := rows[0]
					o.Bar.OpenAt++
					o.Revision = 2
					rows = append(rows, o)
				}
				if _, e := ProjectForward(f, f.Raw, f.Interval, rows, now); !errors.Is(e, hub.ErrUnsupported) {
					t.Fatal(kind, e)
				}
			}
		})
	}
}
