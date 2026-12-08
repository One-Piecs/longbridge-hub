package calendar

import (
	"testing"
	"time"
)

func TestRegularDayConservativeLayout(t *testing.T) {
	base := Snapshot{Version: "synthetic", Market: US, Zone: "America/New_York", From: "2026-03-01", To: "2026-03-31", TradeDays: []string{"2026-03-08", "2026-03-09"}, Periods: []PeriodSpec{{"09:30", "16:00", "regular"}}}
	at := time.Date(2026, 3, 8, 15, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		change func(*Snapshot)
	}{
		{"wrong zone", func(s *Snapshot) { s.Zone = "UTC" }},
		{"no regular", func(s *Snapshot) { s.Periods = []PeriodSpec{{"04:00", "09:30", "pre"}} }},
		{"overlap", func(s *Snapshot) {
			s.Periods = []PeriodSpec{{"09:30", "12:00", "regular"}, {"11:00", "16:00", "regular"}}
		}},
		{"cross midnight", func(s *Snapshot) { s.Periods = []PeriodSpec{{"20:00", "04:00", "regular"}} }},
		{"cross DST", func(s *Snapshot) { s.Periods = []PeriodSpec{{"01:00", "04:00", "regular"}} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := base
			tc.change(&s)
			c, e := New(s)
			if e != nil {
				t.Fatal(e)
			}
			d := c.RegularDayAt(at)
			if d.State != Unknown || len(d.Windows) != 0 {
				t.Fatalf("%+v", d)
			}
		})
	}
	c, e := New(base)
	if e != nil {
		t.Fatal(e)
	}
	d := c.RegularDayAt(at)
	if d.State != Open || d.End.Sub(d.Start) != 23*time.Hour || len(d.Windows) != 1 || d.Windows[0].End.Sub(d.Windows[0].Start) != 390*time.Minute {
		t.Fatalf("%+v", d)
	}
}
