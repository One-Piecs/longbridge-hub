package calendar

import (
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"
)

// Fixtures in testdata are provider snapshots fetched with TestLiveCalendarSnapshot.
func load(t *testing.T, name string) *Calendar {
	t.Helper()
	b, err := os.ReadFile("testdata/" + name + "-2026.json")
	if err != nil {
		t.Fatal(err)
	}
	var s Snapshot
	if err = json.Unmarshal(b, &s); err != nil {
		t.Fatal(err)
	}
	c, err := New(s)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func at(t *testing.T, zone, ts string) time.Time {
	t.Helper()
	loc, err := time.LoadLocation(zone)
	if err != nil {
		t.Fatal(err)
	}
	v, err := time.ParseInLocation("2006-01-02 15:04", ts, loc)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

type tc struct {
	name  string
	zone  string
	local string
	state State
	sess  string
}

func run(t *testing.T, c *Calendar, cases []tc) {
	t.Helper()
	for _, x := range cases {
		got, err := c.At(at(t, x.zone, x.local))
		if err != nil {
			t.Fatalf("%s: %v", x.name, err)
		}
		if got.State != x.state || got.Session != x.sess {
			t.Errorf("%s: got %+v, want %s/%s", x.name, got, x.state, x.sess)
		}
	}
}

func TestUSSessionsHolidaysAndHalfDays(t *testing.T) {
	c := load(t, "US")
	run(t, c, []tc{
		{"regular open", "America/New_York", "2026-12-08 10:00", Open, "regular"},
		{"open boundary inclusive", "America/New_York", "2026-12-08 09:30", Open, "regular"},
		{"close boundary exclusive is post", "America/New_York", "2026-12-08 16:00", Open, "post"},
		{"pre", "America/New_York", "2026-12-08 04:00", Open, "pre"},
		{"before pre", "America/New_York", "2026-12-08 03:59", Closed, ""},
		{"after post", "America/New_York", "2026-12-08 20:00", Closed, ""},
		{"saturday", "America/New_York", "2026-12-12 11:00", Closed, ""},
		{"christmas", "America/New_York", "2026-12-25 11:00", Closed, ""},
		{"thanksgiving", "America/New_York", "2026-11-26 11:00", Closed, ""},
		{"independence day observed", "America/New_York", "2026-07-03 11:00", Closed, ""},
		{"half day inside sessions is unknown", "America/New_York", "2026-11-27 13:30", Unknown, ""},
		{"half day before pre is closed", "America/New_York", "2026-11-27 03:00", Closed, ""},
		{"christmas eve half day", "America/New_York", "2026-12-24 15:00", Unknown, ""},
	})
}

// The same UTC clock time maps to different local times across a DST change.
func TestUSDaylightSavingTransitions(t *testing.T) {
	c := load(t, "US")
	check := func(utc string, state State, sess string) {
		t.Helper()
		ts, err := time.Parse(time.RFC3339, utc)
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.At(ts)
		if err != nil || got.State != state || got.Session != sess {
			t.Errorf("%s: %+v %v, want %s/%s", utc, got, err, state, sess)
		}
	}
	check("2026-03-06T13:30:00Z", Open, "pre")     // Fri, EST: 08:30
	check("2026-03-06T14:30:00Z", Open, "regular") // Fri, EST: 09:30
	check("2026-03-09T13:29:00Z", Open, "pre")     // Mon, EDT: 09:29
	check("2026-03-09T13:30:00Z", Open, "regular") // Mon, EDT: 09:30
	check("2026-10-30T13:30:00Z", Open, "regular") // Fri, EDT: 09:30
	check("2026-11-02T14:29:00Z", Open, "pre")     // Mon, EST: 09:29
	check("2026-11-02T14:30:00Z", Open, "regular") // Mon, EST: 09:30
}

func TestHKLunchBreakAndHalfDays(t *testing.T) {
	c := load(t, "HK")
	run(t, c, []tc{
		{"morning", "Asia/Hong_Kong", "2026-12-08 10:00", Open, "regular"},
		{"lunch start is closed", "Asia/Hong_Kong", "2026-12-08 12:00", Closed, ""},
		{"lunch", "Asia/Hong_Kong", "2026-12-08 12:30", Closed, ""},
		{"afternoon", "Asia/Hong_Kong", "2026-12-08 13:00", Open, "regular"},
		{"after close", "Asia/Hong_Kong", "2026-12-08 16:00", Closed, ""},
		{"christmas day", "Asia/Hong_Kong", "2026-12-25 10:00", Closed, ""},
		{"christmas eve half day", "Asia/Hong_Kong", "2026-12-24 10:00", Unknown, ""},
	})
}

func TestCNLunchBreakAndGoldenWeek(t *testing.T) {
	c := load(t, "CN")
	run(t, c, []tc{
		{"morning", "Asia/Shanghai", "2026-12-08 10:00", Open, "regular"},
		{"lunch", "Asia/Shanghai", "2026-12-08 12:00", Closed, ""},
		{"afternoon", "Asia/Shanghai", "2026-12-08 13:00", Open, "regular"},
		{"national day", "Asia/Shanghai", "2026-10-01 10:00", Closed, ""},
	})
}

func TestOutOfCoverageFailsClosed(t *testing.T) {
	c := load(t, "US")
	for _, ts := range []string{"2025-12-31 11:00", "2027-01-04 11:00"} {
		got, err := c.At(at(t, "America/New_York", ts))
		if !errors.Is(err, ErrOutOfCoverage) || got.State != Unknown {
			t.Errorf("%s: %+v %v", ts, got, err)
		}
	}
}

func TestOvernightSessionIsUnknownNotGuessed(t *testing.T) {
	c, err := New(Snapshot{Version: "t", Market: US, Zone: "America/New_York", From: "2026-12-01", To: "2026-12-31",
		TradeDays: []string{"2026-12-08", "2026-12-09"},
		Periods:   []PeriodSpec{{"09:30", "16:00", "regular"}, {"20:00", "04:00", "overnight"}}})
	if err != nil {
		t.Fatal(err)
	}
	run(t, c, []tc{
		{"overnight evening", "America/New_York", "2026-12-08 21:00", Unknown, "overnight"},
		{"overnight early morning", "America/New_York", "2026-12-09 01:00", Unknown, "overnight"},
		{"regular still known", "America/New_York", "2026-12-08 10:00", Open, "regular"},
	})
}

func TestNewRejectsInvalidSnapshots(t *testing.T) {
	good := func() Snapshot {
		return Snapshot{Version: "t", Market: HK, Zone: "Asia/Hong_Kong", From: "2026-01-01", To: "2026-12-31",
			TradeDays: []string{"2026-12-08"}, Periods: []PeriodSpec{{"09:30", "16:00", "regular"}}}
	}
	if _, err := New(good()); err != nil {
		t.Fatal(err)
	}
	mut := map[string]func(*Snapshot){
		"no version":        func(s *Snapshot) { s.Version = "" },
		"unknown market":    func(s *Snapshot) { s.Market = "JP" },
		"bad zone":          func(s *Snapshot) { s.Zone = "Mars/Base" },
		"bad date":          func(s *Snapshot) { s.From = "2026-13-01" },
		"from after to":     func(s *Snapshot) { s.From, s.To = "2026-12-31", "2026-01-01" },
		"trade day outside": func(s *Snapshot) { s.TradeDays = []string{"2027-01-04"} },
		"half not trade":    func(s *Snapshot) { s.HalfDays = []string{"2026-12-24"} },
		"no periods":        func(s *Snapshot) { s.Periods = nil },
		"bad session":       func(s *Snapshot) { s.Periods[0].Session = "lunch" },
		"bad clock":         func(s *Snapshot) { s.Periods[0].Begin = "25:00" },
	}
	for name, f := range mut {
		s := good()
		f(&s)
		if _, err := New(s); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestFixturesRecordProvenance(t *testing.T) {
	for _, m := range []string{"US", "HK", "CN"} {
		if c := load(t, m); c.Version() == "" || string(c.Market()) != m {
			t.Errorf("%s: %q %q", m, c.Version(), c.Market())
		}
	}
}
