// Package calendar answers "is this market trading at this instant" from a
// versioned snapshot of provider data. It fails closed: a date outside the
// snapshot, a half day with unknown close times, or an overnight session with
// unverified trading-day ownership is Unknown, never guessed.
package calendar

import (
	"errors"
	"fmt"
	"sort"
	"time"
	_ "time/tzdata" // Windows has no system zoneinfo; embed it
)

type Market string

const (
	US Market = "US"
	HK Market = "HK"
	CN Market = "CN" // SSE and SZSE share one calendar
)

var ErrOutOfCoverage = errors.New("date outside calendar coverage")

type State string

const (
	Closed  State = "closed"
	Open    State = "open"
	Unknown State = "unknown"
)

// PeriodSpec is a local-time trading period [Begin,End). Times are "HH:MM".
// Session is one of pre, regular, post, overnight.
type PeriodSpec struct {
	Begin   string `json:"begin"`
	End     string `json:"end"`
	Session string `json:"session"`
}

// Snapshot is the serialized, versioned calendar input. Version records where
// the data came from. Days are "YYYY-MM-DD" in the market's local zone.
// TradeDays includes HalfDays. From and To bound the covered dates, inclusive.
type Snapshot struct {
	Version   string       `json:"version"`
	Market    Market       `json:"market"`
	Zone      string       `json:"zone"`
	From      string       `json:"from"`
	To        string       `json:"to"`
	TradeDays []string     `json:"trade_days"`
	HalfDays  []string     `json:"half_days"`
	Periods   []PeriodSpec `json:"periods"`
}

type period struct {
	begin, end int // minutes since local midnight
	session    string
}

type Calendar struct {
	snap     Snapshot
	loc      *time.Location
	from, to string
	trade    map[string]bool
	half     map[string]bool
	periods  []period
}

const dateLayout = "2006-01-02"

func parseClock(s string) (int, error) {
	t, err := time.Parse("15:04", s)
	if err != nil {
		return 0, fmt.Errorf("bad clock %q", s)
	}
	return t.Hour()*60 + t.Minute(), nil
}

func New(s Snapshot) (*Calendar, error) {
	if s.Version == "" {
		return nil, errors.New("calendar version required")
	}
	switch s.Market {
	case US, HK, CN:
	default:
		return nil, fmt.Errorf("unknown market %q", s.Market)
	}
	loc, err := time.LoadLocation(s.Zone)
	if err != nil {
		return nil, err
	}
	for _, d := range []string{s.From, s.To} {
		if _, err = time.Parse(dateLayout, d); err != nil {
			return nil, fmt.Errorf("bad date %q", d)
		}
	}
	if s.From > s.To {
		return nil, errors.New("from after to")
	}
	c := &Calendar{snap: s, loc: loc, from: s.From, to: s.To, trade: map[string]bool{}, half: map[string]bool{}}
	for _, d := range s.TradeDays {
		if _, err = time.Parse(dateLayout, d); err != nil || d < s.From || d > s.To {
			return nil, fmt.Errorf("trade day %q invalid or outside coverage", d)
		}
		c.trade[d] = true
	}
	for _, d := range s.HalfDays {
		if !c.trade[d] {
			return nil, fmt.Errorf("half day %q is not a trade day", d)
		}
		c.half[d] = true
	}
	if len(s.Periods) == 0 {
		return nil, errors.New("periods required")
	}
	for _, p := range s.Periods {
		switch p.Session {
		case "pre", "regular", "post", "overnight":
		default:
			return nil, fmt.Errorf("unknown session %q", p.Session)
		}
		b, e := 0, 0
		if b, err = parseClock(p.Begin); err != nil {
			return nil, err
		}
		if e, err = parseClock(p.End); err != nil {
			return nil, err
		}
		// A period that ends at or before it begins crosses midnight.
		// Its trading-day ownership is not provided, so it stays Unknown.
		c.periods = append(c.periods, period{b, e, p.Session})
	}
	sort.Slice(c.periods, func(i, j int) bool { return c.periods[i].begin < c.periods[j].begin })
	return c, nil
}

func (c *Calendar) Version() string { return c.snap.Version }
func (c *Calendar) Market() Market  { return c.snap.Market }

// Status describes one instant.
type Status struct {
	State   State  `json:"state"`
	Session string `json:"session,omitempty"`
	Reason  string `json:"reason"`
}

func (p period) crossesMidnight() bool { return p.end <= p.begin }

// At reports the market state at t. It returns ErrOutOfCoverage when the local
// date is outside the snapshot.
func (c *Calendar) At(t time.Time) (Status, error) {
	lt := t.In(c.loc)
	date := lt.Format(dateLayout)
	if date < c.from || date > c.to {
		return Status{State: Unknown, Reason: "outside coverage"}, ErrOutOfCoverage
	}
	minute := lt.Hour()*60 + lt.Minute()
	// Overnight periods that cross midnight make adjacent days ambiguous.
	for _, p := range c.periods {
		if p.crossesMidnight() && (minute >= p.begin || minute < p.end) {
			return Status{State: Unknown, Session: p.session, Reason: "overnight trading-day ownership not provided"}, nil
		}
	}
	if !c.trade[date] {
		return Status{State: Closed, Reason: "not a trading day"}, nil
	}
	first, last := c.periods[0].begin, 0
	for _, p := range c.periods {
		if !p.crossesMidnight() && p.end > last {
			last = p.end
		}
	}
	if c.half[date] && minute >= first && minute < last {
		return Status{State: Unknown, Reason: "half day: early close time not provided"}, nil
	}
	for _, p := range c.periods {
		if !p.crossesMidnight() && minute >= p.begin && minute < p.end {
			return Status{State: Open, Session: p.session, Reason: "inside session"}, nil
		}
	}
	return Status{State: Closed, Reason: "outside sessions"}, nil
}
