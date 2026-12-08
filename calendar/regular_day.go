package calendar

import "time"

// Window is a half-open regular-session interval in absolute time.
type Window struct{ Start, End time.Time }

// RegularDay describes the snapshot's declared regular sessions, not a promise
// that an instrument traded or that auctions are included in its candle feed.
type RegularDay struct {
	Date       string
	Start, End time.Time
	State      State
	Reason     string
	Windows    []Window
}

// RegularDayAt selects a local calendar date. Half days and ambiguous session
// layouts remain unknown. Overnight and extended sessions are excluded.
func (c *Calendar) RegularDayAt(t time.Time) RegularDay {
	lt := t.In(c.loc)
	start := time.Date(lt.Year(), lt.Month(), lt.Day(), 0, 0, 0, 0, c.loc)
	d := RegularDay{Date: start.Format(dateLayout), Start: start, End: start.AddDate(0, 0, 1), State: Unknown}
	zone := map[Market]string{US: "America/New_York", HK: "Asia/Hong_Kong", CN: "Asia/Shanghai"}[c.Market()]
	if c.loc.String() != zone {
		d.Reason = "market timezone mismatch"
		return d
	}
	if d.Date < c.from || d.Date > c.to {
		d.Reason = "outside calendar coverage"
		return d
	}
	if !c.trade[d.Date] {
		d.State = Closed
		d.Reason = "not a trading day"
		return d
	}
	if c.half[d.Date] {
		d.Reason = "half-day close unknown"
		return d
	}
	windows := []Window{}
	for _, p := range c.periods {
		if p.session != "regular" {
			continue
		}
		if p.crossesMidnight() {
			d.Reason = "ambiguous regular session"
			return d
		}
		local := func(m int) time.Time { return time.Date(lt.Year(), lt.Month(), lt.Day(), m/60, m%60, 0, 0, c.loc) }
		a, b := local(p.begin), local(p.end)
		if b.Sub(a) != time.Duration(p.end-p.begin)*time.Minute || (len(windows) > 0 && a.Before(windows[len(windows)-1].End)) {
			d.Reason = "ambiguous or overlapping regular sessions"
			return d
		}
		windows = append(windows, Window{a, b})
	}
	if len(windows) == 0 {
		d.Reason = "regular sessions unavailable"
		return d
	}
	d.State, d.Windows, d.Reason = Open, windows, "snapshot regular sessions"
	return d
}
