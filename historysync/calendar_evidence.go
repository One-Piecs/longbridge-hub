package historysync

import (
	"fmt"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

// CalendarReport compares an elapsed, full local date against the declared
// regular-session grid. A match is diagnostic evidence, NOT verified coverage:
// provider label conventions, auctions, halts and no-trade minutes are separate.
type CalendarReport struct {
	DatasetKey            string  `json:"dataset_key"`
	CalendarVersion       string  `json:"calendar_version"`
	Date                  string  `json:"date"`
	Status                string  `json:"status"` // unknown, match, mismatch
	Reason                string  `json:"reason"`
	Expected              int     `json:"expected"`
	Observed              int     `json:"observed"`
	MissingStarts         []int64 `json:"missing_starts"` // UTC ms, minute grid only
	UnexpectedStarts      []int64 `json:"unexpected_starts"`
	SessionEndStarts      []int64 `json:"session_end_starts"` // unexpected labels exactly at a regular-session end
	OtherUnexpectedStarts []int64 `json:"other_unexpected_starts"`
}

// AssessCalendar does not mutate the page, synthesize bars or change Coverage.
// Only one complete elapsed local date and regular unadjusted 1m/1d are
// supported. Daily labels are compared by date/count, not exact open time.
func AssessCalendar(p Page, c *calendar.Calendar, asOf time.Time) (CalendarReport, error) {
	var r CalendarReport
	key, err := p.Dataset.Key()
	if err != nil {
		return r, err
	}
	if c == nil || p.Dataset.Source != "longbridge" || p.Dataset.Session != "regular" || p.Dataset.Adjustment != "none" || (p.Dataset.Period != "1m" && p.Dataset.Period != "1d") {
		return r, hub.ErrUnsupported
	}
	symbol, _ := hub.Normalize(p.Dataset.Symbol)
	market := calendar.CN
	if strings.HasSuffix(symbol, ".US") {
		market = calendar.US
	} else if strings.HasSuffix(symbol, ".HK") {
		market = calendar.HK
	}
	if market != c.Market() {
		return r, fmt.Errorf("%w: calendar market mismatch", hub.ErrInvalid)
	}
	if err = validatePage(p, key, p.Coverage.Interval, 1000); err != nil {
		return r, err
	}
	d := c.RegularDayAt(time.UnixMilli(p.Coverage.Start))
	r = CalendarReport{DatasetKey: key, CalendarVersion: c.Version(), Date: d.Date, Status: "unknown", Observed: len(p.Bars)}
	if p.Coverage.Start != d.Start.UnixMilli() || p.Coverage.End != d.End.UnixMilli() || asOf.Before(d.End) {
		r.Reason = "requires a full elapsed local date"
		return r, nil
	}
	for _, b := range p.Bars {
		if b.ReceivedAt > asOf.UnixMilli() || b.Bar.OpenAt > b.ReceivedAt {
			return r, fmt.Errorf("%w: observation not available at as_of", ErrInvalidPage)
		}
	}
	if d.State == calendar.Unknown {
		r.Reason = d.Reason
		return r, nil
	}
	r.Reason = "snapshot regular-session comparison only"
	if p.Dataset.Period == "1d" {
		if d.State == calendar.Open {
			r.Expected = 1
		}
		if r.Expected == r.Observed {
			r.Status = "match"
		} else {
			r.Status = "mismatch"
		}
		return r, nil
	}
	actual := make(map[int64]bool, len(p.Bars))
	for _, b := range p.Bars {
		actual[b.Bar.OpenAt] = true
	}
	expected := make(map[int64]bool)
	ends := make(map[int64]bool, len(d.Windows))
	for _, w := range d.Windows {
		ends[w.End.UnixMilli()] = true
		for at := w.Start; at.Before(w.End); at = at.Add(time.Minute) {
			ms := at.UnixMilli()
			expected[ms] = true
			if !actual[ms] {
				r.MissingStarts = append(r.MissingStarts, ms)
			}
		}
	}
	r.Expected = len(expected)
	for _, b := range p.Bars {
		if !expected[b.Bar.OpenAt] {
			r.UnexpectedStarts = append(r.UnexpectedStarts, b.Bar.OpenAt)
			if ends[b.Bar.OpenAt] {
				r.SessionEndStarts = append(r.SessionEndStarts, b.Bar.OpenAt)
			} else {
				r.OtherUnexpectedStarts = append(r.OtherUnexpectedStarts, b.Bar.OpenAt)
			}
		}
	}
	if len(r.MissingStarts) == 0 && len(r.UnexpectedStarts) == 0 {
		r.Status = "match"
	} else {
		r.Status = "mismatch"
	}
	return r, nil
}
