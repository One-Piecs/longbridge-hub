package historysync

import (
	"errors"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func evidenceCalendar(t *testing.T, market calendar.Market, zone string, periods []calendar.PeriodSpec) *calendar.Calendar {
	t.Helper()
	c, err := calendar.New(calendar.Snapshot{Version: "synthetic-v1", Market: market, Zone: zone, From: "2026-01-01", To: "2026-12-31", TradeDays: []string{"2026-03-06", "2026-03-09", "2026-12-01", "2026-12-24"}, HalfDays: []string{"2026-12-24"}, Periods: periods})
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func regular(begin, end string) calendar.PeriodSpec {
	return calendar.PeriodSpec{Begin: begin, End: end, Session: "regular"}
}
func evidencePage(t *testing.T, c *calendar.Calendar, symbol, zone, date string) Page {
	t.Helper()
	start := dateAt(t, zone, date+" 00:00")
	d := dateDataset
	d.Symbol = symbol
	d.Period = "1m"
	p := page(d, interval(start.UnixMilli(), start.AddDate(0, 0, 1).UnixMilli()), storage.CoverageUnknown)
	for _, w := range c.RegularDayAt(start).Windows {
		for at := w.Start; at.Before(w.End); at = at.Add(time.Minute) {
			p.Bars = append(p.Bars, dateBar(at))
		}
	}
	return p
}

var evidenceNow = time.Date(2027, 1, 3, 0, 0, 0, 0, time.UTC)

func TestCalendarEvidenceExactGridAndEqualCountMismatch(t *testing.T) {
	c := evidenceCalendar(t, calendar.HK, "Asia/Hong_Kong", []calendar.PeriodSpec{regular("09:30", "12:00"), regular("13:00", "16:00")})
	p := evidencePage(t, c, "700.HK", "Asia/Hong_Kong", "2026-12-01")
	r, err := AssessCalendar(p, c, evidenceNow)
	if err != nil || r.Status != "match" || r.Expected != 330 || r.Observed != 330 {
		t.Fatalf("%+v %v", r, err)
	}
	removed := p.Bars[0].Bar.OpenAt
	p.Bars = p.Bars[1:]
	extra := dateAt(t, "Asia/Hong_Kong", "2026-12-01 16:00")
	p.Bars = append(p.Bars, dateBar(extra))
	r, err = AssessCalendar(p, c, evidenceNow)
	if err != nil || r.Status != "mismatch" || r.Observed != 330 || len(r.MissingStarts) != 1 || r.MissingStarts[0] != removed || len(r.UnexpectedStarts) != 1 || r.UnexpectedStarts[0] != extra.UnixMilli() || p.Coverage.Status != storage.CoverageUnknown {
		t.Fatalf("%+v %v", r, err)
	}
}
func TestCalendarEvidenceCNAuctionAndUSDST(t *testing.T) {
	cn := evidenceCalendar(t, calendar.CN, "Asia/Shanghai", []calendar.PeriodSpec{regular("09:30", "11:30"), regular("13:00", "14:57")})
	p := evidencePage(t, cn, "600519.SH", "Asia/Shanghai", "2026-12-01")
	p.Bars = append(p.Bars, dateBar(dateAt(t, "Asia/Shanghai", "2026-12-01 14:57")), dateBar(dateAt(t, "Asia/Shanghai", "2026-12-01 14:59")))
	r, err := AssessCalendar(p, cn, evidenceNow)
	if err != nil || r.Status != "mismatch" || r.Expected != 237 || r.Observed != 239 || len(r.UnexpectedStarts) != 2 {
		t.Fatalf("%+v %v", r, err)
	}
	us := evidenceCalendar(t, calendar.US, "America/New_York", []calendar.PeriodSpec{regular("09:30", "16:00")})
	for _, day := range []string{"2026-03-06", "2026-03-09"} {
		p = evidencePage(t, us, "AAPL.US", "America/New_York", day)
		r, err = AssessCalendar(p, us, evidenceNow)
		if err != nil || r.Status != "match" || r.Expected != 390 {
			t.Fatalf("%+v %v", r, err)
		}
	}
}
func TestCalendarEvidenceUnknownAndClosed(t *testing.T) {
	c := evidenceCalendar(t, calendar.US, "America/New_York", []calendar.PeriodSpec{regular("09:30", "16:00")})
	for _, day := range []string{"2026-12-24", "2027-01-01"} {
		p := evidencePage(t, c, "AAPL.US", "America/New_York", day)
		r, err := AssessCalendar(p, c, evidenceNow)
		if err != nil || r.Status != "unknown" {
			t.Fatalf("%+v %v", r, err)
		}
	}
	p := evidencePage(t, c, "AAPL.US", "America/New_York", "2026-12-02")
	r, err := AssessCalendar(p, c, evidenceNow)
	if err != nil || r.Status != "match" || r.Expected != 0 || p.Coverage.Status != storage.CoverageUnknown {
		t.Fatalf("%+v %v", r, err)
	}
	p.Coverage.End--
	r, err = AssessCalendar(p, c, evidenceNow)
	if err != nil || r.Status != "unknown" {
		t.Fatalf("%+v %v", r, err)
	}
	p.Dataset.Symbol = "700.HK"
	if _, err = AssessCalendar(p, c, evidenceNow); !errors.Is(err, hub.ErrInvalid) {
		t.Fatal(err)
	}
}
func TestCalendarEvidenceDailyDateOnly(t *testing.T) {
	c := evidenceCalendar(t, calendar.US, "America/New_York", []calendar.PeriodSpec{regular("09:30", "16:00")})
	p := evidencePage(t, c, "AAPL.US", "America/New_York", "2026-12-01")
	p.Dataset.Period = "1d"
	p.Bars = p.Bars[:1]
	r, err := AssessCalendar(p, c, evidenceNow)
	if err != nil || r.Expected != 1 || r.Status != "match" || p.Coverage.Status != storage.CoverageUnknown {
		t.Fatalf("%+v %v", r, err)
	}
	p.Bars = nil
	r, err = AssessCalendar(p, c, evidenceNow)
	if err != nil || r.Status != "mismatch" {
		t.Fatalf("%+v %v", r, err)
	}
}

// Reconstruct only the label pattern reported by the user, with synthetic OHLCV.
// Labels at session ends are diagnostic classifications, not auction proofs.
func TestCalendarEvidenceObservedLabelPattern(t *testing.T) {
	for _, tc := range []struct {
		market                    calendar.Market
		zone, symbol              string
		periods                   []calendar.PeriodSpec
		missing, extra            []string
		observed, boundary, other int
	}{
		{calendar.HK, "Asia/Hong_Kong", "700.HK", []calendar.PeriodSpec{regular("09:30", "12:00"), regular("13:00", "16:00")}, nil, []string{"16:00"}, 331, 1, 0},
		{calendar.CN, "Asia/Shanghai", "600519.SH", []calendar.PeriodSpec{regular("09:30", "11:30"), regular("13:00", "14:57")}, []string{"11:00", "14:30"}, []string{"14:57", "14:58", "14:59", "15:00"}, 239, 1, 3},
	} {
		t.Run(tc.symbol, func(t *testing.T) {
			c := evidenceCalendar(t, tc.market, tc.zone, tc.periods)
			p := evidencePage(t, c, tc.symbol, tc.zone, "2026-12-01")
			missing := map[int64]bool{}
			for _, label := range tc.missing {
				missing[dateAt(t, tc.zone, "2026-12-01 "+label).UnixMilli()] = true
			}
			bars := p.Bars[:0]
			for _, b := range p.Bars {
				if !missing[b.Bar.OpenAt] {
					bars = append(bars, b)
				}
			}
			p.Bars = bars
			for _, label := range tc.extra {
				p.Bars = append(p.Bars, dateBar(dateAt(t, tc.zone, "2026-12-01 "+label)))
			}
			r, err := AssessCalendar(p, c, evidenceNow)
			if err != nil || r.Status != "mismatch" || r.Observed != tc.observed || len(r.MissingStarts) != len(tc.missing) || len(r.UnexpectedStarts) != len(tc.extra) || len(r.SessionEndStarts) != tc.boundary || len(r.OtherUnexpectedStarts) != tc.other || p.Coverage.Status != storage.CoverageUnknown {
				t.Fatalf("%+v %v", r, err)
			}
		})
	}
}
