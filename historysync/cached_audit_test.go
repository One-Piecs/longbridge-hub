package historysync

import (
	"context"
	"errors"
	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"testing"
)

type auditFixture func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error)

func (f auditFixture) View(ctx context.Context, d storage.Dataset, i storage.Interval, n int) (storage.CacheView, error) {
	return f(ctx, d, i, n)
}
func TestCachedAuditSeparatesCalendarAndCoverage(t *testing.T) {
	c := evidenceCalendar(t, calendar.US, "America/New_York", []calendar.PeriodSpec{regular("09:30", "16:00")})
	p := evidencePage(t, c, "AAPL.US", "America/New_York", "2026-12-01")
	v := storage.CacheView{Bars: p.Bars, Coverage: []storage.CoverageRange{p.Coverage}}
	reads := 0
	r := auditFixture(func(_ context.Context, d storage.Dataset, i storage.Interval, n int) (storage.CacheView, error) {
		reads++
		if d.Symbol != "AAPL.US" || i != p.Coverage.Interval || n != 1000 {
			t.Fatal(d, i, n)
		}
		return v, nil
	})
	d := p.Dataset
	d.Symbol = "US:AAPL"
	a, e := AuditCachedDay(context.Background(), r, d, p.Coverage.Interval, c, evidenceNow)
	if e != nil || a.Complete || a.Calendar.Status != "match" || a.Calendar.Observed != 390 || len(a.Missing) != 1 || reads != 1 || a.Coverage[0].Status != storage.CoverageUnknown {
		t.Fatal(a, e, reads)
	}
	v.Bars = v.Bars[1:]
	a, e = AuditCachedDay(context.Background(), r, d, p.Coverage.Interval, c, evidenceNow)
	if e != nil || a.Complete || a.Calendar.Status != "mismatch" || len(a.Calendar.MissingStarts) != 1 {
		t.Fatal(a, e)
	}
	next := int64(1)
	v.NextFrom = &next
	if _, e = AuditCachedDay(context.Background(), r, d, p.Coverage.Interval, c, evidenceNow); !errors.Is(e, ErrAuditTruncated) {
		t.Fatal(e)
	}
	bad := d
	bad.Period = "5m"
	if _, e = AuditCachedDay(context.Background(), r, bad, p.Coverage.Interval, c, evidenceNow); !errors.Is(e, hub.ErrUnsupported) {
		t.Fatal(e)
	}
	i := p.Coverage.Interval
	i.End--
	if _, e = AuditCachedDay(context.Background(), r, d, i, c, evidenceNow); !errors.Is(e, hub.ErrInvalid) {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, e = AuditCachedDay(ctx, r, d, p.Coverage.Interval, c, evidenceNow); !errors.Is(e, context.Canceled) || reads != 3 {
		t.Fatal(e, reads)
	}
}
func TestCachedAuditClosedDayDoesNotInventCoverage(t *testing.T) {
	c := evidenceCalendar(t, calendar.US, "America/New_York", []calendar.PeriodSpec{regular("09:30", "16:00")})
	p := evidencePage(t, c, "AAPL.US", "America/New_York", "2026-12-02")
	r := auditFixture(func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		return storage.CacheView{}, nil
	})
	a, e := AuditCachedDay(context.Background(), r, p.Dataset, p.Coverage.Interval, c, evidenceNow)
	if e != nil || a.Complete || len(a.Missing) != 1 || a.Calendar.Expected != 0 || a.Calendar.Status != "match" {
		t.Fatal(a, e)
	}
}
