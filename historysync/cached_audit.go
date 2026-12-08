package historysync

import (
	"context"
	"errors"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

var ErrAuditTruncated = errors.New("cached day exceeds audit row bound")

// AuditReader provides a consistent current local view; it must not fetch upstream.
type AuditReader interface {
	View(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error)
}

// CachedDayAudit separates current persisted coverage from calendar diagnostics.
// AsOf is a sampling time, not a historical snapshot cursor or proof of availability.
type CachedDayAudit struct {
	Dataset  storage.Dataset         `json:"dataset"`
	Interval storage.Interval        `json:"interval"`
	AsOf     int64                   `json:"as_of"`
	Coverage []storage.CoverageRange `json:"coverage_ranges"`
	Missing  []storage.Interval      `json:"unverified_ranges"`
	Complete bool                    `json:"coverage_complete"`
	Calendar CalendarReport          `json:"calendar"`
}

// AuditCachedDay compares a whole elapsed local day of current cached bars to an
// explicitly supplied calendar. It neither upgrades evidence nor synthesizes bars.
// A paginated result is rejected; it cannot establish a diagnostic grid match.
func AuditCachedDay(ctx context.Context, reader AuditReader, d storage.Dataset, want storage.Interval, c *calendar.Calendar, asOf time.Time) (CachedDayAudit, error) {
	var out CachedDayAudit
	if reader == nil || c == nil {
		return out, hub.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	key, err := d.Key()
	if err != nil {
		return out, err
	}
	d.Symbol, _ = hub.Normalize(d.Symbol)
	p := Page{Dataset: d, Coverage: storage.CoverageRange{Interval: want, Status: storage.CoverageUnknown, Evidence: "current local view diagnostic only"}}
	if err = validatePage(p, key, want, 1000); err != nil {
		return out, err
	}
	day := c.RegularDayAt(time.UnixMilli(want.Start))
	if want.Start != day.Start.UnixMilli() || want.End != day.End.UnixMilli() || asOf.Before(day.End) {
		return out, hub.ErrInvalid
	}
	// Check market, period, adjustment and source before consulting storage.
	if _, err = AssessCalendar(p, c, asOf); err != nil {
		return out, err
	}
	v, err := reader.View(ctx, d, want, 1000)
	if err != nil {
		return out, err
	}
	if v.NextFrom != nil || len(v.Bars) > 1000 {
		return out, ErrAuditTruncated
	}
	if err = ctx.Err(); err != nil {
		return out, err
	}
	p.Bars = v.Bars
	report, err := AssessCalendar(p, c, asOf)
	if err != nil {
		return out, err
	}
	missing, err := storage.MissingRanges(want, v.Coverage)
	if err != nil {
		return out, err
	}
	return CachedDayAudit{Dataset: d, Interval: want, AsOf: asOf.UnixMilli(), Coverage: v.Coverage, Missing: missing, Complete: len(missing) == 0, Calendar: report}, nil
}
