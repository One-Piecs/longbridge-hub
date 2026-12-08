package historysync

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

// DateFetch wraps the Longbridge date-range API. Both dates are inclusive and
// in the exchange's local timezone. Observations retain vendor timestamps.
type DateFetch func(context.Context, storage.Dataset, time.Time, time.Time) ([]storage.Observation, error)

// DateSource is the conservative Longbridge history adapter. It bounds each
// query by local dates, not returned bar counts, and never proves coverage.
type DateSource struct {
	fetch DateFetch
	scope string
	basis string
	now   func() time.Time
}

func NewDateSource(fetch DateFetch, scope, basis string) (*DateSource, error) {
	if fetch == nil || scope == "" || basis == "" || len(scope) > 128 || len(basis) > 128 {
		return nil, hub.ErrInvalid
	}
	return &DateSource{fetch: fetch, scope: scope, basis: basis, now: time.Now}, nil
}

func (s *DateSource) FetchPage(ctx context.Context, d storage.Dataset, want storage.Interval, limit int) (Page, error) {
	return s.fetchPage(ctx, d, want, limit, "none", false)
}

func (s *DateSource) fetchPage(ctx context.Context, d storage.Dataset, want storage.Interval, limit int, adjust string, whole bool) (Page, error) {
	if _, err := d.Key(); err != nil {
		return Page{}, err
	}
	if _, err := storage.MissingRanges(want, nil); err != nil || limit < 1 || limit > 1000 || want.End > s.now().UnixMilli() {
		return Page{}, hub.ErrInvalid
	}
	if d.Source != "longbridge" || d.Scope != s.scope || d.Basis != s.basis || d.Session != "regular" || d.Adjustment != adjust {
		return Page{}, hub.ErrUnsupported
	}
	var days int
	switch d.Period {
	case "1d":
		days = min(limit, 28)
	case "1m", "5m", "15m", "30m", "1h":
		days = 1
	default:
		return Page{}, hub.ErrUnsupported
	}
	d.Symbol, _ = hub.Normalize(d.Symbol) // validated by Key
	zone := "Asia/Shanghai"
	if strings.HasSuffix(d.Symbol, ".US") {
		zone = "America/New_York"
	} else if strings.HasSuffix(d.Symbol, ".HK") {
		zone = "Asia/Hong_Kong"
	}
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return Page{}, err
	}
	midnight := func(ms int64) time.Time {
		t := time.UnixMilli(ms).In(loc)
		return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, loc)
	}
	from := midnight(want.Start)
	end := min(want.End, from.AddDate(0, 0, days).UnixMilli())
	if whole && end != want.End {
		return Page{}, hub.ErrUnsupported
	}
	to := midnight(end - 1)
	if err = ctx.Err(); err != nil {
		return Page{}, err
	}
	rows, err := s.fetch(ctx, d, from, to)
	if err != nil {
		return Page{}, err
	}
	if err = ctx.Err(); err != nil {
		return Page{}, err
	}
	if len(rows) > limit || len(rows) >= 1000 {
		return Page{}, fmt.Errorf("%w: date response exceeds page capacity or may be truncated", ErrInvalidPage)
	}
	ordered := append([]storage.Observation(nil), rows...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Bar.OpenAt < ordered[j].Bar.OpenAt })
	bars := make([]storage.Observation, 0, len(ordered))
	dateEnd := to.AddDate(0, 0, 1).UnixMilli()
	for i, row := range ordered {
		at := row.Bar.OpenAt
		if row.Validate() != nil || at < from.UnixMilli() || at >= dateEnd || at > row.ReceivedAt || row.Bar.Confirmed != nil || row.Bar.CloseAt != nil || (i > 0 && ordered[i-1].Bar.OpenAt == at) {
			return Page{}, fmt.Errorf("%w: invalid date response row %d", ErrInvalidPage, i)
		}
		if at >= want.Start && at < end {
			bars = append(bars, row)
		}
	}
	return Page{
		Dataset: d,
		Coverage: storage.CoverageRange{
			Interval: storage.Interval{Start: want.Start, End: end},
			Status:   storage.CoverageUnknown,
			Evidence: fmt.Sprintf("longbridge by-date %s..%s %s; completeness unverified", from.Format("2006-01-02"), to.Format("2006-01-02"), zone),
		},
		Bars: bars,
	}, nil
}

var _ Source = (*DateSource)(nil)
