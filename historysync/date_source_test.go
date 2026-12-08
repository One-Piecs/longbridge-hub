package historysync

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

var dateDataset = storage.Dataset{Symbol: "US:AAPL", Period: "1d", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "test", Basis: "date-v1"}

func dateAt(t *testing.T, zone, value string) time.Time {
	t.Helper()
	loc, err := time.LoadLocation(zone)
	if err != nil {
		t.Fatal(err)
	}
	v, err := time.ParseInLocation("2006-01-02 15:04", value, loc)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func dateBar(at time.Time) storage.Observation {
	return storage.Observation{Bar: hub.Bar{OpenAt: at.UnixMilli(), Open: "10", High: "11", Low: "9", Close: "10", Volume: 1}, ReceivedAt: at.Add(24 * time.Hour).UnixMilli()}
}

func dateSource(t *testing.T, f DateFetch) *DateSource {
	t.Helper()
	s, err := NewDateSource(f, "test", "date-v1")
	if err != nil {
		t.Fatal(err)
	}
	s.now = func() time.Time { return time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC) }
	return s
}

func TestDateSourceWindowAcrossDST(t *testing.T) {
	zone := "America/New_York"
	start := dateAt(t, zone, "2026-03-07 12:00")
	end := dateAt(t, zone, "2026-03-09 00:00")
	s := dateSource(t, func(_ context.Context, d storage.Dataset, from, to time.Time) ([]storage.Observation, error) {
		if d.Symbol != "AAPL.US" || from.Format(time.RFC3339) != "2026-03-07T00:00:00-05:00" || to.Format(time.RFC3339) != "2026-03-08T00:00:00-05:00" {
			t.Fatalf("%+v %v %v", d, from, to)
		}
		return nil, nil
	})
	p, err := s.FetchPage(context.Background(), dateDataset, interval(start.UnixMilli(), end.Add(48*time.Hour).UnixMilli()), 2)
	if err != nil || p.Coverage.End != end.UnixMilli() || p.Coverage.Status != storage.CoverageUnknown || len(p.Bars) != 0 {
		t.Fatalf("%+v %v", p, err)
	}
}

func TestDateSourceSortAndClip(t *testing.T) {
	for _, tc := range []struct{ symbol, zone string }{{"700.HK", "Asia/Hong_Kong"}, {"600519.SH", "Asia/Shanghai"}, {"000001.SZ", "Asia/Shanghai"}} {
		t.Run(tc.symbol, func(t *testing.T) {
			d := dateDataset
			d.Symbol, d.Period = tc.symbol, "1m"
			start := dateAt(t, tc.zone, "2026-12-01 10:00")
			end := start.Add(2 * time.Minute)
			s := dateSource(t, func(_ context.Context, _ storage.Dataset, from, to time.Time) ([]storage.Observation, error) {
				if from.Location().String() != tc.zone || !from.Equal(to) || from.Hour() != 0 {
					t.Fatalf("dates %v %v", from, to)
				}
				return []storage.Observation{dateBar(end), dateBar(start.Add(time.Minute)), dateBar(start.Add(-time.Minute)), dateBar(start)}, nil
			})
			p, err := s.FetchPage(context.Background(), d, interval(start.UnixMilli(), end.UnixMilli()), 10)
			if err != nil || len(p.Bars) != 2 || p.Bars[0].Bar.OpenAt != start.UnixMilli() || p.Bars[1].Bar.OpenAt != start.Add(time.Minute).UnixMilli() || p.Coverage.Status != storage.CoverageUnknown {
				t.Fatalf("%+v %v", p, err)
			}
		})
	}
}

func TestDateSourceRejectsUnsafeRequestsAndResponses(t *testing.T) {
	start := dateAt(t, "America/New_York", "2026-12-01 00:00")
	want := interval(start.UnixMilli(), start.Add(24*time.Hour).UnixMilli())
	for name, change := range map[string]func(*storage.Dataset){"source": func(d *storage.Dataset) { d.Source = "other" }, "scope": func(d *storage.Dataset) { d.Scope = "other" }, "basis": func(d *storage.Dataset) { d.Basis = "other" }, "session": func(d *storage.Dataset) { d.Session = "all" }, "adjustment": func(d *storage.Dataset) { d.Adjustment = "forward" }, "period": func(d *storage.Dataset) { d.Period = "1w" }} {
		t.Run(name, func(t *testing.T) {
			d := dateDataset
			change(&d)
			s := dateSource(t, func(context.Context, storage.Dataset, time.Time, time.Time) ([]storage.Observation, error) {
				t.Fatal("unexpected fetch")
				return nil, nil
			})
			if _, err := s.FetchPage(context.Background(), d, want, 10); !errors.Is(err, hub.ErrUnsupported) {
				t.Fatal(err)
			}
		})
	}
	for name, rows := range map[string][]storage.Observation{
		"duplicate":           {dateBar(start), dateBar(start)},
		"outside":             {dateBar(start.Add(-time.Minute))},
		"oversize":            make([]storage.Observation, 11),
		"possible truncation": make([]storage.Observation, 1000),
	} {
		t.Run(name, func(t *testing.T) {
			s := dateSource(t, func(context.Context, storage.Dataset, time.Time, time.Time) ([]storage.Observation, error) {
				return rows, nil
			})
			limit := 10
			if name == "possible truncation" {
				limit = 1000
			}
			if _, err := s.FetchPage(context.Background(), dateDataset, want, limit); !errors.Is(err, ErrInvalidPage) {
				t.Fatal(err)
			}
		})
	}
}

func TestDateSourceCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := dateSource(t, func(context.Context, storage.Dataset, time.Time, time.Time) ([]storage.Observation, error) {
		cancel()
		return nil, nil
	})
	if _, err := s.FetchPage(ctx, dateDataset, interval(1000, 2000), 10); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
