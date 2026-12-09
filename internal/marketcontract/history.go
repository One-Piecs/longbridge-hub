// Package marketcontract defines transport-independent request policy.
// It does not authorize a caller, own a provider or access storage directly.
package marketcontract

import (
	"context"
	"errors"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

const MaxSpanMS = int64(31 * 24 * time.Hour / time.Millisecond)
const MaxDailySnapshotSpanMS = int64(730 * 24 * time.Hour / time.Millisecond)

type Identity struct{ Source, Scope, Basis string }

func (i Identity) Dataset(symbol, period, session, adjustment string) (storage.Dataset, error) {
	d := storage.Dataset{Symbol: symbol, Period: period, Session: session, Adjustment: adjustment, Source: i.Source, Scope: i.Scope, Basis: i.Basis}
	if _, err := d.Key(); err != nil {
		return d, err
	}
	d.Symbol, _ = hub.Normalize(d.Symbol)
	return d, nil
}

func Range(from, to, span int64) (storage.Interval, error) {
	if from < 0 || to <= from || to-from > span {
		return storage.Interval{}, hub.ErrInvalid
	}
	return storage.Interval{Start: from, End: to}, nil
}
func SnapshotSpan(period, session, adjustment string) int64 {
	if session == "regular" && adjustment == "none" && (period == "1d" || period == "1w" || period == "1M") {
		return MaxDailySnapshotSpanMS
	}
	return MaxSpanMS
}

type CoverageReader interface {
	Coverage(context.Context, storage.Dataset, storage.Interval) ([]storage.CoverageRange, error)
}

type SyncPlan struct {
	Dataset        storage.Dataset    `json:"dataset"`
	Interval       storage.Interval   `json:"interval"`
	AsOf           int64              `json:"as_of"`
	MaxAgeSeconds  int64              `json:"max_age_seconds"`
	Unverified     []storage.Interval `json:"unverified_ranges"`
	RefreshPending []storage.Interval `json:"refresh_pending_ranges"`
	Complete       bool               `json:"coverage_complete"`
}

var ErrPlanUnavailable = errors.New("coverage plan unavailable")

// ValidatePlan applies the cache-only planning contract, not provider admission.
func ValidatePlan(d storage.Dataset, i storage.Interval, age int64, at time.Time) error {
	if _, err := d.Key(); err != nil {
		return err
	}
	if _, err := Range(i.Start, i.End, MaxSpanMS); err != nil {
		return err
	}
	if age < 0 || age > 86400 || i.End > at.UnixMilli() || d.Session != "regular" || d.Adjustment != "none" || (d.Period != "1m" && d.Period != "1d") {
		return hub.ErrInvalid
	}
	return nil
}

// Plan samples current coverage and never reserves requests or fills gaps.
func Plan(ctx context.Context, r CoverageReader, d storage.Dataset, i storage.Interval, age int64, at time.Time) (SyncPlan, error) {
	if err := ValidatePlan(d, i, age, at); err != nil {
		return SyncPlan{}, err
	}
	if ctx == nil || r == nil {
		return SyncPlan{}, hub.ErrInvalid
	}
	call, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ranges, err := r.Coverage(call, d, i)
	if err != nil || len(ranges) > 10000 {
		return SyncPlan{}, ErrPlanUnavailable
	}
	missing, err := storage.MissingRanges(i, ranges)
	if err != nil {
		return SyncPlan{}, ErrPlanUnavailable
	}
	pending, err := storage.RefreshRanges(i, ranges, at, time.Duration(age)*time.Second)
	if err != nil || call.Err() != nil {
		return SyncPlan{}, ErrPlanUnavailable
	}
	return SyncPlan{d, i, at.UnixMilli(), age, missing, pending, len(missing) == 0}, nil
}
