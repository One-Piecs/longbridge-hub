package marketcontract

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/calendar"
	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

var ErrCalendarUnavailable = errors.New("diagnostic calendar unavailable")
var ErrFactorRead = errors.New("factor read failed")

func Audit(ctx context.Context, r historysync.AuditReader, d storage.Dataset, i storage.Interval, version string, at time.Time) (historysync.CachedDayAudit, error) {
	if version == "" || len(version) > 128 {
		return historysync.CachedDayAudit{}, hub.ErrInvalid
	}
	if _, err := Range(i.Start, i.End, MaxSpanMS); err != nil {
		return historysync.CachedDayAudit{}, err
	}
	cal, err := calendar.BundledDiagnostic(d.Symbol, version)
	if errors.Is(err, calendar.ErrOutOfCoverage) {
		return historysync.CachedDayAudit{}, err
	}
	if err != nil {
		return historysync.CachedDayAudit{}, ErrCalendarUnavailable
	}
	return historysync.AuditCachedDay(ctx, r, d, i, cal, at)
}

type FactorReader interface {
	SelectRecord(context.Context, storage.Dataset, string, string, time.Time) (adjustment.Record, error)
}

// ValidateFactor checks the shared read policy before accessing a registry.
func ValidateFactor(d storage.Dataset, basis string) error {
	if _, err := d.Key(); err != nil {
		return err
	}
	if len(basis) > 128 || d.Adjustment != "none" || (d.Period != "1m" && d.Period != "1d" && d.Period != "1w" && d.Period != "1M") || (d.Session != "regular" && !(d.Session == "all" && d.Period == "1m" && strings.HasSuffix(d.Symbol, ".US"))) {
		return hub.ErrInvalid
	}
	return nil
}

// ReadFactor checks identity, causal availability, projection validity and
// serialization bounds identically for both facades. The wire digest is
// computed by the HTTP adapter over the returned canonical JSON bytes.
func ReadFactor(ctx context.Context, r FactorReader, d storage.Dataset, source, basis string, at time.Time) (adjustment.Record, []byte, error) {
	if err := ValidateFactor(d, basis); err != nil {
		return adjustment.Record{}, nil, err
	}
	if ctx == nil || r == nil || source == "" {
		return adjustment.Record{}, nil, hub.ErrInvalid
	}
	call, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	rec, err := r.SelectRecord(call, d, source, basis, at)
	if err != nil {
		return adjustment.Record{}, nil, err
	}
	if rec.Factors.Raw != d || rec.Factors.Source != source || (basis != "" && rec.Basis != basis) {
		return adjustment.Record{}, nil, ErrFactorRead
	}
	if _, err = rec.Project(d, rec.Factors.Interval, nil, at); err != nil {
		return adjustment.Record{}, nil, ErrFactorRead
	}
	raw, err := json.Marshal(rec)
	if err != nil || len(raw) > 1<<20 || call.Err() != nil {
		return adjustment.Record{}, nil, ErrFactorRead
	}
	return rec, raw, nil
}
