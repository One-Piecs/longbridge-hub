package native

import (
	"context"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/adjustment"
	"github.com/One-Piecs/longbridge-hub/v3/internal/marketcontract"
)

type FactorRecord = adjustment.Record

// Factors reads one registered snapshot for the owner-configured source.
// Empty basis chooses the latest record known locally by asOf; zero asOf
// uses the current time. This does not establish corporate-action authority
// or coverage of a caller's desired bar interval. No writes or provider I/O.
func (e *Engine) Factors(ctx context.Context, q HistoryDataset, basis string, asOf time.Time) (FactorRecord, error) {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return FactorRecord{}, err
	}
	defer finish()
	if s.Factors == nil {
		return FactorRecord{}, ErrUnsupported
	}
	d, err := e.series(q)
	if err != nil {
		return FactorRecord{}, err
	}
	if asOf.IsZero() {
		asOf = time.Now()
	}
	rec, _, err := marketcontract.ReadFactor(ctx, s.Factors, d, e.opts.HistoryOptions.FactorSource, basis, asOf)
	return rec, err
}
