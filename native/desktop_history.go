package native

import (
	"context"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

type DesktopCandleQuery = hub.Query
type DesktopCandleSeries = hub.Series

// DesktopCandles is an explicitly requested, nonpersistent display query.
// It does not require historical retention permission and never writes
// raw observations, coverage or adjustment records to the history store.
func (e *Engine) DesktopCandles(ctx context.Context, q DesktopCandleQuery, endMS int64) (DesktopCandleSeries, error) {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return DesktopCandleSeries{}, err
	}
	defer finish()
	return s.Quotes.DesktopHistory(ctx, q, endMS)
}
