package native

import (
	"context"
	"github.com/One-Piecs/longbridge-hub/v3/internal/marketcontract"
)

type CompatQuery = marketcontract.CompatQuery
type CompatHistory = marketcontract.CompatHistory

// CompatDateHistory reads only the explicit raw regular cache-v3 subset.
// Count must be explicit (1..1000). No implicit provider request or offset
// mode, adjusted data, synthesized bars or false verification.
func (e *Engine) CompatDateHistory(ctx context.Context, q CompatQuery) (CompatHistory, error) {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return CompatHistory{}, err
	}
	defer finish()
	if s.HistoryService == nil {
		return CompatHistory{}, ErrUnsupported
	}
	return marketcontract.ReadCompatHistory(ctx, s.HistoryService, marketcontract.Identity{Source: e.opts.Source, Scope: e.opts.Scope, Basis: e.opts.Basis}, q)
}
