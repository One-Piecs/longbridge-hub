package native

import (
	"context"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historysync"
	"github.com/One-Piecs/longbridge-hub/v3/internal/marketcontract"
)

type HistoryAudit = historysync.CachedDayAudit

// AuditHistory compares a whole elapsed exchange-local day to an explicit
// bundled diagnostic calendar. It never changes coverage or requests data.
func (e *Engine) AuditHistory(ctx context.Context, q HistoryQuery, calendarVersion string) (HistoryAudit, error) {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return HistoryAudit{}, err
	}
	defer finish()
	if s.HistoryService == nil {
		return HistoryAudit{}, ErrUnsupported
	}
	d, i, err := e.dataset(q)
	if err != nil {
		return HistoryAudit{}, err
	}
	return marketcontract.Audit(ctx, s.HistoryService, d, i, calendarVersion, time.Now())
}
