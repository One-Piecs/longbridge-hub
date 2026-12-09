package native

import (
	"context"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

type TradeBatch = hub.TradeBatch
type BatchTrade = hub.BatchTrade

// DesktopTrades is a nonpersistent, authorized production transport seam.
// Unsupported providers fail explicitly. A successful SDK subscription does
// not establish trade completeness or authorize use as an execution feed.
func (e *Engine) DesktopTrades(ctx context.Context, symbol string, consume func(TradeBatch) error) error {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return err
	}
	defer finish()
	return s.Quotes.DesktopTrades(ctx, symbol, consume)
}
