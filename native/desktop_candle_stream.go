package native

import (
	"context"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

type DesktopCandleEvent = hub.DesktopCandleEvent

// DesktopCandleStream is the nonpersistent production display candidate.
// Supported scope is explicit; callers must handle unsupported or interrupted
// streams and must not combine them with an incompatible price basis.
func (e *Engine) DesktopCandleStream(ctx context.Context, q DesktopCandleQuery, consume func(DesktopCandleEvent) error) error {
	s, finish, err := e.borrow(ctx, false)
	if err != nil {
		return err
	}
	defer finish()
	return s.Quotes.DesktopCandleStream(ctx, q, consume)
}
