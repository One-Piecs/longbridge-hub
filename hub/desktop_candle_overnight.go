package hub

import (
	"fmt"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/internal/candleagg"
)

// The desktop adapter recognizes unsupported live delivery and replaces
// the whole chart with provider history, preserving the adjustment basis.
var ErrDesktopOvernightIdle = fmt.Errorf("%w: overnight trade delivery idle", ErrUnsupported)

func (s *desktopCandleState) overnightActive(now time.Time) bool {
	if s.q.Session != "all" || s.market() != candleagg.MarketUS {
		return false
	}
	if _, ok := s.agg.Bucket(s.market(), s.board, candleagg.TradeSessionOvernight, s.period(), now.Unix()); !ok {
		return false
	}
	return s.agg.CalendarSkipReason(s.market(), candleagg.TradeSessionOvernight, now, now) == ""
}
