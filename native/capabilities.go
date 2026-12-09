package native

import (
	"context"
	"github.com/One-Piecs/longbridge-hub/v3/internal/marketcontract"
)

type DeploymentCapabilities = marketcontract.DeploymentCapabilities

// Capabilities is a detached, no-I/O description of the active session.
// Auth-required startup advertises no market routes. Route names distinguish
// direct callbacks from HTTP streaming and intentionally omit provider_kline.
// All certification flags remain false regardless of authorization state.
func (e *Engine) Capabilities(ctx context.Context) (DeploymentCapabilities, error) {
	s, finish, err := e.borrow(ctx, true)
	if err != nil {
		return DeploymentCapabilities{}, err
	}
	defer finish()
	return marketcontract.DescribeDeployment("native", s.State == "ok", s.HistoryService != nil, s.Factors != nil, e.opts.Basis), nil
}
