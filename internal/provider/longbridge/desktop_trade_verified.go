//go:build hub_native_sdk

package longbridge

import (
	"context"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
)

func bindDesktopTrades(p *Provider) {
	p.trades = newTradeDispatcher(p.q)
	p.q.OnTrade(p.trades.push)
}

func (p *Provider) StreamDesktopTrades(ctx context.Context, symbol string, consume func(hub.TradeBatch) error) error {
	if p.trades == nil {
		return hub.ErrUnsupported
	}
	return p.trades.fanout.stream(ctx, symbol, consume)
}

var _ hub.DesktopTradeProvider = (*Provider)(nil)
