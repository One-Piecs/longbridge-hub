//go:build hub_native_sdk

package longbridge

import (
	"context"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/longbridge/openapi-go"
)

func (p *Provider) DesktopCandleMetadata(ctx context.Context, symbol string) (hub.DesktopCandleMetadata, error) {
	if p.trades == nil {
		return hub.DesktopCandleMetadata{}, hub.ErrUnsupported
	}
	board, err := p.q.HubSecurityBoard(ctx, symbol)
	if err != nil {
		return hub.DesktopCandleMetadata{}, ClassifyPermissionProbeError(err)
	}
	market, zone := "US", "America/New_York"
	switch {
	case strings.HasSuffix(symbol, ".US"):
	case strings.HasSuffix(symbol, ".HK"):
		market, zone = "HK", "Asia/Hong_Kong"
	case strings.HasSuffix(symbol, ".SH"), strings.HasSuffix(symbol, ".SZ"):
		market, zone = "CN", "Asia/Shanghai"
	default:
		return hub.DesktopCandleMetadata{}, hub.ErrUnsupported
	}
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return hub.DesktopCandleMetadata{}, err
	}
	today := time.Now().In(loc)
	from, to := today.AddDate(0, 0, -7), today.AddDate(0, 0, 7)
	snap, err := p.CalendarSnapshot(ctx, openapi.Market(market), zone, from, to)
	if err != nil {
		return hub.DesktopCandleMetadata{}, err
	}
	return hub.DesktopCandleMetadata{
		Board: board, From: snap.From, To: snap.To,
		TradeDays: snap.TradeDays, HalfDays: snap.HalfDays,
		FetchedAt: time.Now(),
	}, nil
}

var _ hub.DesktopCandleMetadataProvider = (*Provider)(nil)

func (p *Provider) DesktopQuoteEpoch(ctx context.Context) (<-chan struct{}, error) {
	return p.q.HubTradeEpoch(ctx)
}
