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
	if p.trades == nil || !strings.HasSuffix(symbol, ".US") {
		return hub.DesktopCandleMetadata{}, hub.ErrUnsupported
	}
	board, err := p.q.HubSecurityBoard(ctx, symbol)
	if err != nil {
		return hub.DesktopCandleMetadata{}, ClassifyPermissionProbeError(err)
	}
	// The first production stream is deliberately restricted to USMain
	// trade-driven minute bars. Index/option and extended paths follow.
	if board != "USMain" && board != "1" {
		return hub.DesktopCandleMetadata{}, hub.ErrUnsupported
	}
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		return hub.DesktopCandleMetadata{}, err
	}
	today := time.Now().In(loc)
	from, to := today.AddDate(0, 0, -7), today.AddDate(0, 0, 7)
	snap, err := p.CalendarSnapshot(ctx, openapi.Market("US"), "America/New_York", from, to)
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
