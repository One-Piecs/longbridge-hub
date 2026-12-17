package hub

import (
	"context"
	"errors"
)

func candleSubscriptionSeed(ctx context.Context, fetch func(int) ([]NormalizedCandlestick, error)) ([]NormalizedCandlestick, error) {
	for _, count := range []int{1000, 200, 20} {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rows, err := fetch(count)
		if err == nil {
			return rows, nil
		}
		var hubErr *HubError
		if !errors.As(err, &hubErr) || hubErr.Code != "INVALID_VENDOR_CANDLES" || count == 20 {
			return nil, err
		}
	}
	panic("unreachable")
}
