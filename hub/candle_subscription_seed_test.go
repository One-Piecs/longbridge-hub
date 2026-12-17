package hub

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestCandleSubscriptionSeedFallback(t *testing.T) {
	for _, tc := range []struct {
		name    string
		invalid int
		other   bool
		want    []int
		success bool
	}{
		{"normal", 0, false, []int{1000}, true}, {"smaller", 1, false, []int{1000, 200}, true}, {"smallest", 2, false, []int{1000, 200, 20}, true}, {"all invalid", 3, false, []int{1000, 200, 20}, false}, {"other failure", 0, true, []int{1000}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls []int
			rows, err := candleSubscriptionSeed(t.Context(), func(count int) ([]NormalizedCandlestick, error) {
				calls = append(calls, count)
				if tc.other {
					return nil, errors.New("network")
				}
				if len(calls) <= tc.invalid {
					return nil, NewHubError(502, "INVALID_VENDOR_CANDLES", "invalid")
				}
				return []NormalizedCandlestick{{Time: 123}}, nil
			})
			if !reflect.DeepEqual(calls, tc.want) || (err == nil) != tc.success || (tc.success && len(rows) != 1) {
				t.Fatalf("calls=%v rows=%v err=%v", calls, rows, err)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := candleSubscriptionSeed(ctx, func(int) ([]NormalizedCandlestick, error) { t.Fatal("called after cancellation"); return nil, nil })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
}
