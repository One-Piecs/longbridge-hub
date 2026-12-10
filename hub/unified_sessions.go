package hub

import "slices"

// projectIntradayCandles is a pure view over the shared all-session ring.
// The caller must use a vendor history request if the ring is too short.
func projectIntradayCandles(rows []NormalizedCandlestick, count int) ([]NormalizedCandlestick, bool) {
	if count <= 0 {
		return nil, false
	}
	out := make([]NormalizedCandlestick, 0, min(count, len(rows)))
	for i := len(rows)-1; i >= 0 && len(out) < count; i-- {
		if rows[i].Session == TradeSessionIntraday {
			out = append(out, rows[i])
		}
	}
	if len(out) != count {
		return nil, false
	}
	slices.Reverse(out)
	return out, true
}
