package hub

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/shopspring/decimal"
)

// ErrCandleBasis means raw current-session prices could not be safely used
// as a provisional forward-adjusted display tail. The caller may continue
// using forward provider polling; do not switch the chart to raw history.
var ErrCandleBasis = fmt.Errorf("%w: forward display price basis unverified", ErrUnsupported)

func sameCandleDay(a, b time.Time) bool {
	loc, err := time.LoadLocation("America/New_York")
	return err == nil && a.In(loc).Format("2006-01-02") == b.In(loc).Format("2006-01-02")
}

func sameCandlePrices(a, b Bar) bool {
	left := []string{a.Open, a.High, a.Low, a.Close}
	right := []string{b.Open, b.High, b.Low, b.Close}
	for i := range left {
		x, e1 := decimal.NewFromString(left[i])
		y, e2 := decimal.NewFromString(right[i])
		if e1 != nil || e2 != nil || !x.IsPositive() || !y.IsPositive() || !x.Equal(y) {
			return false
		}
	}
	return true
}

// compareForwardDisplay requires at least one overlapping elapsed bar
// from today's trading date. All overlapping elapsed bars must agree.
// A matching observed row is not a factor record or proof of future
// equality: current raw updates remain provisional and are rechecked on
// every repair. Older dates may be adjusted and are never compared.
func compareForwardDisplay(raw, forward Series, now time.Time, required []int64) error {
	if raw.Symbol != forward.Symbol || raw.Period != forward.Period || raw.Session != forward.Session ||
		raw.Source != "longbridge" || forward.Source != "longbridge" || raw.Adjustment != "none" || forward.Adjustment != "forward" {
		return ErrCandleBasis
	}
	eligible := func(open int64) bool {
		at := time.UnixMilli(open)
		return sameCandleDay(at, now) && !now.Before(at.Add(candleRepairWait))
	}
	rawRows := make(map[int64]Bar, len(raw.Bars))
	for _, b := range raw.Bars {
		if eligible(b.OpenAt) {
			rawRows[b.OpenAt] = b
		}
	}
	matched := make(map[int64]bool)
	for _, b := range forward.Bars {
		if r, ok := rawRows[b.OpenAt]; ok {
			if !sameCandlePrices(r, b) {
				return ErrCandleBasis
			}
			matched[b.OpenAt] = true
		}
	}
	if len(matched) == 0 {
		return ErrCandleBasis
	}
	// If a forward correction is returned for a due label, require the
	// same raw label as evidence. No row on either side is a missing label,
	// not a basis mismatch; the ordinary repair budget handles absence.
	for _, open := range required {
		for _, b := range forward.Bars {
			if b.OpenAt == open && !matched[open] {
				return ErrCandleBasis
			}
		}
	}
	return nil
}

func (s *QuoteService) desktopCandleSeeds(ctx context.Context, q Query) (display, raw Series, err error) {
	display, err = s.DesktopHistory(ctx, q, 0)
	if err != nil {
		return Series{}, Series{}, err
	}
	if q.Adjustment == "none" {
		return display, display, nil
	}
	rawQuery := q
	rawQuery.Adjustment = "none"
	raw, err = s.DesktopHistory(ctx, rawQuery, 0)
	if err != nil {
		return Series{}, Series{}, err
	}
	if err = compareForwardDisplay(raw, display, time.Now(), nil); err != nil {
		return Series{}, Series{}, err
	}
	return display, raw, nil
}

func (s *QuoteService) desktopCandleRepairRows(ctx context.Context, q Query, due []int64) (Series, error) {
	display, err := s.DesktopHistory(ctx, q, 0)
	if err != nil || q.Adjustment == "none" {
		return display, err
	}
	rawQuery := q
	rawQuery.Adjustment = "none"
	raw, err := s.DesktopHistory(ctx, rawQuery, 0)
	if err != nil {
		return Series{}, err
	}
	if err = compareForwardDisplay(raw, display, time.Now(), due); err != nil {
		return Series{}, errors.Join(ErrCandleBasis, err)
	}
	return display, nil
}
