package storage

import "math/big"

// CandleQuality is process-local and repository-wide. Rejection counters
// describe attempted rows; revision counters describe committed rows only.
// Shrinkage is a diagnostic, not evidence of stale or erroneous data.
type CandleQuality struct {
	StaleRejected             uint64 `json:"candle_stale_update_rejected"`
	FinalityDowngradeRejected uint64 `json:"candle_finality_downgrade_rejected"`
	OHLCVRegression           uint64 `json:"candle_ohlcv_regression_detected"`
	Revisions                 uint64 `json:"candle_revision_committed"`
	ConfirmedRevisions        uint64 `json:"candle_confirmed_revision_committed"`
}

func (s *Store) CandleQuality() CandleQuality {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.quality
}

func candleShrank(before, after Observation) bool {
	cmp := func(a, b string) int {
		x, ok := new(big.Rat).SetString(a)
		y, ok2 := new(big.Rat).SetString(b)
		if !ok || !ok2 {
			return 0
		}
		return x.Cmp(y)
	}
	return cmp(after.Bar.High, before.Bar.High) < 0 || cmp(after.Bar.Low, before.Bar.Low) > 0 || after.Bar.Volume < before.Bar.Volume
}
