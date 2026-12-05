package hub

import (
	"context"
	"testing"
)

// H09: the single-page metadata must stay consistent with what the hub actually
// asked for and returned. A count above the enforced maximum must not be echoed
// back as "requested", and first/last must not assume the page is sorted.
func TestHistoryPageMetadataIsSelfConsistent(t *testing.T) {
	cursor := UnverifiedHistoryCursorContract("2026-11-25T10:00:00")

	unsorted := []NormalizedCandlestick{
		{Time: 300, Session: TradeSessionIntraday},
		{Time: 100, Session: TradeSessionIntraday},
		{Time: 200, Session: TradeSessionIntraday},
	}
	meta := NewHistoryPageMetadata(5000, 1000, unsorted, cursor)
	if meta.RequestedCount != 1000 {
		t.Fatalf("requestedCount = %d, want the enforced maximum 1000", meta.RequestedCount)
	}
	if meta.Constraints.MaxCount != 1000 {
		t.Fatalf("constraints.maxCount = %d, want 1000", meta.Constraints.MaxCount)
	}
	if !meta.Truncated {
		t.Fatal("3 rows against a clamped request of 1000 must report truncated")
	}
	if meta.ReturnedCount != 3 {
		t.Fatalf("returnedCount = %d, want 3", meta.ReturnedCount)
	}
	if meta.FirstTime != 100 || meta.LastTime != 300 {
		t.Fatalf("first/last = %d/%d, want 100/300 regardless of arrival order", meta.FirstTime, meta.LastTime)
	}
	if meta.Verified {
		t.Fatal("metadata claims verification before a real probe")
	}

	empty := NewHistoryPageMetadata(200, 1000, nil, cursor)
	if empty.ReturnedCount != 0 || !empty.Truncated || empty.FirstTime != 0 || empty.LastTime != 0 {
		t.Fatalf("empty page metadata = %+v, want 0 rows and truncated", empty)
	}

	degraded := NewHistoryPageMetadata(0, 1000, nil, cursor)
	if degraded.RequestedCount != 1 {
		t.Fatalf("requestedCount = %d, want clamped to 1", degraded.RequestedCount)
	}
}

// degenerateHistoryUpstream answers history with the vendor's limit:0 quota
// error, which is what arms the 301607 guard.
type degenerateHistoryUpstream struct{ stubSubUpstream }

func (u *degenerateHistoryUpstream) HistoryCandlesticksByOffset(context.Context, string, PeriodKey, AdjustMode, bool, string, int, SessionMode) ([]NormalizedCandlestick, error) {
	return nil, NewUpstreamHubError(429, "UPSTREAM_QUOTA_EXCEEDED", "301607 limit:0 quota", 301607)
}

// T14/H12: the guard is process-local. Health must say so instead of implying
// that a restart either proves the quota recovered or remembers the block.
func TestHealthDeclaresHistoryGuardIsProcessLocal(t *testing.T) {
	up := &degenerateHistoryUpstream{}
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: up, Config: makeTestConfig("token")})
	defer gw.Close()

	health, err := gw.GetHealth(t.Context())
	if err != nil {
		t.Fatalf("GetHealth: %v", err)
	}
	if health.HistoryGuard.Active {
		t.Fatal("guard already active before any history call")
	}
	if health.HistoryGuard.Persisted || health.HistoryGuard.Source != "process" {
		t.Fatalf("guard provenance = %+v, want a process-local source", health.HistoryGuard)
	}
	if health.HistoryGuard.RestartSemantics != HistoryGuardRestartSemanticsUnknown {
		t.Fatalf("restartSemantics = %q, want %q", health.HistoryGuard.RestartSemantics, HistoryGuardRestartSemanticsUnknown)
	}

	_, _, err = gw.GetHistoryCandlesticks(t.Context(), HistoryKlineOptions{
		Symbol: "SOXL.US", Period: Period1m, Adjust: AdjustNone, Session: SessionIntraday,
		Mode: "offset", Datetime: "2026-11-25T10:00:00", Count: 2,
	})
	if err == nil {
		t.Fatal("expected the vendor quota error to surface")
	}

	health, err = gw.GetHealth(t.Context())
	if err != nil {
		t.Fatalf("GetHealth after guard: %v", err)
	}
	if !health.HistoryGuard.Active || health.HistoryGuard.UntilMs == nil {
		t.Fatalf("guard = %+v, want an active bounded block", health.HistoryGuard)
	}
	if health.HistoryUnsupportedUntil == nil || *health.HistoryUnsupportedUntil != *health.HistoryGuard.UntilMs {
		t.Fatal("legacy historyUnsupportedUntil disagrees with historyGuard.untilMs")
	}
	if health.HistoryGuard.Persisted {
		t.Fatal("guard claims persistence, but nothing is written to disk")
	}
	if health.HistoryGuard.RestartSemantics != HistoryGuardRestartSemanticsUnknown {
		t.Fatal("guard claims a known post-restart behaviour without a probe")
	}
}

// A real probe on 2026-12-05 returned exactly 1000 rows for session=all while the
// day continued past the page. A cap-sized page must be flagged so a collector
// cannot read truncated=false as "this page is complete".
func TestHistoryPageMetadataFlagsCapSizedPages(t *testing.T) {
	cursor := UnverifiedHistoryCursorContract("")
	full := make([]NormalizedCandlestick, 1000)
	for i := range full {
		full[i] = NormalizedCandlestick{Time: int64(i * 60), Session: TradeSessionIntraday}
	}

	atCap := NewHistoryPageMetadata(1000, 1000, full, cursor)
	if !atCap.AtCap {
		t.Fatal("a page that used the whole budget must report atCap")
	}
	if atCap.Truncated {
		t.Fatal("returned == requested must not report truncated")
	}

	short := NewHistoryPageMetadata(1000, 1000, full[:390], cursor)
	if short.AtCap {
		t.Fatal("a short page must not report atCap")
	}
	if !short.Truncated {
		t.Fatal("short page must report truncated")
	}

	under := NewHistoryPageMetadata(2, 1000, full[:2], cursor)
	if under.AtCap {
		t.Fatal("a small request that was fully answered is not at the cap")
	}
}
