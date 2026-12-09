package hub

import (
	"testing"
)

// liveCandleHub returns a hub with one intraday candlestick subscriber. The stub
// upstream seeds a bar at 1795617000, so tests use later identities to avoid the
// seed overlap that deliberately fails closed.
func liveCandleHub(t *testing.T) (*SubscriptionHub, *stubSubUpstream, *fakeSocket) {
	t.Helper()
	up := &stubSubUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	t.Cleanup(func() { limiter.Close() })
	hub := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	t.Cleanup(hub.Close)
	sock := newFakeSocket()
	client := hub.RegisterClient(sock)
	hub.HandleClientMessage(t.Context(), client, []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))
	return hub, up, sock
}

func intradayRow(at int64) NormalizedCandlestick {
	return NormalizedCandlestick{
		Time: at, Timestamp: unixToISOUTC(at),
		Open: 10, High: 11, Low: 9, Close: 10, Volume: 5,
		Session: TradeSessionIntraday,
	}
}

func sentCandleRevisions(sock *fakeSocket) []int64 {
	sock.mu.Lock()
	defer sock.mu.Unlock()
	var revisions []int64
	for _, msg := range sock.sent {
		if msg["type"] != "candlestick" {
			continue
		}
		bar, ok := msg["candlestick"].(map[string]any)
		if !ok {
			continue
		}
		if revision, ok := bar["revision"].(float64); ok {
			revisions = append(revisions, int64(revision))
		}
	}
	return revisions
}

// H08: the live cache is shared by every subscriber, so a row that arrives later
// but claims an older revision must not overwrite the newer state.
func TestLiveCacheKeepsNewerRevisionForSameBar(t *testing.T) {
	hub, up, sock := liveCandleHub(t)

	newer := intradayRow(1795617120)
	newer.Revision = 2
	newer.Close = 10.5
	up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: newer})

	older := newer
	older.Revision = 1
	older.Close = 9.5
	up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: older})

	bars, ok := hub.GetLiveCandlesticks("SOXL.US", Period1m, 1, AdjustNone, SessionIntraday)
	if !ok || len(bars) != 1 || bars[0].Revision != 2 || bars[0].Close != 10.5 {
		t.Fatalf("live cache = %+v (ok=%v), want revision 2 kept", bars, ok)
	}
	if got := hub.Stats().StaleCandleMergeCount; got != 1 {
		t.Fatalf("staleCandleMergeCount = %d, want 1", got)
	}
	for _, revision := range sentCandleRevisions(sock) {
		if revision == 1 {
			t.Fatalf("stale revision was broadcast: %v", sentCandleRevisions(sock))
		}
	}
}

// A confirmed row may not be replaced by a provisional claim of the same bar.
func TestLiveCacheRejectsProvisionalRegressionOfConfirmedRow(t *testing.T) {
	hub, up, sock := liveCandleHub(t)

	confirmed := intradayRow(1795617180)
	confirmed.Quality = CandleQualityConfirmed
	confirmed.Close = 10.4
	up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, IsConfirmed: true, Candlestick: confirmed})

	provisional := confirmed
	provisional.Quality = CandleQualityProvisional
	provisional.Close = 10.1
	up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: provisional})

	bars, ok := hub.GetLiveCandlesticks("SOXL.US", Period1m, 1, AdjustNone, SessionIntraday)
	if !ok || len(bars) != 1 || bars[0].Quality != CandleQualityConfirmed || bars[0].Close != 10.4 {
		t.Fatalf("live cache = %+v (ok=%v), want the confirmed body kept", bars, ok)
	}
	if got := hub.Stats().StaleCandleMergeCount; got != 1 {
		t.Fatalf("staleCandleMergeCount = %d, want 1", got)
	}
	if revision := sentCandleRevisions(sock); len(revision) != 0 {
		t.Fatalf("provisional regression was broadcast: %v", revision)
	}
}

// Two different bodies claiming the same confirmed revision cannot be ordered
// locally. The series stops being usable and subscribers are told to reconcile.
func TestLiveCacheConflictingConfirmedRevisionStopsSeries(t *testing.T) {
	hub, up, sock := liveCandleHub(t)

	first := intradayRow(1795617240)
	first.Revision = 1
	first.Quality = CandleQualityConfirmed
	first.Close = 10.2
	up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, IsConfirmed: true, Candlestick: first})

	second := first
	second.Close = 10.7
	up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, IsConfirmed: true, Candlestick: second})

	if _, ok := hub.GetLiveCandlesticks("SOXL.US", Period1m, 1, AdjustNone, SessionIntraday); ok {
		t.Fatal("contradictory confirmed revision left the live cache usable")
	}
	if got := hub.Stats().CandleMergeConflictCount; got != 1 {
		t.Fatalf("candleMergeConflictCount = %d, want 1", got)
	}

	sock.mu.Lock()
	defer sock.mu.Unlock()
	notified := false
	for _, msg := range sock.sent {
		if msg["type"] == "error" && msg["code"] == "CANDLE_AMBIGUOUS" {
			notified = true
		}
	}
	if !notified {
		t.Fatal("subscriber was not told to reconcile after a candle contradiction")
	}
}

func TestLiveMinuteProvisionalFrameCannotRewindAccumulatedFields(t *testing.T){
	for _,session:=range []TradeSessionName{TradeSessionIntraday,TradeSessionPre,TradeSessionPost,TradeSessionOvernight}{
		row:=intradayRow(1795617120)
		row.Session=session
		row.Quality=CandleQualityProvisional
		row.Volume=100
		row.Revision=2
		for _,field:=range []string{"volume","high","low"}{
			stale:=row
			switch field{case "volume":stale.Volume=99;case "high":stale.High=10.5;case "low":stale.Low=9.5}
			bars,result:=mergeLiveCandleFrame([]NormalizedCandlestick{row},stale,Period1m)
			if result!=candleMergeStale||bars[0].Volume!=100||bars[0].High!=11||bars[0].Low!=9{t.Fatalf("session=%s field=%s result=%v rows=%+v",session,field,result,bars)}
		}
		next:=row
		next.Close=10.5 // legitimate price-only update
		if got,result:=mergeLiveCandleFrame([]NormalizedCandlestick{row},next,Period1m);result!=candleMergeReplaced||got[0].Close!=10.5{t.Fatal("price-only update suppressed")}
		next.Volume=90
		next.Revision++
		if got,result:=mergeLiveCandleFrame([]NormalizedCandlestick{row},next,Period1m);result!=candleMergeReplaced||got[0].Volume!=90{t.Fatal("explicit revision suppressed")}
		next.Revision=row.Revision
		next.Quality=CandleQualityConfirmed
		if got,result:=mergeLiveCandleFrame([]NormalizedCandlestick{row},next,Period1m);result!=candleMergeReplaced||got[0].Volume!=90{t.Fatal("confirmation suppressed")}
	}
}

func TestLiveMinuteFirstTradedFrameReplacesFlatPlaceholder(t *testing.T){
	old:=intradayRow(1795617120)
	old.Open,old.High,old.Low,old.Close,old.Volume=50.27,50.27,50.27,50.27,0
	old.Quality=CandleQualityProvisional
	next:=old
	next.Open,next.High,next.Low,next.Close,next.Volume=50.32,50.32,50.32,50.32,100
	next.Ambiguous=true
	got,outcome:=mergeLiveCandleFrame([]NormalizedCandlestick{old},next,Period1m)
	if outcome!=candleMergeReplaced||got[0].Open!=50.32||got[0].Low!=50.32{t.Fatalf("first traded frame suppressed: %+v %v",got,outcome)}
	next.Ambiguous=false
	if _,outcome:=mergeLiveCandleFrame([]NormalizedCandlestick{old},next,Period1m);outcome!=candleMergeStale{t.Fatal("unqualified range reset accepted")}
}
