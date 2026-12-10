package hub

import (
	"context"
	"fmt"
	"testing"
)

type unifiedSessionUpstream struct {
	stubSubUpstream
	sessions []SessionMode
}

func (u *unifiedSessionUpstream) SubscribeCandlesticks(_ context.Context, _ string, _ PeriodKey, session SessionMode) ([]NormalizedCandlestick, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.sessions = append(u.sessions, session)
	return []NormalizedCandlestick{
		{Time: 1, Session: TradeSessionOvernight, Open: 100, High: 100, Low: 100, Close: 100},
		{Time: 2, Session: TradeSessionPre, Open: 101, High: 101, Low: 101, Close: 101},
		{Time: 3, Session: TradeSessionIntraday, Open: 102, High: 102, Low: 102, Close: 102},
		{Time: 4, Session: TradeSessionPost, Open: 103, High: 103, Low: 103, Close: 103},
	}, nil
}

func TestUnifiedUSSessionBackingAndProjection(t *testing.T) {
	for _, first := range []SessionMode{SessionIntraday, SessionAll} {
		t.Run(string(first), func(t *testing.T) {
			up := &unifiedSessionUpstream{}
			limiter := newTestLimiter()
			defer limiter.Close()
			h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter, UnifiedUSSessions: true})
			defer h.Close()
			rth, eth := newFakeSocket(), newFakeSocket()
			clients := map[SessionMode]*ClientSession{SessionIntraday:h.RegisterClient(rth), SessionAll:h.RegisterClient(eth)}
			subscribe := func(mode SessionMode) {
				h.HandleClientMessage(t.Context(), clients[mode], []byte(fmt.Sprintf(`{"action":"subscribe_candlesticks","symbol":"AAPL.US","period":"1m","session":%q}`, mode)))
			}
			subscribe(first)
			second := SessionAll
			if first == SessionAll { second = SessionIntraday }
			subscribe(second)
			up.mu.Lock()
			if len(up.sessions) != 1 || up.sessions[0] != SessionAll {
				t.Errorf("upstream subscriptions=%v; want one all-session seed", up.sessions)
			}
			up.mu.Unlock()
			if rows, ok := h.GetLiveCandlesticks("AAPL.US", Period1m, 4, AdjustNone, SessionAll); !ok || len(rows) != 4 {
				t.Fatalf("ETH cache=%+v ok=%v", rows, ok)
			}
			if rows, ok := h.GetLiveCandlesticks("AAPL.US", Period1m, 1, AdjustNone, SessionIntraday); !ok || len(rows) != 1 || rows[0].Close != 102 {
				t.Fatalf("RTH projection=%+v ok=%v", rows, ok)
			}
			if _, ok := h.GetLiveCandlesticks("AAPL.US", Period1m, 2, AdjustNone, SessionIntraday); ok {
				t.Fatal("incomplete RTH page reported as cache hit")
			}
			for i, session := range []TradeSessionName{TradeSessionOvernight, TradeSessionPre, TradeSessionIntraday, TradeSessionPost} {
				up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol:"AAPL.US", Period:Period1m, Candlestick:NormalizedCandlestick{
					Time:int64(10+i), Session:session, Open:104, High:105, Low:103, Close:104,
				}})
			}
			count := func(sock *fakeSocket) int {
				sock.mu.Lock()
				defer sock.mu.Unlock()
				n := 0
				for _, msg := range sock.sent {
					if msg["type"] == "candlestick" { n++ }
				}
				return n
			}
			if got := count(rth); got != 1 { t.Fatalf("RTH live rows=%d want 1", got) }
			if got := count(eth); got != 4 { t.Fatalf("ETH live rows=%d want 4", got) }
		})
	}
}
