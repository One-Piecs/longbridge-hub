package hub

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// H03: a slow subscription must not stop the socket from being read. Keepalive
// is answered inline so the client's pong keeps refreshing the read deadline
// while a command is still in flight.
func TestClientPingAnsweredWhileSubscribeInFlight(t *testing.T) {
	mock := &mockServerUpstream{
		meta:             UpstreamMeta{Ready: true, Status: "connected", AuthMode: "oauth"},
		subscribeStarted: make(chan struct{}, 1),
		subscribeGate:    make(chan struct{}),
	}
	release := func() { close(mock.subscribeGate) }
	defer func() {
		select {
		case <-mock.subscribeGate:
		default:
			release()
		}
	}()
	cfg := makeTestConfig("secret-hub-token")
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: mock, Config: cfg})
	srv := NewHubServer(gw, cfg)
	addrs, err := srv.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Stop(t.Context()) }()

	conn, _, err := websocket.DefaultDialer.Dial(fmt.Sprintf("ws://127.0.0.1:%d/v1/stream?token=secret-hub-token", addrs[0].Port), nil)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer conn.Close()

	if err := conn.WriteJSON(map[string]any{"action": "subscribe", "symbols": []string{"AAPL.US"}, "channels": []string{"quote"}}); err != nil {
		t.Fatalf("write subscribe: %v", err)
	}
	select {
	case <-mock.subscribeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("subscribe never reached the upstream")
	}

	if err := conn.WriteJSON(map[string]any{"action": "ping"}); err != nil {
		t.Fatalf("write ping: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("no pong while a subscribe was in flight: %v", err)
		}
		var msg map[string]any
		if json.Unmarshal(raw, &msg) != nil {
			continue
		}
		if msg["type"] == "pong" {
			break
		}
	}
	release()
}

// H03: the per-client command queue is bounded. A client that keeps flooding
// commands while the worker is stuck is disconnected instead of buffered
// without limit.
func TestCommandQueueOverflowClosesClient(t *testing.T) {
	mock := &mockServerUpstream{
		meta:             UpstreamMeta{Ready: true, Status: "connected", AuthMode: "oauth"},
		subscribeStarted: make(chan struct{}, 1),
		subscribeGate:    make(chan struct{}),
	}
	release := func() { close(mock.subscribeGate) }
	defer func() {
		select {
		case <-mock.subscribeGate:
		default:
			release()
		}
	}()
	cfg := makeTestConfig("secret-hub-token")
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: mock, Config: cfg})
	srv := NewHubServer(gw, cfg)
	addrs, err := srv.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Stop(t.Context()) }()

	conn, _, err := websocket.DefaultDialer.Dial(fmt.Sprintf("ws://127.0.0.1:%d/v1/stream?token=secret-hub-token", addrs[0].Port), nil)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer conn.Close()

	if err := conn.WriteJSON(map[string]any{"action": "subscribe", "symbols": []string{"AAPL.US"}, "channels": []string{"quote"}}); err != nil {
		t.Fatalf("write subscribe: %v", err)
	}
	select {
	case <-mock.subscribeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("subscribe never reached the upstream")
	}

	// The worker is stuck on the subscribe; everything else queues up.
	for i := 0; i < wsCommandQueueDepth+8; i++ {
		if err := conn.WriteJSON(map[string]any{"action": "noop"}); err != nil {
			break
		}
	}

	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	for {
		_, _, err := conn.ReadMessage()
		if err == nil {
			continue
		}
		closeErr, ok := err.(*websocket.CloseError)
		if !ok {
			t.Fatalf("connection ended with %v, want a close frame", err)
		}
		if closeErr.Code != 1013 {
			t.Fatalf("close code = %d, want 1013 (bounded command queue)", closeErr.Code)
		}
		return
	}
}

// The fast path must only consume keepalive frames.
func TestFastPathOnlyHandlesPing(t *testing.T) {
	up := &stubSubUpstream{}
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up})
	defer h.Close()
	sock := newFakeSocket()
	c := h.RegisterClient(sock)
	sock.mu.Lock()
	sock.sent = nil
	sock.mu.Unlock()

	if h.TryHandleFastPath(c, []byte(`{"action":"subscribe","symbols":["AAPL.US"]}`)) {
		t.Fatal("subscribe must not be handled on the fast path")
	}
	if !h.TryHandleFastPath(c, []byte(`{"action":"ping"}`)) {
		t.Fatal("ping must be handled on the fast path")
	}
	sock.mu.Lock()
	defer sock.mu.Unlock()
	if len(sock.sent) != 1 || sock.sent[0]["type"] != "pong" {
		t.Fatalf("fast path replies = %+v, want a single pong", sock.sent)
	}
}

// H03: the command queue must be bounded by bytes as well as by count. A
// count-only bound of 64 still lets a client occupy 16 MiB per connection with
// max-size frames. Here a handful of large commands exceed the byte budget long
// before the count limit is reached, so the client is disconnected with 1013.
func TestCommandQueueByteBudgetClosesClient(t *testing.T) {
	mock := &mockServerUpstream{
		meta:             UpstreamMeta{Ready: true, Status: "connected", AuthMode: "oauth"},
		subscribeStarted: make(chan struct{}, 1),
		subscribeGate:    make(chan struct{}),
	}
	release := func() { close(mock.subscribeGate) }
	defer func() {
		select {
		case <-mock.subscribeGate:
		default:
			release()
		}
	}()
	cfg := makeTestConfig("secret-hub-token")
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: mock, Config: cfg})
	srv := NewHubServer(gw, cfg)
	addrs, err := srv.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Stop(t.Context()) }()

	conn, _, err := websocket.DefaultDialer.Dial(fmt.Sprintf("ws://127.0.0.1:%d/v1/stream?token=secret-hub-token", addrs[0].Port), nil)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer conn.Close()

	// Block the single worker so every following command stays in the queue.
	if err := conn.WriteJSON(map[string]any{"action": "subscribe", "symbols": []string{"AAPL.US"}, "channels": []string{"quote"}}); err != nil {
		t.Fatalf("write subscribe: %v", err)
	}
	select {
	case <-mock.subscribeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("subscribe never reached the upstream")
	}

	// Each frame is well under the read limit, and the total is far below the
	// count limit (8 << 64) but above the 1 MiB byte budget.
	pad := strings.Repeat("x", 200*1024)
	for i := 0; i < 8; i++ {
		if err := conn.WriteJSON(map[string]any{"action": "noop", "pad": pad}); err != nil {
			break
		}
	}

	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	for {
		_, _, err := conn.ReadMessage()
		if err == nil {
			continue
		}
		closeErr, ok := err.(*websocket.CloseError)
		if !ok {
			t.Fatalf("connection ended with %v, want a close frame", err)
		}
		if closeErr.Code != 1013 {
			t.Fatalf("close code = %d, want 1013 (bounded command queue)", closeErr.Code)
		}
		return
	}
}
