package hub

import (
	"sync"
	"testing"
)

// r0RecordingSocket is a healthy downstream: it accepts every frame and never
// reports backpressure.
type r0RecordingSocket struct {
	mu        sync.Mutex
	sendCalls int
}

func (s *r0RecordingSocket) IsOpen() bool            { return true }
func (s *r0RecordingSocket) BufferedAmount() int     { return 0 }
func (s *r0RecordingSocket) Close(int, string) error { return nil }
func (s *r0RecordingSocket) Send([]byte) error {
	s.mu.Lock()
	s.sendCalls++
	s.mu.Unlock()
	return nil
}

// H03: a client socket under backpressure must never silently lose a reliable
// frame. The hub either announces an explicit gap and closes the connection, or
// the frame reaches the socket.
func TestReliableFrameUnderBackpressureAnnouncesGapAndCloses(t *testing.T) {
	up := &stubSubUpstream{}
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up})
	defer h.Close()

	sock := &r0BlockedSocket{}
	h.sendRaw(sock, []byte(`{"type":"ack"}`))

	sock.mu.Lock()
	sent, closed := sock.sendCalls, sock.closed
	sock.mu.Unlock()
	if sent == 0 {
		t.Fatal("no frame reached the socket: the reliable frame was dropped silently")
	}
	if !closed {
		t.Fatal("a client that cannot take a reliable frame must be disconnected")
	}
	if h.DownstreamOverflowCount() != 1 {
		t.Fatalf("downstream overflow count = %d, want 1", h.DownstreamOverflowCount())
	}
}

// Provisional market ticks are superseded by later ticks, so they may be
// coalesced under backpressure — but the loss must be counted, not silent, and
// a slow client must not be torn down for missing a tick.
func TestProvisionalFrameUnderBackpressureIsCountedNotFatal(t *testing.T) {
	up := &stubSubUpstream{}
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up})
	defer h.Close()

	sock := &r0BlockedSocket{}
	h.sendProvisional(sock, []byte(`{"type":"quote"}`))

	sock.mu.Lock()
	sent, closed := sock.sendCalls, sock.closed
	sock.mu.Unlock()
	if sent != 0 || closed {
		t.Fatalf("provisional drop took a reliable path: sent=%d closed=%t", sent, closed)
	}
	if h.DownstreamDroppedCount() != 1 {
		t.Fatalf("downstream dropped count = %d, want 1", h.DownstreamDroppedCount())
	}
	if h.DownstreamOverflowCount() != 0 {
		t.Fatalf("provisional drop must not count as reliable overflow, got %d", h.DownstreamOverflowCount())
	}
}

func TestHealthyClientReceivesConfirmedCandlestick(t *testing.T) {
	up := &stubSubUpstream{}
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up})
	defer h.Close()

	sock := &r0RecordingSocket{}
	h.sendJSON(sock, map[string]any{"type": "ack", "subscribed": true})

	sock.mu.Lock()
	sent := sock.sendCalls
	sock.mu.Unlock()
	if sent != 1 {
		t.Fatalf("healthy client send calls = %d, want 1", sent)
	}
	if h.DownstreamDroppedCount() != 0 || h.DownstreamOverflowCount() != 0 {
		t.Fatalf("healthy send recorded a drop: dropped=%d overflow=%d", h.DownstreamDroppedCount(), h.DownstreamOverflowCount())
	}
}
