package hub

import (
	"strings"
	"testing"
)

func newTestOutboundConn() *gorillaOutboundConn {
	return &gorillaOutboundConn{
		frames: make([]outboundFrame, 0, wsSendQueueDepth),
		notify: make(chan struct{}, 1),
		doneCh: make(chan struct{}),
	}
}

// H03: a slow client must receive the newest provisional tick, not a stale one
// that happened to be queued first. Reliable frames are never merged.
func TestProvisionalFramesCoalesceInSendQueue(t *testing.T) {
	g := newTestOutboundConn()

	first := []byte(`{"type":"quote","symbol":"AAPL.US","data":{"last":1}}`)
	second := []byte(`{"type":"quote","symbol":"AAPL.US","data":{"last":2}}`)
	if err := g.SendClass(first, outboundProvisional); err != nil {
		t.Fatalf("first send: %v", err)
	}
	if err := g.SendClass(second, outboundProvisional); err != nil {
		t.Fatalf("second send: %v", err)
	}
	if len(g.frames) != 1 {
		t.Fatalf("queued frames = %d, want 1 coalesced frame", len(g.frames))
	}
	if string(g.frames[0].data) != string(second) {
		t.Fatalf("queued data = %s, want the newest tick", g.frames[0].data)
	}
	if got := g.BufferedAmount(); got != len(second) {
		t.Fatalf("bufferedAmount = %d, want %d", got, len(second))
	}

	// Same identity but reliable must be kept as its own frame.
	reliable := []byte(`{"type":"quote","symbol":"AAPL.US","data":{"last":3}}`)
	if err := g.SendClass(reliable, outboundReliable); err != nil {
		t.Fatalf("reliable send: %v", err)
	}
	if len(g.frames) != 2 {
		t.Fatalf("queued frames = %d, want 2 (reliable not coalesced)", len(g.frames))
	}

	// A different symbol is a different stream and must not be merged.
	other := []byte(`{"type":"quote","symbol":"MSFT.US","data":{"last":9}}`)
	if err := g.SendClass(other, outboundProvisional); err != nil {
		t.Fatalf("other symbol send: %v", err)
	}
	if len(g.frames) != 3 {
		t.Fatalf("queued frames = %d, want 3", len(g.frames))
	}
}

func TestSendQueueRemainsBoundedWithCoalescing(t *testing.T) {
	g := newTestOutboundConn()
	for i := 0; i < wsSendQueueDepth; i++ {
		if err := g.SendClass([]byte(`{"type":"candlestick","symbol":"SOXL.US","period":"1m","isConfirmed":true}`), outboundReliable); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}
	if err := g.SendClass([]byte(`{"type":"quote","symbol":"AAPL.US"}`), outboundProvisional); err == nil {
		t.Fatal("full queue accepted another frame")
	}
}

// The hub prefers the class-aware send path when the socket offers it, while
// legacy sockets keep their Send-only contract.
type classRecordingSocket struct {
	*fakeSocket
	classes []outboundFrameClass
}

func (s *classRecordingSocket) SendClass(data []byte, class outboundFrameClass) error {
	s.classes = append(s.classes, class)
	return s.fakeSocket.Send(data)
}

func TestSendFrameUsesClassAwarePathWhenAvailable(t *testing.T) {
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: &stubSubUpstream{}})
	defer h.Close()
	sock := &classRecordingSocket{fakeSocket: newFakeSocket()}
	h.sendFrame(sock, []byte(`{"type":"quote","symbol":"AAPL.US"}`), outboundProvisional)
	if len(sock.classes) != 1 || sock.classes[0] != outboundProvisional {
		t.Fatalf("classes = %v, want one provisional send", sock.classes)
	}
	h.sendFrame(sock, []byte(`{"type":"gap","code":"X"}`), outboundReliable)
	if len(sock.classes) != 2 || sock.classes[1] != outboundControl {
		t.Fatalf("classes = %v, want a control gap send", sock.classes)
	}
}

func TestFrameIdentityGroupsSameStream(t *testing.T) {
	identical := outboundFrameIdentity([]byte(`{"type":"quote","symbol":"AAPL.US","data":{"last":1}}`))
	otherValue := outboundFrameIdentity([]byte(`{"type":"quote","symbol":"AAPL.US","data":{"last":2}}`))
	if identical == "" || identical != otherValue {
		t.Fatalf("identity = %q, other = %q, want equal non-empty", identical, otherValue)
	}
	otherSymbol := outboundFrameIdentity([]byte(`{"type":"quote","symbol":"MSFT.US"}`))
	if identical == otherSymbol {
		t.Fatal("different symbols produced the same identity")
	}
	if !strings.Contains(identical, "quote") {
		t.Fatalf("identity %q missing frame type", identical)
	}
}

func TestControlFramesDrainBeforeMarketData(t *testing.T) {
	g := newTestOutboundConn()
	if err := g.SendClass([]byte(`{"type":"quote","symbol":"AAPL.US"}`), outboundProvisional); err != nil {
		t.Fatalf("provisional send: %v", err)
	}
	if err := g.SendClass([]byte(`{"type":"ack"}`), outboundControl); err != nil {
		t.Fatalf("control send: %v", err)
	}
	first, ok := g.nextFrame()
	if !ok || string(first) != `{"type":"ack"}` {
		t.Fatalf("first frame = %s, want the control ack", first)
	}
	second, ok := g.nextFrame()
	if !ok || string(second) != `{"type":"quote","symbol":"AAPL.US"}` {
		t.Fatalf("second frame = %s, want the queued quote", second)
	}
	if _, ok := g.nextFrame(); ok {
		t.Fatal("queues should be empty")
	}
}

func TestControlQueueRemainsBounded(t *testing.T) {
	g := newTestOutboundConn()
	for i := 0; i < wsControlQueueDepth; i++ {
		if err := g.SendClass([]byte(`{"type":"ack"}`), outboundControl); err != nil {
			t.Fatalf("control enqueue %d: %v", i, err)
		}
	}
	if err := g.SendClass([]byte(`{"type":"gap"}`), outboundControl); err == nil {
		t.Fatal("full control queue accepted another frame")
	}
}

type failingSendSocket struct{ *fakeSocket }

func (s *failingSendSocket) Send([]byte) error { return errSendFull }

var errSendFull = &testSendError{}

type testSendError struct{}

func (*testSendError) Error() string { return "send queue full" }

func TestDownstreamDropStatsByClass(t *testing.T) {
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: &stubSubUpstream{}})
	defer h.Close()
	sock := &failingSendSocket{fakeSocket: newFakeSocket()}

	h.sendFrame(sock, []byte(`{"type":"quote","symbol":"AAPL.US"}`), outboundProvisional)
	h.sendFrame(sock, []byte(`{"type":"candlestick","symbol":"AAPL.US","period":"1m"}`), outboundReliable)
	h.sendFrame(sock, []byte(`{"type":"gap","code":"X"}`), outboundReliable)

	stats := h.DownstreamDropStats()
	if stats.Provisional != 1 || stats.Reliable != 1 || stats.Control != 1 {
		t.Fatalf("drop stats = %+v, want provisional=1 reliable=1 control=1", stats)
	}
	if got := h.DownstreamDroppedCount(); got != 3 {
		t.Fatalf("total dropped = %d, want 3", got)
	}
}
