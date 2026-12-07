package hub

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
)

func TestReliableWireOrderAndNoCoalescing(t *testing.T) {
	g := newTestOutboundConn()
	r := newReliableOutboundSocket(g, "connection", "epoch")
	for _, frame := range []struct {
		data  string
		class outboundFrameClass
	}{
		{`{"type":"candlestick","symbol":"SOXL.US","period":"1m","isConfirmed":false}`, outboundProvisional},
		{`{"type":"candlestick","symbol":"SOXL.US","period":"1m","isConfirmed":false}`, outboundProvisional},
		{`{"type":"ack"}`, outboundControl},
	} {
		if err := r.SendClass([]byte(frame.data), frame.class); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 3; i++ {
		data, ok := g.nextFrame()
		var frame struct {
			Sequence string `json:"sequence"`
		}
		if !ok || json.Unmarshal(data, &frame) != nil || frame.Sequence != fmt.Sprint(i) {
			t.Fatalf("frame %d = %s", i, data)
		}
	}
}

func TestReliableConcurrentWireOrder(t *testing.T) {
	g := newTestOutboundConn()
	r := newReliableOutboundSocket(g, "connection", "epoch")
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := r.SendClass([]byte(`{"type":"quote","symbol":"SOXL.US"}`), outboundProvisional); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	for i := 1; i <= 100; i++ {
		data, ok := g.nextFrame()
		var frame struct {
			Sequence string `json:"sequence"`
		}
		if !ok || json.Unmarshal(data, &frame) != nil || frame.Sequence != fmt.Sprint(i) {
			t.Fatalf("frame %d = %s", i, data)
		}
	}
}

// recordingSocket is an OutboundSocket that keeps the class of every frame and can
// simulate a full downstream queue. It lets the reliable wrapper be exercised
// without a real WebSocket.
type recordingSocket struct {
	mu       sync.Mutex
	frames   []recordedFrame
	closed   bool
	failNext bool
	closeMsg string
}

type recordedFrame struct {
	class outboundFrameClass
	data  []byte
}

func (s *recordingSocket) IsOpen() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.closed
}

func (s *recordingSocket) BufferedAmount() int { return 0 }

func (s *recordingSocket) Send(data []byte) error {
	return s.SendClass(data, outboundReliable)
}

func (s *recordingSocket) SendClass(data []byte, class outboundFrameClass) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failNext {
		s.failNext = false
		return errors.New("send queue full")
	}
	buf := make([]byte, len(data))
	copy(buf, data)
	s.frames = append(s.frames, recordedFrame{class: class, data: buf})
	return nil
}

func (s *recordingSocket) Close(_ int, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.closeMsg = reason
	return nil
}

func (s *recordingSocket) snapshot() ([]recordedFrame, bool, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]recordedFrame(nil), s.frames...), s.closed, s.closeMsg
}

func wireSequence(t *testing.T, data []byte) string {
	t.Helper()
	var frame struct {
		Sequence string `json:"sequence"`
	}
	if err := json.Unmarshal(data, &frame); err != nil {
		t.Fatalf("unmarshal %s: %v", data, err)
	}
	return frame.Sequence
}

// A gap frame carries the client's resync boundary, so it must reach the wire in
// sequence order. It used to be classed as control and drained ahead of the
// candles queued before it.
func TestReliableGapKeepsFIFOOrder(t *testing.T) {
	g := newTestOutboundConn()
	r := newReliableOutboundSocket(g, "connection", "epoch")
	frames := []struct {
		data  string
		class outboundFrameClass
	}{
		{`{"type":"candlestick","symbol":"SOXL.US","period":"1m","isConfirmed":true}`, outboundReliable},
		// The hub classes a gap as control before it reaches the wrapper; the wrapper
		// must still keep it in the sequenced FIFO.
		{`{"type":"gap","code":"UPSTREAM_GAP","symbol":"SOXL.US"}`, outboundControl},
		{`{"type":"candlestick","symbol":"SOXL.US","period":"1m","isConfirmed":true}`, outboundReliable},
	}
	for i, frame := range frames {
		if err := r.SendClass([]byte(frame.data), frame.class); err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
	}
	for i := 1; i <= len(frames); i++ {
		data, ok := g.nextFrame()
		if !ok {
			t.Fatalf("frame %d missing", i)
		}
		if got := wireSequence(t, data); got != fmt.Sprint(i) {
			t.Fatalf("wire position %d carried sequence %q: %s", i, got, data)
		}
	}
}

// A full downstream queue must close the connection: a stamped frame that is
// dropped after the fact is a sequence hole the client cannot recover from.
func TestReliableQueueFullClosesInsteadOfSkipping(t *testing.T) {
	inner := &recordingSocket{}
	r := newReliableOutboundSocket(inner, "connection", "epoch")
	for i := range 3 {
		if err := r.SendClass([]byte(`{"type":"candlestick","symbol":"SOXL.US"}`), outboundReliable); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	inner.mu.Lock()
	inner.failNext = true
	inner.mu.Unlock()
	if err := r.SendClass([]byte(`{"type":"candlestick","symbol":"SOXL.US"}`), outboundReliable); err == nil {
		t.Fatal("full queue accepted a stamped frame")
	}
	frames, closed, reason := inner.snapshot()
	if !closed {
		t.Fatal("reliable send failure left the connection open")
	}
	if reason == "" {
		t.Fatal("connection closed without a reason")
	}
	for i, frame := range frames {
		if got := wireSequence(t, frame.data); got != fmt.Sprint(i+1) {
			t.Fatalf("delivered frame %d carried sequence %q, want %d", i, got, i+1)
		}
	}
}

func TestReliableSendAfterCloseDoesNotConsumeSequence(t *testing.T) {
	inner := &recordingSocket{}
	r := newReliableOutboundSocket(inner, "connection", "epoch")
	if err := r.SendClass([]byte(`{"type":"candlestick"}`), outboundReliable); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(1000, "done"); err != nil {
		t.Fatal(err)
	}
	if err := r.SendClass([]byte(`{"type":"candlestick"}`), outboundReliable); err == nil {
		t.Fatal("send after close succeeded")
	}
	if got := r.StampedSequence(); got != 1 {
		t.Fatalf("sequence advanced to %d after a rejected send", got)
	}
}

// Keepalives carry no state and no envelope: counting them would make a correct
// stream look gapped.
func TestReliablePingPongDoNotConsumeSequence(t *testing.T) {
	g := newTestOutboundConn()
	r := newReliableOutboundSocket(g, "connection", "epoch")
	for _, frame := range []string{`{"type":"ping"}`, `{"type":"pong"}`} {
		if err := r.SendClass([]byte(frame), outboundControl); err != nil {
			t.Fatalf("%s: %v", frame, err)
		}
	}
	if err := r.SendClass([]byte(`{"type":"candlestick"}`), outboundProvisional); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		data, ok := g.nextFrame()
		if !ok {
			t.Fatalf("keepalive %d missing", i)
		}
		if strings.Contains(string(data), `"sequence"`) {
			t.Fatalf("keepalive %d was sequenced: %s", i, data)
		}
	}
	data, ok := g.nextFrame()
	if !ok {
		t.Fatal("candlestick missing")
	}
	if got := wireSequence(t, data); got != "1" {
		t.Fatalf("first data frame carried sequence %q, want 1", got)
	}
}
