package hub

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
)

// ReliableSelfSequenceSentinel is the placeholder a frame puts in its own
// watermark field. The serializer replaces it with the sequence it assigns to
// that very frame, so a snapshot can name its own publication barrier without
// the sender having to know the sequence in advance.
const ReliableSelfSequenceSentinel = "<self>"

// reliableSelfSentinelJSON is the sentinel exactly as it appears after one round
// of JSON encoding, which is what the serializer sees.
var reliableSelfSentinelJSON = mustJSONBytes(ReliableSelfSequenceSentinel)

// Reliable v1 support (PROTOCOL.md §2–§4). The hub side is opt-in: a client must
// ask for protocol=reliable-v1 explicitly, legacy clients keep the old stream
// with no envelope fields.
const (
	ReliableProtocolVersion = "reliable-v1"

	// reliableSequenceScope is the only scope implemented. A future scope change
	// must be negotiated, not silently assumed.
	reliableSequenceScope = "connection"
)

// BuildCommit is the commit the binary was built from. It is injected by main
// from the same ldflags the version string uses, so the capability frame never
// advertises a commit the binary was not built from.
var BuildCommit = "unknown"

// reliableFeatures lists what this hub actually implements. A feature is only
// advertised once it is served: claiming snapshot_watermark or recovery_state
// before those frames exist would tell a collector it can rely on them.
var reliableFeatures = []string{
	"epoch",
	"scoped_sequence",
	"revision",
	"observed_at",
	"gap",
	"session_filter",
	"snapshot_watermark",
	"recovery_state",
}

// reliableUnimplementedFeatures are the draft features that are deliberately not
// advertised yet. The list exists so tests can assert they stay out of the
// capability frame until they are real.
// reliableUnimplementedFeatures lists draft capabilities this hub still does not
// serve. It is empty now; the mechanism and its test stay so a future feature
// cannot be advertised before it exists.
var reliableUnimplementedFeatures = []string{}

// errReliableSequenceExhausted is returned instead of wrapping the sequence
// counter: a client that sees the number go backwards would silently accept
// reordered state.
var errReliableSequenceExhausted = errors.New("reliable sequence exhausted; reconnect required")

var (
	nonceOnce  sync.Once
	nonceValue string
	nonceErr   error
)

// processNonce returns a per-process random prefix. A predictable prefix would
// let two hub processes issue the same stream epoch, so failure is an error the
// caller must surface (a reliable connection then fails closed) rather than a
// silently weaker identity.
func processNonce() (string, error) {
	nonceOnce.Do(func() {
		buf := make([]byte, 8)
		if _, err := rand.Read(buf); err != nil {
			nonceErr = fmt.Errorf("generate stream epoch nonce: %w", err)
			return
		}
		nonceValue = hex.EncodeToString(buf)
	})
	return nonceValue, nonceErr
}

func randomHex(size int) (string, error) {
	buf := make([]byte, size)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate connection identity: %w", err)
	}
	return hex.EncodeToString(buf), nil
}

// NewStreamEpoch builds the opaque stream epoch for a connection. It is never a
// bare number: two hub processes must not produce the same value, and clients are
// told never to compare epochs numerically.
func NewStreamEpoch(upstreamEpoch int64) (string, error) {
	nonce, err := processNonce()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s-%d", nonce, upstreamEpoch), nil
}

// NewConnectionID returns a per-connection identity.
func NewConnectionID() (string, error) {
	return randomHex(16)
}

// reliableOutboundSocket wraps an outbound socket and is the single serializer
// for one reliable connection: it assigns the connection-scoped sequence under
// its own lock and then enqueues, so wire order always matches sequence order.
type reliableOutboundSocket struct {
	inner        OutboundSocket
	connectionID string
	streamEpoch  string

	mu     sync.Mutex
	sendMu sync.Mutex
	seq    uint64
	closed bool
}

func newReliableOutboundSocket(inner OutboundSocket, connectionID, streamEpoch string) *reliableOutboundSocket {
	return &reliableOutboundSocket{inner: inner, connectionID: connectionID, streamEpoch: streamEpoch}
}

func (r *reliableOutboundSocket) IsOpen() bool { return r.inner.IsOpen() }

func (r *reliableOutboundSocket) BufferedAmount() int { return r.inner.BufferedAmount() }

func (r *reliableOutboundSocket) Close(code int, reason string) error {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
	return r.inner.Close(code, reason)
}

// CloseAfterFlush forwards the drain-then-close request so a reliable client can
// receive its epoch gap before the socket goes away.
func (r *reliableOutboundSocket) CloseAfterFlush(code int, reason string) error {
	if closer, ok := r.inner.(interface{ CloseAfterFlush(int, string) error }); ok {
		return closer.CloseAfterFlush(code, reason)
	}
	return r.Close(code, reason)
}

// Send keeps the OutboundSocket contract; every reliable frame is at least a
// replaceable-on-reconnect business frame.
func (r *reliableOutboundSocket) Send(data []byte) error {
	return r.SendClass(data, outboundReliable)
}

// SendClass stamps connectionId, streamEpoch and sequence onto one JSON frame.
// Keepalive frames (ping/pong) are passed through unsequenced: they carry no
// state, and a client that counts them would see false gaps.
func (r *reliableOutboundSocket) SendClass(data []byte, class outboundFrameClass) error {
	frame := make(map[string]json.RawMessage, 8)
	if err := json.Unmarshal(data, &frame); err != nil || len(frame) == 0 {
		// Non-object frames cannot carry the envelope; forward untouched rather
		// than inventing a sequence the client could not attribute.
		return sendInner(r.inner, data, class)
	}
	var frameType string
	if raw, ok := frame["type"]; ok {
		_ = json.Unmarshal(raw, &frameType)
	}
	if frameType == "ping" || frameType == "pong" {
		return sendInner(r.inner, data, class)
	}
	r.sendMu.Lock()
	defer r.sendMu.Unlock()

	seq, err := r.nextSequence()
	if err != nil {
		if errors.Is(err, errReliableSequenceExhausted) {
			// Close outside the sequence lock: Close takes the same lock, and the
			// caller needs the close to have happened when SendClass returns.
			_ = r.inner.Close(1011, "reliable sequence exhausted")
		}
		return err
	}
	if frame, err = stampReliableEnvelope(frame, r.connectionID, r.streamEpoch, seq); err != nil {
		return err
	}
	// A frame that is its own barrier (a snapshot) names its own sequence. The
	// comparison is against the JSON encoding of the sentinel because encoding/json
	// HTML-escapes angle brackets, so a literal string compare would never match.
	if raw, ok := frame["watermark"]; ok && bytes.Equal(raw, reliableSelfSentinelJSON) {
		frame["watermark"] = mustJSONBytes(strconv.FormatUint(seq, 10))
	}
	stamped, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	// Sequenced frames must share one FIFO and cannot be coalesced after stamping.
	if err := sendInner(r.inner, stamped, outboundReliable); err != nil {
		traceMarketWire("enqueue_failed",stamped,"socket_queue")
		_ = r.inner.Close(1011, "reliable send failed")
		return err
	}
	traceMarketWire("enqueued",stamped,"")
	return nil
}

// sendInner uses the class-aware path when the socket supports it, matching what
// SubscriptionHub.sendFrame does for legacy sockets.
func sendInner(inner OutboundSocket, data []byte, class outboundFrameClass) error {
	if classed, ok := inner.(interface {
		SendClass([]byte, outboundFrameClass) error
	}); ok {
		return classed.SendClass(data, class)
	}
	return inner.Send(data)
}

func (r *reliableOutboundSocket) nextSequence() (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, errors.New("socket closed")
	}
	if r.seq == math.MaxUint64 {
		r.closed = true
		return 0, errReliableSequenceExhausted
	}
	r.seq++
	return r.seq, nil
}

// StampedSequence reports the last assigned sequence, for tests and health.
func (r *reliableOutboundSocket) StampedSequence() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.seq
}

func mustJSONBytes(value string) []byte {
	raw, err := json.Marshal(value)
	if err != nil {
		return []byte(`""`)
	}
	return raw
}

func stampReliableEnvelope(frame map[string]json.RawMessage, connectionID, streamEpoch string, seq uint64) (map[string]json.RawMessage, error) {
	idRaw, err := json.Marshal(connectionID)
	if err != nil {
		return nil, err
	}
	epochRaw, err := json.Marshal(streamEpoch)
	if err != nil {
		return nil, err
	}
	seqRaw, err := json.Marshal(strconv.FormatUint(seq, 10))
	if err != nil {
		return nil, err
	}
	frame["connectionId"] = idRaw
	frame["streamEpoch"] = epochRaw
	frame["sequence"] = seqRaw
	return frame, nil
}

// SendCapabilities emits the mandatory first frame. It goes through SendClass,
// so it is the frame that receives sequence 1.
func (r *reliableOutboundSocket) SendCapabilities(clientID int64, maxSubscriptions int, recoveryState string, upstreamEpoch int64, additionalFeatures ...string) error {
	if recoveryState == "" {
		recoveryState = "UNKNOWN"
	}
	frame := map[string]any{
		"recoveryState":    recoveryState,
		"upstreamEpoch":    upstreamEpoch,
		"type":             "capabilities",
		"protocol":         ReliableProtocolVersion,
		"hubCommit":        BuildCommit,
		"clientId":         clientID,
		"maxSubscriptions": maxSubscriptions,
		"sequenceScope":    reliableSequenceScope,
		"features":         append(append([]string(nil), reliableFeatures...), additionalFeatures...),
	}
	raw, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	return r.SendClass(raw, outboundControl)
}

// reliableSocketOf extracts the wrapper so the server can send the capability
// frame and tests can inspect the allocator.
func reliableSocketOf(ws OutboundSocket) (*reliableOutboundSocket, bool) {
	reliable, ok := ws.(*reliableOutboundSocket)
	return reliable, ok
}
