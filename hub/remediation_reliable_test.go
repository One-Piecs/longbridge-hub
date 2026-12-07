package hub

import (
	"fmt"
	"math"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func startStreamServer(t *testing.T) (*mockServerUpstream, string) {
	t.Helper()
	mock := &mockServerUpstream{meta: UpstreamMeta{Ready: true, Status: "connected", AuthMode: "oauth", Epoch: 7}}
	cfg := makeTestConfig("secret-hub-token")
	gw := NewMarketGateway(MarketGatewayOptions{Upstream: mock, Config: cfg})
	srv := NewHubServer(gw, cfg)
	addrs, err := srv.Start()
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop(t.Context()) })
	return mock, fmt.Sprintf("ws://127.0.0.1:%d/v1/stream", addrs[0].Port)
}

func dialStream(t *testing.T, url, token string) *websocket.Conn {
	t.Helper()
	header := http.Header{}
	header.Set("Authorization", "Bearer "+token)
	conn, _, err := websocket.DefaultDialer.Dial(url, header)
	if err != nil {
		t.Fatalf("dial %s: %v", url, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	return conn
}

func readStreamFrame(t *testing.T, conn *websocket.Conn) map[string]any {
	t.Helper()
	var msg map[string]any
	if err := conn.ReadJSON(&msg); err != nil {
		t.Fatalf("read frame: %v", err)
	}
	return msg
}

func frameSequence(t *testing.T, msg map[string]any) uint64 {
	t.Helper()
	raw, ok := msg["sequence"].(string)
	if !ok {
		t.Fatalf("frame %v has no string sequence", msg["type"])
	}
	seq, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		t.Fatalf("sequence %q is not decimal: %v", raw, err)
	}
	if len(raw) > 1 && raw[0] == '0' {
		t.Fatalf("sequence %q has a leading zero", raw)
	}
	return seq
}

// PROTOCOL §2: the capability frame is first and owns sequence 1, and it may only
// advertise features the hub actually serves.
func TestReliableCapabilitiesIsFirstFrame(t *testing.T) {
	_, url := startStreamServer(t)
	conn := dialStream(t, url+"?protocol=reliable-v1", "secret-hub-token")

	msg := readStreamFrame(t, conn)
	if msg["type"] != "capabilities" {
		t.Fatalf("first frame = %v, want capabilities", msg["type"])
	}
	assertCapabilityFrame(t, msg)
}

// assertCapabilityFrame pins the mandatory capability contents, including that the
// feature list is exactly what the hub serves.
func assertCapabilityFrame(t *testing.T, msg map[string]any) {
	t.Helper()
	if got := frameSequence(t, msg); got != 1 {
		t.Fatalf("capabilities sequence = %d, want 1", got)
	}
	if msg["protocol"] != ReliableProtocolVersion || msg["sequenceScope"] != "connection" {
		t.Fatalf("protocol/scope = %v/%v", msg["protocol"], msg["sequenceScope"])
	}
	for _, field := range []string{"connectionId", "streamEpoch", "hubCommit", "recoveryState"} {
		if value, _ := msg[field].(string); value == "" {
			t.Fatalf("capabilities.%s is empty", field)
		}
	}
	if epoch, ok := msg["upstreamEpoch"].(float64); !ok || epoch != 7 {
		t.Fatalf("capabilities.upstreamEpoch = %v, want the upstream epoch 7", msg["upstreamEpoch"])
	}
	if _, ok := msg["clientId"].(float64); !ok {
		t.Fatalf("capabilities.clientId = %v", msg["clientId"])
	}
	if _, ok := msg["maxSubscriptions"].(float64); !ok {
		t.Fatalf("capabilities.maxSubscriptions = %v", msg["maxSubscriptions"])
	}
	assertAdvertisedFeatures(t, msg)
}

// assertAdvertisedFeatures requires the advertised set to be exactly the served
// set: nothing missing, nothing extra, nothing still unimplemented.
func assertAdvertisedFeatures(t *testing.T, msg map[string]any) {
	t.Helper()
	features, _ := msg["features"].([]any)
	advertised := make(map[string]bool, len(features))
	for _, feature := range features {
		name, _ := feature.(string)
		advertised[name] = true
	}
	for _, want := range reliableFeatures {
		if !advertised[want] {
			t.Fatalf("feature %q missing from %v", want, features)
		}
	}
	if len(advertised) != len(reliableFeatures) {
		t.Fatalf("advertised %v, want exactly %v", features, reliableFeatures)
	}
	for _, notYet := range reliableUnimplementedFeatures {
		if advertised[notYet] {
			t.Fatalf("unimplemented feature %q was advertised", notYet)
		}
	}
}

// PROTOCOL §2: every business/control frame on a reliable connection is
// connection-scoped and contiguous.
func TestReliableSequenceIsContiguous(t *testing.T) {
	mock, url := startStreamServer(t)
	conn := dialStream(t, url+"?protocol=reliable-v1", "secret-hub-token")

	if got := frameSequence(t, readStreamFrame(t, conn)); got != 1 {
		t.Fatalf("capabilities sequence = %d", got)
	}
	if err := conn.WriteJSON(map[string]any{"action": "subscribe_candlesticks", "symbol": "SOXL.US", "period": "1m", "session": "all"}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	wantOrder := []string{"ack", "candlesticks_snapshot"}
	for i, wantType := range wantOrder {
		msg := readStreamFrame(t, conn)
		if msg["type"] != wantType {
			t.Fatalf("frame %d = %v, want %s", i+2, msg["type"], wantType)
		}
		if seq := frameSequence(t, msg); seq != uint64(i+2) {
			t.Fatalf("%s sequence = %d, want %d", wantType, seq, i+2)
		}
		// Every reliable frame carries the same identity.
		if id, _ := msg["connectionId"].(string); id == "" {
			t.Fatalf("%s has no connectionId", wantType)
		}
		if epoch, _ := msg["streamEpoch"].(string); epoch == "" {
			t.Fatalf("%s has no streamEpoch", wantType)
		}
	}

	mock.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, IsConfirmed: true, Candlestick: NormalizedCandlestick{
		Time: 1795617060, Timestamp: unixToISOUTC(1795617060), Session: TradeSessionIntraday, Close: 45, Volume: 1, Quality: CandleQualityConfirmed,
	}})
	msg := readStreamFrame(t, conn)
	if msg["type"] != "candlestick" {
		t.Fatalf("delta frame = %v", msg["type"])
	}
	if seq := frameSequence(t, msg); seq != 4 {
		t.Fatalf("delta sequence = %d, want 4", seq)
	}
}

// PROTOCOL §2: keepalive frames are not part of the sequence.
func TestReliablePongDoesNotConsumeSequence(t *testing.T) {
	mock, url := startStreamServer(t)
	conn := dialStream(t, url+"?protocol=reliable-v1", "secret-hub-token")
	if got := frameSequence(t, readStreamFrame(t, conn)); got != 1 {
		t.Fatalf("capabilities sequence = %d", got)
	}
	if err := conn.WriteJSON(map[string]any{"action": "subscribe_candlesticks", "symbol": "SOXL.US", "period": "1m", "session": "all"}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	var lastSeq uint64
	for range 2 {
		msg := readStreamFrame(t, conn)
		lastSeq = frameSequence(t, msg)
	}

	if err := conn.WriteJSON(map[string]any{"action": "ping"}); err != nil {
		t.Fatalf("ping: %v", err)
	}
	pong := readStreamFrame(t, conn)
	if pong["type"] != "pong" {
		t.Fatalf("frame after ping = %v, want pong", pong["type"])
	}
	if _, present := pong["sequence"]; present {
		t.Fatalf("pong consumed a sequence: %+v", pong)
	}

	mock.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, IsConfirmed: true, Candlestick: NormalizedCandlestick{
		Time: 1795617120, Timestamp: unixToISOUTC(1795617120), Session: TradeSessionIntraday, Close: 45, Volume: 1, Quality: CandleQualityConfirmed,
	}})
	msg := readStreamFrame(t, conn)
	if got, want := frameSequence(t, msg), lastSeq+1; got != want {
		t.Fatalf("sequence after pong = %d, want %d", got, want)
	}
}

// Legacy clients keep their exact stream: welcome first, no envelope fields.
func TestLegacyStreamHasNoReliableEnvelope(t *testing.T) {
	_, url := startStreamServer(t)
	conn := dialStream(t, url, "secret-hub-token")

	msg := readStreamFrame(t, conn)
	if msg["type"] != "welcome" {
		t.Fatalf("legacy first frame = %v, want welcome", msg["type"])
	}
	for _, field := range []string{"connectionId", "streamEpoch", "sequence", "sequenceScope"} {
		if _, present := msg[field]; present {
			t.Fatalf("legacy welcome carries reliable field %q: %+v", field, msg)
		}
	}
}

func TestUnsupportedStreamProtocolRejected(t *testing.T) {
	_, url := startStreamServer(t)
	header := http.Header{}
	header.Set("Authorization", "Bearer secret-hub-token")
	conn, resp, err := websocket.DefaultDialer.Dial(url+"?protocol=reliable-v2", header)
	if err == nil {
		_ = conn.Close()
		t.Fatal("unsupported protocol was accepted")
	}
	if resp == nil || resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %v, want 400", resp)
	}
	_ = resp.Body.Close()
}

// PROTOCOL §2: the sequence must never wrap. Exhaustion closes the connection so
// the client reconnects instead of accepting reordered state.
func TestReliableSequenceExhaustionClosesSocket(t *testing.T) {
	sock := newFakeSocket()
	reliable := newReliableOutboundSocket(sock, "cid", "epoch")
	reliable.seq = math.MaxUint64 - 1

	if err := reliable.Send([]byte(`{"type":"candlestick"}`)); err != nil {
		t.Fatalf("send near the limit: %v", err)
	}
	if err := reliable.Send([]byte(`{"type":"candlestick"}`)); err == nil {
		t.Fatal("exhausted sequence was wrapped instead of failing")
	}
	if sock.IsOpen() {
		t.Fatal("socket was not closed after sequence exhaustion")
	}

	sock.mu.Lock()
	defer sock.mu.Unlock()
	if len(sock.sent) != 1 {
		t.Fatalf("frames sent = %d, want the single pre-exhaustion frame", len(sock.sent))
	}
	if seq, _ := sock.sent[0]["sequence"].(string); seq != strconv.FormatUint(math.MaxUint64, 10) {
		t.Fatalf("sequence = %v, want %d", sock.sent[0]["sequence"], uint64(math.MaxUint64))
	}
}

// PROTOCOL §3: a reliable snapshot names its own publication barrier and carries
// row-level finality, while legacy keeps the bare candlestick array.
func TestReliableSnapshotCarriesWatermarkAndRowFinality(t *testing.T) {
	mock, url := startStreamServer(t)
	conn := dialStream(t, url+"?protocol=reliable-v1", "secret-hub-token")

	if got := frameSequence(t, readStreamFrame(t, conn)); got != 1 {
		t.Fatalf("capabilities sequence = %d", got)
	}
	if err := conn.WriteJSON(map[string]any{"action": "subscribe_candlesticks", "symbol": "SOXL.US", "period": "1m", "session": "all"}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if msg := readStreamFrame(t, conn); msg["type"] != "ack" {
		t.Fatalf("frame 2 = %v, want ack", msg["type"])
	}
	snapshot := readStreamFrame(t, conn)
	if snapshot["type"] != "candlesticks_snapshot" {
		t.Fatalf("frame 3 = %v, want snapshot", snapshot["type"])
	}
	seq := frameSequence(t, snapshot)
	if watermark, _ := snapshot["watermark"].(string); watermark != strconv.FormatUint(seq, 10) {
		t.Fatalf("watermark = %v, want the snapshot's own sequence %d", snapshot["watermark"], seq)
	}

	rows, _ := snapshot["candlesticks"].([]any)
	if len(rows) != 1 {
		t.Fatalf("snapshot rows = %d, want the seed row", len(rows))
	}
	row, ok := rows[0].(map[string]any)
	if !ok {
		t.Fatalf("reliable snapshot row = %+v, want a wrapped object", rows[0])
	}
	if _, wrapped := row["candlestick"].(map[string]any); !wrapped {
		t.Fatalf("row has no nested candlestick: %+v", row)
	}
	if confirmed, _ := row["isConfirmed"].(bool); confirmed {
		t.Fatalf("unconfirmed seed row claims isConfirmed: %+v", row)
	}
	if quality, _ := row["quality"].(string); quality != string(CandleQualityProvisional) {
		t.Fatalf("quality = %v, want PROVISIONAL", row["quality"])
	}
	if final, _ := row["finalKnown"].(bool); final {
		t.Fatalf("unconfirmed row claims finalKnown: %+v", row)
	}
	if _, present := row["revision"]; !present {
		t.Fatalf("row has no revision field: %+v", row)
	}
	if observed, present := row["observedAt"]; !present || observed != nil {
		t.Fatalf("unknown observedAt must be null, got %v (present=%v)", observed, present)
	}

	_ = mock
}

// PROTOCOL §2: an upstream epoch change delivers a reliable-shaped gap and then
// closes the old connection, so the client re-handshakes instead of stitching two
// epochs under one sequence scope.
func TestReliableEpochChangeSendsGapThenCloses(t *testing.T) {
	mock, url := startStreamServer(t)
	conn := dialStream(t, url+"?protocol=reliable-v1", "secret-hub-token")
	_ = frameSequence(t, readStreamFrame(t, conn))
	if err := conn.WriteJSON(map[string]any{"action": "subscribe_candlesticks", "symbol": "SOXL.US", "period": "1m", "session": "all"}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	for range 2 {
		readStreamFrame(t, conn)
	}

	mock.getListeners().OnEpochChange(2)

	// The reconnect is announced first (PROTOCOL §4), then the gap, then the close.
	if first := readStreamFrame(t, conn); first["type"] != "upstream_reconnected" {
		t.Fatalf("first frame after epoch change = %v, want upstream_reconnected", first["type"])
	}
	gap := readStreamFrame(t, conn)
	if gap["type"] != "gap" {
		t.Fatalf("frame after upstream_reconnected = %v, want gap", gap["type"])
	}
	if reason, _ := gap["reason"].(string); reason != "transport_epoch_changed" {
		t.Fatalf("gap reason = %v", gap["reason"])
	}
	if _, hasLegacyCode := gap["code"]; hasLegacyCode {
		t.Fatalf("reliable gap carries the legacy code field: %+v", gap)
	}
	if rangeKnown, _ := gap["rangeKnown"].(bool); rangeKnown {
		t.Fatalf("gap claims a known range: %+v", gap)
	}
	if symbols, ok := gap["affectedSymbols"].([]any); !ok || len(symbols) != 0 {
		t.Fatalf("affectedSymbols = %v, want an empty array", gap["affectedSymbols"])
	}
	frameSequence(t, gap)

	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	var ignored map[string]any
	if err := conn.ReadJSON(&ignored); err == nil {
		t.Fatalf("connection stayed open after the epoch gap: %+v", ignored)
	}
}

// Legacy clients keep the legacy gap shape and stay connected.
func TestLegacyEpochChangeKeepsLegacyGap(t *testing.T) {
	mock, url := startStreamServer(t)
	conn := dialStream(t, url, "secret-hub-token")
	if msg := readStreamFrame(t, conn); msg["type"] != "welcome" {
		t.Fatalf("first frame = %v", msg["type"])
	}

	mock.getListeners().OnEpochChange(3)

	gap := readStreamFrame(t, conn)
	if gap["type"] != "gap" || gap["code"] != "TRANSPORT_EPOCH_CHANGED" {
		t.Fatalf("legacy gap = %+v, want TRANSPORT_EPOCH_CHANGED", gap)
	}
	if _, present := gap["reason"]; present {
		t.Fatalf("legacy gap gained a reliable field: %+v", gap)
	}
	if err := conn.WriteJSON(map[string]any{"action": "ping"}); err != nil {
		t.Fatalf("legacy connection closed after epoch change: %v", err)
	}
	if pong := readStreamFrame(t, conn); pong["type"] != "pong" {
		t.Fatalf("frame after ping = %v, want pong", pong["type"])
	}
}

// Legacy snapshots keep the bare candlestick array, no watermark, no row wrapper.
func TestLegacySnapshotKeepsBareRows(t *testing.T) {
	_, url := startStreamServer(t)
	legacy := dialStream(t, url, "secret-hub-token")
	if msg := readStreamFrame(t, legacy); msg["type"] != "welcome" {
		t.Fatalf("legacy first frame = %v", msg["type"])
	}
	if err := legacy.WriteJSON(map[string]any{"action": "subscribe_candlesticks", "symbol": "SOXL.US", "period": "1m", "session": "all"}); err != nil {
		t.Fatalf("legacy subscribe: %v", err)
	}
	var snapshot map[string]any
	for range 2 {
		msg := readStreamFrame(t, legacy)
		if msg["type"] == "candlesticks_snapshot" {
			snapshot = msg
		}
	}
	if snapshot == nil {
		t.Fatal("legacy snapshot missing")
	}
	if _, wrapped := snapshot["watermark"]; wrapped {
		t.Fatalf("legacy snapshot carries a watermark: %+v", snapshot)
	}
	rows, _ := snapshot["candlesticks"].([]any)
	if len(rows) != 1 {
		t.Fatalf("legacy rows = %d", len(rows))
	}
	if bare, ok := rows[0].(map[string]any); !ok || bare["time"] == nil {
		t.Fatalf("legacy row is not a bare candlestick: %+v", rows[0])
	}
}

// PROTOCOL §4: transport recovery completion is a frame, not an inference. READY
// means transport normal only; the frame names the symbols whose tails were rebuilt.
func TestReliableSubscriptionRecoveredFrame(t *testing.T) {
	mock, url := startStreamServer(t)
	conn := dialStream(t, url+"?protocol=reliable-v1", "secret-hub-token")
	_ = frameSequence(t, readStreamFrame(t, conn))
	if err := conn.WriteJSON(map[string]any{"action": "subscribe_candlesticks", "symbol": "SOXL.US", "period": "1m", "session": "all"}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	for range 2 {
		readStreamFrame(t, conn)
	}

	// A non-READY transition must not produce a recovery frame.
	mock.getListeners().OnRecoveryState(RecoveryStateDegraded)

	mock.getListeners().OnRecoveryState(RecoveryStateReady)
	recovered := readStreamFrame(t, conn)
	if recovered["type"] != "subscription_recovered" {
		t.Fatalf("frame after READY = %v, want subscription_recovered", recovered["type"])
	}
	if state, _ := recovered["recoveryState"].(string); state != RecoveryStateReady {
		t.Fatalf("recoveryState = %v, want READY", recovered["recoveryState"])
	}
	symbols, _ := recovered["symbols"].([]any)
	if len(symbols) == 0 {
		t.Fatalf("subscription_recovered carries no symbols: %+v", recovered)
	}
	frameSequence(t, recovered)
}

// PROTOCOL §4: an invalidation reaches a reliable client as a gap with the affected
// symbols and, when the hub can bound it, the half-open UTC interval.
func TestReliableInvalidationGapCarriesRange(t *testing.T) {
	mock, url := startStreamServer(t)
	conn := dialStream(t, url+"?protocol=reliable-v1", "secret-hub-token")
	_ = frameSequence(t, readStreamFrame(t, conn))
	if err := conn.WriteJSON(map[string]any{"action": "subscribe_candlesticks", "symbol": "SOXL.US", "period": "1m", "session": "all"}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	for range 2 {
		readStreamFrame(t, conn)
	}

	from, to := int64(1796394600), int64(1796395200)
	mock.getListeners().OnCandlestick(NormalizedPushCandlestick{
		Symbol: "SOXL.US", Period: Period1m,
		Candlestick: NormalizedCandlestick{Ambiguous: true, Quality: CandleQualityProvisional},
		Gap:         &CandleGap{From: from, To: to, Reason: "calendar:stale"},
	})

	msg := readStreamFrame(t, conn)
	if msg["type"] == "error" {
		t.Fatalf("reliable client got a legacy error frame instead of a gap: %+v", msg)
	}
	if msg["type"] != "gap" {
		t.Fatalf("frame = %v, want gap", msg["type"])
	}
	if reason, _ := msg["reason"].(string); reason != "calendar:stale" {
		t.Fatalf("gap reason = %v", msg["reason"])
	}
	symbols, _ := msg["affectedSymbols"].([]any)
	if len(symbols) != 1 || symbols[0] != "SOXL.US" {
		t.Fatalf("affectedSymbols = %v", msg["affectedSymbols"])
	}
	if known, _ := msg["rangeKnown"].(bool); !known {
		t.Fatalf("gap did not report a known range: %+v", msg)
	}
	if start, _ := msg["start"].(string); start != unixToISOUTC(from) {
		t.Fatalf("gap start = %v, want %s", msg["start"], unixToISOUTC(from))
	}
	if end, _ := msg["end"].(string); end != unixToISOUTC(to) {
		t.Fatalf("gap end = %v, want %s", msg["end"], unixToISOUTC(to))
	}
}

// Legacy clients keep the error frame; the reliable gap shape is not their contract.
func TestLegacyInvalidationKeepsErrorFrame(t *testing.T) {
	mock, url := startStreamServer(t)
	conn := dialStream(t, url, "secret-hub-token")
	if msg := readStreamFrame(t, conn); msg["type"] != "welcome" {
		t.Fatalf("first frame = %v", msg["type"])
	}
	if err := conn.WriteJSON(map[string]any{"action": "subscribe_candlesticks", "symbol": "SOXL.US", "period": "1m", "session": "all"}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	for range 2 {
		readStreamFrame(t, conn)
	}

	mock.getListeners().OnCandlestick(NormalizedPushCandlestick{
		Symbol: "SOXL.US", Period: Period1m,
		Candlestick: NormalizedCandlestick{Ambiguous: true, Quality: CandleQualityProvisional},
		Gap:         &CandleGap{From: 1796394600, To: 1796395200, Reason: "calendar:stale"},
	})

	msg := readStreamFrame(t, conn)
	if msg["type"] != "error" || msg["code"] != "CANDLE_AMBIGUOUS" {
		t.Fatalf("legacy frame = %+v, want a CANDLE_AMBIGUOUS error", msg)
	}
	if _, present := msg["affectedSymbols"]; present {
		t.Fatalf("legacy error gained reliable fields: %+v", msg)
	}
}

// The capability frame is a contract surface: a field appearing or disappearing
// here is a wire change MDS must agree on, so the exact set is pinned.
func TestReliableCapabilitiesFieldSet(t *testing.T) {
	_, url := startStreamServer(t)
	conn := dialStream(t, url+"?protocol=reliable-v1", "secret-hub-token")
	msg := readStreamFrame(t, conn)
	if msg["type"] != "capabilities" {
		t.Fatalf("first frame = %v", msg["type"])
	}
	want := map[string]bool{
		"type": true, "protocol": true, "hubCommit": true, "clientId": true,
		"maxSubscriptions": true, "sequenceScope": true, "features": true,
		"connectionId": true, "streamEpoch": true, "sequence": true,
		"recoveryState": true, "upstreamEpoch": true,
	}
	for field := range want {
		if _, present := msg[field]; !present {
			t.Fatalf("capabilities missing %q: %+v", field, msg)
		}
	}
	for field := range msg {
		if !want[field] {
			t.Fatalf("capabilities has undocumented field %q: %+v", field, msg)
		}
	}
}

// PROTOCOL §4: a reconnect is a frame, not something the client has to infer from a
// gap. It carries the recovery state and the new generation, and precedes the gap that
// closes the old connection.
func TestReliableUpstreamReconnectedBeforeGap(t *testing.T) {
	mock, url := startStreamServer(t)
	conn := dialStream(t, url+"?protocol=reliable-v1", "secret-hub-token")
	_ = frameSequence(t, readStreamFrame(t, conn)) // capabilities
	if err := conn.WriteJSON(map[string]any{"action": "subscribe_candlesticks", "symbol": "SOXL.US", "period": "1m", "session": "all"}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	for range 2 {
		readStreamFrame(t, conn)
	}

	mock.getListeners().OnEpochChange(4)

	reconnected := readStreamFrame(t, conn)
	if reconnected["type"] != "upstream_reconnected" {
		t.Fatalf("first frame after reconnect = %v, want upstream_reconnected", reconnected["type"])
	}
	if epoch, _ := reconnected["epoch"].(float64); int64(epoch) != 4 {
		t.Fatalf("upstream_reconnected.epoch = %v, want 4", reconnected["epoch"])
	}
	if state, _ := reconnected["recoveryState"].(string); state == "" {
		t.Fatal("upstream_reconnected carries no recoveryState")
	}
	frameSequence(t, reconnected)

	gap := readStreamFrame(t, conn)
	if gap["type"] != "gap" || gap["reason"] != "transport_epoch_changed" {
		t.Fatalf("frame after upstream_reconnected = %+v, want the epoch gap", gap)
	}
	frameSequence(t, gap)
}

// subscription_recovered names the generation it recovered, so a collector can tie the
// ready frame to the epoch whose tails were rebuilt.
func TestSubscriptionRecoveredCarriesEpoch(t *testing.T) {
	mock, url := startStreamServer(t)
	// A legacy client survives the epoch change, which records the new generation.
	legacy := dialStream(t, url, "secret-hub-token")
	_ = readStreamFrame(t, legacy) // welcome
	mock.getListeners().OnEpochChange(5)

	conn := dialStream(t, url+"?protocol=reliable-v1", "secret-hub-token")
	_ = frameSequence(t, readStreamFrame(t, conn)) // capabilities

	mock.getListeners().OnRecoveryState(RecoveryStateReady)
	recovered := readStreamFrame(t, conn)
	if recovered["type"] != "subscription_recovered" {
		t.Fatalf("frame after READY = %v", recovered["type"])
	}
	if epoch, _ := recovered["epoch"].(float64); int64(epoch) != 5 {
		t.Fatalf("subscription_recovered.epoch = %v, want the generation 5", recovered["epoch"])
	}
	if state, _ := recovered["recoveryState"].(string); state != RecoveryStateReady {
		t.Fatalf("recoveryState = %v", recovered["recoveryState"])
	}
}
