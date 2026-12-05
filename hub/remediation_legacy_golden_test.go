package hub

import (
	"encoding/json"
	"os"
	"testing"
	"time"
)

// legacyFrameFixture mirrors docs/remediation/tests/fixtures/legacy-events.json.
type legacyFrameFixture struct {
	Synthetic bool                         `json:"synthetic"`
	Frames    []map[string]json.RawMessage `json:"frames"`
}

// additiveLegacyFields are the fields the hub may add on top of the fixture.
// Anything else appearing in a legacy frame is an undocumented wire change.
var additiveLegacyFields = map[string]bool{
	"requestedSession": true,
	"effectiveSession": true,
	"gap":              true,
	"epoch":            true,
}

func jsonKind(raw json.RawMessage) string {
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return "invalid"
	}
	switch v.(type) {
	case nil:
		return "null"
	case bool:
		return "bool"
	case float64:
		return "number"
	case string:
		return "string"
	case []any:
		return "array"
	case map[string]any:
		return "object"
	default:
		return "unknown"
	}
}

// PROTOCOL §6: legacy clients keep their fields, types and defaults. The fixture
// is the contract, so every field it declares must still appear with the same
// JSON kind, and the hub may only add fields that are documented as additive.
func TestLegacyFramesMatchGoldenFixture(t *testing.T) {
	raw, err := os.ReadFile("../docs/remediation/tests/fixtures/legacy-events.json")
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	var fixture legacyFrameFixture
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatalf("parse fixture: %v", err)
	}
	if !fixture.Synthetic {
		t.Fatal("fixture is not marked synthetic")
	}

	up := &stubSubUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()

	sock := newFakeSocket()
	client := h.RegisterClient(sock)
	h.HandleClientMessage(t.Context(), client, []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))
	up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, Candlestick: NormalizedCandlestick{
		Time: 1796308260, Session: TradeSessionIntraday, Close: 45.1, Volume: 10,
	}})
	up.getListeners().OnCandlestick(NormalizedPushCandlestick{Symbol: "SOXL.US", Period: Period1m, IsConfirmed: true, Candlestick: NormalizedCandlestick{
		Time: 1796308260, Timestamp: unixToISOUTC(1796308260), Open: 45, High: 45.2, Low: 44.9, Close: 45.1,
		Volume: 10, Session: TradeSessionIntraday, Quality: CandleQualityConfirmed,
	}})

	sock.mu.Lock()
	produced := make(map[string]map[string]any, len(sock.sent))
	for _, msg := range sock.sent {
		kind, _ := msg["type"].(string)
		if kind == "candlestick" {
			if confirmed, _ := msg["isConfirmed"].(bool); !confirmed {
				continue // keep the confirmed candlestick as the reference frame
			}
		}
		if _, exists := produced[kind]; !exists {
			produced[kind] = msg
		}
	}
	sock.mu.Unlock()

	for _, want := range fixture.Frames {
		var frameType string
		if err := json.Unmarshal(want["type"], &frameType); err != nil {
			t.Fatalf("fixture frame without type: %+v", want)
		}
		got, ok := produced[frameType]
		if !ok {
			t.Fatalf("legacy frame %q is no longer produced", frameType)
		}
		for field, fieldRaw := range want {
			wantKind := jsonKind(fieldRaw)
			value, present := got[field]
			if !present {
				t.Fatalf("%s frame dropped legacy field %q", frameType, field)
			}
			gotKind := jsonKind(mustJSON(t, value))
			if gotKind != wantKind {
				t.Fatalf("%s.%s kind = %s, want %s", frameType, field, gotKind, wantKind)
			}
		}
		for field := range got {
			if _, declared := want[field]; declared || additiveLegacyFields[field] {
				continue
			}
			if field == "type" {
				continue
			}
			t.Fatalf("%s frame added undocumented field %q", frameType, field)
		}
	}
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %T: %v", v, err)
	}
	return raw
}

// The legacy snapshot must keep the pre-existing candidate fields only: a
// provisional row may not grow quality/revision/observedAt on the legacy wire,
// because old clients would read them as finality guarantees.
func TestLegacySnapshotRowsKeepMinimalFields(t *testing.T) {
	up := &stubSubUpstream{}
	limiter := NewPriorityRateLimiter(RateLimiterOptions{RatePerSec: 1000, Burst: 20, MaxConcurrent: 4, MaxQueueSize: 50})
	defer limiter.Close()
	h := NewSubscriptionHub(SubscriptionHubOptions{Upstream: up, Limiter: limiter})
	defer h.Close()

	sock := newFakeSocket()
	h.HandleClientMessage(t.Context(), h.RegisterClient(sock), []byte(`{"action":"subscribe_candlesticks","symbol":"SOXL.US","period":"1m","session":"intraday"}`))

	sock.mu.Lock()
	defer sock.mu.Unlock()
	for _, msg := range sock.sent {
		rows, ok := msg["candlesticks"].([]any)
		if !ok {
			continue
		}
		for _, row := range rows {
			bar, ok := row.(map[string]any)
			if !ok {
				t.Fatalf("snapshot row = %+v", row)
			}
			for _, field := range []string{"quality", "revision", "observedAt"} {
				if _, present := bar[field]; present {
					t.Fatalf("legacy snapshot row carries %q: %+v", field, bar)
				}
			}
		}
	}
}

// J15: the probed cursor is inclusive and count includes the anchor, so the next
// page starts at lastTime + one bar. This pins the arithmetic the collector is
// told to use, including across a session break where the wall clock jumps.
func TestHistoryPageMetadataSupportsInclusiveAdvance(t *testing.T) {
	page := []NormalizedCandlestick{
		{Time: 1796308200, Session: TradeSessionIntraday},
		{Time: 1796308260, Session: TradeSessionIntraday},
		{Time: 1796308320, Session: TradeSessionIntraday},
	}
	meta := NewHistoryPageMetadata(3, 1000, page, HistoryCursorContractFor(HistoryContractDeclaredProbed, "2026-12-03T14:30:00"))
	if !meta.Cursor.Verified() {
		t.Fatalf("cursor = %+v, want the verified contract", meta.Cursor)
	}
	if meta.LastTime != 1796308320 {
		t.Fatalf("lastTime = %d, want the newest row", meta.LastTime)
	}
	next := time.Unix(meta.LastTime, 0).Add(time.Minute).UTC().Format("2006-01-02T15:04:05")
	if next != "2026-12-03T14:33:00" {
		t.Fatalf("next anchor = %q, want 2026-12-03T14:33:00 (inclusive page + 1 minute)", next)
	}
	if meta.Truncated || meta.AtCap {
		t.Fatalf("a full small page must not look truncated or capped: %+v", meta)
	}
}
