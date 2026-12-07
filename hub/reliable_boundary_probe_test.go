package hub

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// Diagnostic probe for the 23/5 boundary: subscribe to a symbol with session=all and
// record which minute bars the hub actually synthesizes around 21:00 ET, where the
// exchange's pause hour ends. It is skipped unless LB_PROBE_WS_URL is set, so normal
// test runs never open a socket.
//
// Env:
//
//	LB_PROBE_WS_URL      ws://127.0.0.1:44130/v1/stream
//	LB_PROBE_WS_TOKEN    hub bearer token
//	LB_PROBE_SYMBOL      default SOXL.US
//	LB_PROBE_SECONDS     how long to watch, default 780 (13 minutes)
//	LB_PROBE_LOG         optional file to append the verdict to
func TestProbeOvernightBoundary21(t *testing.T) {
	url := os.Getenv("LB_PROBE_WS_URL")
	if url == "" {
		t.Skip("probe: LB_PROBE_WS_URL not set")
	}
	symbol := os.Getenv("LB_PROBE_SYMBOL")
	if symbol == "" {
		symbol = "SOXL.US"
	}
	seconds := 780
	if raw := os.Getenv("LB_PROBE_SECONDS"); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
			seconds = parsed
		}
	}

	header := map[string][]string{"Authorization": {"Bearer " + os.Getenv("LB_PROBE_WS_TOKEN")}}
	conn, _, err := websocket.DefaultDialer.Dial(url, header)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if err := conn.WriteJSON(map[string]any{
		"action": "subscribe_candlesticks", "symbol": symbol, "period": "1m", "session": "all",
	}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	type bar struct {
		at     time.Time
		volume int64
	}
	var after []bar // bars with local hour >= 21
	var before []bar
	deadline := time.Now().Add(time.Duration(seconds) * time.Second)
	_ = conn.SetReadDeadline(deadline)
	for time.Now().Before(deadline) {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			break
		}
		var msg map[string]any
		if json.Unmarshal(raw, &msg) != nil || msg["type"] != "candlestick" {
			continue
		}
		barMap, ok := msg["candlestick"].(map[string]any)
		if !ok || barMap["session"] != string(TradeSessionOvernight) {
			continue
		}
		stamp, _ := barMap["timestamp"].(string)
		parsed, err := time.Parse(time.RFC3339, stamp)
		if err != nil {
			continue
		}
		volume, _ := barMap["volume"].(float64)
		local := parsed.In(tzNewYork)
		entry := bar{at: local, volume: int64(volume)}
		if local.Hour() >= 21 {
			after = append(after, entry)
		} else {
			before = append(before, entry)
		}
		if len(after)+len(before) <= 6 {
			t.Logf("overnight bar %s vol=%d", local.Format("15:04"), entry.volume)
		}
	}

	verdict := fmt.Sprintf("window=%ds pre21_bars=%d post21_bars=%d symbol=%s",
		seconds, len(before), len(after), symbol)
	if len(after) > 0 {
		first := after[0].at
		for _, entry := range after {
			if entry.at.Before(first) {
				first = entry.at
			}
		}
		verdict += fmt.Sprintf(" first_post21=%s", first.Format("15:04"))
	}
	if late := func() int {
		count := 0
		for _, entry := range before {
			if entry.at.Hour() == 20 && entry.at.Minute() >= 55 {
				count++
			}
		}
		return count
	}(); late > 0 {
		verdict += fmt.Sprintf(" BARS_IN_PAUSE_TAIL=%d", late)
	}
	t.Logf("BOUNDARY %s", verdict)
	if path := os.Getenv("LB_PROBE_LOG"); path != "" {
		line := fmt.Sprintf("%s %s\n", time.Now().Format("2006-01-02T15:04:05-0700"), verdict)
		if f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644); err == nil {
			_, _ = f.WriteString(line)
			_ = f.Close()
		}
	}
	if len(after) == 0 {
		t.Fatalf("no overnight bar after 21:00 ET was synthesized in the window")
	}
	// A 20:55-20:59 bar would mean the pause hour is being bucketed as a session.
	if before != nil {
		for _, entry := range before {
			if entry.at.Hour() == 20 && entry.at.Minute() >= 55 {
				t.Fatalf("bar synthesized inside the maintenance pause: %s", entry.at.Format("15:04"))
			}
		}
	}
}
