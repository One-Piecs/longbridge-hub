// Minimal /v1/stream client for longbridge-hub.
//
//	go run ./docs/examples/stream_client_go -token "$LB_HUB_API_TOKEN"
//	go run ./docs/examples/stream_client_go -token "$LB_HUB_API_TOKEN" -reliable
//
// Legacy mode prints the frames an old client sees. Reliable mode negotiates
// protocol=reliable-v1: the first frame is capabilities (sequence 1), every frame
// carries connectionId/streamEpoch/sequence, and a reconnect arrives as
// upstream_reconnected -> gap -> close, so the client must reconnect instead of
// stitching two sequence scopes together.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"

	"github.com/gorilla/websocket"
)

func main() {
	url := flag.String("url", "ws://127.0.0.1:44130/v1/stream", "hub stream endpoint")
	token := flag.String("token", os.Getenv("LB_HUB_API_TOKEN"), "hub API token (never put it in the URL)")
	symbol := flag.String("symbol", "SOXL.US", "symbol to subscribe")
	period := flag.String("period", "1m", "period")
	session := flag.String("session", "all", "all|intraday (overnight bars only reach session=all)")
	reliable := flag.Bool("reliable", false, "negotiate protocol=reliable-v1")
	flag.Parse()

	if *token == "" {
		fmt.Fprintln(os.Stderr, "missing token: pass -token or set LB_HUB_API_TOKEN")
		os.Exit(2)
	}
	endpoint := *url
	if *reliable {
		endpoint += "?protocol=reliable-v1"
	}

	header := http.Header{}
	header.Set("Authorization", "Bearer "+*token)
	conn, resp, err := websocket.DefaultDialer.Dial(endpoint, header)
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		fmt.Fprintf(os.Stderr, "dial failed (http=%d): %v\n", status, err)
		os.Exit(1)
	}
	defer conn.Close()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	go func() {
		<-stop
		_ = conn.Close()
	}()

	if err := conn.WriteJSON(map[string]any{
		"action": "subscribe_candlesticks", "symbol": *symbol, "period": *period, "session": *session,
	}); err != nil {
		fmt.Fprintf(os.Stderr, "subscribe failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("subscribed %s %s session=%s (%s)\n", *symbol, *period, *session, map[bool]string{true: "reliable-v1", false: "legacy"}[*reliable])

	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			fmt.Printf("stream ended: %v\n", err)
			return
		}
		var msg map[string]any
		if err := json.Unmarshal(raw, &msg); err != nil {
			continue
		}
		switch typ, _ := msg["type"].(string); typ {
		case "capabilities":
			fmt.Printf("capabilities: protocol=%v sequenceScope=%v features=%v epoch=%v state=%v\n",
				msg["protocol"], msg["sequenceScope"], msg["features"], msg["upstreamEpoch"], msg["recoveryState"])
		case "candlesticks_snapshot":
			rows, _ := msg["candlesticks"].([]any)
			fmt.Printf("snapshot: %d rows watermark=%v sequence=%v\n", len(rows), msg["watermark"], msg["sequence"])
		case "candlestick":
			bar, _ := msg["candlestick"].(map[string]any)
			fmt.Printf("bar %v session=%v close=%v volume=%v confirmed=%v ambiguous=%v sequence=%v\n",
				bar["timestamp"], bar["session"], bar["close"], bar["volume"], msg["isConfirmed"], bar["ambiguous"], msg["sequence"])
		case "upstream_reconnected":
			fmt.Printf("upstream reconnected: epoch=%v state=%v\n", msg["epoch"], msg["recoveryState"])
		case "subscription_recovered":
			fmt.Printf("subscription recovered: epoch=%v state=%v symbols=%v\n", msg["epoch"], msg["recoveryState"], msg["symbols"])
		case "gap":
			fmt.Printf("GAP: reason=%v rangeKnown=%v start=%v end=%v -> reconcile history\n",
				msg["reason"], msg["rangeKnown"], msg["start"], msg["end"])
		case "error":
			fmt.Printf("error: code=%v message=%v\n", msg["code"], msg["message"])
		default:
			fmt.Printf("%s: %s\n", typ, compact(raw))
		}
	}
}

func compact(raw []byte) string {
	const limit = 160
	if len(raw) <= limit {
		return string(raw)
	}
	return string(raw[:limit]) + "…"
}
