package historyapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"github.com/gorilla/websocket"
)

const wsPath = "/v3/revision-ws?symbol=US:AAPL&period=1m&session=regular&adjustment=none"

func TestRevisionWSNetworkAckReplay(t *testing.T) {
	d := wsDataset()
	start := streamCursor(d, 9007199254740993)
	var reads atomic.Int32
	fixture := cursorFixture{events: func(got storage.Dataset, p *storage.EventCursor) (storage.EventPage, error) {
		reads.Add(1)
		if got != d || p == nil || p.DatabaseID != start.DatabaseID || p.DatasetHash != start.DatasetHash {
			return storage.EventPage{}, storage.ErrCursor
		}
		return wsPage(d, p.EventID+1), nil
	}}
	srv := httptest.NewServer(handler(t, fixture, nil))
	defer srv.Close()
	dialer := websocket.Dialer{Subprotocols: []string{revisionWSProtocol}, HandshakeTimeout: time.Second}
	base := "ws" + strings.TrimPrefix(srv.URL, "http") + wsPath
	path := base + "&cursor=" + eventToken(start)
	auth := http.Header{"Authorization": {"Bearer " + cfg.Token}}
	dial := func(path string) *websocket.Conn {
		t.Helper()
		c, _, e := dialer.Dial(path, auth)
		if e != nil {
			t.Fatal(e)
		}
		if c.Subprotocol() != revisionWSProtocol {
			t.Fatal(c.Subprotocol())
		}
		_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	read := func(c *websocket.Conn) revisionMessage {
		t.Helper()
		var m revisionMessage
		if e := c.ReadJSON(&m); e != nil {
			t.Fatal(e)
		}
		return m
	}
	c := dial(path)
	m := read(c)
	if m.Type != "revisions" || m.Page == nil || m.Page.Events[0].ID != "9007199254740994" || reads.Load() != 1 {
		t.Fatal(m, reads.Load())
	}
	// A wrong ACK must not read the next page or advance the cursor.
	if e := c.WriteMessage(websocket.TextMessage, []byte("wrong")); e != nil {
		t.Fatal(e)
	}
	if e := read(c); e.Type != "error" || e.Error != "invalid_ack" || reads.Load() != 1 {
		t.Fatal(e, reads.Load())
	}
	_ = c.Close()
	c = dial(path)
	replay := read(c)
	if replay.Page == nil || replay.Page.Cursor != m.Page.Cursor || replay.Page.Events[0].ID != m.Page.Events[0].ID {
		t.Fatal(replay)
	}
	if e := c.WriteMessage(websocket.TextMessage, []byte(replay.Page.Cursor)); e != nil {
		t.Fatal(e)
	}
	next := read(c)
	if next.Page == nil || next.Page.Events[0].ID != "9007199254740995" || reads.Load() != 3 {
		t.Fatal(next, reads.Load())
	}
	_ = c.Close()
	// Reconnect from last applied cursor, not the last delivered page.
	c = dial(base + "&cursor=" + replay.Page.Cursor)
	if again := read(c); again.Page == nil || again.Page.Cursor != next.Page.Cursor {
		t.Fatal(again)
	}
	_ = c.Close()
	for _, tc := range []struct {
		path string
		h    http.Header
		code int
	}{{path, nil, 401}, {path, http.Header{"Authorization": {"Bearer " + cfg.Token}, "Origin": {"http://evil.invalid"}}, 403}, {path + "&scope=other", auth, 400}, {strings.Replace(path, "US:AAPL", "700.HK", 1), auth, 409}} {
		c, resp, e := dialer.Dial(tc.path, tc.h)
		if c != nil {
			_ = c.Close()
		}
		if e == nil || resp == nil || resp.StatusCode != tc.code {
			t.Fatal(e, resp, tc.code)
		}
		resp.Body.Close()
	}
}

func TestRevisionWSBoundAndExpiry(t *testing.T) {
	d := wsDataset()
	fixture := cursorFixture{events: func(_ storage.Dataset, p *storage.EventCursor) (storage.EventPage, error) {
		if p != nil {
			return storage.EventPage{}, storage.ErrCursorExpired
		}
		return wsPage(d, 1), nil
	}}
	srv := httptest.NewServer(revisionWSHandler(fixture, cfg, time.Millisecond, time.Second, 1, 2))
	defer srv.Close()
	dialer := websocket.Dialer{Subprotocols: []string{revisionWSProtocol}, HandshakeTimeout: time.Second}
	path := "ws" + strings.TrimPrefix(srv.URL, "http") + wsPath
	c, _, e := dialer.Dial(path, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	var m revisionMessage
	if e = c.ReadJSON(&m); e != nil || m.Page == nil {
		t.Fatal(m, e)
	}
	other, resp, e := dialer.Dial(path, nil)
	if other != nil {
		other.Close()
	}
	if e == nil || resp == nil || resp.StatusCode != 429 {
		t.Fatal(resp, e)
	}
	resp.Body.Close()
	if e = c.WriteMessage(websocket.TextMessage, []byte(m.Page.Cursor)); e != nil {
		t.Fatal(e)
	}
	m = revisionMessage{}
	if e = c.ReadJSON(&m); e != nil || m.Type != "error" || m.Error != "resync_required" || m.Page != nil {
		t.Fatal(m, e)
	}
}

func TestRevisionWSNoAckCloses(t *testing.T) {
	d := wsDataset()
	var reads atomic.Int32
	fixture := cursorFixture{events: func(_ storage.Dataset, _ *storage.EventCursor) (storage.EventPage, error) {
		reads.Add(1)
		return wsPage(d, 1), nil
	}}
	srv := httptest.NewServer(revisionWSHandler(fixture, cfg, time.Millisecond, time.Second, 1, 16))
	defer srv.Close()
	dialer := websocket.Dialer{Subprotocols: []string{revisionWSProtocol}, HandshakeTimeout: 2 * time.Second}
	c, _, e := dialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+wsPath, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	var m revisionMessage
	if e = c.ReadJSON(&m); e != nil || m.Page == nil {
		t.Fatal(m, e)
	}
	if _, _, e = c.ReadMessage(); e == nil || reads.Load() != 1 {
		t.Fatal("no ACK must not advance", e, reads.Load())
	}
	if ne, ok := e.(interface{ Timeout() bool }); ok && ne.Timeout() {
		t.Fatal("client timed out instead of server closing", e)
	}
}
