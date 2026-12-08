package historyclient

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// Real wire test: initial checkpoint, lost connection after successful ACK,
// resume at the saved cursor without another checkpoint write for an empty page.
func TestConsumeWebSocketResume(t *testing.T) {
	prior, page := revisionFixture(t)
	var persisted atomic.Bool
	var attempts atomic.Int32
	repo := &signalCheckpoint{memoryCheckpoint: memoryCheckpoint{state: prior, exists: true}, saved: &persisted}
	up := websocket.Upgrader{Subprotocols: []string{wsProtocol}}
	acked := make(chan struct{}, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		expected := prior.Cursor
		if n == 2 {
			expected = page.Cursor
		}
		if r.URL.Path != "/v3/revision-ws" || r.URL.Query().Get("cursor") != expected || r.URL.Query().Has("limit") || r.Header.Get("Authorization") != "Bearer "+fixtureToken || r.Header.Get("Origin") != "" {
			t.Error("wrong request")
			w.WriteHeader(400)
			return
		}
		conn, e := up.Upgrade(w, r, nil)
		if e != nil {
			t.Error(e)
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		p := page
		if n == 2 {
			p.Events = []event{}
		}
		if e = conn.WriteJSON(struct {
			Type string    `json:"type"`
			Page eventPage `json:"page"`
		}{"revisions", p}); e != nil {
			t.Error(e)
			return
		}
		k, raw, e := conn.ReadMessage()
		if e != nil || k != websocket.TextMessage || string(raw) != page.Cursor || !persisted.Load() {
			t.Error("invalid ACK or not persisted", e)
			return
		}
		acked <- struct{}{}
	}))
	defer srv.Close()
	c, e := New(srv.URL, fixtureToken, 100)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stats, e := c.Consume(ctx, repo, dataset, prior.Interval, 2)
	if !errors.Is(e, ErrSessionBudget) || stats.Sessions != 2 || stats.Pages != 2 || repo.saves != 1 || attempts.Load() != 2 || len(acked) != 2 || repo.state.Cursor != page.Cursor {
		t.Fatal(stats, e, repo.saves, attempts.Load(), len(acked))
	}
}

type signalCheckpoint struct {
	memoryCheckpoint
	saved *atomic.Bool
}

func (r *signalCheckpoint) Save(ctx context.Context, expected string, p Checkpoint) error {
	if e := r.memoryCheckpoint.Save(ctx, expected, p); e != nil {
		return e
	}
	r.saved.Store(true)
	return nil
}
