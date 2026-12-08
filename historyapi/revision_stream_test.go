package historyapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

const streamPath = "/v3/revision-stream?symbol=US:AAPL&period=1m&session=regular&adjustment=none"

func streamCursor(d storage.Dataset, id int64) storage.EventCursor {
	k, _ := d.Key()
	sum := sha256.Sum256([]byte(k))
	return storage.EventCursor{DatabaseID: "0123456789abcdef0123456789abcdef", DatasetHash: hex.EncodeToString(sum[:]), EventID: id}
}
func TestRevisionStreamResumeAndAuth(t *testing.T) {
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: cfg.Source, Scope: cfg.Scope, Basis: cfg.Basis}
	start := streamCursor(d, 9007199254740993)
	fixture := cursorFixture{events: func(got storage.Dataset, p *storage.EventCursor) (storage.EventPage, error) {
		if got != d || p == nil || p.DatabaseID != start.DatabaseID || p.DatasetHash != start.DatasetHash {
			return storage.EventPage{}, storage.ErrCursor
		}
		n := *p
		n.EventID++
		o := storage.Observation{Bar: hub.Bar{OpenAt: 20, Open: "10", High: "12", Low: "9", Close: "11", Volume: 1}, ReceivedAt: 100, Revision: n.EventID, CommitID: n.EventID}
		return storage.EventPage{Cursor: n, Events: []storage.Event{{ID: n.EventID, Dataset: d, Type: "bar.revised", Observation: o}}}, nil
	}}
	h := handler(t, fixture, nil)
	path := streamPath + "&cursor=" + eventToken(start)
	for _, tc := range []struct {
		path, token string
		code        int
	}{{path, "", 401}, {path + "&scope=other", cfg.Token, 400}, {strings.Replace(path, "US:AAPL", "700.HK", 1), cfg.Token, 409}, {streamPath + "&cursor=bad", cfg.Token, 400}} {
		if w := call(h, "GET", tc.path, "", tc.token); w.Code != tc.code {
			t.Fatal(tc, w.Code, w.Body)
		}
	}
	srv := httptest.NewServer(revisionStreamHandler(fixture, cfg, time.Millisecond, time.Second, 2, 2))
	defer srv.Close()
	get := func(p string) string {
		client := &http.Client{Timeout: 2 * time.Second}
		resp, e := client.Get(srv.URL + p)
		if e != nil {
			t.Fatal(e)
		}
		defer resp.Body.Close()
		b, e := io.ReadAll(resp.Body)
		if e != nil || resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/event-stream" {
			t.Fatal(e, resp.StatusCode, string(b))
		}
		return string(b)
	}
	a := get(path)
	if strings.Count(a, "event: revisions\n") != 2 || strings.Contains(a, "\nid:") || !strings.Contains(a, `"event_id":"9007199254740994"`) || !strings.Contains(a, `"event_id":"9007199254740995"`) {
		t.Fatal(a)
	}
	// Replay from the same acknowledged cursor, not from last delivered bytes.
	if b := get(path); a != b {
		t.Fatal(a, b)
	}
	next := start
	next.EventID++
	if b := get(streamPath + "&cursor=" + eventToken(next)); !strings.Contains(b, `"event_id":"9007199254740995"`) || strings.Contains(b, `"event_id":"9007199254740994"`) {
		t.Fatal(b)
	}
}

func TestRevisionStreamBoundAndCursorFailure(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	r := cursorFixture{events: func(d storage.Dataset, p *storage.EventCursor) (storage.EventPage, error) {
		close(entered)
		<-release
		return storage.EventPage{}, storage.ErrCursor
	}}
	h := revisionStreamHandler(r, cfg, time.Millisecond, time.Second, 1, 2)
	done := make(chan int, 1)
	go func() { done <- call(h, "GET", streamPath, "", cfg.Token).Code }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("no admitted read")
	}
	if w := call(h, "GET", streamPath, "", cfg.Token); w.Code != 429 {
		t.Fatal(w.Code)
	}
	close(release)
	if code := <-done; code != 409 {
		t.Fatal(code)
	}
	// A failure after the first frame is a terminal error, never an advanced cursor.
	reads := 0
	r.events = func(d storage.Dataset, p *storage.EventCursor) (storage.EventPage, error) {
		reads++
		if reads > 1 {
			return storage.EventPage{}, storage.ErrCursor
		}
		return storage.EventPage{Cursor: streamCursor(d, 0)}, nil
	}
	srv := httptest.NewServer(revisionStreamHandler(r, cfg, time.Millisecond, time.Second, 1, 2))
	defer srv.Close()
	client := &http.Client{Timeout: 2 * time.Second}
	resp, e := client.Get(srv.URL + streamPath)
	if e != nil {
		t.Fatal(e)
	}
	defer resp.Body.Close()
	b, e := io.ReadAll(resp.Body)
	if e != nil || !strings.Contains(string(b), "event: error\ndata: {\"error\":\"cursor_unavailable\"}") || strings.Count(string(b), "event: revisions") != 1 {
		t.Fatal(string(b), e)
	}
}

func TestRevisionStreamRejectsTransportCursorAndCorruptPage(t *testing.T) {
	fixture := cursorFixture{readFunc: func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		t.Fatal("history read")
		return storage.CacheView{}, nil
	}, events: func(d storage.Dataset, p *storage.EventCursor) (storage.EventPage, error) {
		return storage.EventPage{Cursor: streamCursor(d, 1)}, nil
	}}
	h := handler(t, fixture, nil)
	req := httptest.NewRequest("GET", streamPath, nil)
	req.Header.Set("Authorization", "Bearer "+cfg.Token)
	req.Header.Set("Last-Event-ID", "unexpected")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatal(w.Code)
	}
	if w = call(h, "GET", streamPath, "", cfg.Token); w.Code != 503 {
		t.Fatal(w.Code, w.Body)
	}
}
