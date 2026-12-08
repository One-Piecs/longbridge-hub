package persist

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historyapi"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestRevisionStreamReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "market.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "synthetic-demo", Scope: "local", Basis: "v1"}
	cfg := historyapi.Config{Token: "synthetic-test-token", Source: d.Source, Scope: d.Scope, Basis: d.Basis}
	o := storage.Observation{Bar: hub.Bar{OpenAt: 20, Open: "10", High: "12", Low: "9", Close: "11", Volume: 1}, ReceivedAt: 100}
	if _, err = s.Put(ctx, d, []storage.Observation{o}); err != nil {
		t.Fatal(err)
	}
	type page struct {
		Cursor string `json:"cursor"`
		Events []struct {
			ID   string `json:"event_id"`
			Type string `json:"type"`
		} `json:"events"`
	}
	read := func(s *storage.Store, cursor string) page {
		t.Helper()
		h, e := historyapi.New(s, nil, cfg)
		if e != nil {
			t.Fatal(e)
		}
		srv := httptest.NewServer(h)
		defer srv.Close()
		path := "/v3/revision-stream?symbol=AAPL.US&period=1m&session=regular&adjustment=none"
		if cursor != "" {
			path += "&cursor=" + url.QueryEscape(cursor)
		}
		req, e := http.NewRequest("GET", srv.URL+path, nil)
		if e != nil {
			t.Fatal(e)
		}
		req.Header.Set("Authorization", "Bearer "+cfg.Token)
		client := &http.Client{Timeout: 5 * time.Second}
		resp, e := client.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatal(resp.StatusCode)
		}
		sc := bufio.NewScanner(resp.Body)
		if !sc.Scan() || sc.Text() != "event: revisions" || !sc.Scan() || !strings.HasPrefix(sc.Text(), "data: ") {
			t.Fatal("invalid frame", sc.Err())
		}
		var p page
		if e = json.Unmarshal([]byte(strings.TrimPrefix(sc.Text(), "data: ")), &p); e != nil {
			t.Fatal(e)
		}
		if !sc.Scan() || sc.Text() != "" {
			t.Fatal("incomplete frame", sc.Err())
		}
		return p
	}
	first := read(s, "")
	if len(first.Events) != 1 || first.Events[0].Type != "bar.observed" || first.Cursor == "" {
		t.Fatal(first)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	other := d
	other.Scope = "other"
	if _, err = s2.Put(ctx, other, []storage.Observation{o}); err != nil {
		t.Fatal(err)
	}
	o.Bar.Close = "12"
	o.ReceivedAt++
	if _, err = s2.Put(ctx, d, []storage.Observation{o}); err != nil {
		t.Fatal(err)
	}
	next := read(s2, first.Cursor)
	if len(next.Events) != 1 || next.Events[0].Type != "bar.revised" || next.Events[0].ID == first.Events[0].ID || next.Cursor == first.Cursor {
		t.Fatal(first, next)
	}
	replay := read(s2, first.Cursor)
	if replay.Cursor != next.Cursor || len(replay.Events) != 1 || replay.Events[0] != next.Events[0] {
		t.Fatal(replay, next)
	}
}
