package historyapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"strings"
	"testing"
)

type cursorFixture struct {
	readFunc
	snap   func(storage.Dataset, *storage.SnapshotCursor) (storage.SnapshotPage, error)
	events func(storage.Dataset, *storage.EventCursor) (storage.EventPage, error)
}

func (f cursorFixture) ReadSnapshot(_ context.Context, d storage.Dataset, _ storage.Interval, _ int, p *storage.SnapshotCursor) (storage.SnapshotPage, error) {
	return f.snap(d, p)
}
func (f cursorFixture) ReadEvents(_ context.Context, d storage.Dataset, p *storage.EventCursor, _ int) (storage.EventPage, error) {
	return f.events(d, p)
}
func TestCursorHTTPExactIntegerAndResume(t *testing.T) {
	const base = "?symbol=US:AAPL&period=1m&session=regular&adjustment=none"
	const bigID = int64(9007199254740993)
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: cfg.Source, Scope: cfg.Scope, Basis: cfg.Basis}
	k, _ := d.Key()
	sum := sha256.Sum256([]byte(k))
	cur := storage.EventCursor{DatabaseID: "0123456789abcdef0123456789abcdef", DatasetHash: hex.EncodeToString(sum[:]), EventID: bigID}
	pin := storage.SnapshotCursor{EventCursor: cur, CommitID: bigID}
	o := storage.Observation{Bar: hub.Bar{OpenAt: 20, Open: "10", High: "12", Low: "9", Close: "11", Volume: 1}, ReceivedAt: 100, Revision: bigID, CommitID: bigID}
	reads := 0
	r := cursorFixture{readFunc: func(context.Context, storage.Dataset, storage.Interval, int) (storage.CacheView, error) {
		t.Fatal("ordinary read")
		return storage.CacheView{}, nil
	}, snap: func(got storage.Dataset, p *storage.SnapshotCursor) (storage.SnapshotPage, error) {
		reads++
		if got != d || (p != nil && *p != pin) {
			t.Fatal(got, p)
		}
		return storage.SnapshotPage{Cursor: pin, Bars: []storage.Observation{o}}, nil
	}, events: func(got storage.Dataset, p *storage.EventCursor) (storage.EventPage, error) {
		reads++
		if got != d || p == nil || *p != cur {
			t.Fatal(got, p)
		}
		n := cur
		n.EventID++
		o.CommitID++
		return storage.EventPage{Cursor: n, Events: []storage.Event{{ID: n.EventID, Type: "bar.revised", Dataset: got, Observation: o}}}, nil
	}}
	h := handler(t, r, nil)
	path := "/v3/snapshot" + base + "&from=10&to=30"
	w := call(h, "GET", path, "", cfg.Token)
	var v struct {
		Cursor      string
		EventCursor string `json:"event_cursor"`
		Bars        []wireObservation
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &v) != nil || v.Cursor != snapshotToken(pin) || v.EventCursor != eventToken(cur) || v.Bars[0].Revision != "9007199254740993" || v.Bars[0].CommitID != "9007199254740993" {
		t.Fatal(w.Code, w.Body)
	}
	if w = call(h, "GET", path+"&cursor="+v.Cursor, "", cfg.Token); w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
	evPath := "/v3/revisions" + base + "&cursor=" + v.EventCursor
	if w = call(h, "GET", evPath, "", cfg.Token); w.Code != 200 || !strings.Contains(w.Body.String(), `"event_id":"9007199254740994"`) {
		t.Fatal(w.Code, w.Body)
	}
	for _, tc := range []struct {
		p, token string
		status   int
	}{{path, "", 401}, {path + "&scope=other", cfg.Token, 400}, {path + "&cursor=" + v.EventCursor, cfg.Token, 400}, {strings.Replace(evPath, "US:AAPL", "700.HK", 1), cfg.Token, 409}, {evPath + "&from=0", cfg.Token, 400}, {path + "&cursor=" + strings.Replace(v.Cursor, "9007199254740993", "09007199254740993", 1), cfg.Token, 400}} {
		if w = call(h, "GET", tc.p, "", tc.token); w.Code != tc.status {
			t.Fatal(tc, w.Code, w.Body)
		}
	}
	if reads != 3 {
		t.Fatal(reads)
	}
	if w = call(handler(t, r.readFunc, nil), "GET", path, "", cfg.Token); w.Code != 501 {
		t.Fatal(w.Code)
	}
	r.snap = func(storage.Dataset, *storage.SnapshotCursor) (storage.SnapshotPage, error) {
		return storage.SnapshotPage{}, storage.ErrCursor
	}
	if w = call(handler(t, r, nil), "GET", path+"&cursor="+v.Cursor, "", cfg.Token); w.Code != 409 {
		t.Fatal(w.Code)
	}
}
