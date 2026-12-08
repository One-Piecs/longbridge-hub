package historyclient

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

const fixtureToken = "synthetic-test-token"
const bigID int64 = 9007199254740993

var dataset = storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "fixture", Scope: "local", Basis: "date-v1"}

func tokens(id, commit int64) (string, string) {
	k, _ := dataset.Key()
	h := sha256.Sum256([]byte(k))
	suffix := fmt.Sprintf(".0123456789abcdef0123456789abcdef.%s.%d", hex.EncodeToString(h[:]), id)
	return "s1" + suffix + "." + strconv.FormatInt(commit, 10), "e1" + suffix
}
func bar(at, rev, commit int64) wireBar {
	confirmed := false
	end := at + 1
	return wireBar{Bar: hub.Bar{OpenAt: at, CloseAt: &end, Open: "10", High: "12", Low: "9", Close: "11", Volume: 1, Confirmed: &confirmed}, ReceivedAt: 1000, Revision: strconv.FormatInt(rev, 10), CommitID: strconv.FormatInt(commit, 10)}
}
func TestPinnedLoadAndAtomicPoll(t *testing.T) {
	pin, initial := tokens(bigID, bigID)
	_, next := tokens(bigID+3, bigID+2)
	var calls atomic.Int32
	var mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		q := r.URL.Query()
		if r.Header.Get("Authorization") != "Bearer "+fixtureToken || q.Get("symbol") != dataset.Symbol || q.Get("limit") != "256" || q.Has("scope") {
			t.Error("invalid request")
			w.WriteHeader(400)
			return
		}
		switch r.URL.Path {
		case "/v3/snapshot":
			p := snapshotPage{Dataset: dataset, Cursor: pin, EventCursor: initial, Bars: []wireBar{}}
			switch q.Get("from") {
			case "1":
				if q.Has("cursor") {
					t.Error("initial pin")
				}
				for i := int64(1); i <= 256; i++ {
					p.Bars = append(p.Bars, bar(i, 1, bigID))
				}
				n := int64(257)
				p.NextFrom = &n
			case "257":
				if q.Get("cursor") != pin {
					t.Error("missing pin")
				}
				p.Bars = append(p.Bars, bar(257, 1, bigID))
				if mode.Load() == 1 {
					p.Cursor, _ = tokens(bigID+1, bigID+1)
				}
			default:
				t.Error("bad pagination")
			}
			_ = json.NewEncoder(w).Encode(p)
		case "/v3/revisions":
			if q.Get("cursor") != initial {
				t.Error("wrong resume cursor")
			}
			if mode.Load() == 2 {
				w.WriteHeader(409)
				return
			}
			updated := bar(1, 2, bigID+1)
			updated.Bar.Close = "12"
			p := eventPage{Dataset: dataset, Cursor: next, Events: []event{{strconv.FormatInt(bigID+1, 10), "bar.revised", updated}, {strconv.FormatInt(bigID+3, 10), "bar.observed", bar(500, 1, bigID+2)}}}
			if mode.Load() == 3 {
				p.Events[1].Observation.Revision = "3"
			}
			_ = json.NewEncoder(w).Encode(p)
		default:
			t.Error("unexpected route")
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	c, e := New(srv.URL, fixtureToken, 300)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	ctx := context.Background()
	want := storage.Interval{Start: 1, End: 300}
	d := dataset
	d.Symbol = "US:AAPL"
	old, e := c.Load(ctx, d, want)
	if e != nil || len(old.Bars) != 257 || old.Cursor != initial || old.Dataset != dataset || calls.Load() != 2 {
		t.Fatal(e, len(old.Bars), calls.Load())
	}
	out, more, e := c.Poll(ctx, old)
	if e != nil || more || out.Cursor != next || len(out.Bars) != 257 || out.Bars[0].Bar.Close != "12" || out.Bars[0].Revision != 2 || old.Bars[0].Bar.Close != "11" || calls.Load() != 3 {
		t.Fatal(e, more, calls.Load())
	}
	*out.Bars[1].Bar.CloseAt = 99
	if *old.Bars[1].Bar.CloseAt != 3 {
		t.Fatal("mutable sharing")
	}
	for _, m := range []int32{2, 3} {
		mode.Store(m)
		p, _, e := c.Poll(ctx, old)
		expected := ErrProtocol
		if m == 2 {
			expected = ErrResync
		}
		if !errors.Is(e, expected) || !reflect.DeepEqual(p, Checkpoint{}) || old.Cursor != initial || old.Bars[0].Revision != 1 {
			t.Fatal(m, e, p.Cursor)
		}
	}
	mode.Store(1)
	if p, e := c.Load(ctx, d, want); !errors.Is(e, ErrProtocol) || p.Cursor != "" {
		t.Fatal(e, p.Cursor)
	}
	small, e := New(srv.URL, fixtureToken, 100)
	if e != nil {
		t.Fatal(e)
	}
	defer small.Close()
	if p, e := small.Load(ctx, d, want); !errors.Is(e, ErrLimit) || p.Cursor != "" {
		t.Fatal(e, p.Cursor)
	}
}
func TestLoopbackAndRedirect(t *testing.T) {
	for _, s := range []string{"http://localhost:1234", "https://127.0.0.1:1234", "http://192.0.2.1:1234", "http://127.0.0.1", "http://127.0.0.1:1234?token=x", "http://user@127.0.0.1:1234"} {
		if c, e := New(s, fixtureToken, 1); e == nil {
			c.Close()
			t.Fatal(s)
		}
	}
	var redirected atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirected.Add(1) }))
	defer other.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, other.URL, 302) }))
	defer srv.Close()
	c, e := New(srv.URL, fixtureToken, 1)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if _, e = c.Load(context.Background(), dataset, storage.Interval{Start: 1, End: 2}); e == nil || redirected.Load() != 0 {
		t.Fatal(e, redirected.Load())
	}
}

// Store.Put may emit several successive revisions of one bar in one commit.
// A page boundary can split these events; receipt order must still advance.
func TestSameCommitRevisionAcrossPages(t *testing.T) {
	_, start := tokens(bigID, bigID)
	_, middle := tokens(bigID+1, bigID+1)
	_, end := tokens(bigID+2, bigID+1)
	priorBar, err := bar(20, 1, bigID).observation()
	if err != nil {
		t.Fatal(err)
	}
	prior := Checkpoint{Dataset: dataset, Interval: storage.Interval{Start: 10, End: 30}, Cursor: start, Bars: []storage.Observation{priorBar}}
	a := bar(20, 2, bigID+1)
	a.ReceivedAt++
	a.Bar.Close = "10"
	b := bar(20, 3, bigID+1)
	b.ReceivedAt += 2
	b.Bar.Close = "12"
	c := &Client{maxBars: 10}
	page := func(cursor string, id int64, w wireBar) eventPage {
		return eventPage{Dataset: dataset, Cursor: cursor, Events: []event{{strconv.FormatInt(id, 10), "bar.revised", w}}}
	}
	next, _, err := c.applyPage(prior, page(middle, bigID+1, a), 1)
	if err != nil {
		t.Fatal(err)
	}
	out, _, err := c.applyPage(next, page(end, bigID+2, b), 1)
	if err != nil || out.Bars[0].Revision != 3 || out.Bars[0].CommitID != bigID+1 || out.Bars[0].Bar.Close != "12" || next.Bars[0].Revision != 2 {
		t.Fatal(out, err)
	}
	b.ReceivedAt = a.ReceivedAt
	if _, _, err = c.applyPage(next, page(end, bigID+2, b), 1); !errors.Is(err, ErrProtocol) {
		t.Fatal("nonadvancing receipt", err)
	}
}
