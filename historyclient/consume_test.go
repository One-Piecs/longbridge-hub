package historyclient

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type memoryCheckpoint struct {
	state  Checkpoint
	exists bool
	fail   error
	saves  int
}

func (m *memoryCheckpoint) Load(context.Context) (Checkpoint, bool, error) {
	return m.state, m.exists, nil
}
func (m *memoryCheckpoint) Save(_ context.Context, expected string, next Checkpoint) error {
	if m.fail != nil {
		return m.fail
	}
	if expected != m.state.Cursor {
		return errors.New("CAS failed")
	}
	m.state, m.exists = next, true
	m.saves++
	return nil
}

type fakeConnection struct {
	read   func() (eventPage, error)
	write  func(string) error
	closed bool
}

func (p *fakeConnection) receive() (eventPage, error) { return p.read() }
func (p *fakeConnection) ack(t string) error          { return p.write(t) }
func (p *fakeConnection) close()                      { p.closed = true }
func revisionFixture(t *testing.T) (Checkpoint, eventPage) {
	t.Helper()
	_, start := tokens(bigID, bigID)
	_, next := tokens(bigID+1, bigID+1)
	o, e := bar(20, 1, bigID).observation()
	if e != nil {
		t.Fatal(e)
	}
	b := bar(20, 2, bigID+1)
	b.Bar.Close = "12"
	return Checkpoint{dataset, storage.Interval{Start: 10, End: 30}, start, []storage.Observation{o}}, eventPage{Dataset: dataset, Cursor: next, Events: []event{{strconv.FormatInt(bigID+1, 10), "bar.revised", b}}}
}
func TestConsumeCommitBeforeAckAndReplay(t *testing.T) {
	prior, page := revisionFixture(t)
	c, e := New("http://127.0.0.1:1", fixtureToken, 100)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	repo := &memoryCheckpoint{state: prior, exists: true}
	var peers []*fakeConnection
	dial := func(_ context.Context, p Checkpoint) (revisionConnection, error) {
		n := len(peers)
		if n == 0 && p.Cursor != prior.Cursor || n == 1 && p.Cursor != page.Cursor {
			t.Fatal(p.Cursor, n)
		}
		reads := 0
		conn := &fakeConnection{read: func() (eventPage, error) {
			reads++
			if reads > 1 {
				return eventPage{}, errReconnect
			}
			if n == 0 {
				return page, nil
			}
			return eventPage{Dataset: dataset, Cursor: page.Cursor, Events: []event{}}, nil
		}, write: func(ack string) error {
			if repo.state.Cursor != ack || repo.state.Bars[0].Revision != 2 || repo.saves != 1 {
				t.Fatal("ACK before durable state", repo, ack)
			}
			if n == 0 {
				return errReconnect
			}
			return nil
		}}
		peers = append(peers, conn)
		return conn, nil
	}
	stats, e := c.consume(context.Background(), repo, dataset, prior.Interval, 2, time.Millisecond, dial)
	if !errors.Is(e, ErrSessionBudget) || stats.Sessions != 2 || stats.Pages != 1 || stats.Snapshots != 0 || repo.saves != 1 || !peers[0].closed || !peers[1].closed {
		t.Fatal(stats, e, repo.saves)
	}
}
func TestConsumeSaveFailureNeverACKs(t *testing.T) {
	prior, page := revisionFixture(t)
	c, _ := New("http://127.0.0.1:1", fixtureToken, 100)
	defer c.Close()
	failure := errors.New("ambiguous commit")
	repo := &memoryCheckpoint{state: prior, exists: true, fail: failure}
	peer := &fakeConnection{read: func() (eventPage, error) { return page, nil }, write: func(string) error { t.Fatal("ACK after failed save"); return nil }}
	stats, e := c.consume(context.Background(), repo, dataset, prior.Interval, 3, time.Millisecond, func(context.Context, Checkpoint) (revisionConnection, error) { return peer, nil })
	if !errors.Is(e, failure) || stats.Sessions != 1 || !peer.closed || !reflect.DeepEqual(repo.state, prior) {
		t.Fatal(stats, e, repo)
	}
}
func TestConsumeResyncAndInitialSnapshot(t *testing.T) {
	prior, page := revisionFixture(t)
	pin, fresh := tokens(bigID+1, bigID+1)
	reads := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads++
		if r.URL.Path != "/v3/snapshot" || r.URL.Query().Has("cursor") {
			t.Error(r.URL)
			w.WriteHeader(400)
			return
		}
		_ = json.NewEncoder(w).Encode(snapshotPage{Dataset: dataset, Cursor: pin, EventCursor: fresh, Bars: []wireBar{page.Events[0].Observation}})
	}))
	defer srv.Close()
	c, e := New(srv.URL, fixtureToken, 100)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	for _, exists := range []bool{true, false} {
		repo := &memoryCheckpoint{}
		if exists {
			repo.state = prior
			repo.exists = true
		}
		stats, e := c.consume(context.Background(), repo, dataset, prior.Interval, 2, time.Millisecond, func(_ context.Context, p Checkpoint) (revisionConnection, error) {
			if p.Cursor == prior.Cursor {
				return nil, ErrResync
			}
			if p.Cursor != fresh || repo.state.Cursor != fresh || repo.state.Bars[0].Revision != 2 {
				t.Fatal(p, repo.state)
			}
			return nil, errReconnect
		})
		if !errors.Is(e, ErrSessionBudget) || stats.Snapshots != 1 || repo.saves != 1 || stats.Sessions != 2 {
			t.Fatal(stats, e, repo)
		}
	}
	if reads != 2 {
		t.Fatal(reads)
	}
}
