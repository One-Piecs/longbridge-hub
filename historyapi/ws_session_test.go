package historyapi

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type fakeRevisionPeer struct {
	send func(revisionMessage) error
	ack  func() (string, error)
}

func (p fakeRevisionPeer) Send(m revisionMessage) error { return p.send(m) }
func (p fakeRevisionPeer) Ack() (string, error)         { return p.ack() }

func wsDataset() storage.Dataset {
	return storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: cfg.Source, Scope: cfg.Scope, Basis: cfg.Basis}
}
func wsPage(d storage.Dataset, id int64) storage.EventPage {
	o := storage.Observation{Bar: hub.Bar{OpenAt: 20, Open: "10", High: "12", Low: "9", Close: "11", Volume: 1}, ReceivedAt: 100, Revision: id, CommitID: id}
	return storage.EventPage{Cursor: streamCursor(d, id), Events: []storage.Event{{ID: id, Dataset: d, Type: "bar.revised", Observation: o}}}
}
func TestRevisionSessionAckGate(t *testing.T) {
	d := wsDataset()
	first := wsPage(d, 1)
	page, err := checkedEventPage(d, nil, streamPageLimit, first)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, ack, terminal string
		ackErr, readErr     error
		reads, frames       int
	}{{"wrong", "wrong", "invalid_ack", nil, nil, 0, 2}, {"disconnect", "", "", errors.New("closed"), nil, 0, 1}, {"expired", page.Cursor, "resync_required", nil, storage.ErrCursorExpired, 1, 2}, {"success", page.Cursor, "", nil, nil, 1, 2}} {
		t.Run(tc.name, func(t *testing.T) {
			reads, frames, acks := 0, 0, 0
			cr := cursorFixture{events: func(got storage.Dataset, after *storage.EventCursor) (storage.EventPage, error) {
				reads++
				if got != d || after == nil || *after != first.Cursor || acks != 1 {
					t.Fatal(got, after, acks)
				}
				return wsPage(d, 2), tc.readErr
			}}
			var last string
			peer := fakeRevisionPeer{send: func(m revisionMessage) error {
				frames++
				if m.Type == "revisions" {
					last = m.Page.Cursor
				} else if m.Type != "error" || m.Error != tc.terminal || m.Page != nil {
					t.Fatal(m)
				}
				return nil
			}, ack: func() (string, error) {
				acks++
				if acks == 1 {
					return tc.ack, tc.ackErr
				}
				return last, nil
			}}
			runRevisionSession(context.Background(), cr, d, first, page, peer, time.Microsecond, 2)
			if reads != tc.reads || frames != tc.frames {
				t.Fatal(reads, frames)
			}
		})
	}
}

func TestRevisionSessionCancelAfterAck(t *testing.T) {
	d := wsDataset()
	first := wsPage(d, 1)
	page, _ := checkedEventPage(d, nil, streamPageLimit, first)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cr := cursorFixture{events: func(storage.Dataset, *storage.EventCursor) (storage.EventPage, error) {
		t.Fatal("read after cancellation")
		return storage.EventPage{}, nil
	}}
	peer := fakeRevisionPeer{send: func(revisionMessage) error { return nil }, ack: func() (string, error) { cancel(); return page.Cursor, nil }}
	runRevisionSession(ctx, cr, d, first, page, peer, time.Millisecond, 2)
}
