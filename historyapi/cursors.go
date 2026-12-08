package historyapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type cursorReader interface {
	ReadSnapshot(context.Context, storage.Dataset, storage.Interval, int, *storage.SnapshotCursor) (storage.SnapshotPage, error)
	ReadEvents(context.Context, storage.Dataset, *storage.EventCursor, int) (storage.EventPage, error)
}

func validHex(s string, n int) bool {
	b, err := hex.DecodeString(s)
	return err == nil && len(b) == n && hex.EncodeToString(b) == s
}
func cursorInt(s string) (int64, error) {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 || strconv.FormatInt(n, 10) != s {
		return 0, hub.ErrInvalid
	}
	return n, nil
}
func eventToken(c storage.EventCursor) string {
	return strings.Join([]string{"e1", c.DatabaseID, c.DatasetHash, strconv.FormatInt(c.EventID, 10)}, ".")
}
func snapshotToken(c storage.SnapshotCursor) string {
	return "s1" + eventToken(c.EventCursor)[2:] + "." + strconv.FormatInt(c.CommitID, 10)
}
func parseCursor(token string, snapshot bool) (storage.SnapshotCursor, error) {
	var c storage.SnapshotCursor
	if len(token) > 160 {
		return c, hub.ErrInvalid
	}
	p := strings.Split(token, ".")
	if (!snapshot && (len(p) != 4 || p[0] != "e1")) || (snapshot && (len(p) != 5 || p[0] != "s1")) {
		return c, hub.ErrInvalid
	}
	if !validHex(p[1], 16) || !validHex(p[2], 32) {
		return c, hub.ErrInvalid
	}
	id, err := cursorInt(p[3])
	if err != nil {
		return c, err
	}
	c.EventCursor = storage.EventCursor{DatabaseID: p[1], DatasetHash: p[2], EventID: id}
	if snapshot {
		c.CommitID, err = cursorInt(p[4])
		if err != nil || (c.CommitID == 0) != (id == 0) {
			return storage.SnapshotCursor{}, hub.ErrInvalid
		}
	}
	return c, nil
}
func cursorMatches(d storage.Dataset, c storage.EventCursor) bool {
	key, err := d.Key()
	if err != nil {
		return false
	}
	h := sha256.Sum256([]byte(key))
	return c.DatasetHash == hex.EncodeToString(h[:]) && validHex(c.DatabaseID, 16) && c.EventID >= 0
}

// The new wire protocol uses decimal strings for durable IDs, including those
// embedded in observation metadata. Legacy history/events remain unchanged.
type wireObservation struct {
	Bar        hub.Bar `json:"bar"`
	ReceivedAt int64   `json:"received_at"`
	Revision   string  `json:"revision"`
	CommitID   string  `json:"commit_id"`
}

func wireBar(o storage.Observation) wireObservation {
	return wireObservation{o.Bar, o.ReceivedAt, strconv.FormatInt(o.Revision, 10), strconv.FormatInt(o.CommitID, 10)}
}

type wireEvent struct {
	ID          string          `json:"event_id"`
	Type        string          `json:"type"`
	Observation wireObservation `json:"observation"`
}

func cursorHandler(reader Reader, c Config, snapshot bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			fail(w, 400, "invalid_request")
			return
		}
		for k, v := range q {
			switch k {
			case "symbol", "period", "session", "adjustment", "limit", "cursor":
			case "from", "to":
				if !snapshot {
					fail(w, 400, "invalid_request")
					return
				}
			default:
				fail(w, 400, "invalid_request")
				return
			}
			if len(v) != 1 || v[0] == "" {
				fail(w, 400, "invalid_request")
				return
			}
		}
		from, to := int64(0), int64(1)
		if snapshot {
			from, err = cursorInt(q.Get("from"))
			if err == nil {
				to, err = cursorInt(q.Get("to"))
			}
			if err != nil {
				fail(w, 400, "invalid_request")
				return
			}
		}
		span := maxSpan
		if snapshot && (q.Get("period") == "1d" || q.Get("period") == "1w" || q.Get("period") == "1M") && q.Get("session") == "regular" && q.Get("adjustment") == "none" {
			span = maxDailySnapshotSpan
		}
		d, i, err := (request{Symbol: q.Get("symbol"), Period: q.Get("period"), Session: q.Get("session"), Adjustment: q.Get("adjustment"), From: from, To: to}).datasetWithSpan(c, span)
		limit := 1000
		if err == nil && q.Has("limit") {
			limit, err = strconv.Atoi(q.Get("limit"))
		}
		if err != nil || limit < 1 || limit > 1000 {
			fail(w, 400, "invalid_request")
			return
		}
		var pin *storage.SnapshotCursor
		if q.Has("cursor") {
			p, e := parseCursor(q.Get("cursor"), snapshot)
			if e != nil {
				fail(w, 400, "invalid_cursor")
				return
			}
			if !cursorMatches(d, p.EventCursor) {
				fail(w, 409, "cursor_unavailable")
				return
			}
			pin = &p
		}
		cr, ok := reader.(cursorReader)
		if !ok {
			fail(w, 501, "cursor_disabled")
			return
		}
		failed := func(err error) {
			if errors.Is(err, storage.ErrCursorExpired) {
				fail(w, 409, "resync_required")
			} else if errors.Is(err, storage.ErrCursor) {
				fail(w, 409, "cursor_unavailable")
			} else {
				fail(w, 503, "cursor_read_failed")
			}
		}
		if snapshot {
			v, e := cr.ReadSnapshot(r.Context(), d, i, limit, pin)
			if e != nil {
				failed(e)
				return
			}
			if !cursorMatches(d, v.Cursor.EventCursor) || v.Cursor.CommitID < 0 || (v.Cursor.CommitID == 0) != (v.Cursor.EventID == 0) || (pin != nil && *pin != v.Cursor) || len(v.Bars) > limit {
				failed(nil)
				return
			}
			bars := make([]wireObservation, 0, len(v.Bars))
			prev := int64(-1)
			for _, o := range v.Bars {
				at := o.Bar.OpenAt
				if at <= prev || at < i.Start || at >= i.End || o.CommitID <= 0 || o.CommitID > v.Cursor.CommitID || o.Revision <= 0 || o.Validate() != nil {
					failed(nil)
					return
				}
				prev = at
				bars = append(bars, wireBar(o))
			}
			if v.NextFrom != nil && (len(bars) != limit || *v.NextFrom <= prev || *v.NextFrom >= i.End) {
				failed(nil)
				return
			}
			send(w, 200, struct {
				Dataset     storage.Dataset   `json:"dataset"`
				Cursor      string            `json:"cursor"`
				EventCursor string            `json:"event_cursor"`
				Bars        []wireObservation `json:"bars"`
				NextFrom    *int64            `json:"next_from,omitempty"`
			}{d, snapshotToken(v.Cursor), eventToken(v.Cursor.EventCursor), bars, v.NextFrom})
			return
		}
		var after *storage.EventCursor
		if pin != nil {
			after = &pin.EventCursor
		}
		v, e := cr.ReadEvents(r.Context(), d, after, limit)
		if e != nil {
			failed(e)
			return
		}
		page, e := checkedEventPage(d, after, limit, v)
		if e != nil {
			failed(e)
			return
		}
		send(w, 200, page)
	}
}

// Shared validation for polling and bounded revision streaming.
type wireEventPage struct {
	Dataset storage.Dataset `json:"dataset"`
	Cursor  string          `json:"cursor"`
	Events  []wireEvent     `json:"events"`
	More    bool            `json:"more"`
}

func checkedEventPage(d storage.Dataset, after *storage.EventCursor, limit int, v storage.EventPage) (wireEventPage, error) {
	var out wireEventPage
	if !cursorMatches(d, v.Cursor) || len(v.Events) > limit || (v.More && len(v.Events) != limit) || (after != nil && v.Cursor.DatabaseID != after.DatabaseID) {
		return out, hub.ErrInvalid
	}
	prev := int64(0)
	if after != nil {
		prev = after.EventID
	}
	key, _ := d.Key()
	events := make([]wireEvent, 0, len(v.Events))
	for _, ev := range v.Events {
		k, e := ev.Dataset.Key()
		o := ev.Observation
		if e != nil || k != key || ev.ID <= prev || (ev.Type != "bar.observed" && ev.Type != "bar.revised") || o.Revision <= 0 || o.CommitID <= 0 || o.Validate() != nil {
			return out, hub.ErrInvalid
		}
		prev = ev.ID
		events = append(events, wireEvent{strconv.FormatInt(ev.ID, 10), ev.Type, wireBar(o)})
	}
	if v.Cursor.EventID != prev {
		return out, hub.ErrInvalid
	}
	return wireEventPage{d, eventToken(v.Cursor), events, v.More}, nil
}
