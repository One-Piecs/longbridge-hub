// Package historyclient is a bounded, cache-only V3 consumer. It never owns
// an upstream session. Checkpoints are returned, not persisted by this package.
package historyclient

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

const pageLimit = 256
const maxPages = 64
const maxBody = 2 << 20

var ErrResync = errors.New("snapshot replacement required")
var ErrProtocol = errors.New("invalid history protocol response")
var ErrLimit = errors.New("consumer capacity exceeded")

// Checkpoint couples a complete requested snapshot range with its last applied
// event cursor. Persist these together atomically before acknowledging events.
// Coverage/finality are not inferred from successful pagination.
type Checkpoint struct {
	Dataset  storage.Dataset       `json:"dataset"`
	Interval storage.Interval      `json:"interval"`
	Cursor   string                `json:"cursor"`
	Bars     []storage.Observation `json:"bars"`
}

type Client struct {
	base, token string
	http        *http.Client
	maxBars     int
}

// New accepts an explicit HTTP loopback IP and port; no DNS, proxy, redirects,
// URL credentials or remote transport. It does not contact the server.
func New(base, token string, maxBars int) (*Client, error) {
	u, err := url.Parse(base)
	if err != nil || u.Scheme != "http" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Port() == "" || len(token) < 16 || maxBars < 1 || maxBars > 10000 {
		return nil, hub.ErrInvalid
	}
	ip := net.ParseIP(u.Hostname())
	port, err := strconv.Atoi(u.Port())
	if ip == nil || !ip.IsLoopback() || err != nil || port < 1 || port > 65535 {
		return nil, hub.ErrInvalid
	}
	return &Client{base: "http://" + u.Host, token: token, maxBars: maxBars, http: &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Proxy: nil, DialContext: (&net.Dialer{Timeout: 2 * time.Second}).DialContext, MaxIdleConns: 2, MaxIdleConnsPerHost: 2, MaxConnsPerHost: 4, IdleConnTimeout: 30 * time.Second}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}
func (c *Client) Close() { c.http.CloseIdleConnections() }

func (c *Client) get(ctx context.Context, path string, q url.Values, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+path+"?"+q.Encode(), nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == 409 {
		return ErrResync
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("history HTTP status %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return err
	}
	if len(raw) > maxBody {
		return ErrLimit
	}
	if err = json.Unmarshal(raw, out); err != nil {
		return ErrProtocol
	}
	return nil
}
func normalize(d storage.Dataset) (storage.Dataset, error) {
	_, err := d.Key()
	if err != nil {
		return d, err
	}
	d.Symbol, _ = hub.Normalize(d.Symbol)
	return d, nil
}
func query(d storage.Dataset) url.Values {
	return url.Values{"symbol": {d.Symbol}, "period": {d.Period}, "session": {d.Session}, "adjustment": {d.Adjustment}, "limit": {strconv.Itoa(pageLimit)}}
}
func validRange(i storage.Interval) bool {
	return i.Start >= 0 && i.End > i.Start && i.End-i.Start <= 31*24*60*60*1000
}
func number(s string) (int64, error) {
	v, e := strconv.ParseInt(s, 10, 64)
	if e != nil || v < 0 || strconv.FormatInt(v, 10) != s {
		return 0, ErrProtocol
	}
	return v, nil
}
func validHex(s string, n int) bool {
	b, e := hex.DecodeString(s)
	return e == nil && len(b) == n && hex.EncodeToString(b) == s
}
func cursor(d storage.Dataset, t string, snapshot bool) (storage.SnapshotCursor, error) {
	var c storage.SnapshotCursor
	p := strings.Split(t, ".")
	if len(t) > 160 || (!snapshot && (len(p) != 4 || p[0] != "e1")) || (snapshot && (len(p) != 5 || p[0] != "s1")) {
		return c, ErrProtocol
	}
	k, e := d.Key()
	if e != nil {
		return c, e
	}
	h := sha256.Sum256([]byte(k))
	if !validHex(p[1], 16) || p[2] != hex.EncodeToString(h[:]) {
		return c, ErrProtocol
	}
	n, e := number(p[3])
	if e != nil {
		return c, e
	}
	c.EventCursor = storage.EventCursor{DatabaseID: p[1], DatasetHash: p[2], EventID: n}
	if snapshot {
		c.CommitID, e = number(p[4])
		if e != nil || (c.CommitID == 0) != (n == 0) {
			return storage.SnapshotCursor{}, ErrProtocol
		}
	}
	return c, nil
}

type wireBar struct {
	Bar        hub.Bar `json:"bar"`
	ReceivedAt int64   `json:"received_at"`
	Revision   string  `json:"revision"`
	CommitID   string  `json:"commit_id"`
}

func (w wireBar) observation() (storage.Observation, error) {
	r, e := number(w.Revision)
	if e != nil || r == 0 {
		return storage.Observation{}, ErrProtocol
	}
	c, e := number(w.CommitID)
	if e != nil || c == 0 {
		return storage.Observation{}, ErrProtocol
	}
	o := storage.Observation{Bar: w.Bar, ReceivedAt: w.ReceivedAt, Revision: r, CommitID: c}
	if o.Validate() != nil {
		return storage.Observation{}, ErrProtocol
	}
	return o, nil
}

type snapshotPage struct {
	Dataset     storage.Dataset `json:"dataset"`
	Cursor      string          `json:"cursor"`
	EventCursor string          `json:"event_cursor"`
	Bars        []wireBar       `json:"bars"`
	NextFrom    *int64          `json:"next_from"`
}
type event struct {
	ID          string  `json:"event_id"`
	Type        string  `json:"type"`
	Observation wireBar `json:"observation"`
}
type eventPage struct {
	Dataset storage.Dataset `json:"dataset"`
	Cursor  string          `json:"cursor"`
	Events  []event         `json:"events"`
	More    bool            `json:"more"`
}

// Load reads every page at one pin. No partial checkpoint escapes on failure.
func (c *Client) Load(ctx context.Context, d storage.Dataset, want storage.Interval) (Checkpoint, error) {
	d, e := normalize(d)
	if e != nil || !validRange(want) {
		return Checkpoint{}, hub.ErrInvalid
	}
	out := Checkpoint{Dataset: d, Interval: want, Bars: []storage.Observation{}}
	q := query(d)
	q.Set("to", strconv.FormatInt(want.End, 10))
	start := want.Start
	var pin string
	for i := 0; i < maxPages; i++ {
		q.Set("from", strconv.FormatInt(start, 10))
		var p snapshotPage
		if e = c.get(ctx, "/v3/snapshot", q, &p); e != nil {
			return Checkpoint{}, e
		}
		a, e := cursor(d, p.Cursor, true)
		if e != nil {
			return Checkpoint{}, e
		}
		b, e := cursor(d, p.EventCursor, false)
		if e != nil || a.EventCursor != b.EventCursor || p.Dataset != d || p.Bars == nil || len(p.Bars) > pageLimit || (pin != "" && (p.Cursor != pin || p.EventCursor != out.Cursor)) {
			return Checkpoint{}, ErrProtocol
		}
		if pin == "" {
			pin = p.Cursor
			out.Cursor = p.EventCursor
			q.Set("cursor", pin)
		}
		prev := start - 1
		for _, w := range p.Bars {
			o, e := w.observation()
			if e != nil || o.Bar.OpenAt <= prev || o.Bar.OpenAt < start || o.Bar.OpenAt >= want.End || o.CommitID > a.CommitID {
				return Checkpoint{}, ErrProtocol
			}
			prev = o.Bar.OpenAt
			out.Bars = append(out.Bars, o)
			if len(out.Bars) > c.maxBars {
				return Checkpoint{}, ErrLimit
			}
		}
		if p.NextFrom == nil {
			return out, nil
		}
		if len(p.Bars) != pageLimit || *p.NextFrom <= prev || *p.NextFrom >= want.End {
			return Checkpoint{}, ErrProtocol
		}
		start = *p.NextFrom
	}
	return Checkpoint{}, ErrLimit
}

func clone(o storage.Observation) storage.Observation {
	if o.Bar.CloseAt != nil {
		v := *o.Bar.CloseAt
		o.Bar.CloseAt = &v
	}
	if o.Bar.Confirmed != nil {
		v := *o.Bar.Confirmed
		o.Bar.Confirmed = &v
	}
	return o
}

// Poll applies one complete validated revision page to a copy of prior. A
// failure returns no replacement. Out-of-range revisions advance the cursor
// but never extend the requested view. Caller serializes checkpoint adoption.
func (c *Client) Poll(ctx context.Context, prior Checkpoint) (Checkpoint, bool, error) {
	if err := prior.Validate(); err != nil {
		return Checkpoint{}, false, err
	}
	if len(prior.Bars) > c.maxBars {
		return Checkpoint{}, false, ErrLimit
	}
	d := prior.Dataset
	q := query(d)
	q.Set("cursor", prior.Cursor)
	var p eventPage
	if e := c.get(ctx, "/v3/revisions", q, &p); e != nil {
		return Checkpoint{}, false, e
	}
	return c.applyPage(prior, p, pageLimit)
}

// Shared polling and WebSocket validation and immutable application.
func (c *Client) applyPage(prior Checkpoint, p eventPage, limit int) (Checkpoint, bool, error) {
	d, e := normalize(prior.Dataset)
	if e != nil || d != prior.Dataset || !validRange(prior.Interval) || len(prior.Bars) > c.maxBars {
		return Checkpoint{}, false, hub.ErrInvalid
	}
	old, e := cursor(d, prior.Cursor, false)
	if e != nil {
		return Checkpoint{}, false, e
	}
	rows := make(map[int64]storage.Observation, len(prior.Bars))
	var prev int64 = -1
	for _, o := range prior.Bars {
		at := o.Bar.OpenAt
		if at <= prev || at < prior.Interval.Start || at >= prior.Interval.End || o.Validate() != nil || o.Revision <= 0 || o.CommitID <= 0 || old.EventID == 0 {
			return Checkpoint{}, false, ErrProtocol
		}
		rows[at] = clone(o)
		prev = at
	}
	next, e := cursor(d, p.Cursor, false)
	if e != nil || next.DatabaseID != old.DatabaseID || p.Dataset != d || p.Events == nil || len(p.Events) > limit || (p.More && len(p.Events) != limit) {
		return Checkpoint{}, false, ErrProtocol
	}
	id := old.EventID
	var commit int64
	for _, v := range p.Events {
		n, e := number(v.ID)
		o, oe := v.Observation.observation()
		if e != nil || oe != nil || n <= id || o.CommitID < commit || (v.Type != "bar.observed" && v.Type != "bar.revised") || (v.Type == "bar.observed") != (o.Revision == 1) {
			return Checkpoint{}, false, ErrProtocol
		}
		id = n
		commit = o.CommitID
		at := o.Bar.OpenAt
		if at < prior.Interval.Start || at >= prior.Interval.End {
			continue
		}
		if before, ok := rows[at]; ok {
			if o.Revision <= before.Revision || o.Revision-before.Revision != 1 || o.CommitID < before.CommitID || (o.CommitID == before.CommitID && o.ReceivedAt <= before.ReceivedAt) {
				return Checkpoint{}, false, ErrProtocol
			}
		} else if o.Revision != 1 {
			return Checkpoint{}, false, ErrProtocol
		}
		rows[at] = o
		if len(rows) > c.maxBars {
			return Checkpoint{}, false, ErrLimit
		}
	}
	if next.EventID != id {
		return Checkpoint{}, false, ErrProtocol
	}
	out := Checkpoint{Dataset: d, Interval: prior.Interval, Cursor: p.Cursor, Bars: make([]storage.Observation, 0, len(rows))}
	for _, o := range rows {
		out.Bars = append(out.Bars, o)
	}
	sort.Slice(out.Bars, func(i, j int) bool { return out.Bars[i].Bar.OpenAt < out.Bars[j].Bar.OpenAt })
	return out, p.More, nil
}
