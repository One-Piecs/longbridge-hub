package persist

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/historyapi"
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

type rawRollResponse struct {
	Path      string `json:"path"`
	Body      string `json:"body"`
	HandlerNS int64  `json:"handler_ns"`
	Status    int    `json:"status"`
}
type rawRollTranscript struct {
	Dataset                                                                         storage.Dataset `json:"dataset"`
	Prior, Next                                                                     storage.Interval
	Seed, Preconsume, Tail, Drain, Full, After, ExpiredTail, ExpiredDrain, Recovery []rawRollResponse
}

func TestOpenBarRawRollWireContract(t *testing.T) {
	ctx := context.Background()
	s, e := Open(filepath.Join(t.TempDir(), "market.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	const minute int64 = 60000
	const count = 1024
	d := storage.Dataset{Symbol: "AAPL.US", Period: "1m", Session: "regular", Adjustment: "none", Source: "longbridge", Scope: "cross-repo-raw-roll", Basis: "date-v1"}
	old := storage.Interval{Start: minute, End: (count + 1) * minute}
	want := storage.Interval{Start: 3 * minute, End: old.End + 2*minute}
	row := func(at int64) storage.Observation {
		end := at + minute
		yes := true
		return storage.Observation{Bar: hub.Bar{OpenAt: at, CloseAt: &end, Open: "100.123456789012345678", High: "110", Low: "90", Close: "105", Volume: 100, Confirmed: &yes}, ReceivedAt: end + 1}
	}
	put := func(rows ...storage.Observation) {
		t.Helper()
		if _, e = s.Put(ctx, d, rows); e != nil {
			t.Fatal(e)
		}
	}
	// Synthetic minute labels, not a trading-calendar or coverage claim.
	for k := 0; k < count; k += 128 {
		rows := make([]storage.Observation, 0, 128)
		for j := k; j < min(k+128, count); j++ {
			rows = append(rows, row(old.Start+int64(j)*minute))
		}
		put(rows...)
	}
	cfg := historyapi.Config{Token: "synthetic-contract-token", Source: d.Source, Scope: d.Scope, Basis: d.Basis}
	h, e := historyapi.New(s, nil, cfg)
	if e != nil {
		t.Fatal(e)
	}
	tr := rawRollTranscript{Dataset: d, Prior: old, Next: want}
	query := func() url.Values {
		return url.Values{"symbol": {d.Symbol}, "period": {d.Period}, "session": {d.Session}, "adjustment": {"none"}, "limit": {"256"}}
	}
	callStatus := func(path string, q url.Values, group *[]rawRollResponse, status int) []byte {
		t.Helper()
		uri := path + "?" + q.Encode()
		r := httptest.NewRequest(http.MethodGet, uri, nil)
		r.Header.Set("Authorization", "Bearer "+cfg.Token)
		w := httptest.NewRecorder()
		start := time.Now()
		h.ServeHTTP(w, r)
		elapsed := time.Since(start).Nanoseconds()
		if w.Code != status {
			t.Fatalf("%s: %d %s", uri, w.Code, w.Body.String())
		}
		*group = append(*group, rawRollResponse{Path: uri, Body: w.Body.String(), HandlerNS: elapsed, Status: w.Code})
		return w.Body.Bytes()
	}
	call := func(path string, q url.Values, group *[]rawRollResponse) []byte {
		return callStatus(path, q, group, 200)
	}
	load := func(i storage.Interval, pin string, group *[]rawRollResponse) (string, string, int) {
		t.Helper()
		q := query()
		q.Set("from", strconv.FormatInt(i.Start, 10))
		q.Set("to", strconv.FormatInt(i.End, 10))
		if pin != "" {
			q.Set("cursor", pin)
		}
		var event string
		n := 0
		for page := 0; page < 64; page++ {
			var v struct {
				Cursor      string            `json:"cursor"`
				EventCursor string            `json:"event_cursor"`
				NextFrom    *int64            `json:"next_from"`
				Bars        []json.RawMessage `json:"bars"`
			}
			if e := json.Unmarshal(call("/v3/snapshot", q, group), &v); e != nil {
				t.Fatal(e)
			}
			if pin == "" {
				pin = v.Cursor
				q.Set("cursor", pin)
			}
			if v.Cursor != pin || v.EventCursor == "" || (event != "" && event != v.EventCursor) {
				t.Fatal("snapshot pin changed")
			}
			event = v.EventCursor
			n += len(v.Bars)
			if v.NextFrom == nil {
				return pin, event, n
			}
			q.Set("from", strconv.FormatInt(*v.NextFrom, 10))
		}
		t.Fatal("page limit")
		return "", "", 0
	}
	poll := func(after string, group *[]rawRollResponse) (string, int) {
		t.Helper()
		q := query()
		q.Set("cursor", after)
		var v struct {
			Cursor string            `json:"cursor"`
			Events []json.RawMessage `json:"events"`
		}
		if e := json.Unmarshal(call("/v3/revisions", q, group), &v); e != nil {
			t.Fatal(e)
		}
		return v.Cursor, len(v.Events)
	}
	_, oldCursor, n := load(old, "", &tr.Seed)
	if n != count || len(tr.Seed) != 4 {
		t.Fatal(n, len(tr.Seed))
	}
	// Consume a new minute while it is still outside the fixed old range.
	put(row(old.End))
	consumed, n := poll(oldCursor, &tr.Preconsume)
	if n != 1 || consumed == oldCursor {
		t.Fatal(n)
	}
	correction := row(100 * minute)
	correction.Bar.High = "108"
	correction.ReceivedAt = want.End + 1
	newRow := row(old.End + minute)
	put(correction, newRow)
	pin, target, n := load(storage.Interval{Start: old.End, End: want.End}, "", &tr.Tail)
	if n != 2 {
		t.Fatal(n)
	}
	// Independent complete reference before any intervening write; assert
	// that its ordinary initial read selects the identical snapshot pin.
	fullPin, fullCursor, n := load(want, "", &tr.Full)
	if fullPin != pin || fullCursor != target || n != count || len(tr.Full) != 4 {
		t.Fatal(fullCursor, n)
	}
	// Commit after the pin: revision response now extends past target.
	newRow.Bar.High = "120"
	newRow.ReceivedAt = want.End + 2
	put(newRow)
	after, n := poll(consumed, &tr.Drain)
	if n != 3 || after == target {
		t.Fatal(n)
	}
	latest, n := poll(target, &tr.After)
	if latest != after || n != 1 {
		t.Fatal(latest, n)
	}
	// Owner maintenance invalidates the pre-tail cursor but preserves bars.
	pruned, e := s.PruneEvents(ctx, d, 1, 2000)
	if e != nil || pruned.Deleted == 0 {
		t.Fatal(pruned, e)
	}
	_, recoveryCursor, n := load(storage.Interval{Start: old.End, End: want.End}, "", &tr.ExpiredTail)
	if recoveryCursor != latest || n != 2 {
		t.Fatal("expired tail", n)
	}
	q := query()
	q.Set("cursor", consumed)
	callStatus("/v3/revisions", q, &tr.ExpiredDrain, 409)
	_, recoveryCursor, n = load(want, "", &tr.Recovery)
	if recoveryCursor != latest || n != count {
		t.Fatal("recovery", n)
	}
	stats := func(group []rawRollResponse) (int, int, int64) {
		bytes := 0
		ns := int64(0)
		for _, v := range group {
			bytes += len(v.Body)
			ns += v.HandlerNS
		}
		return len(group), bytes, ns
	}
	delta := append(append([]rawRollResponse{}, tr.Tail...), tr.Drain...)
	fq, fb, ft := stats(tr.Full)
	dq, db, dt := stats(delta)
	if dq >= fq || db >= fb {
		t.Fatal("expected sparse workload savings", fq, fb, dq, db)
	}
	fmt.Printf("raw_roll_fixture rows=%d full_requests=%d full_bytes=%d full_handler_ns=%d delta_requests=%d delta_bytes=%d delta_handler_ns=%d\n", count, fq, fb, ft, dq, db, dt)
	if path := os.Getenv("HUB_SYNTHETIC_RAW_ROLL_OUT"); path != "" {
		raw, e := json.Marshal(tr)
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(path, raw, 0600); e != nil {
			t.Fatal(e)
		}
	}
}
