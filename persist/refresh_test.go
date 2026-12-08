package persist

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestRefreshMigrationPreservesV1AndDoesNotInventReceipt(t *testing.T) {
	ctx := context.Background()
	p := filepath.Join(t.TempDir(), "market.db")
	db, err := sql.Open("sqlite", p)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	schema, err := os.ReadFile("../storage/schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(string(schema)); err != nil {
		t.Fatal(err)
	}
	key, err := testDataset.Key()
	if err != nil {
		t.Fatal(err)
	}
	o := obs(20, "11", 100)
	o.Revision = 1
	o.CommitID = 1
	raw, err := json.Marshal(o)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []struct {
		query string
		args  []any
	}{
		{"INSERT INTO datasets VALUES(1,?)", []any{key}},
		{"INSERT INTO commits VALUES(1,100)", nil},
		{"INSERT INTO bar_versions VALUES(1,20,1,1,?)", []any{string(raw)}},
		{"INSERT INTO bars VALUES(1,20,1,?)", []any{string(raw)}},
		{"INSERT INTO event_outbox(dataset_id,commit_id,event_type,payload) VALUES(1,1,'bar.observed',?)", []any{string(raw)}},
		{"INSERT INTO coverage_ranges VALUES(1,10,30,'unknown','v1 fixture')", nil},
	} {
		if _, err = db.Exec(q.query, q.args...); err != nil {
			t.Fatal(err)
		}
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	want := storage.Interval{Start: 10, End: 30}
	v, err := s.View(ctx, testDataset, want, 10)
	if err != nil || len(v.Bars) != 1 || v.Bars[0].Revision != 1 || v.Complete || len(v.Coverage) != 1 || v.Coverage[0].FetchedAt != 0 {
		t.Fatalf("%+v %v", v, err)
	}
	ev, err := s.Events(ctx, 0, 10)
	if err != nil || len(ev) != 1 {
		t.Fatalf("%+v %v", ev, err)
	}
	var version int
	rawQuery(t, p, "PRAGMA user_version", &version)
	if version != 6 {
		t.Fatal(version)
	}
}

func TestFetchReceiptPersistsAndInvalidates(t *testing.T) {
	ctx := context.Background()
	s, p := openStore(t)
	want := storage.Interval{Start: 10, End: 100}
	now := time.Now().Add(-time.Second).Truncate(time.Millisecond)
	r := storage.CoverageRange{Interval: want, Status: storage.CoverageUnknown, Evidence: "synthetic"}
	o := obs(20, "11", now.UnixMilli())
	if _, err := s.PutHistory(ctx, testDataset, []storage.Observation{o}, r); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	check := func(expected []storage.Interval) {
		t.Helper()
		rs, e := s2.Coverage(ctx, testDataset, want)
		if e != nil {
			t.Fatal(e)
		}
		got, e := storage.RefreshRanges(want, rs, now, time.Minute)
		if e != nil || !reflect.DeepEqual(got, expected) {
			t.Fatalf("%v %v want %v", got, e, expected)
		}
		strict, e := storage.MissingRanges(want, rs)
		if e != nil || !reflect.DeepEqual(strict, []storage.Interval{want}) {
			t.Fatalf("%v %v", strict, e)
		}
	}
	check([]storage.Interval{})
	gap := r
	gap.Interval = storage.Interval{Start: 30, End: 60}
	gap.Status = storage.CoverageGap
	gap.FetchedAt = now.UnixMilli()
	if _, err = s2.PutHistory(ctx, testDataset, nil, gap); err != nil {
		t.Fatal(err)
	}
	check([]storage.Interval{gap.Interval})
	r.FetchedAt = now.UnixMilli()
	if _, err = s2.PutHistory(ctx, testDataset, nil, r); err != nil {
		t.Fatal(err)
	}
	check([]storage.Interval{want})
}
