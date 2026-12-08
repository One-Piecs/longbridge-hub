package persist

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

var testDataset = storage.Dataset{Symbol: "US:AAPL", Period: "1m", Session: "regular", Adjustment: "none", Source: "synthetic-demo", Scope: "local", Basis: "v1"}

func obs(openAt int64, closePrice string, receivedAt int64) storage.Observation {
	return storage.Observation{Bar: hub.Bar{OpenAt: openAt, Open: "10", High: "12", Low: "9", Close: closePrice, Volume: 1}, ReceivedAt: receivedAt}
}

func openStore(t *testing.T) (*storage.Store, string) {
	t.Helper()
	p := filepath.Join(t.TempDir(), "market.db")
	s, e := Open(p)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { s.Close() })
	return s, p
}

func rawQuery(t *testing.T, path, q string, dest ...any) {
	t.Helper()
	db, e := sql.Open("sqlite", path)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	if e = db.QueryRow(q).Scan(dest...); e != nil {
		t.Fatal(e)
	}
}

func TestOpenUsesWALAndPrivateFile(t *testing.T) {
	s, p := openStore(t)
	if _, e := s.Put(context.Background(), testDataset, []storage.Observation{obs(10, "11", 100)}); e != nil {
		t.Fatal(e)
	}
	var mode string
	rawQuery(t, p, "PRAGMA journal_mode", &mode)
	if mode != "wal" {
		t.Fatalf("journal_mode=%s", mode)
	}
	if runtime.GOOS != "windows" {
		fi, e := os.Stat(p)
		if e != nil {
			t.Fatal(e)
		}
		if fi.Mode().Perm()&0o077 != 0 {
			t.Fatalf("database file mode %v exposes group/other access", fi.Mode().Perm())
		}
	}
}

func TestOpenRejectsNewerSchema(t *testing.T) {
	p := filepath.Join(t.TempDir(), "market.db")
	db, e := sql.Open("sqlite", p)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = db.Exec("PRAGMA user_version=99"); e != nil {
		t.Fatal(e)
	}
	db.Close()
	if s, e := Open(p); e == nil {
		s.Close()
		t.Fatal("opened a database with a newer schema version")
	}
}

func TestPutRollsBackAtomically(t *testing.T) {
	ctx := context.Background()
	s, p := openStore(t)
	if _, e := s.Put(ctx, testDataset, []storage.Observation{obs(10, "11", 100)}); e != nil {
		t.Fatal(e)
	}
	var commits0, events0 int
	rawQuery(t, p, "SELECT (SELECT COUNT(*) FROM commits), (SELECT COUNT(*) FROM event_outbox)", &commits0, &events0)

	// First observation is new and valid; second conflicts with the stored bar
	// at the same receipt time, so the whole batch must leave no trace.
	conflict := obs(10, "12", 100)
	if _, e := s.Put(ctx, testDataset, []storage.Observation{obs(20, "11", 101), conflict}); e == nil {
		t.Fatal("expected conflict error")
	}
	var commits1, events1, bars int
	rawQuery(t, p, "SELECT (SELECT COUNT(*) FROM commits), (SELECT COUNT(*) FROM event_outbox)", &commits1, &events1)
	rawQuery(t, p, "SELECT COUNT(*) FROM bars", &bars)
	if commits1 != commits0 || events1 != events0 || bars != 1 {
		t.Fatalf("partial write: commits %d->%d events %d->%d bars=%d", commits0, commits1, events0, events1, bars)
	}
	rows, e := s.Read(ctx, testDataset, 0, 100, 0, 10)
	if e != nil || len(rows) != 1 || rows[0].Bar.OpenAt != 10 {
		t.Fatalf("read after rollback: %+v %v", rows, e)
	}
}

func TestPutIdempotentAndStaleObservations(t *testing.T) {
	ctx := context.Background()
	s, _ := openStore(t)
	c1, e := s.Put(ctx, testDataset, []storage.Observation{obs(10, "11", 100)})
	if e != nil || c1 <= 0 {
		t.Fatalf("first put %d %v", c1, e)
	}
	for name, o := range map[string]storage.Observation{"replay": obs(10, "11", 100), "stale": obs(10, "12", 99)} {
		c, e := s.Put(ctx, testDataset, []storage.Observation{o})
		if e != nil || c != 0 {
			t.Fatalf("%s: commit=%d err=%v, want no commit and no error", name, c, e)
		}
	}
	ev, e := s.Events(ctx, 0, 10)
	if e != nil || len(ev) != 1 || ev[0].Type != "bar.observed" {
		t.Fatalf("events %+v %v", ev, e)
	}
	rows, e := s.Read(ctx, testDataset, 0, 100, 0, 10)
	if e != nil || len(rows) != 1 || rows[0].Bar.Close != "11" || rows[0].Revision != 1 {
		t.Fatalf("rows %+v %v", rows, e)
	}
}

func TestPutRejectsInvalidInput(t *testing.T) {
	ctx := context.Background()
	s, p := openStore(t)
	bad := obs(10, "11", 100)
	bad.Bar.High = "1"
	badDataset := testDataset
	badDataset.Scope = ""
	cases := map[string]struct {
		d  storage.Dataset
		in []storage.Observation
	}{
		"empty batch":     {testDataset, nil},
		"bad ohlc":        {testDataset, []storage.Observation{bad}},
		"missing scope":   {badDataset, []storage.Observation{obs(10, "11", 100)}},
		"oversized batch": {testDataset, make([]storage.Observation, 2001)},
	}
	for name, c := range cases {
		if _, e := s.Put(ctx, c.d, c.in); !errors.Is(e, hub.ErrInvalid) {
			t.Fatalf("%s: err=%v, want ErrInvalid", name, e)
		}
	}
	var n int
	rawQuery(t, p, "SELECT (SELECT COUNT(*) FROM commits)+(SELECT COUNT(*) FROM datasets)", &n)
	if n != 0 {
		t.Fatalf("invalid input left %d rows", n)
	}
}

func TestPutHonorsCancelledContext(t *testing.T) {
	s, p := openStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, e := s.Put(ctx, testDataset, []storage.Observation{obs(10, "11", 100)}); e == nil {
		t.Fatal("expected error from cancelled context")
	}
	var n int
	rawQuery(t, p, "SELECT COUNT(*) FROM bars", &n)
	if n != 0 {
		t.Fatalf("cancelled put wrote %d bars", n)
	}
}

func TestReadRangeAndLimitSemantics(t *testing.T) {
	ctx := context.Background()
	s, _ := openStore(t)
	if _, e := s.Put(ctx, testDataset, []storage.Observation{obs(30, "11", 100), obs(10, "11", 100), obs(20, "11", 100)}); e != nil {
		t.Fatal(e)
	}
	rows, e := s.Read(ctx, testDataset, 10, 30, 0, 10)
	if e != nil || len(rows) != 2 || rows[0].Bar.OpenAt != 10 || rows[1].Bar.OpenAt != 20 {
		t.Fatalf("[10,30) must be ordered and exclude 30: %+v %v", rows, e)
	}
	rows, e = s.Read(ctx, testDataset, 0, 100, 0, 1)
	if e != nil || len(rows) != 1 {
		t.Fatalf("limit: %+v %v", rows, e)
	}
	for name, args := range map[string][4]int64{"empty range": {10, 10, 0, 1}, "negative commit": {0, 10, -1, 1}, "zero limit": {0, 10, 0, 0}} {
		if _, e := s.Read(ctx, testDataset, args[0], args[1], args[2], int(args[3])); !errors.Is(e, hub.ErrInvalid) {
			t.Fatalf("%s: %v", name, e)
		}
	}
}

func TestConcurrentPutsAreSerializedAndComplete(t *testing.T) {
	ctx := context.Background()
	s, _ := openStore(t)
	const n = 16
	var wg sync.WaitGroup
	commits := make([]int64, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			commits[i], errs[i] = s.Put(ctx, testDataset, []storage.Observation{obs(int64(10+i), "11", 100)})
		}()
	}
	wg.Wait()
	seen := map[int64]bool{}
	for i := range commits {
		if errs[i] != nil || commits[i] <= 0 || seen[commits[i]] {
			t.Fatalf("put %d: commit=%d err=%v dup=%v", i, commits[i], errs[i], seen[commits[i]])
		}
		seen[commits[i]] = true
	}
	rows, e := s.Read(ctx, testDataset, 0, 1000, 0, 100)
	if e != nil || len(rows) != n {
		t.Fatalf("rows=%d err=%v", len(rows), e)
	}
	ev, e := s.Events(ctx, 0, 100)
	if e != nil || len(ev) != n {
		t.Fatalf("events=%d err=%v", len(ev), e)
	}
	for i := 1; i < len(ev); i++ {
		if ev[i].ID <= ev[i-1].ID {
			t.Fatalf("event ids not increasing: %d then %d", ev[i-1].ID, ev[i].ID)
		}
	}
}

func TestSnapshotReadIgnoresLaterRevisionsAfterReopen(t *testing.T) {
	ctx := context.Background()
	s, p := openStore(t)
	c1, e := s.Put(ctx, testDataset, []storage.Observation{obs(10, "11", 100)})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.Put(ctx, testDataset, []storage.Observation{obs(10, "12", 101)}); e != nil {
		t.Fatal(e)
	}
	if e = s.Close(); e != nil {
		t.Fatal(e)
	}
	s2, e := Open(p)
	if e != nil {
		t.Fatal(e)
	}
	defer s2.Close()
	old, e := s2.Read(ctx, testDataset, 0, 100, c1, 10)
	if e != nil || len(old) != 1 || old[0].Bar.Close != "11" || old[0].Revision != 1 {
		t.Fatalf("pinned snapshot drifted: %+v %v", old, e)
	}
	var integrity string
	rawQuery(t, p, "PRAGMA integrity_check", &integrity)
	if integrity != "ok" {
		t.Fatalf("integrity_check=%s", integrity)
	}
}
