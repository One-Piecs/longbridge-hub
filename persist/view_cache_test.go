package persist

import (
	"context"
	"github.com/One-Piecs/longbridge-hub/v3/storage"
	"path/filepath"
	"testing"
)

func TestViewCacheCommitInvalidation(t *testing.T) {
	ctx := context.Background()
	s, _ := openStore(t)
	want := storage.Interval{Start: 10, End: 100}
	other := testDataset
	other.Scope = "other"
	read := func(d storage.Dataset) storage.CacheView {
		t.Helper()
		v, e := s.View(ctx, d, want, 1)
		if e != nil {
			t.Fatal(e)
		}
		return v
	}
	read(testDataset)
	read(other)
	read(testDataset)
	if x := s.ViewCacheStats(); x.Hits != 1 || x.Misses != 2 || x.Entries != 2 {
		t.Fatal(x)
	}
	o := obs(20, "11", 100)
	if _, e := s.Put(ctx, testDataset, []storage.Observation{o}); e != nil {
		t.Fatal(e)
	}
	if v := read(testDataset); len(v.Bars) != 1 || v.Bars[0].Revision != 1 || v.Complete {
		t.Fatal(v)
	}
	read(other)
	if x := s.ViewCacheStats(); x.Invalidated != 1 || x.Hits != 2 {
		t.Fatal(x)
	}
	if _, e := s.Put(ctx, testDataset, []storage.Observation{o}); e != nil {
		t.Fatal(e)
	}
	read(testDataset)
	if x := s.ViewCacheStats(); x.Invalidated != 1 || x.Hits != 3 {
		t.Fatal(x)
	}
	r := storage.CoverageRange{Interval: want, Status: storage.CoverageVerified, Evidence: "synthetic"}
	if id, e := s.PutHistory(ctx, testDataset, nil, r); e != nil || id != 0 {
		t.Fatal(id, e)
	}
	if v := read(testDataset); !v.Complete {
		t.Fatal(v)
	}
	bad := obs(20, "12", 100)
	if _, e := s.Put(ctx, testDataset, []storage.Observation{bad}); e == nil {
		t.Fatal("expected conflict")
	}
	if v := read(testDataset); !v.Complete || v.Bars[0].Bar.Close != "11" {
		t.Fatal(v)
	}
	if x := s.ViewCacheStats(); x.Invalidated != 2 || x.Hits != 4 {
		t.Fatal(x)
	}
	bad.ReceivedAt = 101
	if _, e := s.Put(ctx, testDataset, []storage.Observation{bad}); e != nil {
		t.Fatal(e)
	}
	if v := read(testDataset); v.Bars[0].Revision != 2 || v.Bars[0].Bar.Close != "12" {
		t.Fatal(v)
	}
	if e := s.Close(); e != nil {
		t.Fatal(e)
	}
	if _, e := s.View(ctx, testDataset, want, 1); e == nil {
		t.Fatal("cache after close")
	}
}
func BenchmarkStoreView390(b *testing.B) {
	s, e := Open(filepath.Join(b.TempDir(), "market.db"))
	if e != nil {
		b.Fatal(e)
	}
	defer s.Close()
	ctx := context.Background()
	const base = int64(1_000_000_000_000)
	rows := make([]storage.Observation, 390)
	for i := range rows {
		rows[i] = obs(base+int64(i), "11", base+1000)
	}
	if _, e = s.Put(ctx, testDataset, rows); e != nil {
		b.Fatal(e)
	}
	for _, mode := range []string{"hot", "cold"} {
		b.Run(mode, func(b *testing.B) {
			want := storage.Interval{Start: 0, End: base + 1000}
			if _, e := s.View(ctx, testDataset, want, 390); e != nil {
				b.Fatal(e)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if mode == "cold" {
					want.Start = int64(i + 1)
				}
				v, e := s.View(ctx, testDataset, want, 390)
				if e != nil || len(v.Bars) != 390 {
					b.Fatal(e, len(v.Bars))
				}
			}
		})
	}
}
