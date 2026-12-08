package storage

import (
	"github.com/One-Piecs/longbridge-hub/v3/hub"
	"testing"
)

func fixtureView(n int) CacheView {
	v := CacheView{Bars: make([]Observation, n), Missing: []Interval{{1, 1000}}, Coverage: []CoverageRange{evidence(1, 1000, CoverageUnknown)}}
	for i := range v.Bars {
		at := int64(i + 1)
		closeAt, confirmed := at+1, false
		v.Bars[i] = Observation{Bar: hub.Bar{OpenAt: at, CloseAt: &closeAt, Confirmed: &confirmed, Open: "10.01", High: "12", Low: "9", Close: "11.02", Volume: 10}, ReceivedAt: 2000, Revision: 1, CommitID: 1}
	}
	next := int64(1001)
	v.NextFrom = &next
	return v
}
func TestViewLRUBoundsAndIsolation(t *testing.T) {
	v := fixtureView(1)
	c := newViewLRU(2, 1<<20)
	a, b, z := viewKey{"a", Interval{1, 2}, 1}, viewKey{"b", Interval{1, 2}, 1}, viewKey{"a", Interval{2, 3}, 1}
	c.add(a, v)
	c.add(b, v)
	v.Bars[0].Bar.Close = "changed"
	x, ok := c.get(a)
	if !ok || x.Bars[0].Bar.Close != "11.02" {
		t.Fatal(x, ok)
	}
	*x.Bars[0].Bar.CloseAt = 99
	*x.Bars[0].Bar.Confirmed = true
	*x.NextFrom = 99
	x.Coverage[0].Evidence = "changed"
	x.Missing[0].Start = 99
	y, ok := c.get(a)
	if !ok || *y.Bars[0].Bar.CloseAt != 2 || *y.Bars[0].Bar.Confirmed || *y.NextFrom != 1001 || y.Missing[0].Start != 1 || y.Coverage[0].Evidence == "changed" {
		t.Fatal(y, ok)
	}
	c.add(z, v)
	if _, ok := c.get(b); ok || c.stats.Entries != 2 || c.stats.Evictions != 1 {
		t.Fatal(c.stats)
	}
	c.invalidate("a")
	if c.stats.Entries != 0 || c.stats.Bytes != 0 || c.stats.Invalidated != 2 {
		t.Fatal(c.stats)
	}
	c = newViewLRU(10, 1)
	c.add(a, v)
	if c.stats.Bypassed != 1 || c.stats.Entries != 0 {
		t.Fatal(c.stats)
	}
	c = newViewLRU(10, 1<<20)
	c.add(a, v)
	c.stats.MaxBytes = c.stats.Bytes + 10
	c.add(b, v)
	if c.stats.Entries != 1 || c.stats.Evictions != 1 || c.stats.Bytes > c.stats.MaxBytes {
		t.Fatal(c.stats)
	}
}
func BenchmarkViewLRUHit390(b *testing.B) {
	c := newViewLRU(defaultViewEntries, defaultViewBytes)
	k := viewKey{"synthetic", Interval{1, 1000}, 390}
	c.add(k, fixtureView(390))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if v, ok := c.get(k); !ok || len(v.Bars) != 390 {
			b.Fatal(ok)
		}
	}
}
