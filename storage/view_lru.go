package storage

import (
	"container/list"
	"encoding/json"
)

const (
	defaultViewEntries = 128
	defaultViewBytes   = 16 << 20
)

// ViewCacheStats describes process-local cache accounting. Bytes measures
// encoded payload capacity plus identity bytes, not total Go heap or RSS.
type ViewCacheStats struct {
	Entries     int    `json:"entries"`
	Bytes       int    `json:"accounted_bytes"`
	MaxEntries  int    `json:"max_entries"`
	MaxBytes    int    `json:"max_bytes"`
	Hits        uint64 `json:"hits"`
	Misses      uint64 `json:"misses"`
	Evictions   uint64 `json:"evictions"`
	Invalidated uint64 `json:"invalidated"`
	Bypassed    uint64 `json:"bypassed"`
}

type viewKey struct {
	dataset string
	want    Interval
	limit   int
}

type viewEntry struct {
	key     viewKey
	payload []byte
	weight  int
}

// viewLRU is accessed only under Store.mu. Immutable encoded entries prevent
// mutable slices or pointer fields from leaking across callers.
type viewLRU struct {
	order *list.List
	items map[viewKey]*list.Element
	stats ViewCacheStats
}

func newViewLRU(entries, bytes int) *viewLRU {
	return &viewLRU{order: list.New(), items: make(map[viewKey]*list.Element), stats: ViewCacheStats{MaxEntries: entries, MaxBytes: bytes}}
}
func (c *viewLRU) get(k viewKey) (CacheView, bool) {
	var v CacheView
	if e := c.items[k]; e != nil {
		if err := json.Unmarshal(e.Value.(viewEntry).payload, &v); err == nil {
			c.order.MoveToFront(e)
			c.stats.Hits++
			return v, true
		}
		c.remove(e)
		c.stats.Invalidated++
	}
	c.stats.Misses++
	return CacheView{}, false
}
func (c *viewLRU) add(k viewKey, v CacheView) {
	payload, err := json.Marshal(v)
	weight := cap(payload) + len(k.dataset)
	if err != nil || c.stats.MaxEntries <= 0 || weight > c.stats.MaxBytes {
		c.stats.Bypassed++
		return
	}
	if old := c.items[k]; old != nil {
		c.remove(old)
	}
	for c.order.Len() >= c.stats.MaxEntries || c.stats.Bytes > c.stats.MaxBytes-weight {
		c.remove(c.order.Back())
		c.stats.Evictions++
	}
	c.items[k] = c.order.PushFront(viewEntry{k, payload, weight})
	c.stats.Bytes += weight
	c.stats.Entries++
}
func (c *viewLRU) remove(e *list.Element) {
	v := e.Value.(viewEntry)
	delete(c.items, v.key)
	c.order.Remove(e)
	c.stats.Bytes -= v.weight
	c.stats.Entries--
}
func (c *viewLRU) invalidate(dataset string) {
	for k, e := range c.items {
		if k.dataset == dataset {
			c.remove(e)
			c.stats.Invalidated++
		}
	}
}

// ViewCacheStats is read-only and never opens an upstream connection.
func (s *Store) ViewCacheStats() ViewCacheStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.views.stats
}
