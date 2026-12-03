package hub

import (
	"container/list"
	"sync"
	"time"
)

type CacheStats struct {
	Size   int   `json:"size"`
	Hits   int64 `json:"hits"`
	Misses int64 `json:"misses"`
}

type cacheEntry[K comparable, V any] struct {
	key       K
	value     V
	expiresAt time.Time
}

// TTLCache is a thread-safe bounded LRU cache with per-entry TTL expiration.
type TTLCache[K comparable, V any] struct {
	mu         sync.Mutex
	maxEntries int
	now        func() time.Time
	items      map[K]*list.Element
	order      *list.List
	hits       int64
	misses     int64
}

func NewTTLCache[K comparable, V any](maxEntries int, now func() time.Time) *TTLCache[K, V] {
	if maxEntries <= 0 {
		maxEntries = 2000
	}
	if now == nil {
		now = time.Now
	}
	return &TTLCache[K, V]{
		maxEntries: maxEntries,
		now:        now,
		items:      make(map[K]*list.Element, maxEntries),
		order:      list.New(),
	}
}

func (c *TTLCache[K, V]) Get(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	elem, ok := c.items[key]
	if !ok {
		c.misses++
		var zero V
		return zero, false
	}
	entry := elem.Value.(*cacheEntry[K, V])
	if !entry.expiresAt.After(c.now()) {
		c.order.Remove(elem)
		delete(c.items, key)
		c.misses++
		var zero V
		return zero, false
	}
	c.order.MoveToBack(elem)
	c.hits++
	return entry.value, true
}

func (c *TTLCache[K, V]) Set(key K, value V, ttl time.Duration) {
	if ttl <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	expiresAt := c.now().Add(ttl)
	if elem, ok := c.items[key]; ok {
		entry := elem.Value.(*cacheEntry[K, V])
		entry.value = value
		entry.expiresAt = expiresAt
		c.order.MoveToBack(elem)
		return
	}
	if c.order.Len() >= c.maxEntries {
		if front := c.order.Front(); front != nil {
			c.order.Remove(front)
			delete(c.items, front.Value.(*cacheEntry[K, V]).key)
		}
	}
	entry := &cacheEntry[K, V]{
		key:       key,
		value:     value,
		expiresAt: expiresAt,
	}
	elem := c.order.PushBack(entry)
	c.items[key] = elem
}

func (c *TTLCache[K, V]) Delete(key K) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	elem, ok := c.items[key]
	if !ok {
		return false
	}
	c.order.Remove(elem)
	delete(c.items, key)
	return true
}

func (c *TTLCache[K, V]) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.order.Init()
	clear(c.items)
}

func (c *TTLCache[K, V]) Stats() CacheStats {
	c.mu.Lock()
	defer c.mu.Unlock()

	t := c.now()
	var next *list.Element
	for elem := c.order.Front(); elem != nil; elem = next {
		next = elem.Next()
		entry := elem.Value.(*cacheEntry[K, V])
		if !entry.expiresAt.After(t) {
			c.order.Remove(elem)
			delete(c.items, entry.key)
		}
	}
	return CacheStats{
		Size:   len(c.items),
		Hits:   c.hits,
		Misses: c.misses,
	}
}
