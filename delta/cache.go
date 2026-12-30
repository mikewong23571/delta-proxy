package delta

import (
	"container/list"
	"sync"
	"time"
)

// CacheStats is a point-in-time snapshot of a Cache.
type CacheStats struct {
	Entries   int   `json:"entries"`
	Bytes     int64 `json:"bytes"`
	MaxBytes  int64 `json:"max_bytes"`
	Hits      int64 `json:"hits"`
	Misses    int64 `json:"misses"`
	Evictions int64 `json:"evictions"`
}

type cacheEntry[V any] struct {
	key     string
	value   V
	size    int64
	expires time.Time
}

// Cache is a concurrency-safe LRU bounded by total accounted bytes. A
// non-positive TTL disables expiration. Entries whose size exceeds the cache
// budget are rejected without disturbing existing entries. Clear removes all
// entries while preserving cumulative counters.
type Cache[V any] struct {
	mu       sync.Mutex
	maxBytes int64
	ttl      time.Duration
	ll       *list.List
	items    map[string]*list.Element
	curBytes int64
	hits     int64
	misses   int64
	evicted  int64
}

// NewCache creates a cache with the given byte budget and TTL. A maxBytes
// below 1 is treated as 1.
func NewCache[V any](maxBytes int64, ttl time.Duration) *Cache[V] {
	if maxBytes < 1 {
		maxBytes = 1
	}
	return &Cache[V]{
		maxBytes: maxBytes,
		ttl:      ttl,
		ll:       list.New(),
		items:    make(map[string]*list.Element),
	}
}

func (c *Cache[V]) Get(key string) (V, bool) {
	var zero V
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[key]
	if !ok {
		c.misses++
		return zero, false
	}
	e := el.Value.(*cacheEntry[V])
	now := time.Now()
	if !e.expires.IsZero() && now.After(e.expires) {
		c.removeElement(el)
		c.evicted++
		c.misses++
		return zero, false
	}
	c.ll.MoveToBack(el)
	if c.ttl > 0 {
		e.expires = now.Add(c.ttl)
	}
	c.hits++
	return e.value, true
}

// Put inserts or replaces an entry. It returns false when size exceeds the
// cache byte budget, in which case the cache is left unchanged.
func (c *Cache[V]) Put(key string, value V, size int64) bool {
	if size < 1 {
		size = 1
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if size > c.maxBytes {
		return false
	}
	if el, ok := c.items[key]; ok {
		c.removeElement(el)
	}
	e := &cacheEntry[V]{key: key, value: value, size: size}
	if c.ttl > 0 {
		e.expires = time.Now().Add(c.ttl)
	}
	c.items[key] = c.ll.PushBack(e)
	c.curBytes += size
	for c.curBytes > c.maxBytes {
		c.removeElement(c.ll.Front())
		c.evicted++
	}
	return true
}

// ContainsAll reports whether every key is present and unexpired under one
// lock acquisition. It does not update LRU recency, TTL, or counters.
func (c *Cache[V]) ContainsAll(keys []string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	for _, key := range keys {
		el, ok := c.items[key]
		if !ok {
			return false
		}
		e := el.Value.(*cacheEntry[V])
		if !e.expires.IsZero() && now.After(e.expires) {
			return false
		}
	}
	return true
}

func (c *Cache[V]) Delete(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		c.removeElement(el)
	}
}

func (c *Cache[V]) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ll.Init()
	c.items = make(map[string]*list.Element)
	c.curBytes = 0
}

func (c *Cache[V]) removeElement(el *list.Element) {
	e := el.Value.(*cacheEntry[V])
	delete(c.items, e.key)
	c.ll.Remove(el)
	c.curBytes -= e.size
}

func (c *Cache[V]) Stats() CacheStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return CacheStats{
		Entries:   len(c.items),
		Bytes:     c.curBytes,
		MaxBytes:  c.maxBytes,
		Hits:      c.hits,
		Misses:    c.misses,
		Evictions: c.evicted,
	}
}
