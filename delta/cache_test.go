package delta

import (
	"sync"
	"testing"
	"time"
)

func TestCacheEvictionAndReplacement(t *testing.T) {
	c := NewCache[string](10, time.Hour)
	if !c.Put("a", "1", 4) || !c.Put("b", "2", 4) {
		t.Fatal("puts should succeed")
	}
	if v, ok := c.Get("a"); !ok || v != "1" {
		t.Fatalf("get a: %v %v", v, ok)
	}
	if st := c.Stats(); st.Entries != 2 || st.Bytes != 8 || st.Hits != 1 {
		t.Fatalf("stats: %+v", st)
	}
	if !c.Put("c", "3", 4) { // evicts b, the least recently used entry
		t.Fatal("put c failed")
	}
	if _, ok := c.Get("b"); ok {
		t.Fatal("b should be evicted")
	}
	if st := c.Stats(); st.Entries != 2 || st.Bytes != 8 || st.Evictions != 1 {
		t.Fatalf("stats after eviction: %+v", st)
	}
	if !c.Put("a", "x", 4) {
		t.Fatal("replace failed")
	}
	if st := c.Stats(); st.Entries != 2 || st.Bytes != 8 {
		t.Fatalf("stats after replacement: %+v", st)
	}
	c.Delete("a")
	if st := c.Stats(); st.Entries != 1 || st.Bytes != 4 {
		t.Fatalf("stats after delete: %+v", st)
	}
	c.Clear()
	if st := c.Stats(); st.Entries != 0 || st.Bytes != 0 || st.Hits == 0 {
		t.Fatalf("stats after clear: %+v", st)
	}
}

func TestCacheRejectsOversizedEntry(t *testing.T) {
	c := NewCache[string](100, time.Hour)
	c.Put("keep", "v", 80)
	if c.Put("huge", "v", 101) {
		t.Fatal("oversized entry should be rejected")
	}
	if st := c.Stats(); st.Entries != 1 || st.Bytes != 80 || st.Evictions != 0 {
		t.Fatalf("cache disturbed by oversized entry: %+v", st)
	}
	if v, ok := c.Get("keep"); !ok || v != "v" {
		t.Fatal("existing entry lost")
	}
}

func TestCacheTTL(t *testing.T) {
	c := NewCache[string](1024, 30*time.Millisecond)
	c.Put("a", "1", 1)
	time.Sleep(50 * time.Millisecond)
	if _, ok := c.Get("a"); ok {
		t.Fatal("expected expiry")
	}
	if st := c.Stats(); st.Evictions != 1 || st.Misses != 1 {
		t.Fatalf("stats: %+v", st)
	}
	c.Put("b", "2", 1)
	if _, ok := c.Get("b"); !ok {
		t.Fatal("expected hit")
	}
}

func TestCacheNoExpiry(t *testing.T) {
	c := NewCache[string](1024, 0)
	c.Put("a", "1", 1)
	time.Sleep(10 * time.Millisecond)
	if _, ok := c.Get("a"); !ok {
		t.Fatal("ttl <= 0 should disable expiration")
	}
}

func TestCacheConcurrent(t *testing.T) {
	c := NewCache[int64](4096, time.Minute)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				key := string(rune('a' + (g+i)%16))
				c.Put(key, int64(i), 8)
				c.Get(key)
				if i%50 == 0 {
					c.Delete(key)
				}
				_ = c.Stats()
			}
		}(g)
	}
	wg.Wait()
	if st := c.Stats(); st.Bytes > 4096 {
		t.Fatalf("cache exceeded bounds: %+v", st)
	}
}

func TestCacheContainsAll(t *testing.T) {
	c := NewCache[int](100, time.Minute)
	c.Put("a", 1, 1)
	c.Put("b", 2, 1)
	if !c.ContainsAll([]string{"a", "b"}) {
		t.Fatal("expected both keys present")
	}
	if c.ContainsAll([]string{"a", "missing"}) {
		t.Fatal("missing key reported present")
	}
	if st := c.Stats(); st.Hits != 0 || st.Misses != 0 {
		t.Fatalf("ContainsAll changed counters: %+v", st)
	}
}
