package store

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newTestStore(cfg Config) (*Store, *fakeClock) {
	clock := newFakeClock(time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC))
	return newWithClock(cfg, clock.Now), clock
}

func TestSetGetDelExists(t *testing.T) {
	s, _ := newTestStore(Config{})
	defer s.Close()

	if err := s.Set("user:1", "Anisa", 0); err != nil {
		t.Fatalf("unexpected Set error: %v", err)
	}

	val, ok := s.Get("user:1")
	if !ok || val != "Anisa" {
		t.Fatalf("expected (Anisa, true), got (%q, %v)", val, ok)
	}

	if _, ok := s.Get("missing"); ok {
		t.Fatalf("expected missing key to return false")
	}

	if got := s.Exists("user:1", "missing"); got != 1 {
		t.Fatalf("expected Exists=1, got %d", got)
	}

	if deleted := s.Del("user:1", "missing"); deleted != 1 {
		t.Fatalf("expected Del=1, got %d", deleted)
	}

	if _, ok := s.Get("user:1"); ok {
		t.Fatalf("expected deleted key to be absent")
	}

	stats := s.Stats()
	if stats.Hits != 1 || stats.Misses != 2 || stats.Writes != 1 || stats.Deletes != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestTTLExpirationAndPersist(t *testing.T) {
	s, clock := newTestStore(Config{SweepInterval: time.Hour})
	defer s.Close()

	if err := s.Set("session", "abc", -time.Second); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("expected ErrInvalidTTL, got %v", err)
	}

	if err := s.Set("session", "abc", 10*time.Second); err != nil {
		t.Fatalf("Set failed: %v", err)
	}

	if ttl := s.TTL("session"); ttl != 10 {
		t.Fatalf("expected TTL=10, got %d", ttl)
	}

	clock.Advance(4 * time.Second)
	if ttl := s.TTL("session"); ttl != 6 {
		t.Fatalf("expected TTL=6, got %d", ttl)
	}

	// Passive expiration after full TTL elapses.
	clock.Advance(6 * time.Second)
	if _, ok := s.Get("session"); ok {
		t.Fatalf("expected session to be expired")
	}
	if ttl := s.TTL("session"); ttl != -2 {
		t.Fatalf("expected TTL=-2 for expired key, got %d", ttl)
	}

	// Expire + Persist workflow.
	_ = s.Set("token", "xyz", 0)
	if ttl := s.TTL("token"); ttl != -1 {
		t.Fatalf("expected TTL=-1 for persistent key, got %d", ttl)
	}
	ok, err := s.Expire("token", 30*time.Second)
	if err != nil || !ok {
		t.Fatalf("expected Expire to succeed, got ok=%v err=%v", ok, err)
	}
	if !s.Persist("token") {
		t.Fatalf("expected Persist to return true")
	}
	if ttl := s.TTL("token"); ttl != -1 {
		t.Fatalf("expected TTL=-1 after Persist, got %d", ttl)
	}
}

func TestActiveTTLSweeper(t *testing.T) {
	s, clock := newTestStore(Config{
		SweepInterval:   15 * time.Millisecond,
		SweepSampleSize: 50,
	})
	defer s.Close()

	for i := 0; i < 10; i++ {
		if err := s.Set(fmt.Sprintf("temp:%d", i), "v", 5*time.Second); err != nil {
			t.Fatalf("Set failed: %v", err)
		}
	}

	clock.Advance(6 * time.Second)

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if s.Stats().KeyCount == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	stats := s.Stats()
	if stats.KeyCount != 0 || stats.Expirations != 10 {
		t.Fatalf("expected active sweeper to purge all 10 keys, got stats=%+v", stats)
	}
}

func TestLRUEvictionOrder(t *testing.T) {
	s, _ := newTestStore(Config{MaxKeys: 3})
	defer s.Close()

	_ = s.Set("a", "1", 0)
	_ = s.Set("b", "2", 0)
	_ = s.Set("c", "3", 0)

	// Touch "a" via Get so "b" becomes the least recently used key.
	if v, ok := s.Get("a"); !ok || v != "1" {
		t.Fatalf("expected a=1, got %q %v", v, ok)
	}

	// Update "b" via Set so "c" becomes least recently used.
	_ = s.Set("b", "20", 0)

	// Adding "d" must evict "c".
	_ = s.Set("d", "4", 0)

	if _, ok := s.Get("c"); ok {
		t.Fatalf("expected c to be evicted by LRU")
	}
	for _, k := range []string{"a", "b", "d"} {
		if _, ok := s.Get(k); !ok {
			t.Fatalf("expected key %q to remain in cache", k)
		}
	}

	if stats := s.Stats(); stats.Evictions != 1 || stats.KeyCount != 3 {
		t.Fatalf("expected 1 eviction and 3 keys, got %+v", stats)
	}
}

func TestIncrByAndKeysSnapshot(t *testing.T) {
	s, _ := newTestStore(Config{})
	defer s.Close()

	n, err := s.IncrBy("visits", 1)
	if err != nil || n != 1 {
		t.Fatalf("expected 1, got %d err=%v", n, err)
	}
	n, err = s.IncrBy("visits", 5)
	if err != nil || n != 6 {
		t.Fatalf("expected 6, got %d err=%v", n, err)
	}

	_ = s.Set("name", "mini-redis", 0)
	if _, err := s.IncrBy("name", 1); !errors.Is(err, ErrNotInteger) {
		t.Fatalf("expected ErrNotInteger, got %v", err)
	}

	keys := s.Keys()
	if len(keys) != 2 || keys[0].Key != "name" || keys[1].Key != "visits" {
		t.Fatalf("unexpected Keys snapshot: %+v", keys)
	}
}

func TestConcurrentAccess(t *testing.T) {
	s, _ := newTestStore(Config{MaxKeys: 50, SweepInterval: 10 * time.Millisecond})
	defer s.Close()

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				key := fmt.Sprintf("k:%d", (id*17+i)%75)
				_ = s.Set(key, "val", 50*time.Millisecond)
				_, _ = s.Get(key)
				if i%10 == 0 {
					_, _ = s.IncrBy(fmt.Sprintf("counter:%d", id), 1)
				}
			}
		}(g)
	}
	wg.Wait()

	if stats := s.Stats(); stats.KeyCount > 50 {
		t.Fatalf("expected KeyCount <= 50, got %d", stats.KeyCount)
	}
}

func TestLRUKeysOrderAndFlush(t *testing.T) {
	s, _ := newTestStore(Config{MaxKeys: 5})
	defer s.Close()

	_ = s.Set("k1", "1", 0)
	_ = s.Set("k2", "2", 0)
	_ = s.Set("k3", "3", 0)
	// Touch k1 so MRU->LRU order becomes k1, k3, k2.
	_, _ = s.Get("k1")

	lru := s.LRUKeys(0)
	if len(lru) != 3 || lru[0].Key != "k1" || lru[1].Key != "k3" || lru[2].Key != "k2" {
		t.Fatalf("unexpected LRU order: %+v", lru)
	}

	top2 := s.LRUKeys(2)
	if len(top2) != 2 || top2[0].Key != "k1" || top2[1].Key != "k3" {
		t.Fatalf("unexpected limited LRU order: %+v", top2)
	}

	s.Flush()
	if s.Stats().KeyCount != 0 || len(s.LRUKeys(0)) != 0 {
		t.Fatalf("expected empty store after Flush")
	}
}
