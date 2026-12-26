package store

import (
	"errors"
	"sort"
	"strconv"
	"sync"
	"time"
)

var (
	// ErrInvalidTTL is returned when a negative or non-positive expiration duration is invalid.
	ErrInvalidTTL = errors.New("invalid expiration duration")
	// ErrNotInteger is returned when INCR/INCRBY is called on a non-integer string value.
	ErrNotInteger = errors.New("value is not an integer or out of range")
)

const (
	defaultSweepInterval   = 1 * time.Second
	defaultSweepSampleSize = 20
)

// Config configures the capacity and background expiration behavior of Store.
type Config struct {
	// MaxKeys limits the number of stored keys using LRU eviction. Zero means unlimited.
	MaxKeys int
	// SweepInterval controls how often the background TTL sweeper runs.
	SweepInterval time.Duration
	// SweepSampleSize limits how many keys each background sweep inspects per tick.
	SweepSampleSize int
}

// Entry represents a stored string value with an optional expiration timestamp.
type Entry struct {
	Value     string
	ExpiresAt time.Time
}

// Stats holds runtime counters exposed later to the metrics collector and dashboard.
type Stats struct {
	KeyCount    int    `json:"key_count"`
	MaxKeys     int    `json:"max_keys"`
	Hits        uint64 `json:"hits"`
	Misses      uint64 `json:"misses"`
	Writes      uint64 `json:"writes"`
	Deletes     uint64 `json:"deletes"`
	Evictions   uint64 `json:"evictions"`
	Expirations uint64 `json:"expirations"`
}

// KeyInfo describes a live key for inspection and AOF compaction.
type KeyInfo struct {
	Key             string `json:"key"`
	Value           string `json:"value"`
	TTLSeconds      int64  `json:"ttl_seconds"`
	ExpiresAtUnixMs int64  `json:"expires_at_unix_ms,omitempty"`
}

// Store is a thread-safe in-memory key-value engine supporting TTL expiration and LRU eviction.
type Store struct {
	// A single Mutex protects map, LRU list, and counters together because Get mutates LRU order and TTL state.
	mu      sync.Mutex
	cfg     Config
	data    map[string]Entry
	lru     *lruTracker
	stats   Stats
	now     func() time.Time
	stopCh  chan struct{}
	doneCh  chan struct{}
	stopped sync.Once
}

// New initializes a Store and starts its background active TTL sweeper.
// Call Close when shutting down to stop the background goroutine cleanly.
func New(cfg Config) *Store {
	return newWithClock(cfg, time.Now)
}

func newWithClock(cfg Config, nowFn func() time.Time) *Store {
	if cfg.SweepInterval <= 0 {
		cfg.SweepInterval = defaultSweepInterval
	}
	if cfg.SweepSampleSize <= 0 {
		cfg.SweepSampleSize = defaultSweepSampleSize
	}
	if nowFn == nil {
		nowFn = time.Now
	}

	s := &Store{
		cfg:    cfg,
		data:   make(map[string]Entry),
		lru:    newLRUTracker(),
		stats:  Stats{MaxKeys: cfg.MaxKeys},
		now:    nowFn,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}

	go s.runSweeper()
	return s
}

// Close stops the background TTL sweeper and waits for it to exit.
func (s *Store) Close() {
	s.stopped.Do(func() {
		close(s.stopCh)
		<-s.doneCh
	})
}

// Set stores key with value and an optional TTL (0 means persistent).
func (s *Store) Set(key, value string, ttl time.Duration) error {
	if ttl < 0 {
		return ErrInvalidTTL
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	var expiresAt time.Time
	if ttl > 0 {
		expiresAt = now.Add(ttl)
	}

	s.setEntryLocked(key, value, expiresAt, now)
	return nil
}

// SetAt stores key with value and an absolute expiration timestamp (zero means persistent).
// If expiresAt is already in the past, any existing entry is removed instead.
func (s *Store) SetAt(key, value string, expiresAt time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	if !expiresAt.IsZero() && !now.Before(expiresAt) {
		if _, exists := s.data[key]; exists {
			delete(s.data, key)
			s.lru.remove(key)
			s.stats.Expirations++
		}
		return
	}

	s.setEntryLocked(key, value, expiresAt, now)
}

// Get retrieves key's value if present and unexpired, updating LRU recency and hit/miss stats.
func (s *Store) Get(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	entry, ok := s.getLiveLocked(key, now)
	if !ok {
		s.stats.Misses++
		return "", false
	}

	s.lru.touch(key)
	s.stats.Hits++
	return entry.Value, true
}

// Del deletes one or more keys and returns the number of live keys removed.
func (s *Store) Del(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	deleted := 0
	for _, key := range keys {
		if _, ok := s.getLiveLocked(key, now); !ok {
			continue
		}
		delete(s.data, key)
		s.lru.remove(key)
		deleted++
	}
	s.stats.Deletes += uint64(deleted)
	return deleted
}

// Exists returns the count of specified keys that currently exist and are unexpired.
func (s *Store) Exists(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	count := 0
	for _, key := range keys {
		if _, ok := s.getLiveLocked(key, now); ok {
			count++
		}
	}
	return count
}

// Expire sets a positive TTL on an existing key. Returns false if the key does not exist.
func (s *Store) Expire(key string, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		return false, ErrInvalidTTL
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	entry, ok := s.getLiveLocked(key, now)
	if !ok {
		return false, nil
	}

	entry.ExpiresAt = now.Add(ttl)
	s.data[key] = entry
	s.stats.Writes++
	return true, nil
}

// ExpireAt sets an absolute expiration timestamp on an existing key.
// If expiresAt is already in the past, the key is immediately expired and removed.
func (s *Store) ExpireAt(key string, expiresAt time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	entry, ok := s.getLiveLocked(key, now)
	if !ok {
		return false
	}

	if !expiresAt.IsZero() && !now.Before(expiresAt) {
		delete(s.data, key)
		s.lru.remove(key)
		s.stats.Expirations++
		return false
	}

	entry.ExpiresAt = expiresAt
	s.data[key] = entry
	s.stats.Writes++
	return true
}

// Persist removes an existing key's expiration so it never expires automatically.
func (s *Store) Persist(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	entry, ok := s.getLiveLocked(key, now)
	if !ok || entry.ExpiresAt.IsZero() {
		return false
	}

	entry.ExpiresAt = time.Time{}
	s.data[key] = entry
	s.stats.Writes++
	return true
}

// TTL returns remaining whole seconds for key, -1 if persistent, or -2 if missing/expired.
func (s *Store) TTL(key string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	entry, ok := s.getLiveLocked(key, now)
	if !ok {
		return -2
	}
	if entry.ExpiresAt.IsZero() {
		return -1
	}
	return int64(entry.ExpiresAt.Sub(now).Seconds())
}

// IncrBy atomically increments an integer key (defaulting missing keys to 0) by delta.
func (s *Store) IncrBy(key string, delta int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	var current int64
	var expiresAt time.Time

	if entry, ok := s.getLiveLocked(key, now); ok {
		parsed, err := strconv.ParseInt(entry.Value, 10, 64)
		if err != nil {
			return 0, ErrNotInteger
		}
		current = parsed
		expiresAt = entry.ExpiresAt
	}

	next := current + delta
	s.setEntryLocked(key, strconv.FormatInt(next, 10), expiresAt, now)
	return next, nil
}

// Stats returns a point-in-time snapshot of engine counters.
func (s *Store) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()

	snapshot := s.stats
	snapshot.KeyCount = len(s.data)
	return snapshot
}

// Keys returns a sorted snapshot of live keys and values for inspection.
func (s *Store) Keys() []KeyInfo {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		if _, ok := s.getLiveLocked(k, now); ok {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)

	result := make([]KeyInfo, 0, len(keys))
	for _, k := range keys {
		result = append(result, buildKeyInfo(k, s.data[k], now))
	}
	return result
}

// LRUKeys returns up to limit live keys ordered from Most Recently Used (index 0) to Least Recently Used.
// If limit <= 0, all live keys are returned in eviction order.
func (s *Store) LRUKeys(limit int) []KeyInfo {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	ordered := s.lru.keys(0)
	result := make([]KeyInfo, 0, len(ordered))
	for _, k := range ordered {
		entry, ok := s.getLiveLocked(k, now)
		if !ok {
			continue
		}
		result = append(result, buildKeyInfo(k, entry, now))
		if limit > 0 && len(result) >= limit {
			break
		}
	}
	return result
}

// Flush removes all keys from the store and resets the LRU tracker.
func (s *Store) Flush() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.data = make(map[string]Entry)
	s.lru.clear()
}

func buildKeyInfo(key string, entry Entry, now time.Time) KeyInfo {
	ttlSec := int64(-1)
	var expiresAtMs int64
	if !entry.ExpiresAt.IsZero() {
		ttlSec = int64(entry.ExpiresAt.Sub(now).Seconds())
		expiresAtMs = entry.ExpiresAt.UnixMilli()
	}
	return KeyInfo{
		Key:             key,
		Value:           entry.Value,
		TTLSeconds:      ttlSec,
		ExpiresAtUnixMs: expiresAtMs,
	}
}

func (s *Store) setEntryLocked(key, value string, expiresAt, now time.Time) {
	_, exists := s.data[key]
	if !exists && s.cfg.MaxKeys > 0 {
		for len(s.data) >= s.cfg.MaxKeys {
			oldestKey, ok := s.lru.popOldest()
			if !ok {
				break
			}
			oldestEntry, found := s.data[oldestKey]
			delete(s.data, oldestKey)
			if found && isExpired(oldestEntry, now) {
				s.stats.Expirations++
			} else {
				s.stats.Evictions++
			}
		}
	}

	s.data[key] = Entry{
		Value:     value,
		ExpiresAt: expiresAt,
	}
	s.lru.touch(key)
	s.stats.Writes++
}

// getLiveLocked fetches key and lazily deletes it if expired (passive expiration).
func (s *Store) getLiveLocked(key string, now time.Time) (Entry, bool) {
	entry, ok := s.data[key]
	if !ok {
		return Entry{}, false
	}
	if isExpired(entry, now) {
		delete(s.data, key)
		s.lru.remove(key)
		s.stats.Expirations++
		return Entry{}, false
	}
	return entry, true
}

func (s *Store) runSweeper() {
	defer close(s.doneCh)
	ticker := time.NewTicker(s.cfg.SweepInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			s.sweepExpired()
		}
	}
}

func (s *Store) sweepExpired() {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	checked := 0
	for key, entry := range s.data {
		if checked >= s.cfg.SweepSampleSize {
			break
		}
		checked++
		if isExpired(entry, now) {
			delete(s.data, key)
			s.lru.remove(key)
			s.stats.Expirations++
		}
	}
}

func isExpired(entry Entry, now time.Time) bool {
	return !entry.ExpiresAt.IsZero() && !now.Before(entry.ExpiresAt)
}
