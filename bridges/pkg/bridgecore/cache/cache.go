package cache

import (
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"fmt"
	"math"
	"math/rand/v2"
	"path"
	"sync"
	"time"
)

const (
	// DefaultTTL is the default secret cache TTL (60s per 11-secrets-config-kms.md).
	DefaultTTL = 60 * time.Second
	// DefaultJitterFraction applies ±15% TTL jitter (uniform in [0.85, 1.15]).
	DefaultJitterFraction = 0.15
	// DefaultMaxEntries is the default bounded LRU capacity.
	DefaultMaxEntries = 4096
)

// HitMeta describes a warm or singleflight-coalesced cache hit delivered to
// Config.OnHit so callers can emit Layer 4 DATA_READ audit records.
type HitMeta struct {
	Key       Key
	ExpiresAt time.Time
	Remaining time.Duration
	SizeBytes int
	Coalesced bool
}

// OnHitFunc is invoked outside internal locks on every warm hit and coalesced
// follower hit.
type OnHitFunc func(ctx context.Context, meta HitMeta)

// LoaderFunc fetches raw secret/parameter/key bytes on a cache miss.
type LoaderFunc func(ctx context.Context) ([]byte, error)

// Config configures a principal-partitioned Cache.
type Config struct {
	// DefaultTTL is used when Set/GetOrLoad is invoked without an explicit TTL.
	// Values <= 0 default to DefaultTTL (60s).
	DefaultTTL time.Duration
	// JitterFraction controls symmetric ±jitter around TTL (e.g. 0.15 => [0.85, 1.15]).
	// Must be in [0, 1). When 0 and DisableJitter is false, defaults to DefaultJitterFraction (0.15).
	JitterFraction float64
	// DisableJitter disables TTL jitter (deterministic exact TTL) when true.
	DisableJitter bool
	// MaxEntries bounds LRU capacity. Values <= 0 default to DefaultMaxEntries (4096).
	MaxEntries int
	// BootKey optionally supplies a >=16-byte HMAC key for principal partitioning.
	// If nil, a fresh 32-byte CSPRNG key is generated via crypto/rand.
	BootKey []byte
	// Disabled puts the cache in pass-through mode (CACHE_ENABLED=false).
	Disabled bool
	// BypassPatterns lists path.Match glob patterns (e.g. "otp-*") matched against
	// Key.Resource that bypass caching completely.
	BypassPatterns []string
	// LoaderTimeout optionally bounds singleflight leader execution duration.
	LoaderTimeout time.Duration
	// OnHit is called outside locks on every warm hit and coalesced follower hit.
	OnHit OnHitFunc
	// Clock optionally overrides time.Now for deterministic tests.
	Clock func() time.Time
	// RandFloat64 optionally overrides [0.0, 1.0) random generation for jitter tests.
	RandFloat64 func() float64
}

// Stats captures point-in-time cache counters.
type Stats struct {
	Entries     int
	Principals  int
	Hits        uint64
	Misses      uint64
	Coalesced   uint64
	Evictions   uint64
	Expirations uint64
}

type cacheEntry struct {
	derivedKey   string
	principalMAC [sha256.Size]byte
	value        []byte
	expiresAt    time.Time
}

// Cache is a thread-safe, principal-partitioned, zero-wiping bounded LRU cache
// with ±15% TTL jitter and singleflight request coalescing.
type Cache struct {
	cfg            Config
	defaultTTL     time.Duration
	jitter         float64
	maxEntries     int
	bypassPatterns []string
	clock          func() time.Time
	randFloat64    func() float64

	mu          sync.Mutex
	closed      bool
	bootKey     []byte
	lru         *list.List
	entries     map[string]*list.Element
	byPrincipal map[[sha256.Size]byte]map[string]*list.Element
	stats       Stats

	sf bytesFlightGroup
}

// New constructs and validates a Cache.
func New(cfg Config) (*Cache, error) {
	if cfg.JitterFraction < 0 || cfg.JitterFraction >= 1.0 || math.IsNaN(cfg.JitterFraction) {
		return nil, fmt.Errorf("%w: JitterFraction must be in [0, 1), got %v", ErrInvalidConfig, cfg.JitterFraction)
	}
	for _, pat := range cfg.BypassPatterns {
		if _, err := path.Match(pat, ""); err != nil {
			return nil, fmt.Errorf("%w: invalid bypass pattern %q: %v", ErrInvalidConfig, pat, err)
		}
	}

	var bootKey []byte
	if len(cfg.BootKey) > 0 {
		if len(cfg.BootKey) < MinBootKeySize {
			return nil, fmt.Errorf("%w: BootKey must be at least %d bytes, got %d", ErrInvalidConfig, MinBootKeySize, len(cfg.BootKey))
		}
		bootKey = bytes.Clone(cfg.BootKey)
	} else {
		var err error
		bootKey, err = GenerateBootKey()
		if err != nil {
			return nil, err
		}
	}

	defaultTTL := cfg.DefaultTTL
	if defaultTTL <= 0 {
		defaultTTL = DefaultTTL
	}

	jitter := cfg.JitterFraction
	if cfg.DisableJitter {
		jitter = 0
	} else if jitter == 0 {
		jitter = DefaultJitterFraction
	}

	maxEntries := cfg.MaxEntries
	if maxEntries <= 0 {
		maxEntries = DefaultMaxEntries
	}

	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	rng := cfg.RandFloat64
	if rng == nil {
		rng = rand.Float64
	}

	patterns := make([]string, len(cfg.BypassPatterns))
	copy(patterns, cfg.BypassPatterns)

	return &Cache{
		cfg:            cfg,
		defaultTTL:     defaultTTL,
		jitter:         jitter,
		maxEntries:     maxEntries,
		bypassPatterns: patterns,
		clock:          clock,
		randFloat64:    rng,
		bootKey:        bootKey,
		lru:            list.New(),
		entries:        make(map[string]*list.Element),
		byPrincipal:    make(map[[sha256.Size]byte]map[string]*list.Element),
	}, nil
}

func (c *Cache) isBypassed(resource string) bool {
	for _, pat := range c.bypassPatterns {
		if matched, err := path.Match(pat, resource); err == nil && matched {
			return true
		}
	}
	return false
}

func (c *Cache) jitteredTTL(baseTTL time.Duration) time.Duration {
	if baseTTL <= 0 {
		baseTTL = c.defaultTTL
	}
	if c.jitter == 0 {
		if baseTTL <= 0 {
			return time.Nanosecond
		}
		return baseTTL
	}
	u := c.randFloat64()
	if math.IsNaN(u) || u < 0 {
		u = 0
	} else if u >= 1.0 {
		u = math.Nextafter(1.0, 0.0)
	}
	factor := 1.0 + (2.0*u-1.0)*c.jitter
	d := time.Duration(float64(baseTTL) * factor)
	if d <= 0 {
		return time.Nanosecond
	}
	return d
}

// Get looks up key in the cache, returning a defensively cloned copy on hit.
// On a warm hit, Config.OnHit is invoked outside internal locks.
func (c *Cache) Get(ctx context.Context, key Key) ([]byte, bool, error) {
	if err := key.Validate(); err != nil {
		return nil, false, err
	}
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, false, ErrCacheClosed
	}
	if c.cfg.Disabled || c.isBypassed(key.Resource) {
		c.stats.Misses++
		c.mu.Unlock()
		return nil, false, nil
	}

	derived, _ := deriveKey(c.bootKey, key)
	elem, ok := c.entries[derived]
	if !ok {
		c.stats.Misses++
		c.mu.Unlock()
		return nil, false, nil
	}

	now := c.clock()
	entry := elem.Value.(*cacheEntry)
	if !now.Before(entry.expiresAt) {
		c.evictLocked(elem, true)
		c.stats.Misses++
		c.mu.Unlock()
		return nil, false, nil
	}

	c.lru.MoveToFront(elem)
	out := bytes.Clone(entry.value)
	meta := HitMeta{
		Key:       key,
		ExpiresAt: entry.expiresAt,
		Remaining: entry.expiresAt.Sub(now),
		SizeBytes: len(out),
		Coalesced: false,
	}
	c.stats.Hits++
	onHit := c.cfg.OnHit
	c.mu.Unlock()

	if onHit != nil {
		onHit(ctx, meta)
	}
	return out, true, nil
}

// Set stores a defensive clone of value under key with jittered ttl (<=0 uses DefaultTTL).
// Overwriting an existing entry zero-wipes the previous buffer before replacement.
func (c *Cache) Set(key Key, value []byte, ttl time.Duration) error {
	if err := key.Validate(); err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return ErrCacheClosed
	}
	if c.cfg.Disabled || c.isBypassed(key.Resource) {
		return nil
	}

	derived, principalMAC := deriveKey(c.bootKey, key)
	exp := c.clock().Add(c.jitteredTTL(ttl))
	c.setLocked(derived, principalMAC, value, exp)
	return nil
}

func (c *Cache) setLocked(derived string, principalMAC [sha256.Size]byte, value []byte, expiresAt time.Time) {
	cloned := bytes.Clone(value)
	if existingElem, ok := c.entries[derived]; ok {
		existing := existingElem.Value.(*cacheEntry)
		// Path 3: zero-wipe overwritten buffer before releasing to GC.
		clear(existing.value)
		existing.value = cloned
		existing.expiresAt = expiresAt
		c.lru.MoveToFront(existingElem)
		return
	}

	for len(c.entries) >= c.maxEntries {
		back := c.lru.Back()
		if back == nil {
			break
		}
		// Path 1: LRU capacity eviction zero-wipes evicted buffer.
		c.evictLocked(back, false)
	}

	entry := &cacheEntry{
		derivedKey:   derived,
		principalMAC: principalMAC,
		value:        cloned,
		expiresAt:    expiresAt,
	}
	elem := c.lru.PushFront(entry)
	c.entries[derived] = elem
	set, ok := c.byPrincipal[principalMAC]
	if !ok {
		set = make(map[string]*list.Element)
		c.byPrincipal[principalMAC] = set
	}
	set[derived] = elem
}

// evictLocked removes elem from LRU, entries, and principal index, zero-wiping its buffer.
func (c *Cache) evictLocked(elem *list.Element, expired bool) {
	entry := elem.Value.(*cacheEntry)
	clear(entry.value)
	entry.value = nil
	c.lru.Remove(elem)
	delete(c.entries, entry.derivedKey)
	if set, ok := c.byPrincipal[entry.principalMAC]; ok {
		delete(set, entry.derivedKey)
		if len(set) == 0 {
			delete(c.byPrincipal, entry.principalMAC)
		}
	}
	if expired {
		c.stats.Expirations++
	} else {
		c.stats.Evictions++
	}
}

// GetOrLoad returns cached bytes for key or coalesces concurrent misses through
// singleflight using DefaultTTL.
func (c *Cache) GetOrLoad(ctx context.Context, key Key, loader LoaderFunc) ([]byte, bool, error) {
	return c.GetOrLoadWithTTL(ctx, key, c.defaultTTL, loader)
}

// GetOrLoadWithTTL returns cached bytes for key or coalesces concurrent misses
// through singleflight using ttl (<=0 uses DefaultTTL).
//
// Returns (val, hit, err):
//   - Warm cache hit: hit == true, OnHit fired with Coalesced == false.
//   - Coalesced singleflight follower: hit == true, OnHit fired with Coalesced == true.
//   - Singleflight leader / bypassed load: hit == false.
func (c *Cache) GetOrLoadWithTTL(ctx context.Context, key Key, ttl time.Duration, loader LoaderFunc) ([]byte, bool, error) {
	if err := key.Validate(); err != nil {
		return nil, false, err
	}
	if loader == nil {
		return nil, false, ErrNilLoader
	}
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, false, ErrCacheClosed
	}
	if c.cfg.Disabled || c.isBypassed(key.Resource) {
		c.stats.Misses++
		c.mu.Unlock()
		val, err := loader(ctx)
		if err != nil {
			return nil, false, err
		}
		return bytes.Clone(val), false, nil
	}

	derived, principalMAC := deriveKey(c.bootKey, key)
	if elem, ok := c.entries[derived]; ok {
		now := c.clock()
		entry := elem.Value.(*cacheEntry)
		if now.Before(entry.expiresAt) {
			c.lru.MoveToFront(elem)
			out := bytes.Clone(entry.value)
			meta := HitMeta{
				Key:       key,
				ExpiresAt: entry.expiresAt,
				Remaining: entry.expiresAt.Sub(now),
				SizeBytes: len(out),
				Coalesced: false,
			}
			c.stats.Hits++
			onHit := c.cfg.OnHit
			c.mu.Unlock()

			if onHit != nil {
				onHit(ctx, meta)
			}
			return out, true, nil
		}
		// Path 2: lazy expiration zero-wipes expired buffer.
		c.evictLocked(elem, true)
	}
	c.stats.Misses++
	onHit := c.cfg.OnHit
	c.mu.Unlock()

	val, expiresAt, isLeader, fromCache, err := c.sf.do(ctx, derived, c.cfg.LoaderTimeout, func(loadCtx context.Context) ([]byte, time.Time, bool, error) {
		// Double-check cache under lock before invoking upstream loader: another
		// flight may have populated the entry while this goroutine was preempted
		// between releasing c.mu and entering singleflight.
		c.mu.Lock()
		if !c.closed {
			if elem, ok := c.entries[derived]; ok {
				now := c.clock()
				entry := elem.Value.(*cacheEntry)
				if now.Before(entry.expiresAt) {
					c.lru.MoveToFront(elem)
					cloned := bytes.Clone(entry.value)
					exp := entry.expiresAt
					c.stats.Hits++
					c.mu.Unlock()
					return cloned, exp, true, nil
				}
				c.evictLocked(elem, true)
			}
		}
		c.mu.Unlock()

		loaded, lerr := loader(loadCtx)
		if lerr != nil {
			return nil, time.Time{}, false, lerr
		}
		cloned := bytes.Clone(loaded)
		exp := c.clock().Add(c.jitteredTTL(ttl))

		c.mu.Lock()
		if !c.closed {
			c.setLocked(derived, principalMAC, cloned, exp)
		}
		c.mu.Unlock()

		return cloned, exp, false, nil
	})
	if err != nil {
		return nil, false, err
	}

	if fromCache || !isLeader {
		if !isLeader && !fromCache {
			c.mu.Lock()
			c.stats.Coalesced++
			c.mu.Unlock()
		}
		if onHit != nil {
			rem := expiresAt.Sub(c.clock())
			if rem < 0 {
				rem = 0
			}
			onHit(ctx, HitMeta{
				Key:       key,
				ExpiresAt: expiresAt,
				Remaining: rem,
				SizeBytes: len(val),
				Coalesced: !fromCache,
			})
		}
		return val, true, nil
	}
	return val, false, nil
}

// Delete removes and zero-wipes a single cached entry, returning true if it existed.
func (c *Cache) Delete(key Key) bool {
	if err := key.Validate(); err != nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	derived, _ := deriveKey(c.bootKey, key)
	elem, ok := c.entries[derived]
	if !ok {
		return false
	}
	// Path 4: explicit Delete zero-wipes entry.
	c.evictLocked(elem, false)
	return true
}

// InvalidatePrincipal removes and zero-wipes all cached entries belonging to principal
// in O(k) time, returning the number of invalidated entries.
func (c *Cache) InvalidatePrincipal(principal string) int {
	if principal == "" {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0
	}
	principalMAC := computePrincipalMAC(c.bootKey, principal)
	set, ok := c.byPrincipal[principalMAC]
	if !ok {
		return 0
	}
	elems := make([]*list.Element, 0, len(set))
	for _, elem := range set {
		elems = append(elems, elem)
	}
	// Path 5: InvalidatePrincipal zero-wipes all entries for principal.
	for _, elem := range elems {
		c.evictLocked(elem, false)
	}
	return len(elems)
}

// PurgeExpired scans and zero-wipes all currently expired entries, returning the count removed.
func (c *Cache) PurgeExpired() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0
	}
	now := c.clock()
	var expired []*list.Element
	for elem := c.lru.Front(); elem != nil; elem = elem.Next() {
		if !now.Before(elem.Value.(*cacheEntry).expiresAt) {
			expired = append(expired, elem)
		}
	}
	for _, elem := range expired {
		c.evictLocked(elem, true)
	}
	return len(expired)
}

// Len returns the current number of stored entries.
func (c *Cache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

// Stats returns a snapshot of current cache metrics.
func (c *Cache) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.stats
	s.Entries = len(c.entries)
	s.Principals = len(c.byPrincipal)
	return s
}

// Close marks the cache closed, zero-wipes every cached secret buffer, and
// zero-wipes the ephemeral HMAC boot key. Idempotent.
func (c *Cache) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	// Path 6: Close zero-wipes all entries and bootKey.
	for c.lru.Len() > 0 {
		elem := c.lru.Front()
		c.evictLocked(elem, false)
	}
	clear(c.bootKey)
	return nil
}
