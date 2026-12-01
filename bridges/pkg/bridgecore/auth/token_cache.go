package auth

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cache"
)

const (
	defaultTokenCacheShards          = 64
	defaultTokenCacheMaxPerShard     = 1024
	defaultTokenCacheProactiveRatio  = 0.80
	defaultTokenCacheSafetyMargin    = 60 * time.Second
	defaultTokenCacheUpstreamTimeout = 15 * time.Second
)

// CachedToken represents an exchanged GCP OAuth2 / impersonation bearer token.
type CachedToken struct {
	AccessToken string    `json:"access_token"`
	TokenType   string    `json:"token_type"`
	IssuedAt    time.Time `json:"issued_at"`
	ExpiresAt   time.Time `json:"expires_at"`
	Principal   string    `json:"principal,omitempty"`
}

// TokenCacheConfig configures EncryptedTokenCache.
type TokenCacheConfig struct {
	NumShards             int
	MaxEntriesPerShard    int
	ProactiveRefreshRatio float64
	SafetyMargin          time.Duration
	UpstreamTimeout       time.Duration
	Clock                 func() time.Time
}

type sealedTokenEntry struct {
	blob       []byte
	issuedAt   time.Time
	expiresAt  time.Time
	lastAccess int64
}

type tokenCacheShard struct {
	mu      sync.Mutex
	entries map[[sha256.Size]byte]*sealedTokenEntry
}

// EncryptedTokenCache is a 64-shard in-memory AES-256-GCM encrypted token cache
// keyed by HMAC-SHA256(bootKey, rawSecret) with singleflight coalescing and
// asynchronous proactive refresh at 80% TTL.
type EncryptedTokenCache struct {
	numShards      int
	maxPerShard    int
	proactiveRatio float64
	safetyMargin   time.Duration
	clock          func() time.Time

	keyMu       sync.RWMutex
	closed      bool
	hmacBootKey []byte
	aesEncKey   []byte

	shards        []tokenCacheShard
	accessCounter atomic.Int64

	fetchFG   cache.FlightGroup[CachedToken]
	refreshFG cache.FlightGroup[struct{}]
	bgCtx     context.Context
	bgCancel  context.CancelFunc
	wg        sync.WaitGroup
}

// NewEncryptedTokenCache constructs a new EncryptedTokenCache with ephemeral
// 256-bit HMAC and AES-GCM keys generated from crypto/rand.
func NewEncryptedTokenCache(cfg TokenCacheConfig) (*EncryptedTokenCache, error) {
	numShards := cfg.NumShards
	if numShards <= 0 {
		numShards = defaultTokenCacheShards
	}
	// Round up to power of 2 (cap 256 so 1-byte shard mask applies cleanly).
	p2 := 1
	for p2 < numShards && p2 < 256 {
		p2 <<= 1
	}
	numShards = p2

	maxPerShard := cfg.MaxEntriesPerShard
	if maxPerShard <= 0 {
		maxPerShard = defaultTokenCacheMaxPerShard
	}
	ratio := cfg.ProactiveRefreshRatio
	if ratio <= 0 || ratio >= 1 {
		ratio = defaultTokenCacheProactiveRatio
	}
	margin := cfg.SafetyMargin
	if margin < 0 {
		margin = 0
	} else if margin == 0 {
		margin = defaultTokenCacheSafetyMargin
	}
	upstreamTimeout := cfg.UpstreamTimeout
	if upstreamTimeout <= 0 {
		upstreamTimeout = defaultTokenCacheUpstreamTimeout
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	hmacKey := make([]byte, aes256KeySize)
	aesKey := make([]byte, aes256KeySize)
	if _, err := rand.Read(hmacKey); err != nil {
		return nil, fmt.Errorf("auth: generating token cache HMAC key: %w", err)
	}
	if _, err := rand.Read(aesKey); err != nil {
		clear(hmacKey)
		return nil, fmt.Errorf("auth: generating token cache AES key: %w", err)
	}

	shards := make([]tokenCacheShard, numShards)
	for i := range shards {
		shards[i].entries = make(map[[sha256.Size]byte]*sealedTokenEntry)
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	return &EncryptedTokenCache{
		numShards:      numShards,
		maxPerShard:    maxPerShard,
		proactiveRatio: ratio,
		safetyMargin:   margin,
		clock:          clock,
		hmacBootKey:    hmacKey,
		aesEncKey:      aesKey,
		shards:         shards,
		fetchFG:        cache.FlightGroup[CachedToken]{Timeout: upstreamTimeout},
		refreshFG:      cache.FlightGroup[struct{}]{Timeout: upstreamTimeout},
		bgCtx:          bgCtx,
		bgCancel:       bgCancel,
	}, nil
}

// GetOrFetch returns a decrypted cached token for rawKeyInput or coalesces
// concurrent misses through singleflight. Once a cached token passes 80% of
// its effective TTL, an async background refresh fires while immediately
// returning the still-valid cached token.
func (c *EncryptedTokenCache) GetOrFetch(
	ctx context.Context,
	rawKeyInput string,
	fetch func(context.Context) (CachedToken, error),
) (CachedToken, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	cacheKey, err := c.deriveCacheKey(rawKeyInput)
	if err != nil {
		return CachedToken{}, err
	}

	now := c.clock()
	if tok, needsRefresh, ok := c.lookup(cacheKey, now); ok {
		if needsRefresh {
			c.triggerProactiveRefresh(cacheKey, fetch)
		}
		return tok, nil
	}

	flightKey := hex.EncodeToString(cacheKey[:])
	tok, err, _ := c.fetchFG.Do(ctx, flightKey, func(loadCtx context.Context) (CachedToken, error) {
		if existing, _, ok := c.lookup(cacheKey, c.clock()); ok {
			return existing, nil
		}
		fetched, ferr := fetch(loadCtx)
		if ferr != nil {
			return CachedToken{}, ferr
		}
		stored := c.normalizeAndStore(cacheKey, fetched)
		return stored, nil
	})
	if err != nil {
		return CachedToken{}, err
	}
	return tok, nil
}

func (c *EncryptedTokenCache) triggerProactiveRefresh(cacheKey [sha256.Size]byte, fetch func(context.Context) (CachedToken, error)) {
	c.keyMu.RLock()
	if c.closed {
		c.keyMu.RUnlock()
		return
	}
	c.wg.Add(1)
	c.keyMu.RUnlock()

	flightKey := hex.EncodeToString(cacheKey[:])
	go func() {
		defer c.wg.Done()
		_, _, _ = c.refreshFG.Do(c.bgCtx, flightKey, func(rctx context.Context) (struct{}, error) {
			fetched, err := fetch(rctx)
			if err != nil {
				return struct{}{}, err
			}
			c.normalizeAndStore(cacheKey, fetched)
			return struct{}{}, nil
		})
	}()
}

func (c *EncryptedTokenCache) deriveCacheKey(rawKeyInput string) ([sha256.Size]byte, error) {
	var sum [sha256.Size]byte
	c.keyMu.RLock()
	if c.closed {
		c.keyMu.RUnlock()
		return sum, ErrSealerClosed
	}
	mac := hmac.New(sha256.New, c.hmacBootKey)
	_, _ = mac.Write([]byte(rawKeyInput))
	mac.Sum(sum[:0])
	c.keyMu.RUnlock()
	return sum, nil
}

func (c *EncryptedTokenCache) shardFor(key [sha256.Size]byte) *tokenCacheShard {
	idx := int(key[0]) & (c.numShards - 1)
	return &c.shards[idx]
}

func (c *EncryptedTokenCache) lookup(cacheKey [sha256.Size]byte, now time.Time) (CachedToken, bool, bool) {
	shard := c.shardFor(cacheKey)
	shard.mu.Lock()
	entry, ok := shard.entries[cacheKey]
	if !ok {
		shard.mu.Unlock()
		return CachedToken{}, false, false
	}
	if !now.Before(entry.expiresAt) {
		clear(entry.blob)
		delete(shard.entries, cacheKey)
		shard.mu.Unlock()
		return CachedToken{}, false, false
	}
	entry.lastAccess = c.accessCounter.Add(1)
	blobCopy := append([]byte(nil), entry.blob...)
	issuedAt := entry.issuedAt
	expiresAt := entry.expiresAt
	shard.mu.Unlock()

	c.keyMu.RLock()
	if c.closed {
		c.keyMu.RUnlock()
		return CachedToken{}, false, false
	}
	pt, err := aesGCMOpen(c.aesEncKey, blobCopy, cacheKey[:])
	c.keyMu.RUnlock()
	if err != nil {
		return CachedToken{}, false, false
	}
	defer clear(pt)

	var tok CachedToken
	if err := json.Unmarshal(pt, &tok); err != nil {
		return CachedToken{}, false, false
	}
	tok.IssuedAt = issuedAt
	tok.ExpiresAt = expiresAt

	lifetime := expiresAt.Sub(issuedAt)
	refreshAt := issuedAt.Add(time.Duration(float64(lifetime) * c.proactiveRatio))
	needsRefresh := lifetime > 0 && !now.Before(refreshAt)
	return tok, needsRefresh, true
}

func (c *EncryptedTokenCache) normalizeAndStore(cacheKey [sha256.Size]byte, tok CachedToken) CachedToken {
	now := c.clock()
	if tok.IssuedAt.IsZero() {
		tok.IssuedAt = now
	}
	rawTTL := tok.ExpiresAt.Sub(now)
	if rawTTL <= 0 {
		return tok
	}
	margin := c.safetyMargin
	if rawTTL <= margin {
		margin = rawTTL / 4
	}
	effectiveExp := tok.ExpiresAt.Add(-margin)
	if !effectiveExp.After(now) {
		return tok
	}
	tok.ExpiresAt = effectiveExp

	pt, err := json.Marshal(tok)
	if err != nil {
		return tok
	}
	defer clear(pt)

	c.keyMu.RLock()
	if c.closed {
		c.keyMu.RUnlock()
		return tok
	}
	blob, err := aesGCMSeal(c.aesEncKey, pt, cacheKey[:])
	c.keyMu.RUnlock()
	if err != nil {
		return tok
	}

	shard := c.shardFor(cacheKey)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	if existing, ok := shard.entries[cacheKey]; ok {
		clear(existing.blob)
	} else if len(shard.entries) >= c.maxPerShard {
		// Sweep expired entries first; if still full, evict oldest lastAccess.
		for k, e := range shard.entries {
			if !now.Before(e.expiresAt) {
				clear(e.blob)
				delete(shard.entries, k)
			}
		}
		if len(shard.entries) >= c.maxPerShard {
			var (
				oldestKey [sha256.Size]byte
				oldestSeq int64 = -1
			)
			for k, e := range shard.entries {
				if oldestSeq == -1 || e.lastAccess < oldestSeq {
					oldestSeq = e.lastAccess
					oldestKey = k
				}
			}
			if oldestSeq != -1 {
				clear(shard.entries[oldestKey].blob)
				delete(shard.entries, oldestKey)
			}
		}
	}

	shard.entries[cacheKey] = &sealedTokenEntry{
		blob:       blob,
		issuedAt:   tok.IssuedAt,
		expiresAt:  tok.ExpiresAt,
		lastAccess: c.accessCounter.Add(1),
	}
	return tok
}

// Close stops background refreshes and zeroizes all cryptographic keys and shard entries.
func (c *EncryptedTokenCache) Close() error {
	c.keyMu.Lock()
	if c.closed {
		c.keyMu.Unlock()
		return nil
	}
	c.closed = true
	c.bgCancel()
	c.keyMu.Unlock()

	c.wg.Wait()

	c.keyMu.Lock()
	clear(c.hmacBootKey)
	clear(c.aesEncKey)
	c.keyMu.Unlock()

	for i := range c.shards {
		c.shards[i].mu.Lock()
		for k, e := range c.shards[i].entries {
			clear(e.blob)
			delete(c.shards[i].entries, k)
		}
		c.shards[i].mu.Unlock()
	}
	return nil
}
