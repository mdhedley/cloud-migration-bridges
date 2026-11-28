package cache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func assertAllZero(t *testing.T, label string, buf []byte) {
	t.Helper()
	for i, b := range buf {
		if b != 0 {
			t.Fatalf("%s: byte[%d] = 0x%02x, want 0x00 (buffer not zero-wiped)", label, i, b)
		}
	}
}

func TestPrincipalIsolationAndCanonicalCollisionResistance(t *testing.T) {
	c, err := New(Config{DisableJitter: true})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer c.Close()

	ctx := context.Background()

	// Empty Principal or Resource must fail closed.
	for _, bad := range []Key{
		{Principal: "", Resource: "secret"},
		{Principal: "   ", Resource: "secret"},
		{Principal: "alice@corp.com", Resource: ""},
		{Principal: "alice@corp.com", Resource: "\t"},
	} {
		if err := c.Set(bad, []byte("val"), time.Minute); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("Set(%+v) = %v, want ErrInvalidKey", bad, err)
		}
		if _, _, err := c.Get(ctx, bad); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("Get(%+v) = %v, want ErrInvalidKey", bad, err)
		}
	}

	// Boundary collision cases: ("ns","ab","c") vs ("ns","a","bc") and delimiter chars.
	cases := []struct {
		key Key
		val string
	}{
		{Key{Principal: "alice@corp.com", Namespace: "ns", Resource: "ab", Alias: "c"}, "secret-1"},
		{Key{Principal: "alice@corp.com", Namespace: "ns", Resource: "a", Alias: "bc"}, "secret-2"},
		{Key{Principal: "alice@corp.com", Namespace: "ns|a", Resource: "b\x00c", Alias: "d/e"}, "secret-3"},
		{Key{Principal: "alice@corp.com", Namespace: "ns", Resource: "a|b\x00c", Alias: "d/e"}, "secret-4"},
		{Key{Principal: "bob@corp.com", Namespace: "ns", Resource: "ab", Alias: "c"}, "bob-secret"},
	}
	for _, tc := range cases {
		if err := c.Set(tc.key, []byte(tc.val), time.Minute); err != nil {
			t.Fatalf("Set(%+v): %v", tc.key, err)
		}
	}
	for _, tc := range cases {
		got, hit, err := c.Get(ctx, tc.key)
		if err != nil || !hit {
			t.Fatalf("Get(%+v) hit=%v err=%v", tc.key, hit, err)
		}
		if string(got) != tc.val {
			t.Errorf("Get(%+v) = %q, want %q", tc.key, string(got), tc.val)
		}
	}
	// Third principal must never see alice's or bob's entry.
	if got, hit, err := c.Get(ctx, Key{Principal: "eve@corp.com", Namespace: "ns", Resource: "ab", Alias: "c"}); err != nil || hit || got != nil {
		t.Fatalf("cross-principal leak: got=%q hit=%v err=%v", string(got), hit, err)
	}
}

func TestTTLAndJitterBounds(t *testing.T) {
	baseNow := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	now := baseNow
	var u float64

	c, err := New(Config{
		DefaultTTL:     100 * time.Second,
		JitterFraction: 0.15,
		Clock:          func() time.Time { return now },
		RandFloat64:    func() float64 { return u },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer c.Close()

	// u = 0.0 => 0.85 * 100s = 85s
	u = 0.0
	if d := c.jitteredTTL(100 * time.Second); d != 85*time.Second {
		t.Errorf("u=0.0 ttl = %v, want 85s", d)
	}
	// u = 0.5 => 1.00 * 100s = 100s
	u = 0.5
	if d := c.jitteredTTL(100 * time.Second); d != 100*time.Second {
		t.Errorf("u=0.5 ttl = %v, want 100s", d)
	}
	// u = 0.999999 => ~1.15 * 100s
	u = 0.999999
	if d := c.jitteredTTL(100 * time.Second); d < 114*time.Second || d > 115*time.Second {
		t.Errorf("u=0.999999 ttl = %v, want in [114s, 115s]", d)
	}
	// Tiny TTL never <= 0.
	u = 0.0
	if d := c.jitteredTTL(time.Nanosecond); d <= 0 {
		t.Errorf("tiny ttl = %v, want > 0", d)
	}

	// 1,000 real random samples within [0.85*TTL, 1.15*TTL].
	rc, err := New(Config{DefaultTTL: 60 * time.Second})
	if err != nil {
		t.Fatalf("New random: %v", err)
	}
	defer rc.Close()
	minTTL := time.Duration(float64(60*time.Second) * 0.85)
	maxTTL := time.Duration(float64(60*time.Second) * 1.15)
	for i := 0; i < 1000; i++ {
		d := rc.jitteredTTL(60 * time.Second)
		if d < minTTL || d > maxTTL || d <= 0 {
			t.Fatalf("sample %d: %v out of [%v, %v]", i, d, minTTL, maxTTL)
		}
	}

	// Deterministic expiration with injectable clock.
	u = 0.5
	k := Key{Principal: "alice@corp.com", Resource: "db/pass"}
	if err := c.Set(k, []byte("s3cr3t"), 10*time.Second); err != nil {
		t.Fatalf("Set: %v", err)
	}
	now = baseNow.Add(9 * time.Second)
	if _, hit, err := c.Get(context.Background(), k); err != nil || !hit {
		t.Fatalf("expected hit at +9s, got hit=%v err=%v", hit, err)
	}
	now = baseNow.Add(10 * time.Second)
	if _, hit, err := c.Get(context.Background(), k); err != nil || hit {
		t.Fatalf("expected miss at +10s, got hit=%v err=%v", hit, err)
	}
}

func TestLRUEvictionOrder(t *testing.T) {
	c, err := New(Config{MaxEntries: 3, DisableJitter: true})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer c.Close()
	ctx := context.Background()

	kA := Key{Principal: "alice", Resource: "A"}
	kB := Key{Principal: "alice", Resource: "B"}
	kC := Key{Principal: "alice", Resource: "C"}
	kD := Key{Principal: "alice", Resource: "D"}

	_ = c.Set(kA, []byte("val-A"), time.Minute)
	_ = c.Set(kB, []byte("val-B"), time.Minute)
	_ = c.Set(kC, []byte("val-C"), time.Minute)
	// Touch A so B becomes least-recently-used.
	if _, hit, _ := c.Get(ctx, kA); !hit {
		t.Fatalf("expected hit on A")
	}
	_ = c.Set(kD, []byte("val-D"), time.Minute)

	if c.Len() != 3 {
		t.Fatalf("Len = %d, want 3", c.Len())
	}
	if _, hit, _ := c.Get(ctx, kB); hit {
		t.Fatalf("expected B to be evicted")
	}
	for _, k := range []Key{kA, kC, kD} {
		if _, hit, _ := c.Get(ctx, k); !hit {
			t.Errorf("expected %s to remain cached", k.Resource)
		}
	}
}

func TestWhiteBoxZeroWipingAllSixPaths(t *testing.T) {
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	c, err := New(Config{
		MaxEntries:    2,
		DisableJitter: true,
		Clock:         func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	peekInternalBuf := func(k Key) []byte {
		c.mu.Lock()
		defer c.mu.Unlock()
		d, _ := deriveKey(c.bootKey, k)
		return c.entries[d].Value.(*cacheEntry).value
	}

	// Path 1: LRU eviction
	k1 := Key{Principal: "p1", Resource: "r1"}
	k2 := Key{Principal: "p1", Resource: "r2"}
	k3 := Key{Principal: "p1", Resource: "r3"}
	_ = c.Set(k1, []byte("secret-lru-1"), time.Minute)
	bufLRU := peekInternalBuf(k1)
	_ = c.Set(k2, []byte("secret-lru-2"), time.Minute)
	_ = c.Set(k3, []byte("secret-lru-3"), time.Minute) // evicts k1
	assertAllZero(t, "path 1 (LRU eviction)", bufLRU)

	// Path 2: Expiration (lazy Get + PurgeExpired)
	bufExpLazy := peekInternalBuf(k2)
	bufExpPurge := peekInternalBuf(k3)
	now = now.Add(2 * time.Minute)
	_, _, _ = c.Get(context.Background(), k2)
	assertAllZero(t, "path 2a (lazy expiration)", bufExpLazy)
	if purged := c.PurgeExpired(); purged != 1 {
		t.Fatalf("PurgeExpired = %d, want 1", purged)
	}
	assertAllZero(t, "path 2b (PurgeExpired)", bufExpPurge)

	// Path 3: Overwrite via Set
	_ = c.Set(k1, []byte("old-secret-overwrite"), time.Minute)
	bufOverwrite := peekInternalBuf(k1)
	_ = c.Set(k1, []byte("new-secret-overwrite"), time.Minute)
	assertAllZero(t, "path 3 (overwrite)", bufOverwrite)

	// Path 4: Explicit Delete
	bufDelete := peekInternalBuf(k1)
	if !c.Delete(k1) {
		t.Fatalf("Delete returned false")
	}
	assertAllZero(t, "path 4 (Delete)", bufDelete)

	// Path 5: InvalidatePrincipal
	kp1 := Key{Principal: "bob", Resource: "s1"}
	kp2 := Key{Principal: "bob", Resource: "s2"}
	_ = c.Set(kp1, []byte("bob-secret-1"), time.Minute)
	_ = c.Set(kp2, []byte("bob-secret-2"), time.Minute)
	bufBob1 := peekInternalBuf(kp1)
	bufBob2 := peekInternalBuf(kp2)
	if n := c.InvalidatePrincipal("bob"); n != 2 {
		t.Fatalf("InvalidatePrincipal = %d, want 2", n)
	}
	assertAllZero(t, "path 5a (InvalidatePrincipal s1)", bufBob1)
	assertAllZero(t, "path 5b (InvalidatePrincipal s2)", bufBob2)

	// Path 6: Close wipes remaining entries AND bootKey
	kc := Key{Principal: "carol", Resource: "s3"}
	_ = c.Set(kc, []byte("carol-secret-close"), time.Minute)
	bufClose := peekInternalBuf(kc)
	bootKeyRef := c.bootKey
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Idempotent second Close
	if err := c.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	assertAllZero(t, "path 6a (Close entry)", bufClose)
	assertAllZero(t, "path 6b (Close bootKey)", bootKeyRef)

	if _, _, err := c.Get(context.Background(), kc); !errors.Is(err, ErrCacheClosed) {
		t.Errorf("Get after Close = %v, want ErrCacheClosed", err)
	}
}

func TestDefensiveCloningAndZeroHelper(t *testing.T) {
	c, err := New(Config{DisableJitter: true})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer c.Close()

	k := Key{Principal: "alice", Resource: "api-key"}
	input := []byte("top-secret-value")
	if err := c.Set(k, input, time.Minute); err != nil {
		t.Fatalf("Set: %v", err)
	}
	// Mutating input must not affect cached value.
	Zero(input)

	got1, hit, err := c.Get(context.Background(), k)
	if err != nil || !hit || string(got1) != "top-secret-value" {
		t.Fatalf("Get 1: got=%q hit=%v err=%v", string(got1), hit, err)
	}
	// Mutating got1 via Zero must not affect subsequent Get.
	Zero(got1)
	assertAllZero(t, "caller Zero(got1)", got1)

	got2, hit, err := c.Get(context.Background(), k)
	if err != nil || !hit || string(got2) != "top-secret-value" {
		t.Fatalf("Get 2: got=%q hit=%v err=%v", string(got2), hit, err)
	}
}

func TestSingleflight5000ConcurrentCallers(t *testing.T) {
	var hitCount atomic.Int64
	var coalescedHitCount atomic.Int64

	c, err := New(Config{
		DisableJitter: true,
		OnHit: func(_ context.Context, meta HitMeta) {
			hitCount.Add(1)
			if meta.Coalesced {
				coalescedHitCount.Add(1)
			}
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer c.Close()

	const numCallers = 5000
	var loadCalls atomic.Int64
	releaseLoader := make(chan struct{})
	loaderStarted := make(chan struct{})

	key := Key{Principal: "alice@corp.com", Namespace: "secretsmanager", Resource: "prod/stripe", Alias: "AWSCURRENT"}
	wantVal := []byte("sk_live_5000_coalesced_secret")

	var wg sync.WaitGroup
	wg.Add(numCallers)
	start := make(chan struct{})
	errCh := make(chan error, numCallers)

	for i := 0; i < numCallers; i++ {
		go func(id int) {
			defer wg.Done()
			<-start
			val, _, err := c.GetOrLoad(context.Background(), key, func(ctx context.Context) ([]byte, error) {
				if loadCalls.Add(1) == 1 {
					close(loaderStarted)
				}
				<-releaseLoader
				return bytes.Clone(wantVal), nil
			})
			if err != nil {
				errCh <- fmt.Errorf("caller %d: %w", id, err)
				return
			}
			if !bytes.Equal(val, wantVal) {
				errCh <- fmt.Errorf("caller %d: got %q, want %q", id, string(val), string(wantVal))
				return
			}
			// Mutate caller's own returned buffer to verify distinct backing arrays!
			val[0] = byte(id)
		}(i)
	}

	close(start)
	<-loaderStarted
	// Give goroutines a brief moment to enter the flight, then release.
	time.Sleep(15 * time.Millisecond)
	close(releaseLoader)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatal(err)
	}
	if got := loadCalls.Load(); got != 1 {
		t.Fatalf("loader calls = %d, want 1", got)
	}
	// Total hits (coalesced + warm hits arriving right after leader populated cache) must be numCallers - 1.
	if got := hitCount.Load(); got != numCallers-1 {
		t.Fatalf("OnHit count = %d, want %d (coalesced=%d)", got, numCallers-1, coalescedHitCount.Load())
	}

	// Verify 2 distinct principals trigger 2 independent loads.
	var pLoads atomic.Int64
	var pwg sync.WaitGroup
	for _, p := range []string{"user-a", "user-b"} {
		pwg.Add(1)
		go func(principal string) {
			defer pwg.Done()
			val, _, err := c.GetOrLoad(context.Background(), Key{Principal: principal, Resource: "shared-name"}, func(context.Context) ([]byte, error) {
				pLoads.Add(1)
				return []byte("secret-for-" + principal), nil
			})
			if err != nil || string(val) != "secret-for-"+principal {
				t.Errorf("principal %s got %q err %v", principal, string(val), err)
			}
		}(p)
	}
	pwg.Wait()
	if pLoads.Load() != 2 {
		t.Fatalf("distinct principal loads = %d, want 2", pLoads.Load())
	}
}

func TestSingleflightErrorPanicAndWaiterCancel(t *testing.T) {
	c, err := New(Config{DisableJitter: true})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer c.Close()

	// 1. Error propagation and non-caching.
	kErr := Key{Principal: "alice", Resource: "err-key"}
	sentinel := errors.New("upstream unavailable")
	if _, _, err := c.GetOrLoad(context.Background(), kErr, func(context.Context) ([]byte, error) {
		return nil, sentinel
	}); !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want %v", err, sentinel)
	}
	// Retry succeeds because error was not cached.
	val, hit, err := c.GetOrLoad(context.Background(), kErr, func(context.Context) ([]byte, error) {
		return []byte("recovered"), nil
	})
	if err != nil || hit || string(val) != "recovered" {
		t.Fatalf("retry got val=%q hit=%v err=%v", string(val), hit, err)
	}

	// 2. Panic recovery never deadlocks waiters.
	kPanic := Key{Principal: "alice", Resource: "panic-key"}
	_, _, err = c.GetOrLoad(context.Background(), kPanic, func(context.Context) ([]byte, error) {
		panic("boom")
	})
	var pe *PanicError
	if !errors.As(err, &pe) {
		t.Fatalf("panic err = %v, want *PanicError", err)
	}

	// 3. Canceling 1 waiter does not abort sibling waiters.
	kCancel := Key{Principal: "alice", Resource: "cancel-key"}
	started := make(chan struct{})
	release := make(chan struct{})
	var leaderCtxCanceled atomic.Bool

	cancelCtx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(2)

	var err1, err2 error
	var val2 []byte

	go func() {
		defer wg.Done()
		_, _, err1 = c.GetOrLoad(cancelCtx, kCancel, func(lctx context.Context) ([]byte, error) {
			close(started)
			<-release
			leaderCtxCanceled.Store(lctx.Err() != nil)
			return []byte("sibling-ok"), nil
		})
	}()
	<-started
	go func() {
		defer wg.Done()
		val2, _, err2 = c.GetOrLoad(context.Background(), kCancel, func(context.Context) ([]byte, error) {
			t.Error("follower should not execute loader")
			return nil, nil
		})
	}()

	time.Sleep(10 * time.Millisecond)
	cancel()
	time.Sleep(10 * time.Millisecond)
	close(release)
	wg.Wait()

	if !errors.Is(err1, context.Canceled) {
		t.Errorf("canceled waiter err = %v, want context.Canceled", err1)
	}
	if err2 != nil || string(val2) != "sibling-ok" {
		t.Errorf("sibling waiter got val=%q err=%v", string(val2), err2)
	}
	if leaderCtxCanceled.Load() {
		t.Errorf("leader context was unexpectedly canceled by waiter cancel")
	}
}

func TestBypassPatternsDisabledModeAndGenericFlightGroup(t *testing.T) {
	c, err := New(Config{
		DisableJitter:  true,
		BypassPatterns: []string{"otp-*", "ephemeral/*"},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer c.Close()

	var calls int
	kBypass := Key{Principal: "alice", Resource: "otp-12345"}
	for i := 0; i < 3; i++ {
		_, hit, err := c.GetOrLoad(context.Background(), kBypass, func(context.Context) ([]byte, error) {
			calls++
			return []byte("fresh"), nil
		})
		if err != nil || hit {
			t.Fatalf("bypass iter %d: hit=%v err=%v", i, hit, err)
		}
	}
	if calls != 3 || c.Len() != 0 {
		t.Fatalf("bypass calls=%d len=%d, want 3, 0", calls, c.Len())
	}

	// Disabled cache mode.
	dc, err := New(Config{Disabled: true})
	if err != nil {
		t.Fatalf("New disabled: %v", err)
	}
	defer dc.Close()
	_ = dc.Set(Key{Principal: "alice", Resource: "k"}, []byte("v"), time.Minute)
	if _, hit, _ := dc.Get(context.Background(), Key{Principal: "alice", Resource: "k"}); hit {
		t.Fatalf("disabled cache should never hit")
	}

	// Generic FlightGroup[string] verification (reused by auth).
	var fg FlightGroup[string]
	var fgCalls atomic.Int32
	gate := make(chan struct{})
	started := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err, _ := fg.Do(context.Background(), "tok-key", func(context.Context) (string, error) {
				if fgCalls.Add(1) == 1 {
					close(started)
				}
				<-gate
				return "exchanged-token", nil
			})
			if err != nil || v != "exchanged-token" {
				t.Errorf("FlightGroup got %q err %v", v, err)
			}
		}()
	}
	<-started
	time.Sleep(10 * time.Millisecond)
	close(gate)
	wg.Wait()
	if fgCalls.Load() != 1 {
		t.Fatalf("FlightGroup calls = %d, want 1", fgCalls.Load())
	}
}

func TestCacheConcurrencyRaceStress(t *testing.T) {
	c, err := New(Config{MaxEntries: 32})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	var wg sync.WaitGroup
	for g := 0; g < 64; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			p := fmt.Sprintf("user-%d", id%8)
			for i := 0; i < 40; i++ {
				k := Key{Principal: p, Namespace: "sm", Resource: fmt.Sprintf("res-%d", i%16)}
				switch i % 5 {
				case 0:
					_, _, _ = c.GetOrLoad(context.Background(), k, func(context.Context) ([]byte, error) {
						return []byte("secret-val"), nil
					})
				case 1:
					_ = c.Set(k, []byte("set-val"), 50*time.Millisecond)
				case 2:
					_, _, _ = c.Get(context.Background(), k)
				case 3:
					c.Delete(k)
				case 4:
					if id%16 == 0 {
						c.InvalidatePrincipal(p)
					} else {
						c.PurgeExpired()
					}
				}
			}
		}(g)
	}
	wg.Wait()
	_ = c.Close()
}
