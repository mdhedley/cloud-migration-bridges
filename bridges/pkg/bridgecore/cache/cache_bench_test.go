package cache

import (
	"context"
	"strconv"
	"testing"
	"time"
)

func BenchmarkCacheGetOrLoadWarmHit(b *testing.B) {
	c, err := New(Config{
		DefaultTTL:     60 * time.Second,
		JitterFraction: 0.15,
		MaxEntries:     4096,
	})
	if err != nil {
		b.Fatalf("cache.New: %v", err)
	}
	defer c.Close()

	ctx := context.Background()
	k := Key{
		Principal: "workload-passthrough",
		Namespace: "secretsmanager",
		Resource:  "e2e/db-password",
		Alias:     "AWSCURRENT",
	}
	secretPayload := []byte(`{"SecretString":"{\"username\":\"e2e\",\"password\":\"secret\"}"}`)
	loader := func(context.Context) ([]byte, error) {
		return secretPayload, nil
	}
	if _, _, err := c.GetOrLoad(ctx, k, loader); err != nil {
		b.Fatalf("warmup GetOrLoad: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, hit, err := c.GetOrLoad(ctx, k, loader)
		if err != nil || !hit || len(v) == 0 {
			b.Fatalf("GetOrLoad hit=%v err=%v len=%d", hit, err, len(v))
		}
	}
}

func BenchmarkCacheGetOrLoadParallelHits(b *testing.B) {
	c, err := New(Config{
		DefaultTTL:     60 * time.Second,
		JitterFraction: 0.15,
		MaxEntries:     4096,
	})
	if err != nil {
		b.Fatalf("cache.New: %v", err)
	}
	defer c.Close()

	ctx := context.Background()
	k := Key{
		Principal: "workload-passthrough",
		Namespace: "secretsmanager",
		Resource:  "e2e/db-password",
		Alias:     "AWSCURRENT",
	}
	secretPayload := []byte(`{"SecretString":"{\"username\":\"e2e\",\"password\":\"secret\"}"}`)
	loader := func(context.Context) ([]byte, error) {
		return secretPayload, nil
	}
	if _, _, err := c.GetOrLoad(ctx, k, loader); err != nil {
		b.Fatalf("warmup GetOrLoad: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			v, hit, err := c.GetOrLoad(ctx, k, loader)
			if err != nil || !hit || len(v) == 0 {
				b.Fatalf("GetOrLoad hit=%v err=%v len=%d", hit, err, len(v))
			}
		}
	})
}

func BenchmarkCacheSetAndEvict(b *testing.B) {
	c, err := New(Config{
		DefaultTTL:    60 * time.Second,
		DisableJitter: true,
		MaxEntries:    1024,
	})
	if err != nil {
		b.Fatalf("cache.New: %v", err)
	}
	defer c.Close()

	keys := make([]Key, 2048)
	for i := range keys {
		keys[i] = Key{
			Principal: "bench-principal",
			Namespace: "secretsmanager",
			Resource:  "secret-" + strconv.Itoa(i),
			Alias:     "AWSCURRENT",
		}
	}
	val := []byte(`{"SecretString":"bench-secret-value"}`)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := c.Set(keys[i%len(keys)], val, 60*time.Second); err != nil {
			b.Fatalf("Set: %v", err)
		}
	}
}
