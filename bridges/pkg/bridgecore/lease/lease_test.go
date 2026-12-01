package lease_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/lease"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

// Compile-time structural check that *telemetry.Metrics satisfies lease.ActiveLeaseMetrics
// with zero import cycle.
var _ lease.ActiveLeaseMetrics = (*telemetry.Metrics)(nil)

func TestHeartbeatRenewalLifecycleAndRemainingClamp(t *testing.T) {
	var (
		mu      sync.Mutex
		extends []time.Duration
	)
	expiredCh := make(chan lease.StopReason, 1)
	metrics := telemetry.NewMetrics()

	mgr, err := lease.NewManager(lease.Config{
		BridgeName:     "aws-sqs-sns",
		RenewInterval:  20 * time.Millisecond,
		ExtendDuration: 60 * time.Millisecond,
		MaxLifetime:    500 * time.Millisecond,
		Metrics:        metrics,
		ModifyAckDeadline: func(_ context.Context, _ lease.LeaseInfo, extend time.Duration) error {
			mu.Lock()
			extends = append(extends, extend)
			mu.Unlock()
			return nil
		},
		OnStop: func(_ lease.LeaseInfo, reason lease.StopReason, _ error) {
			if reason == lease.StopReasonExpired {
				select {
				case expiredCh <- reason:
				default:
				}
			}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Shutdown(context.Background())

	info, err := mgr.Acquire(context.Background(), lease.AcquireRequest{
		Subscription: "projects/p/subscriptions/s",
		AckID:        "ack-1",
		Duration:     95 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if info.LeaseID == "" || mgr.ActiveCount() != 1 {
		t.Fatalf("unexpected lease info=%+v active=%d", info, mgr.ActiveCount())
	}

	select {
	case reason := <-expiredCh:
		if reason != lease.StopReasonExpired {
			t.Fatalf("reason = %q, want expired", reason)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for lease expiration")
	}

	mu.Lock()
	gotExtends := append([]time.Duration(nil), extends...)
	mu.Unlock()
	if len(gotExtends) < 2 {
		t.Fatalf("renewal count = %d, want >= 2 (extends=%v)", len(gotExtends), gotExtends)
	}
	for i, d := range gotExtends {
		if d <= 0 || d > 60*time.Millisecond {
			t.Errorf("extend[%d] = %v, want in (0, 60ms]", i, d)
		}
	}
	// Final extension before expiry should be clamped below ExtendDuration.
	if last := gotExtends[len(gotExtends)-1]; last >= 60*time.Millisecond {
		t.Errorf("final extend = %v, expected clamped < 60ms (all=%v)", last, gotExtends)
	}
	if mgr.ActiveCount() != 0 {
		t.Fatalf("ActiveCount after expiry = %d, want 0", mgr.ActiveCount())
	}
}

func TestMaxLifetimeValidationAndUpdate(t *testing.T) {
	mgr, err := lease.NewManager(lease.Config{
		RenewInterval:  25 * time.Millisecond,
		ExtendDuration: 50 * time.Millisecond,
		MaxLifetime:    200 * time.Millisecond,
		ModifyAckDeadline: func(context.Context, lease.LeaseInfo, time.Duration) error {
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Shutdown(context.Background())

	if !lease.NeedsBackgroundLease(601*time.Second, 0) || lease.NeedsBackgroundLease(600*time.Second, 0) {
		t.Fatalf("NeedsBackgroundLease boundary check failed")
	}

	if _, err := mgr.Acquire(context.Background(), lease.AcquireRequest{AckID: "a", Duration: 0}); !errors.Is(err, lease.ErrInvalidDuration) {
		t.Errorf("zero duration err = %v, want ErrInvalidDuration", err)
	}
	if _, err := mgr.Acquire(context.Background(), lease.AcquireRequest{AckID: "a", Duration: 201 * time.Millisecond}); !errors.Is(err, lease.ErrExceedsMaxLifetime) {
		t.Errorf("exceed max err = %v, want ErrExceedsMaxLifetime", err)
	}

	info, err := mgr.Acquire(context.Background(), lease.AcquireRequest{AckID: "a1", Duration: 60 * time.Millisecond})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	updated, err := mgr.Update(context.Background(), info.LeaseID, 150*time.Millisecond)
	if err != nil {
		t.Fatalf("Update extend: %v", err)
	}
	if !updated.ExpiresAt.After(info.ExpiresAt) {
		t.Errorf("Update did not extend ExpiresAt")
	}
	// Update with 0 acts as immediate release/NACK.
	if _, err := mgr.Update(context.Background(), info.LeaseID, 0); err != nil {
		t.Fatalf("Update(0): %v", err)
	}
	if mgr.ActiveCount() != 0 {
		t.Fatalf("ActiveCount after Update(0) = %d, want 0", mgr.ActiveCount())
	}
}

func TestIdempotentConcurrentReleaseAndGaugeAccuracy(t *testing.T) {
	metrics := telemetry.NewMetrics()
	inFlightStarted := make(chan struct{}, 1)
	inFlightCanceled := make(chan struct{}, 1)

	mgr, err := lease.NewManager(lease.Config{
		BridgeName:     "aws-sqs-sns",
		RenewInterval:  10 * time.Millisecond,
		ExtendDuration: 50 * time.Millisecond,
		MaxLifetime:    time.Second,
		Metrics:        metrics,
		ModifyAckDeadline: func(ctx context.Context, _ lease.LeaseInfo, _ time.Duration) error {
			select {
			case inFlightStarted <- struct{}{}:
			default:
			}
			<-ctx.Done()
			select {
			case inFlightCanceled <- struct{}{}:
			default:
			}
			return ctx.Err()
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Shutdown(context.Background())

	info, err := mgr.Acquire(context.Background(), lease.AcquireRequest{AckID: "ack-race", Duration: 500 * time.Millisecond})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	<-inFlightStarted

	// 50 concurrent Release calls must decrement gauge strictly ONCE (never negative!).
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := mgr.Release(context.Background(), info.LeaseID); err != nil {
				t.Errorf("Release: %v", err)
			}
		}()
	}
	wg.Wait()

	select {
	case <-inFlightCanceled:
	case <-time.After(time.Second):
		t.Fatalf("in-flight renewal context was not canceled on Release")
	}

	scrape := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(scrape, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(scrape.Body.String(), `gcp_bridge_active_leases{bridge="aws-sqs-sns"} 0`) {
		t.Fatalf("expected gauge == 0, got:\n%s", scrape.Body.String())
	}
}

func TestMultiReplicaTombstoneStoreCoordination(t *testing.T) {
	store := lease.NewMemoryTombstoneStore(nil)
	var replicaARenewals atomic.Int32
	tombstonedCh := make(chan struct{}, 1)

	replicaA, err := lease.NewManager(lease.Config{
		BridgeName:     "aws-sqs-sns",
		RenewInterval:  20 * time.Millisecond,
		ExtendDuration: 60 * time.Millisecond,
		MaxLifetime:    time.Second,
		TombstoneStore: store,
		ModifyAckDeadline: func(context.Context, lease.LeaseInfo, time.Duration) error {
			replicaARenewals.Add(1)
			return nil
		},
		OnStop: func(_ lease.LeaseInfo, reason lease.StopReason, _ error) {
			if reason == lease.StopReasonTombstoned {
				select {
				case tombstonedCh <- struct{}{}:
				default:
				}
			}
		},
	})
	if err != nil {
		t.Fatalf("NewManager A: %v", err)
	}
	defer replicaA.Shutdown(context.Background())

	replicaB, err := lease.NewManager(lease.Config{
		BridgeName:     "aws-sqs-sns",
		RenewInterval:  20 * time.Millisecond,
		ExtendDuration: 60 * time.Millisecond,
		MaxLifetime:    time.Second,
		TombstoneStore: store,
		ModifyAckDeadline: func(context.Context, lease.LeaseInfo, time.Duration) error {
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewManager B: %v", err)
	}
	defer replicaB.Shutdown(context.Background())

	info, err := replicaA.Acquire(context.Background(), lease.AcquireRequest{
		LeaseID:  "shared-lease-1",
		AckID:    "ack-shared",
		Duration: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Replica A Acquire: %v", err)
	}

	// Replica B does NOT hold info.LeaseID locally, yet Release MUST write tombstone.
	if err := replicaB.Release(context.Background(), info.LeaseID); err != nil {
		t.Fatalf("Replica B Release: %v", err)
	}

	select {
	case <-tombstonedCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("Replica A did not halt on tombstone")
	}
	if replicaARenewals.Load() != 0 {
		t.Errorf("Replica A invoked ModifyAckDeadline %d times despite tombstone, want 0", replicaARenewals.Load())
	}
	if replicaA.ActiveCount() != 0 {
		t.Errorf("Replica A ActiveCount = %d, want 0", replicaA.ActiveCount())
	}
}

func TestConsecutiveRenewalErrorEviction(t *testing.T) {
	failedCh := make(chan error, 1)
	var attempts atomic.Int32
	boom := errors.New("rpc unavailable")

	mgr, err := lease.NewManager(lease.Config{
		RenewInterval:        15 * time.Millisecond,
		ExtendDuration:       50 * time.Millisecond,
		MaxLifetime:          time.Second,
		MaxConsecutiveErrors: 3,
		ModifyAckDeadline: func(context.Context, lease.LeaseInfo, time.Duration) error {
			attempts.Add(1)
			return boom
		},
		OnStop: func(_ lease.LeaseInfo, reason lease.StopReason, err error) {
			if reason == lease.StopReasonRenewalFailed {
				select {
				case failedCh <- err:
				default:
				}
			}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Shutdown(context.Background())

	_, err = mgr.Acquire(context.Background(), lease.AcquireRequest{AckID: "ack-err", Duration: 500 * time.Millisecond})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}

	select {
	case stopErr := <-failedCh:
		if !errors.Is(stopErr, boom) {
			t.Fatalf("stopErr = %v, want %v", stopErr, boom)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for renewal failure eviction")
	}
	if attempts.Load() != 3 || mgr.ActiveCount() != 0 {
		t.Fatalf("attempts=%d active=%d, want 3, 0", attempts.Load(), mgr.ActiveCount())
	}
}

func TestMetricsScrapeAndHighConcurrencyShutdown(t *testing.T) {
	metrics := telemetry.NewMetrics()
	mgr, err := lease.NewManager(lease.Config{
		BridgeName:            "aws-sqs-sns",
		RenewInterval:         15 * time.Millisecond,
		ExtendDuration:        50 * time.Millisecond,
		MaxLifetime:           2 * time.Second,
		MaxConcurrentRenewals: 16,
		Metrics:               metrics,
		ModifyAckDeadline: func(context.Context, lease.LeaseInfo, time.Duration) error {
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	const n = 20
	for i := 0; i < n; i++ {
		if _, err := mgr.Acquire(context.Background(), lease.AcquireRequest{
			AckID:    fmt.Sprintf("ack-%d", i),
			Duration: time.Second,
		}); err != nil {
			t.Fatalf("Acquire %d: %v", i, err)
		}
	}

	scrape1 := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(scrape1, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(scrape1.Body.String(), fmt.Sprintf(`gcp_bridge_active_leases{bridge="aws-sqs-sns"} %d`, n)) {
		t.Fatalf("expected gauge == %d, got:\n%s", n, scrape1.Body.String())
	}

	// Stress acquire/update/release concurrently with Shutdown.
	var wg sync.WaitGroup
	for g := 0; g < 100; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			info, err := mgr.Acquire(context.Background(), lease.AcquireRequest{
				AckID:    fmt.Sprintf("stress-%d", id),
				Duration: 500 * time.Millisecond,
			})
			if err != nil {
				return
			}
			if id%2 == 0 {
				_, _ = mgr.Update(context.Background(), info.LeaseID, 700*time.Millisecond)
			}
			if id%3 == 0 {
				_ = mgr.Release(context.Background(), info.LeaseID)
			}
		}(g)
	}
	time.Sleep(15 * time.Millisecond)
	if err := mgr.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	// Idempotent second Shutdown.
	if err := mgr.Shutdown(context.Background()); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
	wg.Wait()

	if mgr.ActiveCount() != 0 {
		t.Fatalf("ActiveCount after Shutdown = %d, want 0", mgr.ActiveCount())
	}
	if _, err := mgr.Acquire(context.Background(), lease.AcquireRequest{AckID: "post", Duration: time.Second}); !errors.Is(err, lease.ErrManagerClosed) {
		t.Errorf("Acquire after Shutdown = %v, want ErrManagerClosed", err)
	}

	scrape2 := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(scrape2, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(scrape2.Body.String(), `gcp_bridge_active_leases{bridge="aws-sqs-sns"} 0`) {
		t.Fatalf("expected gauge == 0 after Shutdown, got:\n%s", scrape2.Body.String())
	}
}

func TestAcquireInitialExtendClosedAndDuplicateSkipsRPC(t *testing.T) {
	var rpcCalls atomic.Int32
	mgr, err := lease.NewManager(lease.Config{
		BridgeName:     "initial-extend-guard",
		RenewInterval:  time.Second,
		ExtendDuration: 2 * time.Second,
		MaxLifetime:    time.Minute,
		ModifyAckDeadline: func(context.Context, lease.LeaseInfo, time.Duration) error {
			rpcCalls.Add(1)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	// Acquire a lease with explicit LeaseID (without InitialExtend).
	if _, err := mgr.Acquire(context.Background(), lease.AcquireRequest{
		LeaseID:  "dup-lease-1",
		AckID:    "ack-1",
		Duration: 30 * time.Second,
	}); err != nil {
		t.Fatalf("initial Acquire: %v", err)
	}

	// Duplicate LeaseID with InitialExtend: true MUST return ErrLeaseAlreadyExists with 0 RPCs!
	if _, err := mgr.Acquire(context.Background(), lease.AcquireRequest{
		LeaseID:       "dup-lease-1",
		AckID:         "ack-2",
		Duration:      30 * time.Second,
		InitialExtend: true,
	}); !errors.Is(err, lease.ErrLeaseAlreadyExists) {
		t.Fatalf("duplicate Acquire err = %v, want ErrLeaseAlreadyExists", err)
	}
	if got := rpcCalls.Load(); got != 0 {
		t.Fatalf("ModifyAckDeadline calls on duplicate lease = %d, want 0", got)
	}

	if err := mgr.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	// Closed Manager with InitialExtend: true MUST return ErrManagerClosed with 0 RPCs!
	if _, err := mgr.Acquire(context.Background(), lease.AcquireRequest{
		AckID:         "ack-post-close",
		Duration:      30 * time.Second,
		InitialExtend: true,
	}); !errors.Is(err, lease.ErrManagerClosed) {
		t.Fatalf("closed Acquire err = %v, want ErrManagerClosed", err)
	}
	if got := rpcCalls.Load(); got != 0 {
		t.Fatalf("ModifyAckDeadline calls on closed manager = %d, want 0", got)
	}
}

func TestTombstoneTTLOverrideAndBackgroundRenewalContext(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	ts := lease.NewMemoryTombstoneStore(clock)
	var (
		initSeen atomic.Bool
		bgSeen   atomic.Bool
	)
	bgCh := make(chan struct{}, 1)

	mgr, err := lease.NewManager(lease.Config{
		BridgeName:     "chaos-lease-test",
		RenewInterval:  15 * time.Millisecond,
		ExtendDuration: 50 * time.Millisecond,
		MaxLifetime:    time.Hour,
		TombstoneTTL:   500 * time.Millisecond,
		TombstoneStore: ts,
		ModifyAckDeadline: func(ctx context.Context, _ lease.LeaseInfo, _ time.Duration) error {
			if lease.IsBackgroundRenewal(ctx) {
				bgSeen.Store(true)
				select {
				case bgCh <- struct{}{}:
				default:
				}
			} else {
				initSeen.Store(true)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Shutdown(context.Background())

	info, err := mgr.Acquire(context.Background(), lease.AcquireRequest{
		AckID:         "ack-bg",
		Duration:      200 * time.Millisecond,
		InitialExtend: true,
	})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if !initSeen.Load() {
		t.Fatalf("expected InitialExtend ModifyAckDeadline with IsBackgroundRenewal == false")
	}

	select {
	case <-bgCh:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for background renewal")
	}
	if !bgSeen.Load() {
		t.Fatalf("expected background renewal with IsBackgroundRenewal == true")
	}

	if err := mgr.Release(context.Background(), info.LeaseID); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if ok, err := ts.IsTombstoned(context.Background(), info.LeaseID); err != nil || !ok {
		t.Fatalf("expected tombstone active immediately after Release, got ok=%v err=%v", ok, err)
	}
	advance(600 * time.Millisecond)
	if ok, err := ts.IsTombstoned(context.Background(), info.LeaseID); err != nil || ok {
		t.Fatalf("expected tombstone expired after 500ms TombstoneTTL, got ok=%v err=%v", ok, err)
	}
}
