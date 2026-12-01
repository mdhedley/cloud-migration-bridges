package nosqlstore

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

func TestFactoryWrapsWithChaosRatesWithoutMockGCP(t *testing.T) {
	t.Setenv(EnvChaosAbortRate, "0.10")
	t.Setenv(EnvChaosUnavailableRate, "0.05")

	ctx := context.Background()
	cfg := bridgecore.Config{
		BridgeName: "test-ddb",
		Emulators:  gcpclient.EmulatorEndpoints{}, // MockGCP unset
	}
	scfg, err := ConfigFromEnv(cfg, nil)
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	scfg.DriverOverride = "memory"

	store, err := NewStore(ctx, scfg)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()

	fis, ok := store.(*FaultInjectingStore)
	if !ok {
		t.Fatalf("expected *FaultInjectingStore when chaos rates > 0 without MOCKGCP_ENDPOINT, got %T", store)
	}
	if _, ok := store.(QueryStore); !ok {
		t.Fatalf("expected *FaultInjectingStore to implement QueryStore")
	}
	if fis.chaos.AbortRate != 0.10 || fis.chaos.UnavailableRate != 0.05 {
		t.Fatalf("unexpected chaos rates: %+v", fis.chaos)
	}

	// Verify non-tx operations and Query work cleanly when fc == nil.
	if err := store.EnsureCollection(ctx, "accts"); err != nil {
		t.Fatalf("EnsureCollection: %v", err)
	}
	if _, err := store.Put(ctx, &Document{
		Collection: "accts",
		ID:         "a1",
		Fields:     map[string]any{"balance": int64(100)},
	}, Precondition{}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	docs, _, err := store.(QueryStore).Query(ctx, StructuredQuery{
		Collection: "accts",
		Filters:    []FieldFilter{{Path: "balance", Op: FilterOpEq, Value: int64(100)}},
	})
	if err != nil || len(docs) != 1 {
		t.Fatalf("Query = (%d, %v), want 1 doc", len(docs), err)
	}
}

func TestFaultInjectingStoreRunTxCommitFaultsAndRollback(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	if err := mem.EnsureCollection(ctx, "accts"); err != nil {
		t.Fatalf("EnsureCollection: %v", err)
	}
	if _, err := mem.Put(ctx, &Document{
		Collection: "accts",
		ID:         "a1",
		Fields:     map[string]any{"balance": int64(1000)},
	}, Precondition{}); err != nil {
		t.Fatalf("seed Put: %v", err)
	}

	seq := []float64{0.05, 0.12, 0.50} // Aborted (<0.10), Unavailable ([0.10,0.15)), Success (>=0.15)
	var idx atomic.Int32
	wrapped := NewFaultInjectingStoreWithChaos(mem, nil, FaultConfig{
		AbortRate:       0.10,
		UnavailableRate: 0.05,
		RandFloat64: func() float64 {
			i := int(idx.Add(1) - 1)
			if i >= len(seq) {
				return 0.99
			}
			return seq[i]
		},
	})

	tryMutate := func(delta int64) error {
		return wrapped.RunTx(ctx, func(tctx context.Context, tx Tx) error {
			doc, err := tx.Get(tctx, "accts", "a1")
			if err != nil {
				return err
			}
			bal := doc.Fields["balance"].(int64)
			return tx.Set(tctx, &Document{
				Collection: "accts",
				ID:         "a1",
				Fields:     map[string]any{"balance": bal + delta},
			}, Precondition{})
		})
	}

	// 1. Aborted -> codes.Aborted, state rolled back (still 1000).
	if err := tryMutate(50); status.Code(err) != codes.Aborted {
		t.Fatalf("attempt 1 err = %v, want codes.Aborted", err)
	}
	doc, _ := wrapped.Get(ctx, "accts", "a1")
	if doc.Fields["balance"] != int64(1000) {
		t.Fatalf("balance after Aborted = %v, want 1000", doc.Fields["balance"])
	}

	// 2. Unavailable -> codes.Unavailable, state rolled back (still 1000).
	if err := tryMutate(50); status.Code(err) != codes.Unavailable {
		t.Fatalf("attempt 2 err = %v, want codes.Unavailable", err)
	}
	doc, _ = wrapped.Get(ctx, "accts", "a1")
	if doc.Fields["balance"] != int64(1000) {
		t.Fatalf("balance after Unavailable = %v, want 1000", doc.Fields["balance"])
	}

	// 3. Success -> committed cleanly (1050).
	if err := tryMutate(50); err != nil {
		t.Fatalf("attempt 3 err = %v, want nil", err)
	}
	doc, _ = wrapped.Get(ctx, "accts", "a1")
	if doc.Fields["balance"] != int64(1050) {
		t.Fatalf("balance after commit = %v, want 1050", doc.Fields["balance"])
	}

	// 4. Application precondition error is NOT masked by 100% fault rate.
	alwaysAbort := NewFaultInjectingStoreWithChaos(mem, nil, FaultConfig{AbortRate: 1.0})
	err := alwaysAbort.RunTx(ctx, func(tctx context.Context, tx Tx) error {
		return ErrPreconditionFailed
	})
	if !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("domain error masked by chaos fault: got %v, want ErrPreconditionFailed", err)
	}
}

func TestFaultInjectingStoreConcurrentMassConservationRace(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	if err := mem.EnsureCollection(ctx, "bank"); err != nil {
		t.Fatalf("EnsureCollection: %v", err)
	}
	for i := 0; i < 4; i++ {
		if _, err := mem.Put(ctx, &Document{
			Collection: "bank",
			ID:         string(rune('a' + i)),
			Fields:     map[string]any{"balance": int64(1000)},
		}, Precondition{}); err != nil {
			t.Fatalf("seed Put: %v", err)
		}
	}

	store := NewFaultInjectingStoreWithChaos(mem, nil, FaultConfig{
		AbortRate:       0.15,
		UnavailableRate: 0.10,
	})

	var (
		wg        sync.WaitGroup
		aborts    atomic.Int64
		unavails  atomic.Int64
		committed atomic.Int64
	)
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			from := string(rune('a' + (id % 4)))
			to := string(rune('a' + ((id + 1) % 4)))
			for k := 0; k < 25; k++ {
				err := store.RunTx(ctx, func(tctx context.Context, tx Tx) error {
					dFrom, err := tx.Get(tctx, "bank", from)
					if err != nil {
						return err
					}
					dTo, err := tx.Get(tctx, "bank", to)
					if err != nil {
						return err
					}
					bFrom := dFrom.Fields["balance"].(int64)
					bTo := dTo.Fields["balance"].(int64)
					if bFrom < 10 {
						return ErrPreconditionFailed
					}
					if err := tx.Set(tctx, &Document{Collection: "bank", ID: from, Fields: map[string]any{"balance": bFrom - 10}}, Precondition{}); err != nil {
						return err
					}
					return tx.Set(tctx, &Document{Collection: "bank", ID: to, Fields: map[string]any{"balance": bTo + 10}}, Precondition{})
				})
				switch status.Code(err) {
				case codes.OK:
					committed.Add(1)
				case codes.Aborted:
					aborts.Add(1)
				case codes.Unavailable:
					unavails.Add(1)
				default:
					if !errors.Is(err, ErrPreconditionFailed) {
						t.Errorf("unexpected error: %v", err)
					}
				}
			}
		}(g)
	}
	wg.Wait()

	if aborts.Load() == 0 || unavails.Load() == 0 || committed.Load() == 0 {
		t.Fatalf("expected mix of aborts/unavailables/commits, got aborts=%d unavail=%d committed=%d",
			aborts.Load(), unavails.Load(), committed.Load())
	}

	var total int64
	for i := 0; i < 4; i++ {
		d, err := store.Get(ctx, "bank", string(rune('a'+i)))
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		bal := d.Fields["balance"].(int64)
		if bal < 0 {
			t.Fatalf("negative balance: %d", bal)
		}
		total += bal
	}
	if total != 4000 {
		t.Fatalf("mass conservation violated: total=%d, want 4000", total)
	}
}

func TestFaultInjectingStoreReadOnlyTxAndBatchGet(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	if err := mem.EnsureCollection(ctx, "items"); err != nil {
		t.Fatalf("EnsureCollection: %v", err)
	}
	for _, id := range []string{"k2", "k1"} {
		if _, err := mem.Put(ctx, &Document{
			Collection: "items",
			ID:         id,
			Fields:     map[string]any{"v": id},
		}, Precondition{}); err != nil {
			t.Fatalf("Put %s: %v", id, err)
		}
	}

	// Clean read-only transaction + TxBatchGet returns both existing docs and ignores missing keys.
	clean := NewFaultInjectingStoreWithChaos(mem, nil, FaultConfig{})
	if err := RunReadOnlyTx(ctx, clean, func(tctx context.Context, tx Tx) error {
		docs, err := TxBatchGet(tctx, tx, "items", []string{"k2", "missing", "k1", "k2"})
		if err != nil {
			return err
		}
		if len(docs) != 2 || docs["k1"].Fields["v"] != "k1" || docs["k2"].Fields["v"] != "k2" {
			t.Fatalf("unexpected TxBatchGet docs: %+v", docs)
		}
		return nil
	}); err != nil {
		t.Fatalf("RunReadOnlyTx clean: %v", err)
	}

	// With AbortRate=1.0, RunReadOnlyTx still injects commit faults.
	faulty := NewFaultInjectingStoreWithChaos(mem, nil, FaultConfig{AbortRate: 1.0})
	err := RunReadOnlyTx(ctx, faulty, func(tctx context.Context, tx Tx) error {
		_, gerr := TxBatchGet(tctx, tx, "items", []string{"k1"})
		return gerr
	})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("expected codes.Aborted from faulty RunReadOnlyTx, got %v", err)
	}
}
