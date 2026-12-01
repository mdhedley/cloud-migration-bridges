package nosqlstore

import (
	"context"
	"math"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
)

const (
	EnvChaosAbortRate       = "BRIDGE_NOSQL_CHAOS_ABORT_RATE"
	EnvChaosUnavailableRate = "BRIDGE_NOSQL_CHAOS_UNAVAILABLE_RATE"
)

// FaultConfig configures opt-in probabilistic commit-time fault injection in
// FaultInjectingStore.RunTx (active even when MOCKGCP_ENDPOINT is unset).
type FaultConfig struct {
	AbortRate       float64
	UnavailableRate float64
	RandFloat64     func() float64
}

// Enabled reports whether either commit fault rate is positive.
func (c FaultConfig) Enabled() bool {
	return c.AbortRate > 0 || c.UnavailableRate > 0
}

// FaultConfigFromEnv parses BRIDGE_NOSQL_CHAOS_ABORT_RATE and
// BRIDGE_NOSQL_CHAOS_UNAVAILABLE_RATE from environment variables.
func FaultConfigFromEnv() FaultConfig {
	return FaultConfig{
		AbortRate:       parseChaosRate(os.Getenv(EnvChaosAbortRate)),
		UnavailableRate: parseChaosRate(os.Getenv(EnvChaosUnavailableRate)),
	}
}

func parseChaosRate(raw string) float64 {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

// FaultInjectingStore wraps a Store, checking MOCKGCP_ENDPOINT/_debug/faults
// (when enabled) and optionally injecting probabilistic commit faults in RunTx.
type FaultInjectingStore struct {
	inner  Store
	fc     *bridgeboot.FaultChecker
	chaos  FaultConfig
	randFn func() float64
}

// NewFaultInjectingStore wraps inner with fc and any env-configured chaos fault rates.
func NewFaultInjectingStore(inner Store, fc *bridgeboot.FaultChecker) Store {
	return NewFaultInjectingStoreWithChaos(inner, fc, FaultConfigFromEnv())
}

// NewFaultInjectingStoreWithChaos wraps inner with fc and explicit chaos commit fault rates.
func NewFaultInjectingStoreWithChaos(inner Store, fc *bridgeboot.FaultChecker, chaos FaultConfig) Store {
	chaos.AbortRate = clampRate(chaos.AbortRate)
	chaos.UnavailableRate = clampRate(chaos.UnavailableRate)
	fcEnabled := fc != nil && fc.Enabled()
	if !fcEnabled && !chaos.Enabled() {
		return inner
	}
	randFn := chaos.RandFloat64
	if randFn == nil {
		randFn = rand.Float64
	}
	return &FaultInjectingStore{
		inner:  inner,
		fc:     fc,
		chaos:  chaos,
		randFn: randFn,
	}
}

func clampRate(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

func (f *FaultInjectingStore) check(ctx context.Context) error {
	if f.fc == nil || !f.fc.Enabled() {
		return nil
	}
	return f.fc.Check(ctx, f.inner.BackendName(), "firestore", "spanner", "bigtable")
}

func (f *FaultInjectingStore) maybeInjectCommitFault() error {
	if !f.chaos.Enabled() {
		return nil
	}
	r := f.randFn()
	if r < f.chaos.AbortRate {
		return status.Error(codes.Aborted, "nosqlstore: injected chaos abort on transaction commit")
	}
	if r < f.chaos.AbortRate+f.chaos.UnavailableRate {
		return status.Error(codes.Unavailable, "nosqlstore: injected chaos unavailable on transaction commit")
	}
	return nil
}

func (f *FaultInjectingStore) BackendName() string {
	return f.inner.BackendName()
}

func (f *FaultInjectingStore) CollectionExists(ctx context.Context, collection string) (bool, error) {
	if err := f.check(ctx); err != nil {
		return false, err
	}
	return f.inner.CollectionExists(ctx, collection)
}

func (f *FaultInjectingStore) EnsureCollection(ctx context.Context, collection string) error {
	if err := f.check(ctx); err != nil {
		return err
	}
	return f.inner.EnsureCollection(ctx, collection)
}

func (f *FaultInjectingStore) DeleteCollection(ctx context.Context, collection string) error {
	if err := f.check(ctx); err != nil {
		return err
	}
	return f.inner.DeleteCollection(ctx, collection)
}

func (f *FaultInjectingStore) ListCollections(ctx context.Context) ([]string, error) {
	if err := f.check(ctx); err != nil {
		return nil, err
	}
	return f.inner.ListCollections(ctx)
}

func (f *FaultInjectingStore) Get(ctx context.Context, collection, id string) (*Document, error) {
	if err := f.check(ctx); err != nil {
		return nil, err
	}
	return f.inner.Get(ctx, collection, id)
}

func (f *FaultInjectingStore) BatchGet(ctx context.Context, collection string, ids []string) (map[string]*Document, error) {
	if err := f.check(ctx); err != nil {
		return nil, err
	}
	return f.inner.BatchGet(ctx, collection, ids)
}

func (f *FaultInjectingStore) Put(ctx context.Context, doc *Document, precond Precondition) (*Document, error) {
	if err := f.check(ctx); err != nil {
		return nil, err
	}
	return f.inner.Put(ctx, doc, precond)
}

func (f *FaultInjectingStore) Delete(ctx context.Context, collection, id string, precond Precondition) (*Document, error) {
	if err := f.check(ctx); err != nil {
		return nil, err
	}
	return f.inner.Delete(ctx, collection, id, precond)
}

func (f *FaultInjectingStore) ScanRange(ctx context.Context, q KeyRange) ([]*Document, bool, error) {
	if err := f.check(ctx); err != nil {
		return nil, false, err
	}
	return f.inner.ScanRange(ctx, q)
}

func (f *FaultInjectingStore) Query(ctx context.Context, q StructuredQuery) ([]*Document, bool, error) {
	if err := f.check(ctx); err != nil {
		return nil, false, err
	}
	return QueryFallback(ctx, f.inner, q)
}

var _ QueryStore = (*FaultInjectingStore)(nil)

func (f *FaultInjectingStore) RunTx(ctx context.Context, fn func(ctx context.Context, tx Tx) error) error {
	if err := f.check(ctx); err != nil {
		return err
	}
	if !f.chaos.Enabled() {
		return f.inner.RunTx(ctx, fn)
	}
	return f.inner.RunTx(ctx, func(tctx context.Context, tx Tx) error {
		if err := fn(tctx, tx); err != nil {
			return err
		}
		return f.maybeInjectCommitFault()
	})
}

func (f *FaultInjectingStore) RunReadTx(ctx context.Context, fn func(ctx context.Context, tx Tx) error) error {
	if err := f.check(ctx); err != nil {
		return err
	}
	if !f.chaos.Enabled() {
		return RunReadOnlyTx(ctx, f.inner, fn)
	}
	return RunReadOnlyTx(ctx, f.inner, func(tctx context.Context, tx Tx) error {
		if err := fn(tctx, tx); err != nil {
			return err
		}
		return f.maybeInjectCommitFault()
	})
}

func (f *FaultInjectingStore) ReadChanges(ctx context.Context, collection string, shardID int, afterLSN int64, limit int) ([]ChangeEvent, int64, error) {
	if err := f.check(ctx); err != nil {
		return nil, afterLSN, err
	}
	return f.inner.ReadChanges(ctx, collection, shardID, afterLSN, limit)
}

func (f *FaultInjectingStore) HealthCheck(ctx context.Context) error {
	return f.inner.HealthCheck(ctx)
}

func (f *FaultInjectingStore) Close() error {
	return f.inner.Close()
}
