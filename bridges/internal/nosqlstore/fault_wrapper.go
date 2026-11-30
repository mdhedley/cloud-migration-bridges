package nosqlstore

import (
	"context"

	"github.com/mdhedley/gcp-migration-bridges/bridges/internal/bridgeboot"
)

// FaultInjectingStore wraps a Store and checks MOCKGCP_ENDPOINT/_debug/faults
// before executing each data/control operation.
type FaultInjectingStore struct {
	inner Store
	fc    *bridgeboot.FaultChecker
}

// NewFaultInjectingStore wraps inner with fc.
func NewFaultInjectingStore(inner Store, fc *bridgeboot.FaultChecker) Store {
	if fc == nil || !fc.Enabled() {
		return inner
	}
	return &FaultInjectingStore{inner: inner, fc: fc}
}

func (f *FaultInjectingStore) check(ctx context.Context) error {
	return f.fc.Check(ctx, f.inner.BackendName(), "firestore", "spanner", "bigtable")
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
	return f.inner.RunTx(ctx, fn)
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
