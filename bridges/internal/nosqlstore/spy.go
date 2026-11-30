package nosqlstore

import (
	"context"
	"sync/atomic"
)

// SpyStore wraps a Store (and implements QueryStore) while tracking operation
// and read/write row counts with lock-free atomic counters for pushdown tests.
type SpyStore struct {
	inner Store

	Gets        atomic.Int64
	BatchGets   atomic.Int64
	Scans       atomic.Int64
	Queries     atomic.Int64
	ScannedRows atomic.Int64
	Writes      atomic.Int64
}

var (
	_ Store      = (*SpyStore)(nil)
	_ QueryStore = (*SpyStore)(nil)
)

// NewSpyStore wraps inner in a SpyStore.
func NewSpyStore(inner Store) *SpyStore {
	return &SpyStore{inner: inner}
}

// Inner returns the wrapped Store.
func (s *SpyStore) Inner() Store {
	return s.inner
}

// Reset zeroes all atomic counters on SpyStore.
func (s *SpyStore) Reset() {
	s.Gets.Store(0)
	s.BatchGets.Store(0)
	s.Scans.Store(0)
	s.Queries.Store(0)
	s.ScannedRows.Store(0)
	s.Writes.Store(0)
}

func (s *SpyStore) BackendName() string {
	return s.inner.BackendName()
}

func (s *SpyStore) CollectionExists(ctx context.Context, collection string) (bool, error) {
	return s.inner.CollectionExists(ctx, collection)
}

func (s *SpyStore) EnsureCollection(ctx context.Context, collection string) error {
	return s.inner.EnsureCollection(ctx, collection)
}

func (s *SpyStore) DeleteCollection(ctx context.Context, collection string) error {
	return s.inner.DeleteCollection(ctx, collection)
}

func (s *SpyStore) ListCollections(ctx context.Context) ([]string, error) {
	return s.inner.ListCollections(ctx)
}

func (s *SpyStore) Get(ctx context.Context, collection, id string) (*Document, error) {
	s.Gets.Add(1)
	doc, err := s.inner.Get(ctx, collection, id)
	if err == nil {
		s.ScannedRows.Add(1)
	}
	return doc, err
}

func (s *SpyStore) BatchGet(ctx context.Context, collection string, ids []string) (map[string]*Document, error) {
	s.BatchGets.Add(1)
	s.ScannedRows.Add(int64(len(ids)))
	return s.inner.BatchGet(ctx, collection, ids)
}

func (s *SpyStore) Put(ctx context.Context, doc *Document, precond Precondition) (*Document, error) {
	s.Writes.Add(1)
	return s.inner.Put(ctx, doc, precond)
}

func (s *SpyStore) Delete(ctx context.Context, collection, id string, precond Precondition) (*Document, error) {
	s.Writes.Add(1)
	return s.inner.Delete(ctx, collection, id, precond)
}

func (s *SpyStore) ScanRange(ctx context.Context, q KeyRange) ([]*Document, bool, error) {
	s.Scans.Add(1)
	docs, hasMore, err := s.inner.ScanRange(ctx, q)
	if len(docs) > 0 || hasMore {
		n := int64(len(docs))
		if hasMore {
			n++
		}
		s.ScannedRows.Add(n)
	}
	return docs, hasMore, err
}

func (s *SpyStore) Query(ctx context.Context, q StructuredQuery) ([]*Document, bool, error) {
	s.Queries.Add(1)
	var observed QueryStats
	var sawStats bool
	obsCtx := WithQueryObserver(ctx, func(st QueryStats) {
		observed = st
		sawStats = true
		notifyQueryObserver(ctx, st)
	})
	docs, hasMore, err := QueryFallback(obsCtx, s.inner, q)
	if sawStats {
		s.ScannedRows.Add(int64(observed.ScannedDocs))
	} else if err == nil {
		n := int64(len(docs))
		if hasMore {
			n++
		}
		s.ScannedRows.Add(n)
	}
	return docs, hasMore, err
}

func (s *SpyStore) RunTx(ctx context.Context, fn func(ctx context.Context, tx Tx) error) error {
	return s.inner.RunTx(ctx, func(tctx context.Context, tx Tx) error {
		return fn(tctx, &spyTx{spy: s, inner: tx})
	})
}

func (s *SpyStore) ReadChanges(ctx context.Context, collection string, shardID int, afterLSN int64, limit int) ([]ChangeEvent, int64, error) {
	return s.inner.ReadChanges(ctx, collection, shardID, afterLSN, limit)
}

func (s *SpyStore) HealthCheck(ctx context.Context) error {
	return s.inner.HealthCheck(ctx)
}

func (s *SpyStore) Close() error {
	return s.inner.Close()
}

type spyTx struct {
	spy   *SpyStore
	inner Tx
}

func (t *spyTx) Get(ctx context.Context, collection, id string) (*Document, error) {
	t.spy.Gets.Add(1)
	doc, err := t.inner.Get(ctx, collection, id)
	if err == nil {
		t.spy.ScannedRows.Add(1)
	}
	return doc, err
}

func (t *spyTx) Set(ctx context.Context, doc *Document, precond Precondition) error {
	t.spy.Writes.Add(1)
	return t.inner.Set(ctx, doc, precond)
}

func (t *spyTx) Delete(ctx context.Context, collection, id string, precond Precondition) error {
	t.spy.Writes.Add(1)
	return t.inner.Delete(ctx, collection, id, precond)
}

func (t *spyTx) ScanRange(ctx context.Context, q KeyRange) ([]*Document, bool, error) {
	t.spy.Scans.Add(1)
	docs, hasMore, err := t.inner.ScanRange(ctx, q)
	if len(docs) > 0 || hasMore {
		n := int64(len(docs))
		if hasMore {
			n++
		}
		t.spy.ScannedRows.Add(n)
	}
	return docs, hasMore, err
}
