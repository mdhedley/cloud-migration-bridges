package nosqlstore

import (
	"context"
	"maps"
	"sort"
	"strings"
	"sync"
	"time"
)

const maxMemChangesPerCollection = 65536

type memCollection struct {
	docs    map[string]*Document
	changes []ChangeEvent
}

// MemoryStore is a thread-safe, MVCC/ACID in-memory Store for Dockerless local
// execution, unit tests, and fast local E2E runs.
type MemoryStore struct {
	mu          sync.RWMutex
	collections map[string]*memCollection
	lastTimeNs  int64
	lastLSN     int64
	clock       func() time.Time
}

// NewMemoryStore creates an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		collections: make(map[string]*memCollection),
		clock:       func() time.Time { return time.Now().UTC() },
	}
}

func (m *MemoryStore) BackendName() string {
	return "memory"
}

func (m *MemoryStore) nextTimestampLocked() (time.Time, int64) {
	nowNs := m.clock().UnixNano()
	if nowNs <= m.lastTimeNs {
		nowNs = m.lastTimeNs + 1
	}
	m.lastTimeNs = nowNs
	m.lastLSN++
	return time.Unix(0, nowNs).UTC(), m.lastLSN
}

func (m *MemoryStore) isExpired(doc *Document, now time.Time) bool {
	if doc == nil || doc.ExpireAt == nil {
		return false
	}
	return !now.Before(*doc.ExpireAt)
}

func (m *MemoryStore) CollectionExists(_ context.Context, collection string) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.collections[collection]
	return ok, nil
}

func (m *MemoryStore) EnsureCollection(_ context.Context, collection string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.collections[collection]; !ok {
		m.collections[collection] = &memCollection{
			docs: make(map[string]*Document),
		}
	}
	return nil
}

func (m *MemoryStore) DeleteCollection(_ context.Context, collection string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.collections, collection)
	return nil
}

func (m *MemoryStore) ListCollections(_ context.Context) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0, len(m.collections))
	for k := range m.collections {
		out = append(out, k)
	}
	sort.Strings(out)
	return out, nil
}

func (m *MemoryStore) Get(_ context.Context, collection, id string) (*Document, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	col, ok := m.collections[collection]
	if !ok {
		return nil, ErrNotFound
	}
	doc, ok := col.docs[id]
	if !ok || m.isExpired(doc, m.clock()) {
		return nil, ErrNotFound
	}
	return cloneDocument(doc), nil
}

func (m *MemoryStore) BatchGet(_ context.Context, collection string, ids []string) (map[string]*Document, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]*Document, len(ids))
	col, ok := m.collections[collection]
	if !ok {
		return out, nil
	}
	now := m.clock()
	for _, id := range ids {
		if doc, found := col.docs[id]; found && !m.isExpired(doc, now) {
			out[id] = cloneDocument(doc)
		}
	}
	return out, nil
}

func (m *MemoryStore) Put(ctx context.Context, doc *Document, precond Precondition) (*Document, error) {
	var committed *Document
	if err := m.runTxCommit(ctx, func(_ context.Context, tx Tx) error {
		return tx.Set(ctx, doc, precond)
	}, func() {
		if col, ok := m.collections[doc.Collection]; ok {
			if stored, ok := col.docs[doc.ID]; ok {
				committed = cloneDocument(stored)
			}
		}
	}); err != nil {
		return nil, err
	}
	return committed, nil
}

func (m *MemoryStore) Delete(ctx context.Context, collection, id string, precond Precondition) (*Document, error) {
	var prev *Document
	err := m.RunTx(ctx, func(_ context.Context, tx Tx) error {
		existing, err := tx.Get(ctx, collection, id)
		if err == nil {
			prev = existing
		}
		return tx.Delete(ctx, collection, id, precond)
	})
	if err != nil {
		return nil, err
	}
	return prev, nil
}

func (m *MemoryStore) ScanRange(_ context.Context, q KeyRange) ([]*Document, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	col, ok := m.collections[q.Collection]
	if !ok {
		return nil, false, nil
	}
	now := m.clock()
	ids := make([]string, 0, len(col.docs))
	for id, doc := range col.docs {
		if m.isExpired(doc, now) {
			continue
		}
		if !matchesKeyRange(id, q) {
			continue
		}
		ids = append(ids, id)
	}

	sort.Strings(ids)
	if q.Descending {
		for i, j := 0, len(ids)-1; i < j; i, j = i+1, j-1 {
			ids[i], ids[j] = ids[j], ids[i]
		}
	}

	hasMore := false
	if q.Limit > 0 && len(ids) > q.Limit {
		hasMore = true
		ids = ids[:q.Limit]
	}

	out := make([]*Document, 0, len(ids))
	for _, id := range ids {
		out = append(out, cloneDocument(col.docs[id]))
	}
	return out, hasMore, nil
}

// Query implements QueryStore over MemoryStore using KeyRange narrowing,
// conjunctive field filter evaluation, sorting, Limit, and MaxScanDocs guards.
func (m *MemoryStore) Query(ctx context.Context, q StructuredQuery) ([]*Document, bool, error) {
	q = normalizeStructuredQuery(q)

	m.mu.RLock()
	col, ok := m.collections[q.Collection]
	if !ok {
		m.mu.RUnlock()
		mode := "pushdown"
		if len(q.Filters) > 0 || len(q.OrderBy) > 0 || isUnboundedKeyRange(q.KeyRange) {
			mode = "residual_scan"
		}
		notifyQueryObserver(ctx, QueryStats{Mode: mode, ScannedDocs: 0})
		return nil, false, nil
	}

	now := m.clock()
	ids := make([]string, 0, len(col.docs))
	for id, doc := range col.docs {
		if m.isExpired(doc, now) {
			continue
		}
		if !matchesKeyRange(id, q.KeyRange) {
			continue
		}
		ids = append(ids, id)
	}

	sort.Strings(ids)
	if q.KeyRange.Descending {
		for i, j := 0, len(ids)-1; i < j; i, j = i+1, j-1 {
			ids[i], ids[j] = ids[j], ids[i]
		}
	}

	if len(q.Filters) == 0 && len(q.OrderBy) == 0 {
		effLimit := q.Limit
		if effLimit == 0 {
			effLimit = q.KeyRange.Limit
		}
		unboundedKey := isUnboundedKeyRange(q.KeyRange)
		scanned := len(ids)
		if effLimit > 0 && scanned > effLimit+1 {
			scanned = effLimit + 1
		}
		if q.MaxScanDocs > 0 && unboundedKey && (effLimit == 0 || effLimit > q.MaxScanDocs) && scanned > q.MaxScanDocs {
			m.mu.RUnlock()
			notifyQueryObserver(ctx, QueryStats{
				Mode:           "residual_scan",
				ScannedDocs:    q.MaxScanDocs + 1,
				FallbackReason: "scan_limit_exceeded",
			})
			return nil, false, ErrScanLimitExceeded
		}
		hasMore := false
		if effLimit > 0 && len(ids) > effLimit {
			hasMore = true
			ids = ids[:effLimit]
		}
		out := make([]*Document, 0, len(ids))
		for _, id := range ids {
			out = append(out, cloneDocument(col.docs[id]))
		}
		m.mu.RUnlock()
		mode := "pushdown"
		if unboundedKey && effLimit == 0 {
			mode = "residual_scan"
		}
		notifyQueryObserver(ctx, QueryStats{Mode: mode, ScannedDocs: scanned})
		return out, hasMore, nil
	}

	if q.KeyRange.Limit > 0 && len(ids) > q.KeyRange.Limit {
		ids = ids[:q.KeyRange.Limit]
	}
	scanned := len(ids)
	if q.MaxScanDocs > 0 && scanned > q.MaxScanDocs {
		m.mu.RUnlock()
		notifyQueryObserver(ctx, QueryStats{
			Mode:           "residual_scan",
			ScannedDocs:    q.MaxScanDocs + 1,
			FallbackReason: "scan_limit_exceeded",
		})
		return nil, false, ErrScanLimitExceeded
	}

	matched := make([]*Document, 0, len(ids))
	for _, id := range ids {
		doc := col.docs[id]
		if evalFieldFilters(doc, q.Filters) {
			matched = append(matched, cloneDocument(doc))
		}
	}
	m.mu.RUnlock()

	sortDocs(matched, q.OrderBy)
	hasMore := false
	if q.Limit > 0 && len(matched) > q.Limit {
		hasMore = true
		matched = matched[:q.Limit]
	}
	notifyQueryObserver(ctx, QueryStats{Mode: "residual_scan", ScannedDocs: scanned})
	return matched, hasMore, nil
}

func (m *MemoryStore) RunTx(ctx context.Context, fn func(ctx context.Context, tx Tx) error) error {
	return m.runTxCommit(ctx, fn, nil)
}

func (m *MemoryStore) runTxCommit(ctx context.Context, fn func(ctx context.Context, tx Tx) error, afterCommit func()) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.clock()
	tx := &memTx{
		store:  m,
		now:    now,
		staged: make(map[string]map[string]*memStagedWrite),
	}
	if err := fn(ctx, tx); err != nil {
		return err
	}

	if len(tx.ops) == 0 {
		if afterCommit != nil {
			afterCommit()
		}
		return nil
	}

	for _, op := range tx.ops {
		col, ok := m.collections[op.collection]
		if !ok {
			col = &memCollection{docs: make(map[string]*Document)}
			m.collections[op.collection] = col
		}

		ts, lsn := m.nextTimestampLocked()
		prev := col.docs[op.id]
		if m.isExpired(prev, now) {
			prev = nil
		}

		if op.deleted {
			delete(col.docs, op.id)
			if prev != nil {
				col.appendChange(ChangeEvent{
					LSN:        lsn,
					ShardID:    shardForDocID(op.id),
					EventName:  "REMOVE",
					Collection: op.collection,
					DocID:      op.id,
					OldFields:  cloneMap(prev.Fields),
					Timestamp:  ts,
				})
			}
		} else {
			stored := cloneDocument(op.doc)
			stored.UpdateTime = ts
			stored.LSN = lsn
			col.docs[op.id] = stored
			evName := "INSERT"
			var oldF map[string]any
			if prev != nil {
				evName = "MODIFY"
				oldF = cloneMap(prev.Fields)
			}
			col.appendChange(ChangeEvent{
				LSN:        lsn,
				ShardID:    shardForDocID(op.id),
				EventName:  evName,
				Collection: op.collection,
				DocID:      op.id,
				OldFields:  oldF,
				NewFields:  cloneMap(stored.Fields),
				Timestamp:  ts,
			})
		}
	}
	if afterCommit != nil {
		afterCommit()
	}
	return nil
}

func (m *MemoryStore) ReadChanges(_ context.Context, collection string, shardID int, afterLSN int64, limit int) ([]ChangeEvent, int64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	col, ok := m.collections[collection]
	if !ok {
		return nil, afterLSN, nil
	}

	var out []ChangeEvent
	lastLSN := afterLSN
	for _, ev := range col.changes {
		if ev.LSN <= afterLSN {
			continue
		}
		if shardID >= 0 && ev.ShardID != shardID {
			continue
		}
		out = append(out, cloneChangeEvent(ev))
		lastLSN = ev.LSN
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, lastLSN, nil
}

func (m *MemoryStore) HealthCheck(_ context.Context) error {
	return nil
}

func (m *MemoryStore) Close() error {
	return nil
}

func (c *memCollection) appendChange(ev ChangeEvent) {
	if len(c.changes) >= maxMemChangesPerCollection {
		copy(c.changes, c.changes[1:])
		c.changes[len(c.changes)-1] = ev
		return
	}
	c.changes = append(c.changes, ev)
}

type memStagedWrite struct {
	deleted bool
	doc     *Document
}

type memOrderedOp struct {
	collection string
	id         string
	deleted    bool
	doc        *Document
}

type memTx struct {
	store  *MemoryStore
	now    time.Time
	staged map[string]map[string]*memStagedWrite
	ops    []memOrderedOp
}

func (t *memTx) Get(_ context.Context, collection, id string) (*Document, error) {
	if cols, ok := t.staged[collection]; ok {
		if st, ok := cols[id]; ok {
			if st.deleted || t.store.isExpired(st.doc, t.now) {
				return nil, ErrNotFound
			}
			return cloneDocument(st.doc), nil
		}
	}
	col, ok := t.store.collections[collection]
	if !ok {
		return nil, ErrNotFound
	}
	doc, ok := col.docs[id]
	if !ok || t.store.isExpired(doc, t.now) {
		return nil, ErrNotFound
	}
	return cloneDocument(doc), nil
}

func (t *memTx) checkPrecond(collection, id string, precond Precondition) (*Document, error) {
	existing, err := t.Get(context.Background(), collection, id)
	exists := err == nil
	if precond.MustNotExist && exists {
		return nil, ErrAlreadyExists
	}
	if precond.MustExist && !exists {
		return nil, ErrPreconditionFailed
	}
	if precond.ExpectedUpdTime != nil {
		if !exists || !existing.UpdateTime.Equal(*precond.ExpectedUpdTime) {
			return nil, ErrPreconditionFailed
		}
	}
	return existing, nil
}

func (t *memTx) Set(_ context.Context, doc *Document, precond Precondition) error {
	if _, err := t.checkPrecond(doc.Collection, doc.ID, precond); err != nil {
		return err
	}
	cp := cloneDocument(doc)
	if cp.UpdateTime.IsZero() {
		cp.UpdateTime = t.now
	}
	cols, ok := t.staged[cp.Collection]
	if !ok {
		cols = make(map[string]*memStagedWrite)
		t.staged[cp.Collection] = cols
	}
	cols[cp.ID] = &memStagedWrite{deleted: false, doc: cp}
	t.ops = append(t.ops, memOrderedOp{
		collection: cp.Collection,
		id:         cp.ID,
		deleted:    false,
		doc:        cp,
	})
	return nil
}

func (t *memTx) Delete(_ context.Context, collection, id string, precond Precondition) error {
	if _, err := t.checkPrecond(collection, id, precond); err != nil {
		return err
	}
	cols, ok := t.staged[collection]
	if !ok {
		cols = make(map[string]*memStagedWrite)
		t.staged[collection] = cols
	}
	cols[id] = &memStagedWrite{deleted: true}
	t.ops = append(t.ops, memOrderedOp{
		collection: collection,
		id:         id,
		deleted:    true,
	})
	return nil
}

func (t *memTx) ScanRange(_ context.Context, q KeyRange) ([]*Document, bool, error) {
	merged := make(map[string]*Document)
	if col, ok := t.store.collections[q.Collection]; ok {
		for id, doc := range col.docs {
			if !t.store.isExpired(doc, t.now) {
				merged[id] = doc
			}
		}
	}
	if stagedCol, ok := t.staged[q.Collection]; ok {
		for id, st := range stagedCol {
			if st.deleted || t.store.isExpired(st.doc, t.now) {
				delete(merged, id)
			} else {
				merged[id] = st.doc
			}
		}
	}
	if len(merged) == 0 {
		return nil, false, nil
	}

	ids := make([]string, 0, len(merged))
	for id := range merged {
		if !matchesKeyRange(id, q) {
			continue
		}
		ids = append(ids, id)
	}

	sort.Strings(ids)
	if q.Descending {
		for i, j := 0, len(ids)-1; i < j; i, j = i+1, j-1 {
			ids[i], ids[j] = ids[j], ids[i]
		}
	}

	hasMore := false
	if q.Limit > 0 && len(ids) > q.Limit {
		hasMore = true
		ids = ids[:q.Limit]
	}

	out := make([]*Document, 0, len(ids))
	for _, id := range ids {
		out = append(out, cloneDocument(merged[id]))
	}
	return out, hasMore, nil
}

func shardForDocID(docID string) int {
	// Partition key is the prefix before "#~#".
	pk := docID
	if idx := strings.Index(docID, "#~#"); idx >= 0 {
		pk = docID[:idx]
	}
	var h uint32 = 2166136261
	for i := 0; i < len(pk); i++ {
		h ^= uint32(pk[i])
		h *= 16777619
	}
	return int(h % 4)
}

func cloneDocument(d *Document) *Document {
	if d == nil {
		return nil
	}
	cp := *d
	cp.Fields = cloneMap(d.Fields)
	if d.ExpireAt != nil {
		t := *d.ExpireAt
		cp.ExpireAt = &t
	}
	return &cp
}

func cloneMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = cloneAny(v)
	}
	return out
}

func cloneAny(v any) any {
	switch tv := v.(type) {
	case map[string]any:
		return cloneMap(tv)
	case []any:
		out := make([]any, len(tv))
		for i, x := range tv {
			out[i] = cloneAny(x)
		}
		return out
	case []byte:
		cp := make([]byte, len(tv))
		copy(cp, tv)
		return cp
	case []string:
		cp := make([]string, len(tv))
		copy(cp, tv)
		return cp
	default:
		return v
	}
}

func cloneChangeEvent(ev ChangeEvent) ChangeEvent {
	cp := ev
	cp.OldFields = cloneMap(ev.OldFields)
	cp.NewFields = cloneMap(ev.NewFields)
	return cp
}

// Ensure maps import is used if needed in future expansions.
var _ = maps.Clone[map[string]any]
