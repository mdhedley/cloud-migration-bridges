package nosqlstore

import (
	"context"
	"encoding/base64"
	"fmt"
	"maps"
	"net"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cloud.google.com/go/firestore"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

const defaultFirestoreDatabaseID = "(default)"

// FirestoreStore implements Store over Cloud Firestore (Native / Enterprise Mode
// and Firestore Emulator) using exact collection names for Stage 1/2/3 BILINGUAL_NATIVE co-existence.
type FirestoreStore struct {
	client     *firestore.Client
	projectID  string
	databaseID string
	emulator   string

	mu      sync.RWMutex
	known   map[string]struct{}
	changes map[string][]ChangeEvent
	lsnSeq  atomic.Int64
}

// FirestoreConfig configures FirestoreStore.
type FirestoreConfig struct {
	ProjectID     string
	DatabaseID    string
	EmulatorHost  string
	ClientOptions []option.ClientOption
	DialLookup    func(string) (string, bool)
}

// NewFirestoreStore connects to Cloud Firestore or FIRESTORE_EMULATOR_HOST.
func NewFirestoreStore(ctx context.Context, cfg FirestoreConfig) (*FirestoreStore, error) {
	projectID := strings.TrimSpace(cfg.ProjectID)
	if projectID == "" {
		projectID = "demo-project"
	}
	dbID := strings.TrimSpace(cfg.DatabaseID)
	if dbID == "" {
		dbID = defaultFirestoreDatabaseID
	}

	opts := append([]option.ClientOption(nil), cfg.ClientOptions...)
	emulator := strings.TrimSpace(cfg.EmulatorHost)
	if emulator == "" {
		emulator = strings.TrimSpace(os.Getenv(gcpclient.EnvFirestoreEmulator))
	}

	if emulator != "" {
		// Ensure FIRESTORE_EMULATOR_HOST is normalized without http:// for the official Go SDK.
		norm := strings.TrimPrefix(strings.TrimPrefix(emulator, "http://"), "https://")
		norm = strings.TrimRight(norm, "/")
		emulator = norm
		_ = os.Setenv(gcpclient.EnvFirestoreEmulator, norm)
	} else if len(opts) == 0 {
		creds := gcpclient.NewContextBearerCredentials(gcpclient.WithAllowEmptyToken(true))
		dialCfg, err := gcpclient.BuildDialConfig(gcpclient.ServiceFirestore, gcpclient.WithPerRPCCredentials(creds))
		if err != nil {
			return nil, err
		}
		for _, do := range dialCfg.GRPCDialOptions {
			opts = append(opts, option.WithGRPCDialOption(do))
		}
	}

	client, err := firestore.NewClientWithDatabase(ctx, projectID, dbID, opts...)
	if err != nil {
		return nil, fmt.Errorf("nosqlstore/firestore: NewClient: %w", err)
	}

	return &FirestoreStore{
		client:     client,
		projectID:  projectID,
		databaseID: dbID,
		emulator:   emulator,
		known:      make(map[string]struct{}),
		changes:    make(map[string][]ChangeEvent),
	}, nil
}

func (f *FirestoreStore) BackendName() string {
	return "firestore"
}

// Client returns the underlying *firestore.Client.
func (f *FirestoreStore) Client() *firestore.Client {
	return f.client
}

func (f *FirestoreStore) CollectionExists(ctx context.Context, collection string) (bool, error) {
	f.mu.RLock()
	_, ok := f.known[collection]
	f.mu.RUnlock()
	if ok {
		return true, nil
	}
	docs, err := f.client.Collection(collection).Limit(1).Documents(ctx).GetAll()
	if err != nil {
		return false, err
	}
	if len(docs) > 0 {
		f.mu.Lock()
		f.known[collection] = struct{}{}
		f.mu.Unlock()
		return true, nil
	}
	return false, nil
}

func (f *FirestoreStore) EnsureCollection(_ context.Context, collection string) error {
	f.mu.Lock()
	f.known[collection] = struct{}{}
	f.mu.Unlock()
	return nil
}

func (f *FirestoreStore) DeleteCollection(ctx context.Context, collection string) error {
	iter := f.client.Collection(collection).Documents(ctx)
	defer iter.Stop()
	bw := f.client.BulkWriter(ctx)
	for {
		doc, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			bw.End()
			return err
		}
		if _, err := bw.Delete(doc.Ref); err != nil {
			bw.End()
			return err
		}
	}
	bw.End()
	f.mu.Lock()
	delete(f.known, collection)
	delete(f.changes, collection)
	f.mu.Unlock()
	return nil
}

func (f *FirestoreStore) ListCollections(ctx context.Context) ([]string, error) {
	seen := make(map[string]struct{})
	f.mu.RLock()
	for k := range f.known {
		seen[k] = struct{}{}
	}
	f.mu.RUnlock()

	iter := f.client.Collections(ctx)
	for {
		col, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, err
		}
		seen[col.ID] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out, nil
}

func (f *FirestoreStore) Get(ctx context.Context, collection, id string) (*Document, error) {
	snap, err := f.client.Collection(collection).Doc(id).Get(ctx)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, ErrNotFound
		}
		return nil, err
	}
	doc := snapToDocument(collection, snap)
	if doc.ExpireAt != nil && !time.Now().UTC().Before(*doc.ExpireAt) {
		return nil, ErrNotFound
	}
	return doc, nil
}

func (f *FirestoreStore) BatchGet(ctx context.Context, collection string, ids []string) (map[string]*Document, error) {
	out := make(map[string]*Document, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	refs := make([]*firestore.DocumentRef, len(ids))
	col := f.client.Collection(collection)
	for i, id := range ids {
		refs[i] = col.Doc(id)
	}
	snaps, err := f.client.GetAll(ctx, refs)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	for _, snap := range snaps {
		if !snap.Exists() {
			continue
		}
		doc := snapToDocument(collection, snap)
		if doc.ExpireAt != nil && !now.Before(*doc.ExpireAt) {
			continue
		}
		out[doc.ID] = doc
	}
	return out, nil
}

func (f *FirestoreStore) Put(ctx context.Context, doc *Document, precond Precondition) (*Document, error) {
	var saved *Document
	err := f.RunTx(ctx, func(tctx context.Context, tx Tx) error {
		if err := tx.Set(tctx, doc, precond); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	saved, err = f.Get(ctx, doc.Collection, doc.ID)
	if err != nil {
		cp := cloneDocument(doc)
		if cp.UpdateTime.IsZero() {
			cp.UpdateTime = time.Now().UTC()
		}
		return cp, nil
	}
	return saved, nil
}

func (f *FirestoreStore) Delete(ctx context.Context, collection, id string, precond Precondition) (*Document, error) {
	var prev *Document
	err := f.RunTx(ctx, func(tctx context.Context, tx Tx) error {
		existing, gerr := tx.Get(tctx, collection, id)
		if gerr == nil {
			prev = existing
		}
		return tx.Delete(tctx, collection, id, precond)
	})
	if err != nil {
		return nil, err
	}
	return prev, nil
}

func (f *FirestoreStore) buildScanQuery(q KeyRange) (firestore.Query, error) {
	if strings.Contains(q.PrefixID, "/") {
		return firestore.Query{}, fmt.Errorf("nosqlstore/firestore: PrefixID %q must not contain '/'", q.PrefixID)
	}
	dir := firestore.Asc
	if q.Descending {
		dir = firestore.Desc
	}
	col := f.client.Collection(q.Collection)
	fq := col.OrderBy(firestore.DocumentID, dir)
	if q.PrefixID != "" {
		fq = fq.Where(firestore.DocumentID, ">=", col.Doc(q.PrefixID)).
			Where(firestore.DocumentID, "<", col.Doc(q.PrefixID+"\uf8ff"))
	}
	if q.StartAfter != "" {
		fq = fq.StartAfter(q.StartAfter)
	}
	if q.EndAt != "" {
		fq = fq.EndAt(q.EndAt)
	}
	if q.Limit > 0 {
		fq = fq.Limit(q.Limit + 1)
	}
	return fq, nil
}

func (f *FirestoreStore) ScanRange(ctx context.Context, q KeyRange) ([]*Document, bool, error) {
	fq, err := f.buildScanQuery(q)
	if err != nil {
		return nil, false, err
	}

	snaps, err := fq.Documents(ctx).GetAll()
	if err != nil {
		return nil, false, err
	}

	now := time.Now().UTC()
	out := make([]*Document, 0, len(snaps))
	for _, snap := range snaps {
		doc := snapToDocument(q.Collection, snap)
		if doc.ExpireAt != nil && !now.Before(*doc.ExpireAt) {
			continue
		}
		out = append(out, doc)
	}
	hasMore := false
	if q.Limit > 0 && len(out) > q.Limit {
		hasMore = true
		out = out[:q.Limit]
	}
	return out, hasMore, nil
}

func (f *FirestoreStore) RunTx(ctx context.Context, fn func(ctx context.Context, tx Tx) error) error {
	var pending []ChangeEvent
	err := f.client.RunTransaction(ctx, func(tctx context.Context, ftx *firestore.Transaction) error {
		pending = pending[:0]
		wrapper := &firestoreTx{
			store:   f,
			ftx:     ftx,
			staged:  make(map[string]map[string]*memStagedWrite),
			pending: &pending,
		}
		if err := fn(tctx, wrapper); err != nil {
			return err
		}
		return wrapper.flush(tctx)
	})
	if err != nil {
		return err
	}
	if len(pending) > 0 {
		f.mu.Lock()
		for i := range pending {
			lsn := f.lsnSeq.Add(1)
			pending[i].LSN = lsn
			col := pending[i].Collection
			f.known[col] = struct{}{}
			f.changes[col] = appendChangeBounded(f.changes[col], pending[i])
		}
		f.mu.Unlock()
	}
	return nil
}

func (f *FirestoreStore) ReadChanges(_ context.Context, collection string, shardID int, afterLSN int64, limit int) ([]ChangeEvent, int64, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	list := f.changes[collection]
	var out []ChangeEvent
	lastLSN := afterLSN
	for _, ev := range list {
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

func (f *FirestoreStore) HealthCheck(ctx context.Context) error {
	if f.emulator != "" {
		d := net.Dialer{Timeout: 250 * time.Millisecond}
		conn, err := d.DialContext(ctx, "tcp", f.emulator)
		if err != nil {
			return fmt.Errorf("firestore emulator unreachable: %w", err)
		}
		_ = conn.Close()
		return nil
	}
	checkCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	_, err := f.client.Collections(checkCtx).Next()
	if err == iterator.Done {
		return nil
	}
	return err
}

func (f *FirestoreStore) Close() error {
	return f.client.Close()
}

type firestoreTx struct {
	store   *FirestoreStore
	ftx     *firestore.Transaction
	staged  map[string]map[string]*memStagedWrite
	ops     []memOrderedOp
	prevs   map[string]*Document
	pending *[]ChangeEvent
}

func (t *firestoreTx) key(collection, id string) string {
	return collection + "\x00" + id
}

func (t *firestoreTx) Get(_ context.Context, collection, id string) (*Document, error) {
	if cols, ok := t.staged[collection]; ok {
		if st, ok := cols[id]; ok {
			if st.deleted {
				return nil, ErrNotFound
			}
			return cloneDocument(st.doc), nil
		}
	}
	ref := t.store.client.Collection(collection).Doc(id)
	snap, err := t.ftx.Get(ref)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, ErrNotFound
		}
		return nil, err
	}
	doc := snapToDocument(collection, snap)
	if doc.ExpireAt != nil && !time.Now().UTC().Before(*doc.ExpireAt) {
		return nil, ErrNotFound
	}
	if t.prevs == nil {
		t.prevs = make(map[string]*Document)
	}
	t.prevs[t.key(collection, id)] = cloneDocument(doc)
	return doc, nil
}

func (t *firestoreTx) checkPrecond(ctx context.Context, collection, id string, precond Precondition) error {
	existing, err := t.Get(ctx, collection, id)
	exists := err == nil
	if err != nil && err != ErrNotFound {
		return err
	}
	if precond.MustNotExist && exists {
		return ErrAlreadyExists
	}
	if precond.MustExist && !exists {
		return ErrPreconditionFailed
	}
	if precond.ExpectedUpdTime != nil {
		if !exists || !existing.UpdateTime.Equal(*precond.ExpectedUpdTime) {
			return ErrPreconditionFailed
		}
	}
	return nil
}

func (t *firestoreTx) Set(ctx context.Context, doc *Document, precond Precondition) error {
	if err := t.checkPrecond(ctx, doc.Collection, doc.ID, precond); err != nil {
		return err
	}
	cp := cloneDocument(doc)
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

func (t *firestoreTx) Delete(ctx context.Context, collection, id string, precond Precondition) error {
	if err := t.checkPrecond(ctx, collection, id, precond); err != nil {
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

func (t *firestoreTx) ScanRange(_ context.Context, q KeyRange) ([]*Document, bool, error) {
	// Query without Limit when staged writes exist so overlay remains exact.
	queryRange := q
	stagedCol := t.staged[q.Collection]
	if len(stagedCol) > 0 {
		queryRange.Limit = 0
	}
	fq, err := t.store.buildScanQuery(queryRange)
	if err != nil {
		return nil, false, err
	}
	snaps, err := t.ftx.Documents(fq).GetAll()
	if err != nil {
		return nil, false, err
	}
	now := time.Now().UTC()
	base := make([]*Document, 0, len(snaps))
	for _, snap := range snaps {
		doc := snapToDocument(q.Collection, snap)
		if doc.ExpireAt != nil && !now.Before(*doc.ExpireAt) {
			continue
		}
		if t.prevs == nil {
			t.prevs = make(map[string]*Document)
		}
		if _, seen := t.prevs[t.key(q.Collection, doc.ID)]; !seen {
			t.prevs[t.key(q.Collection, doc.ID)] = cloneDocument(doc)
		}
		base = append(base, doc)
	}
	out, hasMore := applyStagedScanOverlay(base, stagedCol, q, now)
	return out, hasMore, nil
}

func applyStagedScanOverlay(base []*Document, stagedCol map[string]*memStagedWrite, q KeyRange, now time.Time) ([]*Document, bool) {
	if len(stagedCol) == 0 {
		hasMore := false
		if q.Limit > 0 && len(base) > q.Limit {
			hasMore = true
			base = base[:q.Limit]
		}
		return base, hasMore
	}
	merged := make(map[string]*Document, len(base)+len(stagedCol))
	for _, d := range base {
		merged[d.ID] = d
	}
	for id, st := range stagedCol {
		if st.deleted || (st.doc != nil && st.doc.ExpireAt != nil && !now.Before(*st.doc.ExpireAt)) {
			delete(merged, id)
		} else if st.doc != nil {
			merged[id] = cloneDocument(st.doc)
		}
	}
	ids := make([]string, 0, len(merged))
	for id := range merged {
		if q.PrefixID != "" && !strings.HasPrefix(id, q.PrefixID) {
			continue
		}
		if q.EndAt != "" && id > q.EndAt {
			continue
		}
		if q.StartAfter != "" {
			if q.Descending {
				if id >= q.StartAfter {
					continue
				}
			} else if id <= q.StartAfter {
				continue
			}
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
		out = append(out, merged[id])
	}
	return out, hasMore
}

func (t *firestoreTx) flush(_ context.Context) error {
	now := time.Now().UTC()
	for _, op := range t.ops {
		ref := t.store.client.Collection(op.collection).Doc(op.id)
		var prev *Document
		if t.prevs != nil {
			prev = t.prevs[t.key(op.collection, op.id)]
		}
		if op.deleted {
			if err := t.ftx.Delete(ref); err != nil {
				return err
			}
			if prev != nil {
				*t.pending = append(*t.pending, ChangeEvent{
					ShardID:    shardForDocID(op.id),
					EventName:  "REMOVE",
					Collection: op.collection,
					DocID:      op.id,
					OldFields:  cloneMap(prev.Fields),
					Timestamp:  now,
				})
			}
		} else {
			payload := sanitizeFirestoreFields(op.doc.Fields)
			if op.doc.ExpireAt != nil {
				payload["_bridge_expire_at"] = *op.doc.ExpireAt
			}
			if err := t.ftx.Set(ref, payload); err != nil {
				return err
			}
			evName := "INSERT"
			var oldF map[string]any
			if prev != nil {
				evName = "MODIFY"
				oldF = cloneMap(prev.Fields)
			}
			*t.pending = append(*t.pending, ChangeEvent{
				ShardID:    shardForDocID(op.id),
				EventName:  evName,
				Collection: op.collection,
				DocID:      op.id,
				OldFields:  oldF,
				NewFields:  cloneMap(op.doc.Fields),
				Timestamp:  now,
			})
		}
	}
	return nil
}

func snapToDocument(collection string, snap *firestore.DocumentSnapshot) *Document {
	data := snap.Data()
	var expireAt *time.Time
	if rawExp, ok := data["_bridge_expire_at"]; ok {
		if t, ok := rawExp.(time.Time); ok {
			tc := t.UTC()
			expireAt = &tc
		}
		delete(data, "_bridge_expire_at")
	}
	fields := unsanitizeFirestoreFields(data)
	return &Document{
		Collection: collection,
		ID:         snap.Ref.ID,
		Fields:     fields,
		UpdateTime: snap.UpdateTime.UTC(),
		ExpireAt:   expireAt,
	}
}

// sanitizeFirestoreFields encodes any nested arrays-of-arrays (Firestore does not
// natively permit nested arrays) cleanly while keeping normal arrays and maps native.
func sanitizeFirestoreFields(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = sanitizeFirestoreValue(v, false)
	}
	return out
}

func sanitizeFirestoreValue(v any, inArray bool) any {
	switch tv := v.(type) {
	case map[string]any:
		res := make(map[string]any, len(tv))
		for k, val := range tv {
			res[k] = sanitizeFirestoreValue(val, false)
		}
		return res
	case []any:
		if inArray {
			return map[string]any{"__ddb_nested_list": sanitizeFirestoreList(tv)}
		}
		return sanitizeFirestoreList(tv)
	case []string:
		if inArray {
			arr := make([]any, len(tv))
			for i, s := range tv {
				arr[i] = s
			}
			return map[string]any{"__ddb_nested_list": arr}
		}
		arr := make([]any, len(tv))
		for i, s := range tv {
			arr[i] = s
		}
		return arr
	case [][]byte:
		arr := make([]any, len(tv))
		for i, b := range tv {
			arr[i] = base64.StdEncoding.EncodeToString(b)
		}
		if inArray {
			return map[string]any{"__ddb_nested_bs": arr}
		}
		return arr
	default:
		return v
	}
}

func sanitizeFirestoreList(list []any) []any {
	out := make([]any, len(list))
	for i, elem := range list {
		out[i] = sanitizeFirestoreValue(elem, true)
	}
	return out
}

func unsanitizeFirestoreFields(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = unsanitizeFirestoreValue(v)
	}
	return out
}

func unsanitizeFirestoreValue(v any) any {
	switch tv := v.(type) {
	case map[string]any:
		if nested, ok := tv["__ddb_nested_list"]; ok && len(tv) == 1 {
			if arr, ok := nested.([]any); ok {
				return unsanitizeFirestoreList(arr)
			}
		}
		res := make(map[string]any, len(tv))
		for k, val := range tv {
			res[k] = unsanitizeFirestoreValue(val)
		}
		return res
	case []any:
		return unsanitizeFirestoreList(tv)
	default:
		return v
	}
}

func unsanitizeFirestoreList(list []any) []any {
	out := make([]any, len(list))
	for i, elem := range list {
		out[i] = unsanitizeFirestoreValue(elem)
	}
	return out
}

func appendChangeBounded(list []ChangeEvent, ev ChangeEvent) []ChangeEvent {
	if len(list) >= maxMemChangesPerCollection {
		copy(list, list[1:])
		list[len(list)-1] = ev
		return list
	}
	return append(list, ev)
}

var _ = maps.Clone[map[string]any]
var _ = strings.TrimSpace
