package nosqlstore

import (
	"context"
	"encoding/base64"
	"fmt"
	"log/slog"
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

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

const (
	defaultFirestoreDatabaseID    = "(default)"
	defaultLiveHealthCheckTimeout = 1500 * time.Millisecond
)

// FirestoreStore implements Store over Cloud Firestore (Native / Enterprise Mode
// and Firestore Emulator) using exact collection names for Stage 1/2/3 BILINGUAL_NATIVE co-existence.
type FirestoreStore struct {
	client     *firestore.Client
	projectID  string
	databaseID string
	emulator   string
	emuTxGate  chan struct{}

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
		_, dialOpts, err := defaultFirestoreDialOptions()
		if err != nil {
			return nil, err
		}
		opts = append(opts, dialOpts...)
	}

	client, err := firestore.NewClientWithDatabase(ctx, projectID, dbID, opts...)
	if err != nil {
		return nil, fmt.Errorf("nosqlstore/firestore: NewClient: %w", err)
	}

	var emuTxGate chan struct{}
	if emulator != "" {
		// Serialize read-write transactions against the single-JVM Firestore emulator
		// to prevent ReactiveLockManager pessimistic lock-upgrade timeouts under hot-key contention.
		emuTxGate = make(chan struct{}, 1)
	}

	return &FirestoreStore{
		client:     client,
		projectID:  projectID,
		databaseID: dbID,
		emulator:   emulator,
		emuTxGate:  emuTxGate,
		known:      make(map[string]struct{}),
		changes:    make(map[string][]ChangeEvent),
	}, nil
}

func defaultFirestoreDialOptions() (*gcpclient.BearerTokenCredentials, []option.ClientOption, error) {
	creds := gcpclient.NewADCBearerCredentials(gcpclient.ServiceFirestore)
	dialCfg, err := gcpclient.BuildDialConfig(gcpclient.ServiceFirestore, gcpclient.WithPerRPCCredentials(creds))
	if err != nil {
		return nil, nil, err
	}
	opts := make([]option.ClientOption, 0, len(dialCfg.GRPCDialOptions))
	for _, do := range dialCfg.GRPCDialOptions {
		opts = append(opts, option.WithGRPCDialOption(do))
	}
	return creds, opts, nil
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

func validateFirestoreKeyRange(q KeyRange) error {
	for _, bound := range []struct {
		name string
		val  string
	}{
		{"PrefixID", q.PrefixID},
		{"StartAt", q.StartAt},
		{"AfterID", q.AfterID},
		{"StartAfter", q.StartAfter},
		{"EndAt", q.EndAt},
		{"EndBefore", q.EndBefore},
	} {
		if strings.Contains(bound.val, "/") {
			return fmt.Errorf("nosqlstore/firestore: %s %q must not contain '/'", bound.name, bound.val)
		}
	}
	return nil
}

func applyFirestoreKeyRangeWhere(fq firestore.Query, col *firestore.CollectionRef, q KeyRange) firestore.Query {
	if q.PrefixID != "" {
		fq = fq.Where(firestore.DocumentID, ">=", col.Doc(q.PrefixID)).
			Where(firestore.DocumentID, "<", col.Doc(q.PrefixID+"\uf8ff"))
	}
	if q.StartAt != "" {
		fq = fq.Where(firestore.DocumentID, ">=", col.Doc(q.StartAt))
	}
	if q.AfterID != "" {
		fq = fq.Where(firestore.DocumentID, ">", col.Doc(q.AfterID))
	}
	if q.EndAt != "" {
		fq = fq.Where(firestore.DocumentID, "<=", col.Doc(q.EndAt))
	}
	if q.EndBefore != "" {
		fq = fq.Where(firestore.DocumentID, "<", col.Doc(q.EndBefore))
	}
	if q.StartAfter != "" {
		if q.Descending {
			fq = fq.Where(firestore.DocumentID, "<", col.Doc(q.StartAfter))
		} else {
			fq = fq.Where(firestore.DocumentID, ">", col.Doc(q.StartAfter))
		}
	}
	return fq
}

func (f *FirestoreStore) buildScanQuery(q KeyRange) (firestore.Query, error) {
	if err := validateFirestoreKeyRange(q); err != nil {
		return firestore.Query{}, err
	}
	dir := firestore.Asc
	if q.Descending {
		dir = firestore.Desc
	}
	col := f.client.Collection(q.Collection)
	fq := col.OrderBy(firestore.DocumentID, dir)
	fq = applyFirestoreKeyRangeWhere(fq, col, q)
	if q.Limit > 0 {
		fq = fq.Limit(q.Limit + 1)
	}
	return fq, nil
}

func (f *FirestoreStore) ScanRange(ctx context.Context, q KeyRange) ([]*Document, bool, error) {
	if q.Limit <= 0 {
		fq, err := f.buildScanQuery(q)
		if err != nil {
			return nil, false, err
		}
		snaps, err := fq.Documents(ctx).GetAll()
		if err != nil {
			if q.Descending && status.Code(err) == codes.FailedPrecondition {
				return f.scanDescendingViaAsc(ctx, q)
			}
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
		return out, false, nil
	}

	cur := q
	cur.Limit = 0
	now := time.Now().UTC()
	var out []*Document
	var lastID string
	for len(out) < q.Limit+1 {
		need := q.Limit + 1 - len(out)
		fq, err := f.buildScanQuery(cur)
		if err != nil {
			return nil, false, err
		}
		fq = fq.Limit(need)
		snaps, err := fq.Documents(ctx).GetAll()
		if err != nil {
			if q.Descending && status.Code(err) == codes.FailedPrecondition {
				return f.scanDescendingViaAsc(ctx, q)
			}
			return nil, false, err
		}
		for _, snap := range snaps {
			doc := snapToDocument(q.Collection, snap)
			if doc.ExpireAt != nil && !now.Before(*doc.ExpireAt) {
				continue
			}
			out = append(out, doc)
		}
		if len(snaps) < need || len(out) >= q.Limit+1 {
			break
		}
		nextLastID := snaps[len(snaps)-1].Ref.ID
		if nextLastID == lastID {
			break
		}
		lastID = nextLastID
		cur.StartAfter = lastID
	}

	hasMore := false
	if len(out) > q.Limit {
		hasMore = true
		out = out[:q.Limit]
	}
	return out, hasMore, nil
}

func (f *FirestoreStore) scanDescendingViaAsc(ctx context.Context, q KeyRange) ([]*Document, bool, error) {
	ascQ := q
	ascQ.Descending = false
	ascQ.Limit = 0
	if q.StartAfter != "" {
		if ascQ.EndBefore == "" || q.StartAfter < ascQ.EndBefore {
			ascQ.EndBefore = q.StartAfter
		}
		ascQ.StartAfter = ""
	}
	docs, _, err := f.ScanRange(ctx, ascQ)
	if err != nil {
		return nil, false, err
	}
	for i, j := 0, len(docs)-1; i < j; i, j = i+1, j-1 {
		docs[i], docs[j] = docs[j], docs[i]
	}
	hasMore := false
	if q.Limit > 0 && len(docs) > q.Limit {
		hasMore = true
		docs = docs[:q.Limit]
	}
	return docs, hasMore, nil
}

// Query implements QueryStore over Cloud Firestore with composite index pushdown
// and automatic FailedPrecondition fallback to bounded ScanRange.
func (f *FirestoreStore) Query(ctx context.Context, q StructuredQuery) ([]*Document, bool, error) {
	q = normalizeStructuredQuery(q)
	if err := validateFirestoreKeyRange(q.KeyRange); err != nil {
		return nil, false, err
	}

	if len(q.Filters) == 0 && len(q.OrderBy) == 0 {
		effLimit := q.Limit
		if effLimit == 0 {
			effLimit = q.KeyRange.Limit
		}
		unbounded := isUnboundedKeyRange(q.KeyRange)
		if unbounded && effLimit == 0 && q.MaxScanDocs > 0 {
			kr := q.KeyRange
			kr.Limit = q.MaxScanDocs
			docs, hasMore, err := f.ScanRange(ctx, kr)
			if err != nil {
				return nil, false, err
			}
			if hasMore {
				notifyQueryObserver(ctx, QueryStats{
					Mode:           "residual_scan",
					ScannedDocs:    q.MaxScanDocs + 1,
					FallbackReason: "scan_limit_exceeded",
				})
				return nil, false, ErrScanLimitExceeded
			}
			notifyQueryObserver(ctx, QueryStats{Mode: "residual_scan", ScannedDocs: len(docs)})
			return docs, false, nil
		}

		kr := q.KeyRange
		if unbounded && q.MaxScanDocs > 0 && effLimit > q.MaxScanDocs {
			kr.Limit = q.MaxScanDocs
		} else {
			kr.Limit = effLimit
		}
		docs, hasMore, err := f.ScanRange(ctx, kr)
		if err != nil {
			return nil, false, err
		}
		scanned := len(docs)
		if hasMore {
			scanned++
		}
		if unbounded && q.MaxScanDocs > 0 && (effLimit == 0 || effLimit > q.MaxScanDocs) && scanned > q.MaxScanDocs {
			notifyQueryObserver(ctx, QueryStats{
				Mode:           "residual_scan",
				ScannedDocs:    scanned,
				FallbackReason: "scan_limit_exceeded",
			})
			return nil, false, ErrScanLimitExceeded
		}
		mode := "pushdown"
		if unbounded && effLimit == 0 {
			mode = "residual_scan"
		}
		notifyQueryObserver(ctx, QueryStats{Mode: mode, ScannedDocs: scanned})
		return docs, hasMore, nil
	}

	col := f.client.Collection(q.Collection)
	fq := applyFirestoreKeyRangeWhere(col.Query, col, q.KeyRange)

	canPushAll := true
	unsupportedReason := ""
	hasFieldInequality := false
	inCount := 0
	hasArrayContains := false

	for _, ff := range q.Filters {
		segs := strings.Split(ff.Path, ".")
		for i, seg := range segs {
			segs[i] = sanitizeFirestoreKey(seg)
		}
		fp := firestore.FieldPath(segs)
		switch ff.Op {
		case FilterOpEq:
			fq = fq.WherePath(fp, "==", ff.Value)
		case FilterOpNe:
			fq = fq.WherePath(fp, "!=", ff.Value)
			hasFieldInequality = true
		case FilterOpLt:
			fq = fq.WherePath(fp, "<", ff.Value)
			hasFieldInequality = true
		case FilterOpLe:
			fq = fq.WherePath(fp, "<=", ff.Value)
			hasFieldInequality = true
		case FilterOpGt:
			fq = fq.WherePath(fp, ">", ff.Value)
			hasFieldInequality = true
		case FilterOpGe:
			fq = fq.WherePath(fp, ">=", ff.Value)
			hasFieldInequality = true
		case FilterOpPrefix:
			s, ok := ff.Value.(string)
			if !ok {
				canPushAll = false
				unsupportedReason = "unsupported_expr"
				break
			}
			fq = fq.WherePath(fp, ">=", s).WherePath(fp, "<", s+"\uf8ff")
			hasFieldInequality = true
		case FilterOpIn:
			items, ok := toAnySlice(ff.Value)
			if !ok {
				canPushAll = false
				unsupportedReason = "unsupported_expr"
				break
			}
			if len(items) == 0 {
				notifyQueryObserver(ctx, QueryStats{Mode: "pushdown", ScannedDocs: 0})
				return nil, false, nil
			}
			if len(items) > 30 || inCount > 0 || hasArrayContains {
				canPushAll = false
				unsupportedReason = "unsupported_expr"
				break
			}
			inCount++
			fq = fq.WherePath(fp, "in", items)
		case FilterOpArrayContains:
			if inCount > 0 || hasArrayContains {
				canPushAll = false
				unsupportedReason = "unsupported_expr"
				break
			}
			hasArrayContains = true
			fq = fq.WherePath(fp, "array-contains", ff.Value)
		default:
			canPushAll = false
			unsupportedReason = "unsupported_expr"
		}
		if !canPushAll {
			break
		}
	}

	if !canPushAll {
		return f.queryResidualFallback(ctx, q, unsupportedReason)
	}

	pushedOrderBy := false
	if len(q.OrderBy) == 0 && !hasFieldInequality {
		dir := firestore.Asc
		if q.KeyRange.Descending {
			dir = firestore.Desc
		}
		fq = fq.OrderBy(firestore.DocumentID, dir)
		pushedOrderBy = true
		if q.Limit > 0 {
			fq = fq.Limit(q.Limit + 1)
		}
	} else if len(q.OrderBy) > 0 && q.MaxScanDocs > 0 {
		fq = fq.Limit(q.MaxScanDocs + 1)
	}

	snaps, err := fq.Documents(ctx).GetAll()
	if err != nil {
		code := status.Code(err)
		if code == codes.FailedPrecondition {
			slog.Default().Warn("firestore query missing composite index; falling back to residual ScanRange",
				slog.String("collection", q.Collection),
				slog.String("error", err.Error()),
			)
			return f.queryResidualFallback(ctx, q, "missing_composite_index")
		}
		if code == codes.InvalidArgument {
			slog.Default().Warn("firestore query rejected as invalid argument; falling back to residual ScanRange",
				slog.String("collection", q.Collection),
				slog.String("error", err.Error()),
			)
			return f.queryResidualFallback(ctx, q, "unsupported_expr")
		}
		return nil, false, err
	}
	if len(q.OrderBy) > 0 && q.MaxScanDocs > 0 && len(snaps) > q.MaxScanDocs {
		notifyQueryObserver(ctx, QueryStats{
			Mode:           "residual_scan",
			ScannedDocs:    len(snaps),
			FallbackReason: "scan_limit_exceeded",
		})
		return nil, false, ErrScanLimitExceeded
	}

	now := time.Now().UTC()
	out := make([]*Document, 0, len(snaps))
	for _, snap := range snaps {
		doc := snapToDocument(q.Collection, snap)
		if doc.ExpireAt != nil && !now.Before(*doc.ExpireAt) {
			continue
		}
		if !matchesKeyRange(doc.ID, q.KeyRange) {
			continue
		}
		if !evalFieldFilters(doc, q.Filters) {
			continue
		}
		out = append(out, doc)
	}

	if len(q.OrderBy) > 0 {
		sortDocs(out, q.OrderBy)
	} else if !pushedOrderBy {
		sort.Slice(out, func(i, j int) bool {
			if q.KeyRange.Descending {
				return out[i].ID > out[j].ID
			}
			return out[i].ID < out[j].ID
		})
	}

	hasMore := false
	if q.Limit > 0 && len(out) > q.Limit {
		hasMore = true
		out = out[:q.Limit]
	}
	notifyQueryObserver(ctx, QueryStats{Mode: "pushdown", ScannedDocs: len(snaps)})
	return out, hasMore, nil
}

func (f *FirestoreStore) queryResidualFallback(ctx context.Context, q StructuredQuery, reason string) ([]*Document, bool, error) {
	scanKR := q.KeyRange
	scanKR.Collection = q.Collection
	if q.MaxScanDocs > 0 && (scanKR.Limit == 0 || scanKR.Limit > q.MaxScanDocs) {
		scanKR.Limit = q.MaxScanDocs
	}
	docs, hasMoreScan, err := f.ScanRange(ctx, scanKR)
	if err != nil {
		return nil, false, err
	}
	scanned := len(docs)
	if hasMoreScan {
		scanned++
	}
	if q.MaxScanDocs > 0 && scanned > q.MaxScanDocs {
		notifyQueryObserver(ctx, QueryStats{
			Mode:           "residual_scan",
			ScannedDocs:    scanned,
			FallbackReason: reason,
		})
		return nil, false, ErrScanLimitExceeded
	}
	matched := make([]*Document, 0, len(docs))
	for _, doc := range docs {
		if evalFieldFilters(doc, q.Filters) {
			matched = append(matched, doc)
		}
	}
	sortDocs(matched, q.OrderBy)
	hasMore := false
	if q.Limit > 0 && len(matched) > q.Limit {
		hasMore = true
		matched = matched[:q.Limit]
	}
	notifyQueryObserver(ctx, QueryStats{
		Mode:           "residual_scan",
		ScannedDocs:    scanned,
		FallbackReason: reason,
	})
	return matched, hasMore, nil
}

var _ QueryStore = (*FirestoreStore)(nil)

func (f *FirestoreStore) RunTx(ctx context.Context, fn func(ctx context.Context, tx Tx) error) error {
	return f.runTxWithOptions(ctx, false, fn)
}

func (f *FirestoreStore) RunReadTx(ctx context.Context, fn func(ctx context.Context, tx Tx) error) error {
	return f.runTxWithOptions(ctx, true, fn)
}

func (f *FirestoreStore) runTxWithOptions(ctx context.Context, readOnly bool, fn func(ctx context.Context, tx Tx) error) error {
	if !readOnly && f.emuTxGate != nil {
		select {
		case f.emuTxGate <- struct{}{}:
			defer func() { <-f.emuTxGate }()
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	var pending []ChangeEvent
	var opts []firestore.TransactionOption
	if readOnly {
		opts = append(opts, firestore.ReadOnly)
	}
	err := f.client.RunTransaction(ctx, func(tctx context.Context, ftx *firestore.Transaction) error {
		pending = pending[:0]
		wrapper := &firestoreTx{
			store:    f,
			ftx:      ftx,
			readOnly: readOnly,
			staged:   make(map[string]map[string]*memStagedWrite),
			pending:  &pending,
		}
		if err := fn(tctx, wrapper); err != nil {
			return err
		}
		if readOnly {
			return nil
		}
		return wrapper.flush(tctx)
	}, opts...)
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
	checkCtx, cancel := context.WithTimeout(ctx, defaultLiveHealthCheckTimeout)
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
	store    *FirestoreStore
	ftx      *firestore.Transaction
	readOnly bool
	staged   map[string]map[string]*memStagedWrite
	ops      []memOrderedOp
	prevs    map[string]*Document
	absent   map[string]struct{}
	pending  *[]ChangeEvent
}

func (t *firestoreTx) key(collection, id string) string {
	return collection + "\x00" + id
}

func (t *firestoreTx) BatchGet(_ context.Context, collection string, ids []string) (map[string]*Document, error) {
	out := make(map[string]*Document, len(ids))
	seen := make(map[string]struct{}, len(ids))
	missing := make([]string, 0, len(ids))
	stagedCol := t.staged[collection]
	for _, id := range ids {
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		if stagedCol != nil {
			if st, ok := stagedCol[id]; ok {
				if !st.deleted {
					out[id] = cloneDocument(st.doc)
				}
				continue
			}
		}
		key := t.key(collection, id)
		if prev, ok := t.prevs[key]; ok {
			out[id] = cloneDocument(prev)
			continue
		}
		if _, gone := t.absent[key]; gone {
			continue
		}
		missing = append(missing, id)
	}
	if len(missing) == 0 {
		return out, nil
	}
	sort.Strings(missing)
	refs := make([]*firestore.DocumentRef, len(missing))
	for i, id := range missing {
		refs[i] = t.store.client.Collection(collection).Doc(id)
	}
	snaps, err := t.ftx.GetAll(refs)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	for i, snap := range snaps {
		id := missing[i]
		key := t.key(collection, id)
		if snap == nil || !snap.Exists() {
			if t.absent == nil {
				t.absent = make(map[string]struct{})
			}
			t.absent[key] = struct{}{}
			continue
		}
		doc := snapToDocument(collection, snap)
		if doc.ExpireAt != nil && !now.Before(*doc.ExpireAt) {
			if t.absent == nil {
				t.absent = make(map[string]struct{})
			}
			t.absent[key] = struct{}{}
			continue
		}
		if t.prevs == nil {
			t.prevs = make(map[string]*Document)
		}
		t.prevs[key] = cloneDocument(doc)
		out[id] = doc
	}
	return out, nil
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
	key := t.key(collection, id)
	if prev, ok := t.prevs[key]; ok {
		return cloneDocument(prev), nil
	}
	if _, gone := t.absent[key]; gone {
		return nil, ErrNotFound
	}
	ref := t.store.client.Collection(collection).Doc(id)
	snap, err := t.ftx.Get(ref)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			if t.absent == nil {
				t.absent = make(map[string]struct{})
			}
			t.absent[key] = struct{}{}
			return nil, ErrNotFound
		}
		return nil, err
	}
	doc := snapToDocument(collection, snap)
	if doc.ExpireAt != nil && !time.Now().UTC().Before(*doc.ExpireAt) {
		if t.absent == nil {
			t.absent = make(map[string]struct{})
		}
		t.absent[key] = struct{}{}
		return nil, ErrNotFound
	}
	if t.prevs == nil {
		t.prevs = make(map[string]*Document)
	}
	t.prevs[key] = cloneDocument(doc)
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
	if t.readOnly {
		return status.Error(codes.Internal, "cannot write inside read-only transaction")
	}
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
	if t.readOnly {
		return status.Error(codes.Internal, "cannot delete inside read-only transaction")
	}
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

const firestoreDunderPrefix = "_bridge_dunder_"

// sanitizeFirestoreKey escapes Firestore-reserved __.*__ field names (e.g.
// ElectroDB's __edb_e__ / __edb_v__) bijectively while leaving normal fields intact.
func sanitizeFirestoreKey(k string) string {
	if strings.HasPrefix(k, firestoreDunderPrefix) || (strings.HasPrefix(k, "__") && strings.HasSuffix(k, "__")) {
		return firestoreDunderPrefix + k
	}
	return k
}

func unsanitizeFirestoreKey(k string) string {
	return strings.TrimPrefix(k, firestoreDunderPrefix)
}

// sanitizeFirestoreFields encodes any nested arrays-of-arrays (Firestore does not
// natively permit nested arrays) and reserved __.*__ field names cleanly while
// keeping normal arrays, maps, and field names native.
func sanitizeFirestoreFields(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[sanitizeFirestoreKey(k)] = sanitizeFirestoreValue(v, false)
	}
	return out
}

func sanitizeFirestoreValue(v any, inArray bool) any {
	switch tv := v.(type) {
	case map[string]any:
		res := make(map[string]any, len(tv))
		for k, val := range tv {
			res[sanitizeFirestoreKey(k)] = sanitizeFirestoreValue(val, false)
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
		out[unsanitizeFirestoreKey(k)] = unsanitizeFirestoreValue(v)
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
			res[unsanitizeFirestoreKey(k)] = unsanitizeFirestoreValue(val)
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
