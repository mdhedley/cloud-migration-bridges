package nosqlstore

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

// BackendProfile identifies the active GCP backing database profile.
type BackendProfile string

const (
	ProfileFirestore BackendProfile = "FIRESTORE_ENTERPRISE"
	ProfileSpanner   BackendProfile = "SPANNER"
	ProfileBigtable  BackendProfile = "BIGTABLE"
)

var (
	// ErrNotFound is returned when a requested document or collection does not exist.
	ErrNotFound = status.Error(codes.NotFound, "document not found")
	// ErrAlreadyExists is returned when MustNotExist precondition fails.
	ErrAlreadyExists = status.Error(codes.AlreadyExists, "document already exists")
	// ErrPreconditionFailed is returned when MustExist or ExpectedUpdTime precondition fails.
	ErrPreconditionFailed = status.Error(codes.FailedPrecondition, "precondition failed")
	// ErrTxUnsupported is returned on backends (e.g. Bigtable) that cannot run multi-row ACID transactions.
	ErrTxUnsupported = status.Error(codes.InvalidArgument, "multi-row transactions are not supported on BIGTABLE backend profile")
	// ErrScanLimitExceeded is returned when an unindexed or residual scan exceeds MaxScanDocs.
	ErrScanLimitExceeded = status.Error(codes.InvalidArgument, "nosqlstore: residual scan limit exceeded")
)

// Document is the backend-agnostic stored record.
// In BILINGUAL_NATIVE mode, Fields holds clean native Go/JSON types:
// string, int64, float64, bool, []byte, nil, []any, map[string]any, time.Time.
type Document struct {
	Collection string
	ID         string
	Fields     map[string]any
	UpdateTime time.Time
	LSN        int64
	ExpireAt   *time.Time
}

// KeyRange configures lexicographical ID range scans.
type KeyRange = coretypes.KeyRange

// FilterOp identifies a conjunctive field predicate operator in StructuredQuery.
type FilterOp = coretypes.FilterOp

const (
	FilterOpEq            = coretypes.FilterOpEq
	FilterOpNe            = coretypes.FilterOpNe
	FilterOpLt            = coretypes.FilterOpLt
	FilterOpLe            = coretypes.FilterOpLe
	FilterOpGt            = coretypes.FilterOpGt
	FilterOpGe            = coretypes.FilterOpGe
	FilterOpIn            = coretypes.FilterOpIn
	FilterOpArrayContains = coretypes.FilterOpArrayContains
	FilterOpPrefix        = coretypes.FilterOpPrefix
)

// FieldFilter expresses a single field predicate evaluated conjunctively.
type FieldFilter = coretypes.FieldFilter

// SortClause expresses an output sort directive over a document field path.
type SortClause = coretypes.SortClause

// StructuredQuery describes a pushdown-capable collection query with optional
// KeyRange bounds, conjunctive field filters, ordering, limit, and scan cap.
type StructuredQuery = coretypes.StructuredQuery

// QueryStats reports execution mode, scanned row count, and fallback reason
// from QueryStore.Query / QueryFallback executions.
type QueryStats struct {
	Mode           string
	ScannedDocs    int
	FallbackReason string
}

type queryObserverKey struct{}

// WithQueryObserver attaches an observer callback to ctx that receives QueryStats
// when a QueryStore.Query or QueryFallback call completes.
func WithQueryObserver(ctx context.Context, fn func(QueryStats)) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, queryObserverKey{}, fn)
}

func notifyQueryObserver(ctx context.Context, stats QueryStats) {
	if ctx == nil {
		return
	}
	if fn, ok := ctx.Value(queryObserverKey{}).(func(QueryStats)); ok && fn != nil {
		fn(stats)
	}
}

// QueryStore is implemented by Store drivers that support server-side or
// bounded structured query pushdown.
type QueryStore interface {
	Query(ctx context.Context, q StructuredQuery) ([]*Document, bool, error)
}

// Precondition specifies optimistic concurrency / existence checks on writes.
type Precondition struct {
	MustExist       bool
	MustNotExist    bool
	ExpectedUpdTime *time.Time
}

// Tx provides snapshot-isolated reads, range scans, and buffered conditional/atomic mutations.
type Tx interface {
	// Get reads the document identified by (collection, id) within the transaction,
	// honoring uncommitted writes and deletes staged earlier in Tx. Missing or
	// expired documents (ExpireAt <= now) return ErrNotFound.
	Get(ctx context.Context, collection, id string) (*Document, error)

	// Set evaluates precond against the transaction's view of (doc.Collection, doc.ID)
	// and stages a copy of doc for atomic commit when RunTx succeeds. It returns
	// ErrAlreadyExists if MustNotExist fails, ErrPreconditionFailed if MustExist or
	// ExpectedUpdTime fails, and ErrTxUnsupported on Bigtable when staging more than
	// one mutation.
	Set(ctx context.Context, doc *Document, precond Precondition) error

	// Delete evaluates precond against the transaction's view of (collection, id)
	// and stages deletion for atomic commit when RunTx succeeds. It returns
	// ErrAlreadyExists if MustNotExist fails, ErrPreconditionFailed if MustExist or
	// ExpectedUpdTime fails, and ErrTxUnsupported on Bigtable when staging more than
	// one mutation.
	Delete(ctx context.Context, collection, id string, precond Precondition) error

	// ScanRange returns non-expired documents in q.Collection matching q bounds in
	// ascending (or descending when q.Descending is true) document-ID order,
	// overlaying uncommitted writes and deletes staged in Tx. When q.Limit > 0, at
	// most q.Limit documents are returned and the boolean indicates whether more exist.
	ScanRange(ctx context.Context, q KeyRange) ([]*Document, bool, error)
}

// BatchTxGetter is an optional Tx capability for fetching multiple documents in a single backend round-trip.
type BatchTxGetter interface {
	BatchGet(ctx context.Context, collection string, ids []string) (map[string]*Document, error)
}

// TxBatchGet fetches ids inside tx using BatchTxGetter when available, falling back to sorted Tx.Get calls.
func TxBatchGet(ctx context.Context, tx Tx, collection string, ids []string) (map[string]*Document, error) {
	if len(ids) == 0 {
		return map[string]*Document{}, nil
	}
	if bg, ok := tx.(BatchTxGetter); ok {
		return bg.BatchGet(ctx, collection, ids)
	}
	sorted := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		sorted = append(sorted, id)
	}
	sort.Strings(sorted)
	out := make(map[string]*Document, len(sorted))
	for _, id := range sorted {
		doc, err := tx.Get(ctx, collection, id)
		if err == ErrNotFound {
			continue
		}
		if err != nil {
			return nil, err
		}
		out[id] = doc
	}
	return out, nil
}

// ReadOnlyTxRunner is an optional Store capability for read-only snapshot transactions.
type ReadOnlyTxRunner interface {
	RunReadTx(ctx context.Context, fn func(ctx context.Context, tx Tx) error) error
}

// RunReadOnlyTx executes fn inside a read-only transaction when supported by s, otherwise s.RunTx.
func RunReadOnlyTx(ctx context.Context, s Store, fn func(ctx context.Context, tx Tx) error) error {
	if ro, ok := s.(ReadOnlyTxRunner); ok {
		return ro.RunReadTx(ctx, fn)
	}
	return s.RunTx(ctx, fn)
}

// ChangeEvent records a committed mutation for DynamoDB Streams and Cosmos Change Feed.
type ChangeEvent struct {
	LSN        int64
	ShardID    int
	EventName  string // "INSERT", "MODIFY", "REMOVE"
	Collection string
	DocID      string
	OldFields  map[string]any
	NewFields  map[string]any
	Timestamp  time.Time
}

// Store abstracts transactional KV/document/index/CDC operations across
// MemoryStore (Dockerless local mode), Firestore, Spanner, and Bigtable.
type Store interface {
	// BackendName returns the active storage driver identifier
	// ("memory", "firestore", "spanner", or "bigtable").
	BackendName() string

	// CollectionExists reports whether collection is registered or contains at least
	// one document in the backing store.
	CollectionExists(ctx context.Context, collection string) (bool, error)

	// EnsureCollection idempotently registers collection in the store's metadata
	// without issuing backend DDL.
	EnsureCollection(ctx context.Context, collection string) error

	// DeleteCollection removes all documents in collection along with its registration
	// and buffered change history; it is idempotent when collection does not exist.
	DeleteCollection(ctx context.Context, collection string) error

	// ListCollections returns a lexicographically sorted slice of known or populated
	// collection names.
	ListCollections(ctx context.Context) ([]string, error)

	// Get reads a single document by (collection, id) outside a transaction.
	// Missing or expired documents (ExpireAt <= now) return ErrNotFound.
	Get(ctx context.Context, collection, id string) (*Document, error)

	// BatchGet fetches multiple documents from collection by ids and returns a map
	// keyed by document ID. Missing or expired documents are omitted rather than
	// returning ErrNotFound.
	BatchGet(ctx context.Context, collection string, ids []string) (map[string]*Document, error)

	// Put atomically replaces doc when precond is satisfied, returning
	// ErrAlreadyExists on failed MustNotExist or ErrPreconditionFailed on failed
	// MustExist or ExpectedUpdTime, and returns the committed document snapshot.
	Put(ctx context.Context, doc *Document, precond Precondition) (*Document, error)

	// Delete atomically removes (collection, id) when precond is satisfied and
	// returns the pre-delete document snapshot if one existed (or nil if absent).
	Delete(ctx context.Context, collection, id string, precond Precondition) (*Document, error)

	// ScanRange returns non-expired documents in q.Collection matching q bounds in
	// ascending (or descending when q.Descending is true) document-ID order. When
	// q.Limit > 0, at most q.Limit documents are returned and the boolean indicates
	// whether more matching documents exist.
	ScanRange(ctx context.Context, q KeyRange) ([]*Document, bool, error)

	// RunTx executes fn inside a transaction and commits all staged mutations
	// atomically if fn returns nil, discarding them on error. Callers must ensure fn
	// is retry-safe because Firestore and Spanner may re-invoke fn on contention.
	// Bigtable supports at most one staged mutation per transaction and returns
	// ErrTxUnsupported otherwise.
	RunTx(ctx context.Context, fn func(ctx context.Context, tx Tx) error) error

	// ReadChanges returns committed ChangeEvent records for collection with
	// LSN > afterLSN in ascending LSN order (filtered to shardID when shardID >= 0),
	// capped at limit when limit > 0, along with the last LSN observed (or afterLSN).
	ReadChanges(ctx context.Context, collection string, shardID int, afterLSN int64, limit int) ([]ChangeEvent, int64, error)

	// HealthCheck verifies connectivity and readiness of the backing store or
	// configured emulator.
	HealthCheck(ctx context.Context) error

	// Close releases underlying backend client connections and resources.
	Close() error
}

// MaxResidualScanDocsFromEnv reads BRIDGE_MAX_RESIDUAL_SCAN_DOCS from the environment.
// Unset or empty returns (10000, false); "0" returns (0, true) for unlimited;
// invalid or negative values fall back safely to (10000, false).
func MaxResidualScanDocsFromEnv() (int, bool) {
	raw, ok := os.LookupEnv(bridgecore.EnvMaxResidualScanDocs)
	if !ok || strings.TrimSpace(raw) == "" {
		return bridgecore.DefaultMaxResidualScanDocs, false
	}
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n < 0 {
		return bridgecore.DefaultMaxResidualScanDocs, false
	}
	if n == 0 {
		return 0, true
	}
	return n, false
}

// QueryFallback executes q via s.(QueryStore) when supported; otherwise it
// falls back to ScanRange + Go-side filter/sort/limit evaluation while enforcing
// MaxScanDocs.
func QueryFallback(ctx context.Context, s Store, q StructuredQuery) ([]*Document, bool, error) {
	q = normalizeStructuredQuery(q)
	if qs, ok := s.(QueryStore); ok {
		return qs.Query(ctx, q)
	}

	kr := q.KeyRange
	effLimit := q.Limit
	if effLimit == 0 && kr.Limit > 0 && len(q.Filters) == 0 && len(q.OrderBy) == 0 {
		effLimit = kr.Limit
	}

	if len(q.Filters) == 0 && len(q.OrderBy) == 0 && effLimit > 0 {
		unbounded := isUnboundedKeyRange(kr)
		if q.MaxScanDocs > 0 && unbounded && effLimit > q.MaxScanDocs {
			kr.Limit = q.MaxScanDocs
		} else {
			kr.Limit = effLimit
		}
		docs, hasMore, err := s.ScanRange(ctx, kr)
		if err != nil {
			return nil, false, err
		}
		scanned := len(docs)
		if hasMore {
			scanned++
		}
		if q.MaxScanDocs > 0 && unbounded && (effLimit == 0 || effLimit > q.MaxScanDocs) && scanned > q.MaxScanDocs {
			notifyQueryObserver(ctx, QueryStats{
				Mode:           "residual_scan",
				ScannedDocs:    scanned,
				FallbackReason: "scan_limit_exceeded",
			})
			return nil, false, ErrScanLimitExceeded
		}
		notifyQueryObserver(ctx, QueryStats{
			Mode:           "residual_scan",
			ScannedDocs:    scanned,
			FallbackReason: "no_query_store",
		})
		return docs, hasMore, nil
	}

	if q.MaxScanDocs > 0 && (kr.Limit == 0 || kr.Limit > q.MaxScanDocs) {
		kr.Limit = q.MaxScanDocs
	}
	docs, hasMoreScan, err := s.ScanRange(ctx, kr)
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
			FallbackReason: "scan_limit_exceeded",
		})
		return nil, false, ErrScanLimitExceeded
	}

	matched := make([]*Document, 0, len(docs))
	for _, d := range docs {
		if evalFieldFilters(d, q.Filters) {
			matched = append(matched, d)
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
		FallbackReason: "no_query_store",
	})
	return matched, hasMore, nil
}

func normalizeStructuredQuery(q StructuredQuery) StructuredQuery {
	if q.Collection == "" && q.KeyRange.Collection != "" {
		q.Collection = q.KeyRange.Collection
	} else if q.KeyRange.Collection == "" && q.Collection != "" {
		q.KeyRange.Collection = q.Collection
	}
	return q
}

func isUnboundedKeyRange(q KeyRange) bool {
	return q.PrefixID == "" &&
		q.StartAt == "" &&
		q.AfterID == "" &&
		q.StartAfter == "" &&
		q.EndAt == "" &&
		q.EndBefore == ""
}

func matchesKeyRange(id string, q KeyRange) bool {
	if q.PrefixID != "" && !strings.HasPrefix(id, q.PrefixID) {
		return false
	}
	if q.StartAt != "" && id < q.StartAt {
		return false
	}
	if q.AfterID != "" && id <= q.AfterID {
		return false
	}
	if q.EndAt != "" && id > q.EndAt {
		return false
	}
	if q.EndBefore != "" && id >= q.EndBefore {
		return false
	}
	if q.StartAfter != "" {
		if q.Descending {
			if id >= q.StartAfter {
				return false
			}
		} else if id <= q.StartAfter {
			return false
		}
	}
	return true
}

func lookupFieldPath(fields map[string]any, path string) (any, bool) {
	if fields == nil || path == "" {
		return nil, false
	}
	parts := strings.Split(path, ".")
	var cur any = fields
	for _, part := range parts {
		m, ok := cur.(map[string]any)
		if !ok || m == nil {
			return nil, false
		}
		val, exists := m[part]
		if !exists {
			return nil, false
		}
		cur = val
	}
	return cur, true
}

func evalFieldFilters(doc *Document, filters []FieldFilter) bool {
	if doc == nil {
		return false
	}
	for _, f := range filters {
		if !evalFieldFilter(doc, f) {
			return false
		}
	}
	return true
}

func evalFieldFilter(doc *Document, f FieldFilter) bool {
	if doc == nil {
		return false
	}
	actual, ok := lookupFieldPath(doc.Fields, f.Path)
	if !ok {
		return false
	}

	switch f.Op {
	case FilterOpEq:
		return queryValuesEqual(actual, f.Value)
	case FilterOpNe:
		return !queryValuesEqual(actual, f.Value)
	case FilterOpLt, FilterOpLe, FilterOpGt, FilterOpGe:
		if actual == nil || f.Value == nil {
			return false
		}
		cmp, comparable := compareQueryValues(actual, f.Value)
		if !comparable {
			return false
		}
		switch f.Op {
		case FilterOpLt:
			return cmp < 0
		case FilterOpLe:
			return cmp <= 0
		case FilterOpGt:
			return cmp > 0
		case FilterOpGe:
			return cmp >= 0
		}
	case FilterOpIn:
		items, ok := toAnySlice(f.Value)
		if !ok {
			return false
		}
		for _, item := range items {
			if queryValuesEqual(actual, item) {
				return true
			}
		}
		return false
	case FilterOpArrayContains:
		items, ok := toAnySlice(actual)
		if !ok {
			return false
		}
		for _, item := range items {
			if queryValuesEqual(item, f.Value) {
				return true
			}
		}
		return false
	case FilterOpPrefix:
		as, okA := actual.(string)
		ps, okP := f.Value.(string)
		if !okA || !okP {
			return false
		}
		return strings.HasPrefix(as, ps)
	}
	return false
}

func toAnySlice(v any) ([]any, bool) {
	if v == nil {
		return nil, false
	}
	switch tv := v.(type) {
	case []any:
		return tv, true
	case []string:
		out := make([]any, len(tv))
		for i, x := range tv {
			out[i] = x
		}
		return out, true
	case []int:
		out := make([]any, len(tv))
		for i, x := range tv {
			out[i] = x
		}
		return out, true
	case []int64:
		out := make([]any, len(tv))
		for i, x := range tv {
			out[i] = x
		}
		return out, true
	case []float64:
		out := make([]any, len(tv))
		for i, x := range tv {
			out[i] = x
		}
		return out, true
	case []bool:
		out := make([]any, len(tv))
		for i, x := range tv {
			out[i] = x
		}
		return out, true
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Slice {
		return nil, false
	}
	n := rv.Len()
	out := make([]any, n)
	for i := 0; i < n; i++ {
		out[i] = rv.Index(i).Interface()
	}
	return out, true
}

func queryValuesEqual(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	cmp, comparable := compareQueryValues(a, b)
	if comparable {
		return cmp == 0
	}
	return reflect.DeepEqual(a, b)
}

func toSignedInt64(v any) (int64, bool) {
	switch tv := v.(type) {
	case int:
		return int64(tv), true
	case int8:
		return int64(tv), true
	case int16:
		return int64(tv), true
	case int32:
		return int64(tv), true
	case int64:
		return tv, true
	case uint:
		if uint64(tv) <= math.MaxInt64 {
			return int64(tv), true
		}
	case uint8:
		return int64(tv), true
	case uint16:
		return int64(tv), true
	case uint32:
		return int64(tv), true
	case uint64:
		if tv <= math.MaxInt64 {
			return int64(tv), true
		}
	}
	return 0, false
}

func toFloat64(v any) (float64, bool) {
	switch tv := v.(type) {
	case int:
		return float64(tv), true
	case int8:
		return float64(tv), true
	case int16:
		return float64(tv), true
	case int32:
		return float64(tv), true
	case int64:
		return float64(tv), true
	case uint:
		return float64(tv), true
	case uint8:
		return float64(tv), true
	case uint16:
		return float64(tv), true
	case uint32:
		return float64(tv), true
	case uint64:
		return float64(tv), true
	case float32:
		return float64(tv), true
	case float64:
		return tv, true
	case json.Number:
		f, err := tv.Float64()
		return f, err == nil
	}
	return 0, false
}

func compareQueryValues(a, b any) (int, bool) {
	if a == nil && b == nil {
		return 0, true
	}
	if a == nil || b == nil {
		return 0, false
	}

	if ia, okA := toSignedInt64(a); okA {
		if ib, okB := toSignedInt64(b); okB {
			if ia < ib {
				return -1, true
			}
			if ia > ib {
				return 1, true
			}
			return 0, true
		}
	}

	if fa, okA := toFloat64(a); okA {
		if fb, okB := toFloat64(b); okB {
			if math.IsNaN(fa) || math.IsNaN(fb) {
				return 0, false
			}
			if fa < fb {
				return -1, true
			}
			if fa > fb {
				return 1, true
			}
			return 0, true
		}
	}

	switch va := a.(type) {
	case string:
		if vb, ok := b.(string); ok {
			return strings.Compare(va, vb), true
		}
	case bool:
		if vb, ok := b.(bool); ok {
			if va == vb {
				return 0, true
			}
			if !va && vb {
				return -1, true
			}
			return 1, true
		}
	case time.Time:
		if vb, ok := b.(time.Time); ok {
			if va.Before(vb) {
				return -1, true
			}
			if va.After(vb) {
				return 1, true
			}
			return 0, true
		}
	case []byte:
		if vb, ok := b.([]byte); ok {
			return bytes.Compare(va, vb), true
		}
	}
	return 0, false
}

func valueTypeRank(v any) int {
	if v == nil {
		return 0
	}
	switch v.(type) {
	case bool:
		return 1
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, json.Number:
		return 2
	case time.Time:
		return 3
	case string:
		return 4
	case []byte:
		return 5
	default:
		return 6
	}
}

func sortDocs(docs []*Document, orderBy []SortClause) {
	if len(orderBy) == 0 || len(docs) <= 1 {
		return
	}
	sort.SliceStable(docs, func(i, j int) bool {
		da, db := docs[i], docs[j]
		for _, clause := range orderBy {
			va, okA := lookupFieldPath(da.Fields, clause.Path)
			vb, okB := lookupFieldPath(db.Fields, clause.Path)
			var cmp int
			switch {
			case !okA && !okB:
				cmp = 0
			case !okA:
				cmp = -1
			case !okB:
				cmp = 1
			default:
				var comparable bool
				cmp, comparable = compareQueryValues(va, vb)
				if !comparable {
					ra, rb := valueTypeRank(va), valueTypeRank(vb)
					if ra < rb {
						cmp = -1
					} else if ra > rb {
						cmp = 1
					}
				}
			}
			if cmp != 0 {
				if clause.Descending {
					return cmp > 0
				}
				return cmp < 0
			}
		}
		return da.ID < db.ID
	})
}
