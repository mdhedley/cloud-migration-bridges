//go:build nosql_multi_backend

package nosqlstore

import (
	"context"
	"fmt"
	"net"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

const spannerDocsTable = "bridge_documents"

// SpannerStore implements Store over Google Cloud Spanner (attaching Layer 3
// RequestOptions.RequestTag on every read/query/commit).
type SpannerStore struct {
	client   *spanner.Client
	emulator string
	mu       sync.RWMutex
	known    map[string]struct{}
	changes  map[string][]ChangeEvent
	lsnSeq   atomic.Int64
}

// SpannerConfig configures SpannerStore.
type SpannerConfig struct {
	ProjectID     string
	InstanceID    string
	DatabaseID    string
	EmulatorHost  string
	ClientOptions []option.ClientOption
}

// NewSpannerStore connects to Cloud Spanner or SPANNER_EMULATOR_HOST.
func NewSpannerStore(ctx context.Context, cfg SpannerConfig) (*SpannerStore, error) {
	proj := strings.TrimSpace(cfg.ProjectID)
	if proj == "" {
		proj = "demo-project"
	}
	inst := strings.TrimSpace(cfg.InstanceID)
	if inst == "" {
		inst = "bridge-instance"
	}
	db := strings.TrimSpace(cfg.DatabaseID)
	if db == "" {
		db = "bridge-db"
	}
	dsn := fmt.Sprintf("projects/%s/instances/%s/databases/%s", proj, inst, db)

	opts := append([]option.ClientOption(nil), cfg.ClientOptions...)
	emulator := strings.TrimSpace(cfg.EmulatorHost)
	if emulator == "" {
		emulator = strings.TrimSpace(os.Getenv(gcpclient.EnvSpannerEmulator))
	}
	if emulator != "" {
		_ = os.Setenv(gcpclient.EnvSpannerEmulator, emulator)
	} else if len(opts) == 0 {
		_, dialOpts, err := defaultSpannerDialOptions()
		if err != nil {
			return nil, err
		}
		opts = append(opts, dialOpts...)
	}

	client, err := spanner.NewClient(ctx, dsn, opts...)
	if err != nil {
		return nil, fmt.Errorf("nosqlstore/spanner: NewClient: %w", err)
	}
	return &SpannerStore{
		client:   client,
		emulator: emulator,
		known:    make(map[string]struct{}),
		changes:  make(map[string][]ChangeEvent),
	}, nil
}

func defaultSpannerDialOptions() (*gcpclient.BearerTokenCredentials, []option.ClientOption, error) {
	creds := gcpclient.NewADCBearerCredentials(gcpclient.ServiceSpanner)
	dialCfg, err := gcpclient.BuildDialConfig(gcpclient.ServiceSpanner, gcpclient.WithPerRPCCredentials(creds))
	if err != nil {
		return nil, nil, err
	}
	opts := make([]option.ClientOption, 0, len(dialCfg.GRPCDialOptions))
	for _, do := range dialCfg.GRPCDialOptions {
		opts = append(opts, option.WithGRPCDialOption(do))
	}
	return creds, opts, nil
}

func (s *SpannerStore) BackendName() string {
	return "spanner"
}

func spannerRequestTag(ctx context.Context) string {
	if attr, ok := audit.AttributionFromContext(ctx); ok && attr.SpannerRequestTag != "" {
		return attr.SpannerRequestTag
	}
	return "bridge=nosqlstore"
}

func (s *SpannerStore) CollectionExists(ctx context.Context, collection string) (bool, error) {
	s.mu.RLock()
	_, ok := s.known[collection]
	s.mu.RUnlock()
	if ok {
		return true, nil
	}
	stmt := spanner.Statement{
		SQL:    fmt.Sprintf("SELECT doc_id FROM %s WHERE collection = @coll LIMIT 1", spannerDocsTable),
		Params: map[string]any{"coll": collection},
	}
	iter := s.client.Single().QueryWithOptions(ctx, stmt, spanner.QueryOptions{
		RequestTag: spannerRequestTag(ctx),
	})
	defer iter.Stop()
	_, err := iter.Next()
	if err == iterator.Done {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	s.mu.Lock()
	s.known[collection] = struct{}{}
	s.mu.Unlock()
	return true, nil
}

func (s *SpannerStore) EnsureCollection(_ context.Context, collection string) error {
	s.mu.Lock()
	s.known[collection] = struct{}{}
	s.mu.Unlock()
	return nil
}

func (s *SpannerStore) DeleteCollection(ctx context.Context, collection string) error {
	_, err := s.client.Apply(ctx, []*spanner.Mutation{
		spanner.Delete(spannerDocsTable, spanner.KeyRange{Start: spanner.Key{collection}, End: spanner.Key{collection}, Kind: spanner.ClosedClosed}),
	}, spanner.TransactionTag(spannerRequestTag(ctx)))
	if err != nil {
		return err
	}
	s.mu.Lock()
	delete(s.known, collection)
	delete(s.changes, collection)
	s.mu.Unlock()
	return nil
}

func (s *SpannerStore) ListCollections(ctx context.Context) ([]string, error) {
	seen := make(map[string]struct{})
	s.mu.RLock()
	for k := range s.known {
		seen[k] = struct{}{}
	}
	s.mu.RUnlock()

	stmt := spanner.Statement{
		SQL: fmt.Sprintf("SELECT DISTINCT collection FROM %s", spannerDocsTable),
	}
	iter := s.client.Single().QueryWithOptions(ctx, stmt, spanner.QueryOptions{
		RequestTag: spannerRequestTag(ctx),
	})
	defer iter.Stop()
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, err
		}
		var coll string
		if err := row.Columns(&coll); err == nil && coll != "" {
			seen[coll] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out, nil
}

func (s *SpannerStore) Get(ctx context.Context, collection, id string) (*Document, error) {
	row, err := s.client.Single().ReadRowWithOptions(
		ctx,
		spannerDocsTable,
		spanner.Key{collection, id},
		[]string{"fields_json", "update_time", "lsn", "expire_at"},
		&spanner.ReadOptions{RequestTag: spannerRequestTag(ctx)},
	)
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound || status.Code(err) == codes.NotFound {
			return nil, ErrNotFound
		}
		return nil, err
	}
	doc, err := spannerRowToDoc(collection, id, row)
	if err != nil {
		return nil, err
	}
	if doc.ExpireAt != nil && !time.Now().UTC().Before(*doc.ExpireAt) {
		return nil, ErrNotFound
	}
	return doc, nil
}

func (s *SpannerStore) BatchGet(ctx context.Context, collection string, ids []string) (map[string]*Document, error) {
	out := make(map[string]*Document, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	keys := make([]spanner.KeySet, len(ids))
	for i, id := range ids {
		keys[i] = spanner.Key{collection, id}
	}
	iter := s.client.Single().ReadWithOptions(
		ctx,
		spannerDocsTable,
		spanner.KeySets(keys...),
		[]string{"doc_id", "fields_json", "update_time", "lsn", "expire_at"},
		&spanner.ReadOptions{RequestTag: spannerRequestTag(ctx)},
	)
	defer iter.Stop()
	now := time.Now().UTC()
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, err
		}
		var docID string
		var fieldsJSON spanner.NullJSON
		var upd time.Time
		var lsn spanner.NullInt64
		var exp spanner.NullTime
		if err := row.Columns(&docID, &fieldsJSON, &upd, &lsn, &exp); err != nil {
			return nil, err
		}
		doc := spannerValsToDoc(collection, docID, fieldsJSON, upd, lsn, exp)
		if doc.ExpireAt != nil && !now.Before(*doc.ExpireAt) {
			continue
		}
		out[docID] = doc
	}
	return out, nil
}

func (s *SpannerStore) Put(ctx context.Context, doc *Document, precond Precondition) (*Document, error) {
	err := s.RunTx(ctx, func(tctx context.Context, tx Tx) error {
		return tx.Set(tctx, doc, precond)
	})
	if err != nil {
		return nil, err
	}
	return s.Get(ctx, doc.Collection, doc.ID)
}

func (s *SpannerStore) Delete(ctx context.Context, collection, id string, precond Precondition) (*Document, error) {
	var prev *Document
	err := s.RunTx(ctx, func(tctx context.Context, tx Tx) error {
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

func appendSpannerKeyRangeClauses(q KeyRange, clauses []string, params map[string]any) []string {
	if q.PrefixID != "" {
		clauses = append(clauses, "STARTS_WITH(doc_id, @prefix)")
		params["prefix"] = q.PrefixID
	}
	if q.StartAt != "" {
		clauses = append(clauses, "doc_id >= @startAt")
		params["startAt"] = q.StartAt
	}
	if q.AfterID != "" {
		clauses = append(clauses, "doc_id > @afterID")
		params["afterID"] = q.AfterID
	}
	if q.StartAfter != "" {
		if q.Descending {
			clauses = append(clauses, "doc_id < @startAfter")
		} else {
			clauses = append(clauses, "doc_id > @startAfter")
		}
		params["startAfter"] = q.StartAfter
	}
	if q.EndAt != "" {
		clauses = append(clauses, "doc_id <= @endAt")
		params["endAt"] = q.EndAt
	}
	if q.EndBefore != "" {
		clauses = append(clauses, "doc_id < @endBefore")
		params["endBefore"] = q.EndBefore
	}
	return clauses
}

func (s *SpannerStore) ScanRange(ctx context.Context, q KeyRange) ([]*Document, bool, error) {
	params := map[string]any{"coll": q.Collection}
	clauses := appendSpannerKeyRangeClauses(q, []string{"collection = @coll"}, params)
	order := "ASC"
	if q.Descending {
		order = "DESC"
	}
	sqlStr := fmt.Sprintf("SELECT doc_id, fields_json, update_time, lsn, expire_at FROM %s WHERE %s ORDER BY doc_id %s",
		spannerDocsTable, strings.Join(clauses, " AND "), order)
	if q.Limit > 0 {
		sqlStr += fmt.Sprintf(" LIMIT %d", q.Limit+1)
	}

	iter := s.client.Single().QueryWithOptions(ctx, spanner.Statement{
		SQL:    sqlStr,
		Params: params,
	}, spanner.QueryOptions{RequestTag: spannerRequestTag(ctx)})
	defer iter.Stop()

	now := time.Now().UTC()
	var out []*Document
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, false, err
		}
		var docID string
		var fieldsJSON spanner.NullJSON
		var upd time.Time
		var lsn spanner.NullInt64
		var exp spanner.NullTime
		if err := row.Columns(&docID, &fieldsJSON, &upd, &lsn, &exp); err != nil {
			return nil, false, err
		}
		doc := spannerValsToDoc(q.Collection, docID, fieldsJSON, upd, lsn, exp)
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

func spannerJSONPath(path string) (string, bool) {
	if path == "" {
		return "", false
	}
	parts := strings.Split(path, ".")
	for _, seg := range parts {
		if len(seg) == 0 {
			return "", false
		}
		for i := 0; i < len(seg); i++ {
			c := seg[i]
			isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
			isDigit := c >= '0' && c <= '9'
			if i == 0 && !isAlpha {
				return "", false
			}
			if !isAlpha && !isDigit {
				return "", false
			}
		}
	}
	return "$." + path, true
}

func allStringSlice(items []any) ([]string, bool) {
	out := make([]string, len(items))
	for i, it := range items {
		s, ok := it.(string)
		if !ok {
			return nil, false
		}
		out[i] = s
	}
	return out, true
}

func allNumericSlice(items []any) ([]float64, bool) {
	out := make([]float64, len(items))
	for i, it := range items {
		f, ok := toFloat64(it)
		if !ok {
			return nil, false
		}
		out[i] = f
	}
	return out, true
}

func (s *SpannerStore) Query(ctx context.Context, q StructuredQuery) ([]*Document, bool, error) {
	q = normalizeStructuredQuery(q)

	if len(q.Filters) == 0 && len(q.OrderBy) == 0 {
		effLimit := q.Limit
		if effLimit == 0 {
			effLimit = q.KeyRange.Limit
		}
		unbounded := isUnboundedKeyRange(q.KeyRange)
		if unbounded && effLimit == 0 && q.MaxScanDocs > 0 {
			kr := q.KeyRange
			kr.Limit = q.MaxScanDocs
			docs, hasMore, err := s.ScanRange(ctx, kr)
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
		docs, hasMore, err := s.ScanRange(ctx, kr)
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

	params := map[string]any{"coll": q.Collection}
	clauses := appendSpannerKeyRangeClauses(q.KeyRange, []string{"collection = @coll"}, params)
	var residualFilters []FieldFilter
	paramIdx := 0
	nextParam := func(val any) string {
		name := fmt.Sprintf("p%d", paramIdx)
		paramIdx++
		params[name] = val
		return "@" + name
	}

	for _, ff := range q.Filters {
		jpath, ok := spannerJSONPath(ff.Path)
		if !ok {
			residualFilters = append(residualFilters, ff)
			continue
		}
		switch ff.Op {
		case FilterOpEq:
			switch v := ff.Value.(type) {
			case string:
				p := nextParam(v)
				clauses = append(clauses, fmt.Sprintf("JSON_VALUE(fields_json, '%s') = %s", jpath, p))
			case bool:
				p := nextParam(v)
				clauses = append(clauses, fmt.Sprintf("SAFE_CAST(JSON_VALUE(fields_json, '%s') AS BOOL) = %s", jpath, p))
			default:
				if f, ok := toFloat64(ff.Value); ok {
					p := nextParam(f)
					clauses = append(clauses, fmt.Sprintf("SAFE_CAST(JSON_VALUE(fields_json, '%s') AS FLOAT64) = %s", jpath, p))
					if _, isInt := toSignedInt64(ff.Value); isInt {
						residualFilters = append(residualFilters, ff)
					}
				} else {
					residualFilters = append(residualFilters, ff)
				}
			}
		case FilterOpNe:
			clauses = append(clauses, fmt.Sprintf("JSON_QUERY(fields_json, '%s') IS NOT NULL", jpath))
			residualFilters = append(residualFilters, ff)
		case FilterOpLt, FilterOpLe, FilterOpGt, FilterOpGe:
			sqlOp := string(ff.Op)
			switch v := ff.Value.(type) {
			case string:
				p := nextParam(v)
				clauses = append(clauses, fmt.Sprintf("JSON_VALUE(fields_json, '%s') %s %s", jpath, sqlOp, p))
			default:
				if f, ok := toFloat64(ff.Value); ok {
					p := nextParam(f)
					numSQLOp := sqlOp
					if _, isInt := toSignedInt64(ff.Value); isInt {
						switch ff.Op {
						case FilterOpGt, FilterOpGe:
							numSQLOp = ">="
						case FilterOpLt, FilterOpLe:
							numSQLOp = "<="
						}
						residualFilters = append(residualFilters, ff)
					}
					clauses = append(clauses, fmt.Sprintf("SAFE_CAST(JSON_VALUE(fields_json, '%s') AS FLOAT64) %s %s", jpath, numSQLOp, p))
				} else {
					residualFilters = append(residualFilters, ff)
				}
			}
		case FilterOpPrefix:
			if s, ok := ff.Value.(string); ok {
				p := nextParam(s)
				clauses = append(clauses, fmt.Sprintf("STARTS_WITH(JSON_VALUE(fields_json, '%s'), %s)", jpath, p))
			} else {
				residualFilters = append(residualFilters, ff)
			}
		case FilterOpIn:
			items, ok := toAnySlice(ff.Value)
			if !ok {
				residualFilters = append(residualFilters, ff)
				continue
			}
			if len(items) == 0 {
				notifyQueryObserver(ctx, QueryStats{Mode: "pushdown", ScannedDocs: 0})
				return nil, false, nil
			}
			if strs, ok := allStringSlice(items); ok {
				p := nextParam(strs)
				clauses = append(clauses, fmt.Sprintf("JSON_VALUE(fields_json, '%s') IN UNNEST(%s)", jpath, p))
			} else if nums, ok := allNumericSlice(items); ok {
				p := nextParam(nums)
				clauses = append(clauses, fmt.Sprintf("SAFE_CAST(JSON_VALUE(fields_json, '%s') AS FLOAT64) IN UNNEST(%s)", jpath, p))
				for _, it := range items {
					if _, isInt := toSignedInt64(it); isInt {
						residualFilters = append(residualFilters, ff)
						break
					}
				}
			} else {
				residualFilters = append(residualFilters, ff)
			}
		case FilterOpArrayContains:
			switch v := ff.Value.(type) {
			case string:
				p := nextParam(v)
				clauses = append(clauses, fmt.Sprintf("EXISTS(SELECT 1 FROM UNNEST(JSON_QUERY_ARRAY(fields_json, '%s')) AS el WHERE JSON_VALUE(el, '$') = %s)", jpath, p))
				residualFilters = append(residualFilters, ff)
			default:
				if f, ok := toFloat64(ff.Value); ok {
					p := nextParam(f)
					clauses = append(clauses, fmt.Sprintf("EXISTS(SELECT 1 FROM UNNEST(JSON_QUERY_ARRAY(fields_json, '%s')) AS el WHERE SAFE_CAST(JSON_VALUE(el, '$') AS FLOAT64) = %s)", jpath, p))
				} else {
					clauses = append(clauses, fmt.Sprintf("JSON_QUERY(fields_json, '%s') IS NOT NULL", jpath))
				}
				residualFilters = append(residualFilters, ff)
			}
		default:
			residualFilters = append(residualFilters, ff)
		}
	}

	order := "ASC"
	if q.KeyRange.Descending {
		order = "DESC"
	}
	sqlStr := fmt.Sprintf("SELECT doc_id, fields_json, update_time, lsn, expire_at FROM %s WHERE %s ORDER BY doc_id %s",
		spannerDocsTable, strings.Join(clauses, " AND "), order)

	canPushLimit := len(residualFilters) == 0 && len(q.OrderBy) == 0 && q.Limit > 0
	if canPushLimit {
		sqlStr += fmt.Sprintf(" LIMIT %d", q.Limit+1)
	} else if q.MaxScanDocs > 0 && len(residualFilters) > 0 {
		sqlStr += fmt.Sprintf(" LIMIT %d", q.MaxScanDocs+1)
	}

	iter := s.client.Single().QueryWithOptions(ctx, spanner.Statement{
		SQL:    sqlStr,
		Params: params,
	}, spanner.QueryOptions{RequestTag: spannerRequestTag(ctx)})
	defer iter.Stop()

	now := time.Now().UTC()
	var out []*Document
	rowsRead := 0
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, false, err
		}
		rowsRead++
		if q.MaxScanDocs > 0 && len(residualFilters) > 0 && rowsRead > q.MaxScanDocs {
			notifyQueryObserver(ctx, QueryStats{
				Mode:           "residual_scan",
				ScannedDocs:    rowsRead,
				FallbackReason: "scan_limit_exceeded",
			})
			return nil, false, ErrScanLimitExceeded
		}
		var docID string
		var fieldsJSON spanner.NullJSON
		var upd time.Time
		var lsn spanner.NullInt64
		var exp spanner.NullTime
		if err := row.Columns(&docID, &fieldsJSON, &upd, &lsn, &exp); err != nil {
			return nil, false, err
		}
		doc := spannerValsToDoc(q.Collection, docID, fieldsJSON, upd, lsn, exp)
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

	sortDocs(out, q.OrderBy)
	hasMore := false
	if q.Limit > 0 && len(out) > q.Limit {
		hasMore = true
		out = out[:q.Limit]
	}

	mode := "pushdown"
	reason := ""
	if len(residualFilters) > 0 {
		mode = "residual_scan"
		reason = "unsupported_expr"
	}
	notifyQueryObserver(ctx, QueryStats{
		Mode:           mode,
		ScannedDocs:    rowsRead,
		FallbackReason: reason,
	})
	return out, hasMore, nil
}

var _ QueryStore = (*SpannerStore)(nil)

func (s *SpannerStore) RunTx(ctx context.Context, fn func(ctx context.Context, tx Tx) error) error {
	var pending []ChangeEvent
	_, err := s.client.ReadWriteTransactionWithOptions(ctx, func(tctx context.Context, stx *spanner.ReadWriteTransaction) error {
		pending = pending[:0]
		wrapper := &spannerTx{
			store:   s,
			stx:     stx,
			staged:  make(map[string]map[string]*memStagedWrite),
			pending: &pending,
		}
		if err := fn(tctx, wrapper); err != nil {
			return err
		}
		return wrapper.flush(tctx)
	}, spanner.TransactionOptions{TransactionTag: spannerRequestTag(ctx)})
	if err != nil {
		return err
	}
	if len(pending) > 0 {
		s.mu.Lock()
		for i := range pending {
			pending[i].LSN = s.lsnSeq.Add(1)
			col := pending[i].Collection
			s.known[col] = struct{}{}
			s.changes[col] = appendChangeBounded(s.changes[col], pending[i])
		}
		s.mu.Unlock()
	}
	return nil
}

func (s *SpannerStore) ReadChanges(_ context.Context, collection string, shardID int, afterLSN int64, limit int) ([]ChangeEvent, int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	list := s.changes[collection]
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

func (s *SpannerStore) HealthCheck(ctx context.Context) error {
	if s.emulator != "" {
		d := net.Dialer{Timeout: 250 * time.Millisecond}
		conn, err := d.DialContext(ctx, "tcp", s.emulator)
		if err != nil {
			return fmt.Errorf("spanner emulator unreachable: %w", err)
		}
		_ = conn.Close()
		return nil
	}
	checkCtx, cancel := context.WithTimeout(ctx, defaultLiveHealthCheckTimeout)
	defer cancel()
	iter := s.client.Single().Query(checkCtx, spanner.Statement{SQL: "SELECT 1"})
	defer iter.Stop()
	_, err := iter.Next()
	return err
}

func (s *SpannerStore) Close() error {
	s.client.Close()
	return nil
}

type spannerTx struct {
	store   *SpannerStore
	stx     *spanner.ReadWriteTransaction
	staged  map[string]map[string]*memStagedWrite
	ops     []memOrderedOp
	prevs   map[string]*Document
	absent  map[string]struct{}
	pending *[]ChangeEvent
}

func (t *spannerTx) key(c, id string) string { return c + "\x00" + id }

func (t *spannerTx) Get(ctx context.Context, collection, id string) (*Document, error) {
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
	row, err := t.stx.ReadRowWithOptions(
		ctx,
		spannerDocsTable,
		spanner.Key{collection, id},
		[]string{"fields_json", "update_time", "lsn", "expire_at"},
		&spanner.ReadOptions{RequestTag: spannerRequestTag(ctx)},
	)
	if err != nil {
		if spanner.ErrCode(err) == codes.NotFound || status.Code(err) == codes.NotFound {
			if t.absent == nil {
				t.absent = make(map[string]struct{})
			}
			t.absent[key] = struct{}{}
			return nil, ErrNotFound
		}
		return nil, err
	}
	doc, err := spannerRowToDoc(collection, id, row)
	if err != nil {
		return nil, err
	}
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

func (t *spannerTx) checkPrecond(ctx context.Context, collection, id string, precond Precondition) error {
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

func (t *spannerTx) Set(ctx context.Context, doc *Document, precond Precondition) error {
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
	t.ops = append(t.ops, memOrderedOp{collection: cp.Collection, id: cp.ID, doc: cp})
	return nil
}

func (t *spannerTx) Delete(ctx context.Context, collection, id string, precond Precondition) error {
	if err := t.checkPrecond(ctx, collection, id, precond); err != nil {
		return err
	}
	cols, ok := t.staged[collection]
	if !ok {
		cols = make(map[string]*memStagedWrite)
		t.staged[collection] = cols
	}
	cols[id] = &memStagedWrite{deleted: true}
	t.ops = append(t.ops, memOrderedOp{collection: collection, id: id, deleted: true})
	return nil
}

func (t *spannerTx) ScanRange(ctx context.Context, q KeyRange) ([]*Document, bool, error) {
	params := map[string]any{"coll": q.Collection}
	clauses := appendSpannerKeyRangeClauses(q, []string{"collection = @coll"}, params)
	order := "ASC"
	if q.Descending {
		order = "DESC"
	}
	sqlStr := fmt.Sprintf("SELECT doc_id, fields_json, update_time, lsn, expire_at FROM %s WHERE %s ORDER BY doc_id %s",
		spannerDocsTable, strings.Join(clauses, " AND "), order)
	stagedCol := t.staged[q.Collection]
	if q.Limit > 0 && len(stagedCol) == 0 {
		sqlStr += fmt.Sprintf(" LIMIT %d", q.Limit+1)
	}
	iter := t.stx.QueryWithOptions(ctx, spanner.Statement{
		SQL:    sqlStr,
		Params: params,
	}, spanner.QueryOptions{RequestTag: spannerRequestTag(ctx)})
	defer iter.Stop()

	now := time.Now().UTC()
	var base []*Document
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, false, err
		}
		var docID string
		var fieldsJSON spanner.NullJSON
		var upd time.Time
		var lsn spanner.NullInt64
		var exp spanner.NullTime
		if err := row.Columns(&docID, &fieldsJSON, &upd, &lsn, &exp); err != nil {
			return nil, false, err
		}
		doc := spannerValsToDoc(q.Collection, docID, fieldsJSON, upd, lsn, exp)
		if doc.ExpireAt != nil && !now.Before(*doc.ExpireAt) {
			continue
		}
		if t.prevs == nil {
			t.prevs = make(map[string]*Document)
		}
		if _, seen := t.prevs[t.key(q.Collection, docID)]; !seen {
			t.prevs[t.key(q.Collection, docID)] = cloneDocument(doc)
		}
		base = append(base, doc)
	}
	out, hasMore := applyStagedScanOverlay(base, stagedCol, q, now)
	return out, hasMore, nil
}

func (t *spannerTx) flush(_ context.Context) error {
	now := time.Now().UTC()
	var muts []*spanner.Mutation
	for _, op := range t.ops {
		var prev *Document
		if t.prevs != nil {
			prev = t.prevs[t.key(op.collection, op.id)]
		}
		if op.deleted {
			muts = append(muts, spanner.Delete(spannerDocsTable, spanner.Key{op.collection, op.id}))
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
			rawJSON, err := encodeStoreFieldsJSON(op.doc.Fields)
			if err != nil {
				return err
			}
			var nj spanner.NullJSON
			if err := nj.UnmarshalJSON(rawJSON); err != nil {
				return err
			}
			var exp spanner.NullTime
			if op.doc.ExpireAt != nil {
				exp = spanner.NullTime{Time: *op.doc.ExpireAt, Valid: true}
			}
			muts = append(muts, spanner.InsertOrUpdate(
				spannerDocsTable,
				[]string{"collection", "doc_id", "fields_json", "update_time", "lsn", "expire_at"},
				[]any{op.collection, op.id, nj, spanner.CommitTimestamp, t.store.lsnSeq.Add(1), exp},
			))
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
	if len(muts) > 0 {
		return t.stx.BufferWrite(muts)
	}
	return nil
}

func spannerRowToDoc(collection, id string, row *spanner.Row) (*Document, error) {
	var fieldsJSON spanner.NullJSON
	var upd time.Time
	var lsn spanner.NullInt64
	var exp spanner.NullTime
	if err := row.Columns(&fieldsJSON, &upd, &lsn, &exp); err != nil {
		return nil, err
	}
	return spannerValsToDoc(collection, id, fieldsJSON, upd, lsn, exp), nil
}

func spannerValsToDoc(collection, id string, fieldsJSON spanner.NullJSON, upd time.Time, lsn spanner.NullInt64, exp spanner.NullTime) *Document {
	fields := make(map[string]any)
	if fieldsJSON.Valid {
		if m, ok := fieldsJSON.Value.(map[string]any); ok {
			fields = restoreStoreFieldsMap(m)
		}
	}
	var expPtr *time.Time
	if exp.Valid {
		t := exp.Time.UTC()
		expPtr = &t
	}
	return &Document{
		Collection: collection,
		ID:         id,
		Fields:     fields,
		UpdateTime: upd.UTC(),
		LSN:        lsn.Int64,
		ExpireAt:   expPtr,
	}
}
