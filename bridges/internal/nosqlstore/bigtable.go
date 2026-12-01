//go:build nosql_multi_backend

package nosqlstore

import (
	"context"
	"fmt"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cloud.google.com/go/bigtable"
	"google.golang.org/api/option"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

const (
	bigtableDefaultFamily = "d"
	bigtableDocCol        = "doc"
	bigtableMetaCol       = "meta"
	bigtableUpdCol        = "upd"
	bigtableExpCol        = "exp"
)

// BigtableStore implements Store over Cloud Bigtable using <collection>\x00<id>
// row keys, CheckAndMutateRow for single-row conditions, and explicit
// ErrTxUnsupported for multi-row transactions.
type BigtableStore struct {
	client   *bigtable.Client
	table    *bigtable.Table
	emulator string

	mu      sync.RWMutex
	known   map[string]struct{}
	changes map[string][]ChangeEvent
	lsnSeq  atomic.Int64
}

// BigtableConfig configures BigtableStore.
type BigtableConfig struct {
	ProjectID     string
	InstanceID    string
	TableName     string
	EmulatorHost  string
	ClientOptions []option.ClientOption
}

// NewBigtableStore connects to Cloud Bigtable or BIGTABLE_EMULATOR_HOST.
func NewBigtableStore(ctx context.Context, cfg BigtableConfig) (*BigtableStore, error) {
	proj := strings.TrimSpace(cfg.ProjectID)
	if proj == "" {
		proj = "demo-project"
	}
	inst := strings.TrimSpace(cfg.InstanceID)
	if inst == "" {
		inst = "bridge-instance"
	}
	tblName := strings.TrimSpace(cfg.TableName)
	if tblName == "" {
		tblName = "bridge_kv"
	}

	opts := append([]option.ClientOption(nil), cfg.ClientOptions...)
	emulator := strings.TrimSpace(cfg.EmulatorHost)
	if emulator == "" {
		emulator = strings.TrimSpace(os.Getenv(gcpclient.EnvBigtableEmulator))
	}
	if emulator != "" {
		_ = os.Setenv(gcpclient.EnvBigtableEmulator, emulator)
	} else if len(opts) == 0 {
		_, dialOpts, err := defaultBigtableDialOptions()
		if err != nil {
			return nil, err
		}
		opts = append(opts, dialOpts...)
	}

	client, err := bigtable.NewClient(ctx, proj, inst, opts...)
	if err != nil {
		return nil, fmt.Errorf("nosqlstore/bigtable: NewClient: %w", err)
	}
	return &BigtableStore{
		client:   client,
		table:    client.Open(tblName),
		emulator: emulator,
		known:    make(map[string]struct{}),
		changes:  make(map[string][]ChangeEvent),
	}, nil
}

func defaultBigtableDialOptions() (*gcpclient.BearerTokenCredentials, []option.ClientOption, error) {
	creds := gcpclient.NewADCBearerCredentials(gcpclient.ServiceBigtable)
	dialCfg, err := gcpclient.BuildDialConfig(gcpclient.ServiceBigtable, gcpclient.WithPerRPCCredentials(creds))
	if err != nil {
		return nil, nil, err
	}
	opts := make([]option.ClientOption, 0, len(dialCfg.GRPCDialOptions))
	for _, do := range dialCfg.GRPCDialOptions {
		opts = append(opts, option.WithGRPCDialOption(do))
	}
	return creds, opts, nil
}

func (b *BigtableStore) BackendName() string {
	return "bigtable"
}

func btRowKey(collection, id string) string {
	return collection + "\x00" + id
}

func (b *BigtableStore) CollectionExists(ctx context.Context, collection string) (bool, error) {
	b.mu.RLock()
	_, ok := b.known[collection]
	b.mu.RUnlock()
	if ok {
		return true, nil
	}
	found := false
	err := b.table.ReadRows(ctx, bigtable.PrefixRange(collection+"\x00"), func(_ bigtable.Row) bool {
		found = true
		return false
	}, bigtable.LimitRows(1))
	if err != nil {
		return false, err
	}
	if found {
		b.mu.Lock()
		b.known[collection] = struct{}{}
		b.mu.Unlock()
	}
	return found, nil
}

func (b *BigtableStore) EnsureCollection(_ context.Context, collection string) error {
	b.mu.Lock()
	b.known[collection] = struct{}{}
	b.mu.Unlock()
	return nil
}

func (b *BigtableStore) DeleteCollection(ctx context.Context, collection string) error {
	var keys []string
	if err := b.table.ReadRows(ctx, bigtable.PrefixRange(collection+"\x00"), func(row bigtable.Row) bool {
		keys = append(keys, row.Key())
		return true
	}); err != nil {
		return err
	}
	if len(keys) > 0 {
		muts := make([]*bigtable.Mutation, len(keys))
		for i := range keys {
			m := bigtable.NewMutation()
			m.DeleteRow()
			muts[i] = m
		}
		if _, err := b.table.ApplyBulk(ctx, keys, muts); err != nil {
			return err
		}
	}
	b.mu.Lock()
	delete(b.known, collection)
	delete(b.changes, collection)
	b.mu.Unlock()
	return nil
}

func (b *BigtableStore) ListCollections(_ context.Context) ([]string, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]string, 0, len(b.known))
	for k := range b.known {
		out = append(out, k)
	}
	sort.Strings(out)
	return out, nil
}

func (b *BigtableStore) Get(ctx context.Context, collection, id string) (*Document, error) {
	row, err := b.table.ReadRow(ctx, btRowKey(collection, id))
	if err != nil {
		return nil, err
	}
	if len(row) == 0 {
		return nil, ErrNotFound
	}
	doc, err := btRowToDoc(collection, id, row)
	if err != nil {
		return nil, err
	}
	if doc.ExpireAt != nil && !time.Now().UTC().Before(*doc.ExpireAt) {
		return nil, ErrNotFound
	}
	return doc, nil
}

func (b *BigtableStore) BatchGet(ctx context.Context, collection string, ids []string) (map[string]*Document, error) {
	out := make(map[string]*Document, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rowList := make(bigtable.RowList, len(ids))
	for i, id := range ids {
		rowList[i] = btRowKey(collection, id)
	}
	now := time.Now().UTC()
	err := b.table.ReadRows(ctx, rowList, func(row bigtable.Row) bool {
		id := strings.TrimPrefix(row.Key(), collection+"\x00")
		doc, derr := btRowToDoc(collection, id, row)
		if derr == nil && (doc.ExpireAt == nil || now.Before(*doc.ExpireAt)) {
			out[id] = doc
		}
		return true
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (b *BigtableStore) Put(ctx context.Context, doc *Document, precond Precondition) (*Document, error) {
	now := time.Now().UTC()
	rawJSON, err := encodeStoreFieldsJSON(doc.Fields)
	if err != nil {
		return nil, err
	}
	mut := bigtable.NewMutation()
	mut.Set(bigtableDefaultFamily, bigtableDocCol, bigtable.Timestamp(now.UnixMicro()), rawJSON)
	mut.Set(bigtableDefaultFamily, bigtableUpdCol, bigtable.Timestamp(now.UnixMicro()), []byte(strconv.FormatInt(now.UnixNano(), 10)))
	if doc.ExpireAt != nil {
		mut.Set(bigtableDefaultFamily, bigtableExpCol, bigtable.Timestamp(now.UnixMicro()), []byte(strconv.FormatInt(doc.ExpireAt.UnixNano(), 10)))
	} else {
		mut.DeleteCellsInColumn(bigtableDefaultFamily, bigtableExpCol)
	}

	rk := btRowKey(doc.Collection, doc.ID)
	if precond.MustNotExist || precond.MustExist || precond.ExpectedUpdTime != nil {
		var filter bigtable.Filter
		if precond.ExpectedUpdTime != nil {
			filter = bigtable.ChainFilters(
				bigtable.FamilyFilter(bigtableDefaultFamily),
				bigtable.ColumnFilter(bigtableUpdCol),
				bigtable.ValueFilter(strconv.FormatInt(precond.ExpectedUpdTime.UnixNano(), 10)),
			)
		} else {
			filter = bigtable.ChainFilters(
				bigtable.FamilyFilter(bigtableDefaultFamily),
				bigtable.ColumnFilter(bigtableDocCol),
			)
		}
		var trueMut, falseMut *bigtable.Mutation
		if precond.MustNotExist {
			falseMut = mut
		} else {
			trueMut = mut
		}
		condMut := bigtable.NewCondMutation(filter, trueMut, falseMut)
		var matched bool
		if err := b.table.Apply(ctx, rk, condMut, bigtable.GetCondMutationResult(&matched)); err != nil {
			return nil, err
		}
		if precond.MustNotExist && matched {
			return nil, ErrAlreadyExists
		}
		if !precond.MustNotExist && !matched {
			return nil, ErrPreconditionFailed
		}
	} else {
		if err := b.table.Apply(ctx, rk, mut); err != nil {
			return nil, err
		}
	}

	b.recordChange(doc.Collection, doc.ID, "MODIFY", nil, doc.Fields, now)
	cp := cloneDocument(doc)
	cp.UpdateTime = now
	return cp, nil
}

func (b *BigtableStore) Delete(ctx context.Context, collection, id string, precond Precondition) (*Document, error) {
	prev, _ := b.Get(ctx, collection, id)
	mut := bigtable.NewMutation()
	mut.DeleteRow()
	rk := btRowKey(collection, id)
	if precond.MustExist || precond.ExpectedUpdTime != nil {
		filter := bigtable.ChainFilters(
			bigtable.FamilyFilter(bigtableDefaultFamily),
			bigtable.ColumnFilter(bigtableDocCol),
		)
		condMut := bigtable.NewCondMutation(filter, mut, nil)
		var matched bool
		if err := b.table.Apply(ctx, rk, condMut, bigtable.GetCondMutationResult(&matched)); err != nil {
			return nil, err
		}
		if !matched {
			return nil, ErrPreconditionFailed
		}
	} else {
		if err := b.table.Apply(ctx, rk, mut); err != nil {
			return nil, err
		}
	}
	if prev != nil {
		b.recordChange(collection, id, "REMOVE", prev.Fields, nil, time.Now().UTC())
	}
	return prev, nil
}

func btPrefixSuccessor(prefix string) string {
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xff {
			b[i]++
			return string(b[:i+1])
		}
	}
	return ""
}

func bigtableRowRange(q KeyRange) (bigtable.RowRange, bool) {
	prefix := q.Collection + "\x00" + q.PrefixID
	startKey := prefix
	startInc := true

	raiseStart := func(key string, inc bool) {
		if key > startKey || (key == startKey && startInc && !inc) {
			startKey = key
			startInc = inc
		}
	}
	if q.StartAt != "" {
		raiseStart(btRowKey(q.Collection, q.StartAt), true)
	}
	if q.AfterID != "" {
		raiseStart(btRowKey(q.Collection, q.AfterID), false)
	}
	if q.StartAfter != "" && !q.Descending {
		raiseStart(btRowKey(q.Collection, q.StartAfter), false)
	}

	endKey := btPrefixSuccessor(prefix)
	endInc := false

	lowerEnd := func(key string, inc bool) {
		if endKey == "" || key < endKey || (key == endKey && endInc && !inc) {
			endKey = key
			endInc = inc
		}
	}
	if q.EndAt != "" {
		lowerEnd(btRowKey(q.Collection, q.EndAt), true)
	}
	if q.EndBefore != "" {
		lowerEnd(btRowKey(q.Collection, q.EndBefore), false)
	}
	if q.StartAfter != "" && q.Descending {
		lowerEnd(btRowKey(q.Collection, q.StartAfter), false)
	}

	if endKey != "" {
		if startKey > endKey || (startKey == endKey && (!startInc || !endInc)) {
			return bigtable.RowRange{}, false
		}
	}

	switch {
	case endKey == "" && startInc:
		return bigtable.InfiniteRange(startKey), true
	case endKey == "" && !startInc:
		return bigtable.NewOpenRange(startKey, ""), true
	case startInc && endInc:
		return bigtable.NewClosedRange(startKey, endKey), true
	case startInc && !endInc:
		return bigtable.NewClosedOpenRange(startKey, endKey), true
	case !startInc && endInc:
		return bigtable.NewOpenClosedRange(startKey, endKey), true
	default:
		return bigtable.NewOpenRange(startKey, endKey), true
	}
}

func (b *BigtableStore) ScanRange(ctx context.Context, q KeyRange) ([]*Document, bool, error) {
	now := time.Now().UTC()
	if !q.Descending && q.Limit > 0 {
		cur := q
		var out []*Document
		var lastID string
		for len(out) < q.Limit+1 {
			rng, ok := bigtableRowRange(cur)
			if !ok {
				break
			}
			need := q.Limit + 1 - len(out)
			rowsRead := 0
			batchLastID := ""
			err := b.table.ReadRows(ctx, rng, func(row bigtable.Row) bool {
				rowsRead++
				id := strings.TrimPrefix(row.Key(), q.Collection+"\x00")
				batchLastID = id
				if !matchesKeyRange(id, cur) {
					return true
				}
				doc, derr := btRowToDoc(q.Collection, id, row)
				if derr == nil && (doc.ExpireAt == nil || now.Before(*doc.ExpireAt)) {
					out = append(out, doc)
				}
				return len(out) < q.Limit+1
			}, bigtable.LimitRows(int64(need)))
			if err != nil {
				return nil, false, err
			}
			if rowsRead < need || len(out) >= q.Limit+1 || batchLastID == "" || batchLastID == lastID {
				break
			}
			lastID = batchLastID
			cur.StartAfter = lastID
		}
		hasMore := false
		if len(out) > q.Limit {
			hasMore = true
			out = out[:q.Limit]
		}
		return out, hasMore, nil
	}

	rng, ok := bigtableRowRange(q)
	if !ok {
		return nil, false, nil
	}
	var out []*Document
	err := b.table.ReadRows(ctx, rng, func(row bigtable.Row) bool {
		id := strings.TrimPrefix(row.Key(), q.Collection+"\x00")
		if !matchesKeyRange(id, q) {
			return true
		}
		doc, derr := btRowToDoc(q.Collection, id, row)
		if derr == nil && (doc.ExpireAt == nil || now.Before(*doc.ExpireAt)) {
			out = append(out, doc)
		}
		return true
	})
	if err != nil {
		return nil, false, err
	}
	if q.Descending {
		for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
			out[i], out[j] = out[j], out[i]
		}
	}
	hasMore := false
	if q.Limit > 0 && len(out) > q.Limit {
		hasMore = true
		out = out[:q.Limit]
	}
	return out, hasMore, nil
}

func (b *BigtableStore) Query(ctx context.Context, q StructuredQuery) ([]*Document, bool, error) {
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
			docs, hasMore, err := b.ScanRange(ctx, kr)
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
		docs, hasMore, err := b.ScanRange(ctx, kr)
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

	rng, ok := bigtableRowRange(q.KeyRange)
	if !ok {
		notifyQueryObserver(ctx, QueryStats{
			Mode:           "residual_scan",
			ScannedDocs:    0,
			FallbackReason: "no_secondary_index",
		})
		return nil, false, nil
	}

	var opts []bigtable.ReadOption
	if q.MaxScanDocs > 0 {
		opts = append(opts, bigtable.LimitRows(int64(q.MaxScanDocs+1)))
	}

	now := time.Now().UTC()
	var candidates []*Document
	scanned := 0
	err := b.table.ReadRows(ctx, rng, func(row bigtable.Row) bool {
		scanned++
		if q.MaxScanDocs > 0 && scanned > q.MaxScanDocs {
			return false
		}
		id := strings.TrimPrefix(row.Key(), q.Collection+"\x00")
		if !matchesKeyRange(id, q.KeyRange) {
			return true
		}
		doc, derr := btRowToDoc(q.Collection, id, row)
		if derr == nil && (doc.ExpireAt == nil || now.Before(*doc.ExpireAt)) {
			candidates = append(candidates, doc)
		}
		return true
	}, opts...)
	if err != nil {
		return nil, false, err
	}
	if q.MaxScanDocs > 0 && scanned > q.MaxScanDocs {
		notifyQueryObserver(ctx, QueryStats{
			Mode:           "residual_scan",
			ScannedDocs:    scanned,
			FallbackReason: "scan_limit_exceeded",
		})
		return nil, false, ErrScanLimitExceeded
	}

	if q.KeyRange.Descending {
		for i, j := 0, len(candidates)-1; i < j; i, j = i+1, j-1 {
			candidates[i], candidates[j] = candidates[j], candidates[i]
		}
	}
	if q.KeyRange.Limit > 0 && len(candidates) > q.KeyRange.Limit {
		candidates = candidates[:q.KeyRange.Limit]
	}

	matched := make([]*Document, 0, len(candidates))
	for _, doc := range candidates {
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
		FallbackReason: "no_secondary_index",
	})
	return matched, hasMore, nil
}

var _ QueryStore = (*BigtableStore)(nil)

func (b *BigtableStore) RunTx(ctx context.Context, fn func(ctx context.Context, tx Tx) error) error {
	// Bigtable supports single-row atomic checks only; track ops and reject multi-row tx.
	btTx := &bigtableSingleRowTx{store: b}
	if err := fn(ctx, btTx); err != nil {
		return err
	}
	if len(btTx.ops) == 0 {
		return nil
	}
	if len(btTx.ops) > 1 {
		return ErrTxUnsupported
	}
	op := btTx.ops[0]
	if op.deleted {
		_, err := b.Delete(ctx, op.collection, op.id, op.precond)
		return err
	}
	_, err := b.Put(ctx, op.doc, op.precond)
	return err
}

func (b *BigtableStore) ReadChanges(_ context.Context, collection string, shardID int, afterLSN int64, limit int) ([]ChangeEvent, int64, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	list := b.changes[collection]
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

func (b *BigtableStore) HealthCheck(ctx context.Context) error {
	if b.emulator != "" {
		d := net.Dialer{Timeout: 250 * time.Millisecond}
		conn, err := d.DialContext(ctx, "tcp", b.emulator)
		if err != nil {
			return fmt.Errorf("bigtable emulator unreachable: %w", err)
		}
		_ = conn.Close()
		return nil
	}
	return b.table.ReadRows(ctx, bigtable.PrefixRange("__health__"), func(bigtable.Row) bool { return false }, bigtable.LimitRows(1))
}

func (b *BigtableStore) Close() error {
	return b.client.Close()
}

func (b *BigtableStore) recordChange(collection, id, eventName string, oldF, newF map[string]any, ts time.Time) {
	lsn := b.lsnSeq.Add(1)
	b.mu.Lock()
	b.known[collection] = struct{}{}
	b.changes[collection] = appendChangeBounded(b.changes[collection], ChangeEvent{
		LSN:        lsn,
		ShardID:    shardForDocID(id),
		EventName:  eventName,
		Collection: collection,
		DocID:      id,
		OldFields:  cloneMap(oldF),
		NewFields:  cloneMap(newF),
		Timestamp:  ts,
	})
	b.mu.Unlock()
}

type btTxOp struct {
	collection string
	id         string
	deleted    bool
	doc        *Document
	precond    Precondition
}

type bigtableSingleRowTx struct {
	store *BigtableStore
	ops   []btTxOp
}

func (t *bigtableSingleRowTx) Get(ctx context.Context, collection, id string) (*Document, error) {
	return t.store.Get(ctx, collection, id)
}

func (t *bigtableSingleRowTx) Set(_ context.Context, doc *Document, precond Precondition) error {
	t.ops = append(t.ops, btTxOp{collection: doc.Collection, id: doc.ID, doc: cloneDocument(doc), precond: precond})
	if len(t.ops) > 1 {
		return ErrTxUnsupported
	}
	return nil
}

func (t *bigtableSingleRowTx) Delete(_ context.Context, collection, id string, precond Precondition) error {
	t.ops = append(t.ops, btTxOp{collection: collection, id: id, deleted: true, precond: precond})
	if len(t.ops) > 1 {
		return ErrTxUnsupported
	}
	return nil
}

func (t *bigtableSingleRowTx) ScanRange(ctx context.Context, q KeyRange) ([]*Document, bool, error) {
	return t.store.ScanRange(ctx, q)
}

func btRowToDoc(collection, id string, row bigtable.Row) (*Document, error) {
	items := row[bigtableDefaultFamily]
	fields := make(map[string]any)
	var upd time.Time
	var expPtr *time.Time
	for _, it := range items {
		col := strings.TrimPrefix(it.Column, bigtableDefaultFamily+":")
		switch col {
		case bigtableDocCol:
			decoded, err := decodeStoreFieldsJSON(it.Value)
			if err != nil {
				return nil, err
			}
			fields = decoded
		case bigtableUpdCol:
			if ns, err := strconv.ParseInt(string(it.Value), 10, 64); err == nil {
				upd = time.Unix(0, ns).UTC()
			}
		case bigtableExpCol:
			if ns, err := strconv.ParseInt(string(it.Value), 10, 64); err == nil {
				t := time.Unix(0, ns).UTC()
				expPtr = &t
			}
		}
	}
	return &Document{
		Collection: collection,
		ID:         id,
		Fields:     fields,
		UpdateTime: upd,
		ExpireAt:   expPtr,
	}, nil
}
