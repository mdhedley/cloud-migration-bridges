package nosqlstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/firestore"
	"cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

func TestKeyRangeBoundsAscendingAndDescending(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore()
	defer st.Close()

	for _, id := range []string{"a", "b", "c", "d", "e", "x1", "x2"} {
		if _, err := st.Put(ctx, &Document{
			Collection: "Items",
			ID:         id,
			Fields:     map[string]any{"id": id},
		}, Precondition{}); err != nil {
			t.Fatalf("Put(%s): %v", id, err)
		}
	}

	extractIDs := func(docs []*Document) []string {
		out := make([]string, len(docs))
		for i, d := range docs {
			out[i] = d.ID
		}
		return out
	}

	cases := []struct {
		name     string
		kr       KeyRange
		wantIDs  []string
		wantMore bool
	}{
		{
			name:    "StartAt_EndAt_Asc",
			kr:      KeyRange{Collection: "Items", StartAt: "b", EndAt: "d"},
			wantIDs: []string{"b", "c", "d"},
		},
		{
			name:    "AfterID_EndBefore_Asc",
			kr:      KeyRange{Collection: "Items", AfterID: "a", EndBefore: "e"},
			wantIDs: []string{"b", "c", "d"},
		},
		{
			name:    "EndAt_Descending_EnforcesUpperBound",
			kr:      KeyRange{Collection: "Items", EndAt: "c", Descending: true},
			wantIDs: []string{"c", "b", "a"},
		},
		{
			name:    "StartAt_EndBefore_Descending",
			kr:      KeyRange{Collection: "Items", StartAt: "b", EndBefore: "e", Descending: true},
			wantIDs: []string{"d", "c", "b"},
		},
		{
			name:     "StartAfter_Cursor_Descending_WithLimit",
			kr:       KeyRange{Collection: "Items", StartAfter: "d", StartAt: "a", Limit: 2, Descending: true},
			wantIDs:  []string{"c", "b"},
			wantMore: true,
		},
		{
			name:    "PrefixID_And_EndBefore",
			kr:      KeyRange{Collection: "Items", PrefixID: "x", EndBefore: "x2"},
			wantIDs: []string{"x1"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			docs, hasMore, err := st.ScanRange(ctx, tc.kr)
			if err != nil {
				t.Fatalf("ScanRange: %v", err)
			}
			gotIDs := extractIDs(docs)
			if !reflect.DeepEqual(gotIDs, tc.wantIDs) || hasMore != tc.wantMore {
				t.Fatalf("ScanRange = (%v, %v), want (%v, %v)", gotIDs, hasMore, tc.wantIDs, tc.wantMore)
			}

			// Verify memTx.ScanRange matches identically.
			var txIDs []string
			var txMore bool
			err = st.RunTx(ctx, func(tctx context.Context, tx Tx) error {
				tdocs, tmore, err := tx.ScanRange(tctx, tc.kr)
				if err != nil {
					return err
				}
				txIDs = extractIDs(tdocs)
				txMore = tmore
				return nil
			})
			if err != nil {
				t.Fatalf("RunTx ScanRange: %v", err)
			}
			if !reflect.DeepEqual(txIDs, tc.wantIDs) || txMore != tc.wantMore {
				t.Fatalf("tx.ScanRange = (%v, %v), want (%v, %v)", txIDs, txMore, tc.wantIDs, tc.wantMore)
			}
		})
	}
}

func TestFirestoreBuildScanQueryAndOverlayBounds(t *testing.T) {
	ctx := context.Background()
	fs, err := NewFirestoreStore(ctx, FirestoreConfig{
		ProjectID:     "test-proj",
		DatabaseID:    "(default)",
		ClientOptions: []option.ClientOption{option.WithoutAuthentication()},
	})
	if err != nil {
		t.Fatalf("NewFirestoreStore: %v", err)
	}
	defer fs.Close()

	fq, err := fs.buildScanQuery(KeyRange{
		Collection: "Orders",
		StartAt:    "b",
		AfterID:    "a",
		EndAt:      "d",
		EndBefore:  "e",
		StartAfter: "z",
		Descending: true,
		Limit:      5,
	})
	if err != nil {
		t.Fatalf("buildScanQuery: %v", err)
	}
	raw, err := fq.Serialize()
	if err != nil {
		t.Fatalf("fq.Serialize: %v", err)
	}
	var req firestorepb.RunQueryRequest
	if err := proto.Unmarshal(raw, &req); err != nil {
		t.Fatalf("proto.Unmarshal: %v", err)
	}
	sq := req.GetStructuredQuery()
	cf := sq.GetWhere().GetCompositeFilter()
	if cf == nil || len(cf.GetFilters()) != 5 {
		t.Fatalf("expected 5 __name__ filters, got %+v", sq.GetWhere())
	}
	if len(sq.GetOrderBy()) != 1 || sq.GetOrderBy()[0].GetDirection() != firestorepb.StructuredQuery_DESCENDING {
		t.Fatalf("expected descending order by __name__, got %+v", sq.GetOrderBy())
	}
	if sq.GetStartAt() != nil || sq.GetEndAt() != nil {
		t.Fatalf("expected bounds to use Where(__name__) instead of cursors, got startAt=%v endAt=%v", sq.GetStartAt(), sq.GetEndAt())
	}

	if _, err := fs.buildScanQuery(KeyRange{Collection: "Orders", EndAt: "bad/id"}); err == nil {
		t.Fatal("expected buildScanQuery to reject '/' in EndAt")
	}

	// Verify applyStagedScanOverlay honors StartAt/AfterID/EndAt/EndBefore/Descending.
	now := time.Now().UTC()
	base := []*Document{
		{ID: "a"}, {ID: "b"}, {ID: "c"}, {ID: "d"}, {ID: "e"},
	}
	staged := map[string]*memStagedWrite{
		"c": {deleted: true},
		"f": {doc: &Document{ID: "f"}},
	}
	overlayOut, _ := applyStagedScanOverlay(base, staged, KeyRange{
		StartAt:    "b",
		EndAt:      "e",
		Descending: true,
	}, now)
	var overlayIDs []string
	for _, d := range overlayOut {
		overlayIDs = append(overlayIDs, d.ID)
	}
	wantOverlay := []string{"e", "d", "b"}
	if !reflect.DeepEqual(overlayIDs, wantOverlay) {
		t.Fatalf("applyStagedScanOverlay = %v, want %v", overlayIDs, wantOverlay)
	}
}

func TestMemoryStoreQueryOperatorsSortLimitAndMaxScanDocs(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore()
	defer st.Close()

	seed := []*Document{
		{
			Collection: "Orders",
			ID:         "p1#~#01",
			Fields: map[string]any{
				"status": "open",
				"amount": int64(10),
				"tags":   []any{"vip", "fast"},
				"meta":   map[string]any{"tier": "gold"},
			},
		},
		{
			Collection: "Orders",
			ID:         "p1#~#02",
			Fields: map[string]any{
				"status": "open",
				"amount": float64(25.5),
				"tags":   []any{"std"},
				"meta":   map[string]any{"tier": "silver"},
			},
		},
		{
			Collection: "Orders",
			ID:         "p1#~#03",
			Fields: map[string]any{
				"status": "closed",
				"amount": int64(100),
				"tags":   []any{"vip"},
				"meta":   map[string]any{"tier": "gold"},
			},
		},
		{
			Collection: "Orders",
			ID:         "p2#~#01",
			Fields: map[string]any{
				"status": "open",
				"amount": int64(10),
				"tags":   []any{"vip"},
				"meta":   map[string]any{"tier": "bronze"},
			},
		},
	}
	for _, d := range seed {
		if _, err := st.Put(ctx, d, Precondition{}); err != nil {
			t.Fatalf("Put(%s): %v", d.ID, err)
		}
	}

	// Numeric int64/float64 equality + nested path + ARRAY_CONTAINS + PREFIX.
	docs, hasMore, err := st.Query(ctx, StructuredQuery{
		Collection: "Orders",
		Filters: []FieldFilter{
			{Path: "amount", Op: FilterOpEq, Value: float64(10.0)},
			{Path: "tags", Op: FilterOpArrayContains, Value: "vip"},
			{Path: "meta.tier", Op: FilterOpPrefix, Value: "go"},
		},
	})
	if err != nil || hasMore || len(docs) != 1 || docs[0].ID != "p1#~#01" {
		t.Fatalf("nested+numeric+array query = (%v, %v, %v)", docs, hasMore, err)
	}

	// IN + != + OrderBy + Limit.
	docs, hasMore, err = st.Query(ctx, StructuredQuery{
		Collection: "Orders",
		Filters: []FieldFilter{
			{Path: "meta.tier", Op: FilterOpIn, Value: []string{"gold", "silver"}},
			{Path: "status", Op: FilterOpNe, Value: "closed"},
		},
		OrderBy: []SortClause{{Path: "amount", Descending: true}},
		Limit:   1,
	})
	if err != nil || !hasMore || len(docs) != 1 || docs[0].ID != "p1#~#02" {
		t.Fatalf("IN+Ne+OrderBy+Limit = (%v, %v, %v)", docs, hasMore, err)
	}

	// MaxScanDocs enforces ErrScanLimitExceeded when residual scan exceeds limit.
	if _, _, err := st.Query(ctx, StructuredQuery{
		Collection:  "Orders",
		Filters:     []FieldFilter{{Path: "status", Op: FilterOpEq, Value: "open"}},
		MaxScanDocs: 2,
	}); !errors.Is(err, ErrScanLimitExceeded) {
		t.Fatalf("expected ErrScanLimitExceeded for residual scan > MaxScanDocs, got %v", err)
	}

	// Narrowing via KeyRange.PrefixID keeps candidate count <= MaxScanDocs.
	docs, hasMore, err = st.Query(ctx, StructuredQuery{
		Collection:  "Orders",
		KeyRange:    KeyRange{PrefixID: "p2#~#"},
		Filters:     []FieldFilter{{Path: "status", Op: FilterOpEq, Value: "open"}},
		MaxScanDocs: 2,
	})
	if err != nil || hasMore || len(docs) != 1 || docs[0].ID != "p2#~#01" {
		t.Fatalf("PrefixID-narrowed query with MaxScanDocs = (%v, %v, %v)", docs, hasMore, err)
	}

	// Unbounded scan without Filters also enforces MaxScanDocs.
	if _, _, err := st.Query(ctx, StructuredQuery{
		Collection:  "Orders",
		MaxScanDocs: 2,
	}); !errors.Is(err, ErrScanLimitExceeded) {
		t.Fatalf("expected ErrScanLimitExceeded for unbounded scan, got %v", err)
	}
}

func TestFaultInjectingStoreQueryAndSpyStoreCounts(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	defer mem.Close()

	spy := NewSpyStore(mem)
	for i := 0; i < 5; i++ {
		if _, err := spy.Put(ctx, &Document{
			Collection: "C",
			ID:         fmt.Sprintf("k%d", i),
			Fields:     map[string]any{"n": int64(i)},
		}, Precondition{}); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	if spy.Writes.Load() != 5 {
		t.Fatalf("Writes = %d, want 5", spy.Writes.Load())
	}
	spy.Reset()

	// Get hit vs miss.
	if _, err := spy.Get(ctx, "C", "k0"); err != nil {
		t.Fatalf("Get hit: %v", err)
	}
	if _, err := spy.Get(ctx, "C", "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get miss err = %v", err)
	}
	if spy.Gets.Load() != 2 || spy.ScannedRows.Load() != 1 {
		t.Fatalf("after Get hit+miss: Gets=%d ScannedRows=%d, want 2 and 1", spy.Gets.Load(), spy.ScannedRows.Load())
	}

	// BatchGet counts len(ids).
	if _, err := spy.BatchGet(ctx, "C", []string{"k0", "k1", "missing"}); err != nil {
		t.Fatalf("BatchGet: %v", err)
	}
	if spy.BatchGets.Load() != 1 || spy.ScannedRows.Load() != 4 {
		t.Fatalf("after BatchGet(3): BatchGets=%d ScannedRows=%d, want 1 and 4", spy.BatchGets.Load(), spy.ScannedRows.Load())
	}

	// ScanRange with Limit=2 when 5 exist -> docs(2) + hasMore(1) = 3 scanned rows.
	docs, hasMore, err := spy.ScanRange(ctx, KeyRange{Collection: "C", Limit: 2})
	if err != nil || !hasMore || len(docs) != 2 {
		t.Fatalf("ScanRange = (%d, %v, %v)", len(docs), hasMore, err)
	}
	if spy.Scans.Load() != 1 || spy.ScannedRows.Load() != 7 {
		t.Fatalf("after ScanRange(Limit=2): Scans=%d ScannedRows=%d, want 1 and 7", spy.Scans.Load(), spy.ScannedRows.Load())
	}

	// Query forwards QueryObserver stats AND updates SpyStore counters.
	spy.Reset()
	var seenStats QueryStats
	obsCtx := WithQueryObserver(ctx, func(st QueryStats) {
		seenStats = st
	})
	qDocs, _, err := spy.Query(obsCtx, StructuredQuery{
		Collection: "C",
		Filters:    []FieldFilter{{Path: "n", Op: FilterOpGe, Value: int64(3)}},
	})
	if err != nil || len(qDocs) != 2 {
		t.Fatalf("spy.Query = (%d, %v)", len(qDocs), err)
	}
	if spy.Queries.Load() != 1 || spy.ScannedRows.Load() != 5 || seenStats.ScannedDocs != 5 {
		t.Fatalf("spy.Query stats mismatch: Queries=%d ScannedRows=%d seenStats=%+v", spy.Queries.Load(), spy.ScannedRows.Load(), seenStats)
	}

	// RunTx wraps tx reads and writes into SpyStore counters.
	spy.Reset()
	if err := spy.RunTx(ctx, func(tctx context.Context, tx Tx) error {
		if _, err := tx.Get(tctx, "C", "k1"); err != nil {
			return err
		}
		if _, _, err := tx.ScanRange(tctx, KeyRange{Collection: "C", Limit: 1}); err != nil {
			return err
		}
		return tx.Set(tctx, &Document{Collection: "C", ID: "k9", Fields: map[string]any{"n": int64(9)}}, Precondition{})
	}); err != nil {
		t.Fatalf("RunTx: %v", err)
	}
	if spy.Gets.Load() != 1 || spy.Scans.Load() != 1 || spy.Writes.Load() != 1 || spy.ScannedRows.Load() != 3 {
		t.Fatalf("RunTx counters = gets:%d scans:%d writes:%d rows:%d", spy.Gets.Load(), spy.Scans.Load(), spy.Writes.Load(), spy.ScannedRows.Load())
	}

	// FaultInjectingStore forwards Query when healthy and injects faults when configured.
	var faultActive atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if faultActive.Load() {
			_ = json.NewEncoder(w).Encode([]bridgeboot.FaultRule{
				{Code: "UNAVAILABLE", Service: "*", Message: "injected down"},
			})
			return
		}
		_, _ = w.Write([]byte("[]"))
	}))
	defer srv.Close()

	fi := NewFaultInjectingStore(mem, bridgeboot.NewFaultChecker(srv.URL))
	qs, ok := fi.(QueryStore)
	if !ok {
		t.Fatal("FaultInjectingStore must implement QueryStore")
	}
	docs, _, err = qs.Query(ctx, StructuredQuery{
		Collection: "C",
		Filters:    []FieldFilter{{Path: "n", Op: FilterOpEq, Value: int64(1)}},
	})
	if err != nil || len(docs) != 1 || docs[0].ID != "k1" {
		t.Fatalf("FaultInjectingStore.Query healthy = (%d, %v)", len(docs), err)
	}
	faultActive.Store(true)
	if _, _, err := qs.Query(ctx, StructuredQuery{Collection: "C"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("FaultInjectingStore.Query faulted = %v, want codes.Unavailable", err)
	}
}

type fakeCompositeIndexFirestore struct {
	firestorepb.UnimplementedFirestoreServer
	parentPrefix string
	docs         []*firestorepb.Document
	compositeOps atomic.Int32
	fallbackOps  atomic.Int32
}

func (s *fakeCompositeIndexFirestore) RunQuery(req *firestorepb.RunQueryRequest, stream firestorepb.Firestore_RunQueryServer) error {
	sq := req.GetStructuredQuery()
	if hasNonDocIDFilterOrOrder(sq.GetWhere()) {
		s.compositeOps.Add(1)
		return status.Error(codes.FailedPrecondition, "The query requires an index. Create composite index on collection.")
	}
	for _, ob := range sq.GetOrderBy() {
		if ob.GetField().GetFieldPath() != firestore.DocumentID {
			s.compositeOps.Add(1)
			return status.Error(codes.FailedPrecondition, "The query requires an index for OrderBy.")
		}
	}
	s.fallbackOps.Add(1)

	matched := make([]*firestorepb.Document, 0, len(s.docs))
	for _, d := range s.docs {
		if matchesFakeFSWhere(d, sq.GetWhere()) {
			matched = append(matched, d)
		}
	}
	desc := len(sq.GetOrderBy()) > 0 && sq.GetOrderBy()[0].GetDirection() == firestorepb.StructuredQuery_DESCENDING
	sort.Slice(matched, func(i, j int) bool {
		if desc {
			return matched[i].Name > matched[j].Name
		}
		return matched[i].Name < matched[j].Name
	})
	if lim := sq.GetLimit(); lim != nil && int(lim.Value) < len(matched) {
		matched = matched[:lim.Value]
	}
	for _, d := range matched {
		if err := stream.Send(&firestorepb.RunQueryResponse{
			Document: d,
			ReadTime: timestamppb.Now(),
		}); err != nil {
			return err
		}
	}
	return nil
}

func hasNonDocIDFilterOrOrder(f *firestorepb.StructuredQuery_Filter) bool {
	if f == nil {
		return false
	}
	switch ft := f.FilterType.(type) {
	case *firestorepb.StructuredQuery_Filter_CompositeFilter:
		for _, sub := range ft.CompositeFilter.GetFilters() {
			if hasNonDocIDFilterOrOrder(sub) {
				return true
			}
		}
	case *firestorepb.StructuredQuery_Filter_FieldFilter:
		if ft.FieldFilter.GetField().GetFieldPath() != firestore.DocumentID {
			return true
		}
	}
	return false
}

func matchesFakeFSWhere(d *firestorepb.Document, f *firestorepb.StructuredQuery_Filter) bool {
	if f == nil {
		return true
	}
	switch ft := f.FilterType.(type) {
	case *firestorepb.StructuredQuery_Filter_CompositeFilter:
		for _, sub := range ft.CompositeFilter.GetFilters() {
			if !matchesFakeFSWhere(d, sub) {
				return false
			}
		}
		return true
	case *firestorepb.StructuredQuery_Filter_FieldFilter:
		ff := ft.FieldFilter
		if ff.GetField().GetFieldPath() != firestore.DocumentID {
			return true
		}
		target := ff.GetValue().GetReferenceValue()
		switch ff.Op {
		case firestorepb.StructuredQuery_FieldFilter_EQUAL:
			return d.Name == target
		case firestorepb.StructuredQuery_FieldFilter_GREATER_THAN:
			return d.Name > target
		case firestorepb.StructuredQuery_FieldFilter_GREATER_THAN_OR_EQUAL:
			return d.Name >= target
		case firestorepb.StructuredQuery_FieldFilter_LESS_THAN:
			return d.Name < target
		case firestorepb.StructuredQuery_FieldFilter_LESS_THAN_OR_EQUAL:
			return d.Name <= target
		}
	}
	return true
}

func TestFirestoreFailedPreconditionFallbackAndScanCap(t *testing.T) {
	ctx := context.Background()
	prefix := "projects/test-proj/databases/(default)/documents/Orders/"
	nowTS := timestamppb.Now()
	fake := &fakeCompositeIndexFirestore{
		parentPrefix: prefix,
		docs: []*firestorepb.Document{
			{
				Name:       prefix + "p1#~#01",
				CreateTime: nowTS,
				UpdateTime: nowTS,
				Fields: map[string]*firestorepb.Value{
					"status": {ValueType: &firestorepb.Value_StringValue{StringValue: "open"}},
					"amount": {ValueType: &firestorepb.Value_IntegerValue{IntegerValue: 50}},
				},
			},
			{
				Name:       prefix + "p1#~#02",
				CreateTime: nowTS,
				UpdateTime: nowTS,
				Fields: map[string]*firestorepb.Value{
					"status": {ValueType: &firestorepb.Value_StringValue{StringValue: "open"}},
					"amount": {ValueType: &firestorepb.Value_IntegerValue{IntegerValue: 150}},
				},
			},
			{
				Name:       prefix + "p1#~#03",
				CreateTime: nowTS,
				UpdateTime: nowTS,
				Fields: map[string]*firestorepb.Value{
					"status": {ValueType: &firestorepb.Value_StringValue{StringValue: "closed"}},
					"amount": {ValueType: &firestorepb.Value_IntegerValue{IntegerValue: 250}},
				},
			},
			{
				Name:       prefix + "p1#~#04",
				CreateTime: nowTS,
				UpdateTime: nowTS,
				Fields: map[string]*firestorepb.Value{
					"status": {ValueType: &firestorepb.Value_StringValue{StringValue: "open"}},
					"amount": {ValueType: &firestorepb.Value_IntegerValue{IntegerValue: 300}},
				},
			},
			{
				Name:       prefix + "p2#~#01",
				CreateTime: nowTS,
				UpdateTime: nowTS,
				Fields: map[string]*firestorepb.Value{
					"status": {ValueType: &firestorepb.Value_StringValue{StringValue: "open"}},
					"amount": {ValueType: &firestorepb.Value_IntegerValue{IntegerValue: 400}},
				},
			},
		},
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	defer lis.Close()
	grpcSrv := grpc.NewServer()
	firestorepb.RegisterFirestoreServer(grpcSrv, fake)
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()

	fs, err := NewFirestoreStore(ctx, FirestoreConfig{
		ProjectID:     "test-proj",
		DatabaseID:    "(default)",
		ClientOptions: []option.ClientOption{option.WithGRPCConn(conn)},
	})
	if err != nil {
		t.Fatalf("NewFirestoreStore: %v", err)
	}
	defer fs.Close()

	spy := NewSpyStore(fs)

	// Composite query triggers FailedPrecondition -> falls back to KeyRange ScanRange and evaluates in Go.
	var stats QueryStats
	obsCtx := WithQueryObserver(ctx, func(st QueryStats) { stats = st })
	docs, hasMore, err := spy.Query(obsCtx, StructuredQuery{
		Collection: "Orders",
		KeyRange:   KeyRange{PrefixID: "p1#~#"},
		Filters: []FieldFilter{
			{Path: "status", Op: FilterOpEq, Value: "open"},
			{Path: "amount", Op: FilterOpGt, Value: int64(100)},
		},
		OrderBy:     []SortClause{{Path: "amount", Descending: true}},
		MaxScanDocs: 50,
	})
	if err != nil {
		t.Fatalf("Firestore fallback Query: %v", err)
	}
	if hasMore || len(docs) != 2 || docs[0].ID != "p1#~#04" || docs[1].ID != "p1#~#02" {
		t.Fatalf("fallback docs = %v (hasMore=%v), want [p1#~#04, p1#~#02]", docs, hasMore)
	}
	if fake.compositeOps.Load() != 1 || fake.fallbackOps.Load() != 1 {
		t.Fatalf("expected 1 composite attempt and 1 fallback scan, got composite=%d fallback=%d", fake.compositeOps.Load(), fake.fallbackOps.Load())
	}
	if stats.Mode != "residual_scan" || stats.FallbackReason != "missing_composite_index" || stats.ScannedDocs != 4 {
		t.Fatalf("unexpected QueryStats: %+v", stats)
	}
	if spy.ScannedRows.Load() != 4 {
		t.Fatalf("SpyStore.ScannedRows = %d, want 4", spy.ScannedRows.Load())
	}

	// Fallback exceeding MaxScanDocs must fail closed with ErrScanLimitExceeded.
	if _, _, err := spy.Query(ctx, StructuredQuery{
		Collection:  "Orders",
		Filters:     []FieldFilter{{Path: "status", Op: FilterOpEq, Value: "open"}},
		MaxScanDocs: 3,
	}); !errors.Is(err, ErrScanLimitExceeded) {
		t.Fatalf("expected ErrScanLimitExceeded when fallback exceeds MaxScanDocs=3, got %v", err)
	}
}

type fourWayNamedStore struct {
	name  string
	store Store
}

func resolveFourWayStores(ctx context.Context, requireEmulators bool) ([]fourWayNamedStore, error) {
	mem := NewMemoryStore()
	stores := []fourWayNamedStore{{name: "memory", store: mem}}
	cleanup := func() {
		for _, ns := range stores {
			_ = ns.store.Close()
		}
	}

	fsHost := strings.TrimSpace(os.Getenv(gcpclient.EnvFirestoreEmulator))
	spHost := strings.TrimSpace(os.Getenv(gcpclient.EnvSpannerEmulator))
	btHost := strings.TrimSpace(os.Getenv(gcpclient.EnvBigtableEmulator))

	if requireEmulators {
		var missing []string
		if fsHost == "" {
			missing = append(missing, gcpclient.EnvFirestoreEmulator)
		}
		if spHost == "" {
			missing = append(missing, gcpclient.EnvSpannerEmulator)
		}
		if btHost == "" {
			missing = append(missing, gcpclient.EnvBigtableEmulator)
		}
		if len(missing) > 0 {
			cleanup()
			return nil, fmt.Errorf("missing required 4-way emulator env vars: %s", strings.Join(missing, ", "))
		}
	}

	if fsHost != "" {
		st, err := NewStore(ctx, Config{
			Profile:   ProfileFirestore,
			ProjectID: "demo-project",
			Emulators: gcpclient.EmulatorEndpoints{Firestore: fsHost},
		})
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("NewStore(firestore): %w", err)
		}
		stores = append(stores, fourWayNamedStore{name: "firestore", store: st})
	}

	if spHost != "" {
		st, err := NewStore(ctx, Config{
			Profile:           ProfileSpanner,
			ProjectID:         "demo-project",
			SpannerInstanceID: "bridge-instance",
			SpannerDatabaseID: "bridge-db",
			Emulators:         gcpclient.EmulatorEndpoints{Spanner: spHost},
		})
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("NewStore(spanner) [ensure -tags nosql_multi_backend]: %w", err)
		}
		stores = append(stores, fourWayNamedStore{name: "spanner", store: st})
	}

	if btHost != "" {
		st, err := NewStore(ctx, Config{
			Profile:            ProfileBigtable,
			ProjectID:          "demo-project",
			BigtableInstanceID: "bridge-instance",
			BigtableTableName:  "bridge_kv",
			Emulators:          gcpclient.EmulatorEndpoints{Bigtable: btHost},
		})
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("NewStore(bigtable) [ensure -tags nosql_multi_backend]: %w", err)
		}
		stores = append(stores, fourWayNamedStore{name: "bigtable", store: st})
	}

	return stores, nil
}

func TestResolveFourWayStoresFailClosedWhenRequired(t *testing.T) {
	t.Setenv(gcpclient.EnvFirestoreEmulator, "")
	t.Setenv(gcpclient.EnvSpannerEmulator, "")
	t.Setenv(gcpclient.EnvBigtableEmulator, "")

	if _, err := resolveFourWayStores(context.Background(), true); err == nil {
		t.Fatal("expected resolveFourWayStores(requireEmulators=true) to fail closed when emulator env vars are unset")
	}
}

func TestQueryStoreFourWayEquivalence(t *testing.T) {
	ctx := context.Background()
	requireAll := strings.EqualFold(strings.TrimSpace(os.Getenv("NOSQL_REQUIRE_FOUR_WAY_EMULATORS")), "1") ||
		strings.EqualFold(strings.TrimSpace(os.Getenv("NOSQL_REQUIRE_FOUR_WAY_EMULATORS")), "true")

	stores, err := resolveFourWayStores(ctx, requireAll)
	if err != nil {
		t.Fatalf("resolveFourWayStores: %v", err)
	}
	defer func() {
		for _, ns := range stores {
			_ = ns.store.Close()
		}
	}()
	if len(stores) < 4 {
		t.Logf("running with %d backend(s); set FIRESTORE_EMULATOR_HOST, SPANNER_EMULATOR_HOST, BIGTABLE_EMULATOR_HOST (and NOSQL_REQUIRE_FOUR_WAY_EMULATORS=1) for full 4-way", len(stores))
	}

	const coll = "EquivOrders"
	seed := []*Document{
		{
			Collection: coll,
			ID:         "p1#~#001",
			Fields: map[string]any{
				"pk":     "p1",
				"status": "open",
				"amount": int64(50),
				"tags":   []any{"alpha", "beta"},
				"meta":   map[string]any{"region": "us-east"},
			},
		},
		{
			Collection: coll,
			ID:         "p1#~#002",
			Fields: map[string]any{
				"pk":     "p1",
				"status": "open",
				"amount": int64(200),
				"tags":   []any{"beta"},
				"meta":   map[string]any{"region": "us-west"},
			},
		},
		{
			Collection: coll,
			ID:         "p1#~#003",
			Fields: map[string]any{
				"pk":     "p1",
				"status": "closed",
				"amount": int64(300),
				"tags":   []any{"gamma"},
				"meta":   map[string]any{"region": "us-east"},
			},
		},
		{
			Collection: coll,
			ID:         "p2#~#001",
			Fields: map[string]any{
				"pk":     "p2",
				"status": "open",
				"amount": int64(150),
				"tags":   []any{"alpha"},
				"meta":   map[string]any{"region": "eu-west"},
			},
		},
	}

	for _, ns := range stores {
		_ = ns.store.DeleteCollection(ctx, coll)
		if err := ns.store.EnsureCollection(ctx, coll); err != nil {
			t.Fatalf("%s EnsureCollection: %v", ns.name, err)
		}
		for _, doc := range seed {
			if _, err := ns.store.Put(ctx, cloneDocument(doc), Precondition{}); err != nil {
				t.Fatalf("%s Put(%s): %v", ns.name, doc.ID, err)
			}
		}
	}

	queries := []struct {
		name  string
		query StructuredQuery
	}{
		{
			name: "KeyRange_Descending_EndAt",
			query: StructuredQuery{
				Collection: coll,
				KeyRange:   KeyRange{PrefixID: "p1#~#", EndAt: "p1#~#002", Descending: true},
			},
		},
		{
			name: "Equality_And_NumericRange_SortByAmount",
			query: StructuredQuery{
				Collection: coll,
				Filters: []FieldFilter{
					{Path: "status", Op: FilterOpEq, Value: "open"},
					{Path: "amount", Op: FilterOpGe, Value: int64(150)},
				},
				OrderBy: []SortClause{{Path: "amount", Descending: true}},
			},
		},
		{
			name: "NestedPrefix_And_ArrayContains_Limit",
			query: StructuredQuery{
				Collection: coll,
				Filters: []FieldFilter{
					{Path: "meta.region", Op: FilterOpPrefix, Value: "us-"},
					{Path: "tags", Op: FilterOpArrayContains, Value: "beta"},
				},
				Limit: 1,
			},
		},
		{
			name: "IN_Filter_And_NotEqual",
			query: StructuredQuery{
				Collection: coll,
				Filters: []FieldFilter{
					{Path: "pk", Op: FilterOpIn, Value: []string{"p1", "p2"}},
					{Path: "status", Op: FilterOpNe, Value: "closed"},
				},
				OrderBy: []SortClause{{Path: "amount", Descending: false}},
			},
		},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			var baselineIDs []string
			var baselineMore bool
			for idx, ns := range stores {
				qs, ok := ns.store.(QueryStore)
				if !ok {
					t.Fatalf("%s does not implement QueryStore", ns.name)
				}
				docs, hasMore, err := qs.Query(ctx, tc.query)
				if err != nil {
					t.Fatalf("%s Query: %v", ns.name, err)
				}
				ids := make([]string, len(docs))
				for i, d := range docs {
					ids[i] = d.ID
				}
				if idx == 0 {
					baselineIDs = ids
					baselineMore = hasMore
				} else if !reflect.DeepEqual(ids, baselineIDs) || hasMore != baselineMore {
					t.Fatalf("%s diverged from memory: got (%v, %v), want (%v, %v)", ns.name, ids, hasMore, baselineIDs, baselineMore)
				}
			}
		})
	}

	const edgeColl = "EquivEdgeCases"
	edgeTS := time.Date(2026, 11, 30, 12, 0, 0, 123456000, time.UTC)
	edgeSeed := []*Document{
		{
			Collection: edgeColl,
			ID:         "doc-1",
			Fields: map[string]any{
				"pk":      "edge",
				"bin":     []byte{0x01, 0x02, 0x03, 0x04},
				"num":     int64(9007199254740993),
				"ts":      edgeTS,
				"arr":     []any{int64(1), "1", true, nil, map[string]any{"k": "v"}},
				"nested":  map[string]any{"raw": []byte("hi"), "big": int64(-9007199254740993)},
				"sortVal": int64(20),
			},
		},
		{
			Collection: edgeColl,
			ID:         "doc-2",
			Fields: map[string]any{
				"pk":      "edge",
				"bin":     "AQIDBA==",
				"num":     int64(9007199254740992),
				"arr":     []any{"1", map[string]any{"k": "v"}},
				"sortVal": int64(10),
			},
		},
		{
			Collection: edgeColl,
			ID:         "doc-3",
			Fields: map[string]any{
				"pk":  "edge",
				"num": int64(9007199254740994),
				"arr": []any{int64(1), int64(2)},
			},
		},
		{
			Collection: edgeColl,
			ID:         "doc-4",
			Fields: map[string]any{
				"pk":  "other",
				"num": int64(100),
			},
		},
	}

	for _, ns := range stores {
		_ = ns.store.DeleteCollection(ctx, edgeColl)
		if err := ns.store.EnsureCollection(ctx, edgeColl); err != nil {
			t.Fatalf("%s EnsureCollection(%s): %v", ns.name, edgeColl, err)
		}
		for _, doc := range edgeSeed {
			if _, err := ns.store.Put(ctx, cloneDocument(doc), Precondition{}); err != nil {
				t.Fatalf("%s Put(%s/%s): %v", ns.name, edgeColl, doc.ID, err)
			}
		}
	}

	t.Run("Bytes_And_BigInt_And_Time_Readback_Preservation", func(t *testing.T) {
		for _, ns := range stores {
			d1, err := ns.store.Get(ctx, edgeColl, "doc-1")
			if err != nil {
				t.Fatalf("%s Get(doc-1): %v", ns.name, err)
			}
			if _, hasMeta := d1.Fields[bridgeTypesField]; hasMeta {
				t.Fatalf("%s Get(doc-1) leaked %s metadata", ns.name, bridgeTypesField)
			}
			gotBin, ok := d1.Fields["bin"].([]byte)
			if !ok || len(gotBin) != 4 || !bytes.Equal(gotBin, []byte{0x01, 0x02, 0x03, 0x04}) {
				t.Fatalf("%s doc-1 bin = %#v (%T), want []byte{1,2,3,4}", ns.name, d1.Fields["bin"], d1.Fields["bin"])
			}
			gotNum, ok := d1.Fields["num"].(int64)
			if !ok || gotNum != 9007199254740993 {
				t.Fatalf("%s doc-1 num = %#v (%T), want int64(9007199254740993)", ns.name, d1.Fields["num"], d1.Fields["num"])
			}
			gotTS, ok := d1.Fields["ts"].(time.Time)
			if !ok || !gotTS.Equal(edgeTS) {
				t.Fatalf("%s doc-1 ts = %#v (%T), want %v", ns.name, d1.Fields["ts"], d1.Fields["ts"], edgeTS)
			}
			nested, ok := d1.Fields["nested"].(map[string]any)
			if !ok {
				t.Fatalf("%s doc-1 nested = %#v (%T)", ns.name, d1.Fields["nested"], d1.Fields["nested"])
			}
			if raw, ok := nested["raw"].([]byte); !ok || !bytes.Equal(raw, []byte("hi")) {
				t.Fatalf("%s doc-1 nested.raw = %#v (%T), want []byte(\"hi\")", ns.name, nested["raw"], nested["raw"])
			}
			if big, ok := nested["big"].(int64); !ok || big != -9007199254740993 {
				t.Fatalf("%s doc-1 nested.big = %#v (%T), want int64(-9007199254740993)", ns.name, nested["big"], nested["big"])
			}

			d2, err := ns.store.Get(ctx, edgeColl, "doc-2")
			if err != nil {
				t.Fatalf("%s Get(doc-2): %v", ns.name, err)
			}
			if s, ok := d2.Fields["bin"].(string); !ok || s != "AQIDBA==" {
				t.Fatalf("%s doc-2 bin = %#v (%T), want string(\"AQIDBA==\")", ns.name, d2.Fields["bin"], d2.Fields["bin"])
			}
		}
	})

	edgeQueries := []struct {
		name  string
		query StructuredQuery
		want  []string
	}{
		{
			name: "Bytes_Equality_Does_Not_Match_Base64_String",
			query: StructuredQuery{
				Collection: edgeColl,
				Filters:    []FieldFilter{{Path: "bin", Op: FilterOpEq, Value: []byte{0x01, 0x02, 0x03, 0x04}}},
			},
			want: []string{"doc-1"},
		},
		{
			name: "String_Equality_Does_Not_Match_Bytes",
			query: StructuredQuery{
				Collection: edgeColl,
				Filters:    []FieldFilter{{Path: "bin", Op: FilterOpEq, Value: "AQIDBA=="}},
			},
			want: []string{"doc-2"},
		},
		{
			name: "Int64_Above_2Pow53_Equality",
			query: StructuredQuery{
				Collection: edgeColl,
				Filters:    []FieldFilter{{Path: "num", Op: FilterOpEq, Value: int64(9007199254740993)}},
			},
			want: []string{"doc-1"},
		},
		{
			name: "Int64_Above_2Pow53_Inequality_Gt",
			query: StructuredQuery{
				Collection: edgeColl,
				Filters:    []FieldFilter{{Path: "num", Op: FilterOpGt, Value: int64(9007199254740992)}},
			},
			want: []string{"doc-1", "doc-3"},
		},
		{
			name: "Int64_Above_2Pow53_Inequality_Lt",
			query: StructuredQuery{
				Collection: edgeColl,
				Filters:    []FieldFilter{{Path: "num", Op: FilterOpLt, Value: int64(9007199254740993)}},
			},
			want: []string{"doc-2", "doc-4"},
		},
		{
			name: "Int64_Above_2Pow53_IN",
			query: StructuredQuery{
				Collection: edgeColl,
				Filters:    []FieldFilter{{Path: "num", Op: FilterOpIn, Value: []int64{9007199254740993}}},
			},
			want: []string{"doc-1"},
		},
		{
			name: "Heterogeneous_ArrayContains_Int",
			query: StructuredQuery{
				Collection: edgeColl,
				Filters:    []FieldFilter{{Path: "arr", Op: FilterOpArrayContains, Value: int64(1)}},
			},
			want: []string{"doc-1", "doc-3"},
		},
		{
			name: "Heterogeneous_ArrayContains_String",
			query: StructuredQuery{
				Collection: edgeColl,
				Filters:    []FieldFilter{{Path: "arr", Op: FilterOpArrayContains, Value: "1"}},
			},
			want: []string{"doc-1", "doc-2"},
		},
		{
			name: "Heterogeneous_ArrayContains_Bool",
			query: StructuredQuery{
				Collection: edgeColl,
				Filters:    []FieldFilter{{Path: "arr", Op: FilterOpArrayContains, Value: true}},
			},
			want: []string{"doc-1"},
		},
		{
			name: "OrderBy_Missing_SortField_Included",
			query: StructuredQuery{
				Collection: edgeColl,
				OrderBy:    []SortClause{{Path: "sortVal", Descending: false}},
			},
			want: []string{"doc-3", "doc-4", "doc-2", "doc-1"},
		},
		{
			name: "OrderBy_Missing_SortField_With_Filter",
			query: StructuredQuery{
				Collection: edgeColl,
				Filters:    []FieldFilter{{Path: "pk", Op: FilterOpEq, Value: "edge"}},
				OrderBy:    []SortClause{{Path: "sortVal", Descending: false}},
			},
			want: []string{"doc-3", "doc-2", "doc-1"},
		},
	}

	for _, tc := range edgeQueries {
		t.Run(tc.name, func(t *testing.T) {
			for idx, ns := range stores {
				qs := ns.store.(QueryStore)
				docs, hasMore, err := qs.Query(ctx, tc.query)
				if err != nil {
					t.Fatalf("%s Query: %v", ns.name, err)
				}
				if hasMore {
					t.Fatalf("%s Query unexpectedly returned hasMore=true", ns.name)
				}
				ids := make([]string, len(docs))
				for i, d := range docs {
					ids[i] = d.ID
				}
				if !reflect.DeepEqual(ids, tc.want) {
					t.Fatalf("%s (idx=%d) got %v, want %v", ns.name, idx, ids, tc.want)
				}
			}
		})
	}

	t.Run("Limit_Equals_MaxScanDocs", func(t *testing.T) {
		for _, ns := range stores {
			qs := ns.store.(QueryStore)

			docs, hasMore, err := qs.Query(ctx, StructuredQuery{
				Collection:  edgeColl,
				Limit:       3,
				MaxScanDocs: 3,
			})
			if err != nil || !hasMore || len(docs) != 3 {
				t.Fatalf("%s Query(Limit=3, MaxScanDocs=3) = (%d, %v, %v), want (3, true, nil)", ns.name, len(docs), hasMore, err)
			}

			docs, hasMore, err = qs.Query(ctx, StructuredQuery{
				Collection:  edgeColl,
				KeyRange:    KeyRange{Limit: 3},
				MaxScanDocs: 3,
			})
			if err != nil || !hasMore || len(docs) != 3 {
				t.Fatalf("%s Query(KeyRange.Limit=3, MaxScanDocs=3) = (%d, %v, %v), want (3, true, nil)", ns.name, len(docs), hasMore, err)
			}

			if _, _, err := qs.Query(ctx, StructuredQuery{
				Collection:  edgeColl,
				Limit:       4,
				MaxScanDocs: 3,
			}); !errors.Is(err, ErrScanLimitExceeded) {
				t.Fatalf("%s Query(Limit=4, MaxScanDocs=3) err = %v, want ErrScanLimitExceeded", ns.name, err)
			}

			if _, _, err := qs.Query(ctx, StructuredQuery{
				Collection:  edgeColl,
				MaxScanDocs: 3,
			}); !errors.Is(err, ErrScanLimitExceeded) {
				t.Fatalf("%s Query(Limit=0, MaxScanDocs=3) err = %v, want ErrScanLimitExceeded", ns.name, err)
			}
		}
	})
}

type storeWithoutQueryStore struct {
	Store
}

func TestQueryFallbackLimitEqualsMaxScanDocs(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	defer mem.Close()

	for i := 0; i < 4; i++ {
		if _, err := mem.Put(ctx, &Document{
			Collection: "Items",
			ID:         fmt.Sprintf("k%d", i),
			Fields:     map[string]any{"n": int64(i)},
		}, Precondition{}); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}

	wrapped := storeWithoutQueryStore{Store: mem}
	docs, hasMore, err := QueryFallback(ctx, wrapped, StructuredQuery{
		Collection:  "Items",
		Limit:       3,
		MaxScanDocs: 3,
	})
	if err != nil || !hasMore || len(docs) != 3 {
		t.Fatalf("QueryFallback(Limit=3, MaxScanDocs=3) = (%d, %v, %v), want (3, true, nil)", len(docs), hasMore, err)
	}

	if _, _, err := QueryFallback(ctx, wrapped, StructuredQuery{
		Collection:  "Items",
		Limit:       4,
		MaxScanDocs: 3,
	}); !errors.Is(err, ErrScanLimitExceeded) {
		t.Fatalf("QueryFallback(Limit=4, MaxScanDocs=3) err = %v, want ErrScanLimitExceeded", err)
	}
}

func TestJSONCodecLosslessTypes(t *testing.T) {
	ts := time.Date(2026, 11, 30, 12, 34, 56, 789000000, time.UTC)
	fields := map[string]any{
		"str":    "hello",
		"bool":   true,
		"flt":    12.5,
		"bin":    []byte{0xde, 0xad, 0xbe, 0xef},
		"emptyB": []byte{},
		"smallI": int64(42),
		"edgeI":  int64(9007199254740992),
		"bigPos": int64(9007199254740993),
		"bigNeg": int64(-9007199254740993),
		"maxI":   int64(math.MaxInt64),
		"minI":   int64(math.MinInt64),
		"ts":     ts,
		"arr":    []any{int64(9007199254740993), []byte("abc"), ts, "text"},
		"bs":     [][]byte{[]byte("a"), []byte("b")},
		"nested": map[string]any{
			"bin": []byte("nested-bin"),
			"big": int64(9007199254740995),
		},
	}

	raw, err := encodeStoreFieldsJSON(fields)
	if err != nil {
		t.Fatalf("encodeStoreFieldsJSON: %v", err)
	}

	// Verify native paths remain at top-level JSON keys for BILINGUAL_NATIVE and Spanner JSON_VALUE.
	var wire map[string]any
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if wire["str"] != "hello" || wire["bin"] != "3q2+7w==" {
		t.Fatalf("unexpected native wire JSON: %+v", wire)
	}
	if _, ok := wire[bridgeTypesField]; !ok {
		t.Fatalf("expected %s metadata in wire JSON", bridgeTypesField)
	}

	// Simulate Bigtable readback (decodeStoreFieldsJSON).
	btDecoded, err := decodeStoreFieldsJSON(raw)
	if err != nil {
		t.Fatalf("decodeStoreFieldsJSON: %v", err)
	}
	if _, leaked := btDecoded[bridgeTypesField]; leaked {
		t.Fatalf("decodeStoreFieldsJSON leaked %s", bridgeTypesField)
	}
	if !reflect.DeepEqual(btDecoded["bin"], []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("Bigtable bin = %#v", btDecoded["bin"])
	}
	if !reflect.DeepEqual(btDecoded["emptyB"], []byte{}) {
		t.Fatalf("Bigtable emptyB = %#v", btDecoded["emptyB"])
	}
	if btDecoded["bigPos"] != int64(9007199254740993) || btDecoded["bigNeg"] != int64(-9007199254740993) {
		t.Fatalf("Bigtable big ints = (%#v, %#v)", btDecoded["bigPos"], btDecoded["bigNeg"])
	}
	if btDecoded["maxI"] != int64(math.MaxInt64) || btDecoded["minI"] != int64(math.MinInt64) {
		t.Fatalf("Bigtable max/min ints = (%#v, %#v)", btDecoded["maxI"], btDecoded["minI"])
	}
	if gotTS, ok := btDecoded["ts"].(time.Time); !ok || !gotTS.Equal(ts) {
		t.Fatalf("Bigtable ts = %#v", btDecoded["ts"])
	}

	// Simulate Spanner NullJSON readback (all numbers become float64 before restoreStoreFieldsMap).
	spRestored := restoreStoreFieldsMap(wire)
	if _, leaked := spRestored[bridgeTypesField]; leaked {
		t.Fatalf("restoreStoreFieldsMap leaked %s", bridgeTypesField)
	}
	if !reflect.DeepEqual(spRestored["bin"], []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("Spanner bin = %#v", spRestored["bin"])
	}
	if spRestored["smallI"] != int64(42) || spRestored["edgeI"] != int64(9007199254740992) {
		t.Fatalf("Spanner int64 = (%#v, %#v)", spRestored["smallI"], spRestored["edgeI"])
	}
	if spRestored["bigPos"] != int64(9007199254740993) || spRestored["bigNeg"] != int64(-9007199254740993) {
		t.Fatalf("Spanner big ints = (%#v, %#v)", spRestored["bigPos"], spRestored["bigNeg"])
	}
	if spRestored["maxI"] != int64(math.MaxInt64) || spRestored["minI"] != int64(math.MinInt64) {
		t.Fatalf("Spanner max/min ints = (%#v, %#v)", spRestored["maxI"], spRestored["minI"])
	}
	if gotTS, ok := spRestored["ts"].(time.Time); !ok || !gotTS.Equal(ts) {
		t.Fatalf("Spanner ts = %#v", spRestored["ts"])
	}
	arr := spRestored["arr"].([]any)
	if arr[0] != int64(9007199254740993) || !bytes.Equal(arr[1].([]byte), []byte("abc")) {
		t.Fatalf("Spanner arr = %#v", arr)
	}
	nested := spRestored["nested"].(map[string]any)
	if !bytes.Equal(nested["bin"].([]byte), []byte("nested-bin")) || nested["big"] != int64(9007199254740995) {
		t.Fatalf("Spanner nested = %#v", nested)
	}

	// Sparse check: plain JSON types omit "_bridge_types".
	plainRaw, err := encodeStoreFieldsJSON(map[string]any{"a": "s", "b": true, "c": 1.5})
	if err != nil {
		t.Fatalf("encodeStoreFieldsJSON plain: %v", err)
	}
	if strings.Contains(string(plainRaw), bridgeTypesField) {
		t.Fatalf("expected plain fields to omit %s, got %s", bridgeTypesField, string(plainRaw))
	}
}

func TestFirestoreQueryOrderByMissingFieldAndMaxScanCap(t *testing.T) {
	ctx := context.Background()
	prefix := "projects/test-proj/databases/(default)/documents/Items/"
	nowTS := timestamppb.Now()
	fake := &fakeCompositeIndexFirestore{
		parentPrefix: prefix,
		docs: []*firestorepb.Document{
			{
				Name:       prefix + "d1",
				CreateTime: nowTS,
				UpdateTime: nowTS,
				Fields: map[string]*firestorepb.Value{
					"sortVal": {ValueType: &firestorepb.Value_IntegerValue{IntegerValue: 20}},
				},
			},
			{
				Name:       prefix + "d2",
				CreateTime: nowTS,
				UpdateTime: nowTS,
				Fields: map[string]*firestorepb.Value{
					"sortVal": {ValueType: &firestorepb.Value_IntegerValue{IntegerValue: 10}},
				},
			},
			{
				Name:       prefix + "d3",
				CreateTime: nowTS,
				UpdateTime: nowTS,
				Fields: map[string]*firestorepb.Value{
					"other": {ValueType: &firestorepb.Value_StringValue{StringValue: "missing-sort"}},
				},
			},
		},
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	defer lis.Close()
	grpcSrv := grpc.NewServer()
	firestorepb.RegisterFirestoreServer(grpcSrv, fake)
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()

	fs, err := NewFirestoreStore(ctx, FirestoreConfig{
		ProjectID:     "test-proj",
		DatabaseID:    "(default)",
		ClientOptions: []option.ClientOption{option.WithGRPCConn(conn)},
	})
	if err != nil {
		t.Fatalf("NewFirestoreStore: %v", err)
	}
	defer fs.Close()

	docs, hasMore, err := fs.Query(ctx, StructuredQuery{
		Collection:  "Items",
		OrderBy:     []SortClause{{Path: "sortVal", Descending: false}},
		MaxScanDocs: 3,
	})
	if err != nil || hasMore {
		t.Fatalf("OrderBy query = (%v, %v, %v)", docs, hasMore, err)
	}
	if len(docs) != 3 || docs[0].ID != "d3" || docs[1].ID != "d2" || docs[2].ID != "d1" {
		t.Fatalf("expected [d3, d2, d1] (including missing sortVal doc), got %+v", docs)
	}
	if fake.compositeOps.Load() != 0 {
		t.Fatalf("expected 0 composite index OrderByPath pushes, got %d", fake.compositeOps.Load())
	}

	if _, _, err := fs.Query(ctx, StructuredQuery{
		Collection:  "Items",
		OrderBy:     []SortClause{{Path: "sortVal", Descending: false}},
		MaxScanDocs: 2,
	}); !errors.Is(err, ErrScanLimitExceeded) {
		t.Fatalf("expected ErrScanLimitExceeded when OrderBy scan exceeds MaxScanDocs=2, got %v", err)
	}
}
