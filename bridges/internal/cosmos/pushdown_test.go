package cosmos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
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
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/semantics"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

func newTestCosmosPipelineWithStore(t *testing.T, store nosqlstore.Store, maxResidual int, unlimited bool) (*bridgecore.Pipeline, *telemetry.Metrics) {
	t.Helper()
	tel, err := telemetry.Init(context.Background(), telemetry.Config{
		ServiceName: "azure-cosmos-nosql-pushdown-test",
		BridgeName:  "azure-cosmos-nosql",
	})
	if err != nil {
		t.Fatalf("telemetry.Init: %v", err)
	}
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	semEval, err := semantics.NewEvaluator(semantics.DefaultConfig(), "azure-cosmos-nosql", tel.Metrics, tel.Logger)
	if err != nil {
		t.Fatalf("semantics.NewEvaluator: %v", err)
	}

	emitter, err := audit.NewEmitter(audit.Config{
		Sink: audit.NewJSONWriterSink(io.Discard),
	})
	if err != nil {
		t.Fatalf("audit.NewEmitter: %v", err)
	}

	cat := NewDefaultCatalog()
	cat.EnsureDatabase("shop")
	cat.EnsureContainer("shop", ContainerSchema{
		ID:           "orders",
		PartitionKey: PartitionKeyDef{Paths: []string{"/pk"}},
	})
	cat.EnsureTable("vectable")

	handler := NewHandler(store, cat, Config{
		BridgeName:            "azure-cosmos-nosql",
		TerraformModule:       "//terraform/modules/azure-cosmos-nosql",
		SchemaMode:            codec.SchemaModeBilingualNative,
		OverflowMode:          OverflowAutoChunk,
		StrictLimit:           true,
		MaxResidualScanDocs:   maxResidual,
		UnlimitedResidualScan: unlimited,
		AdvertisedEndpoint:    "127.0.0.1:8082",
		Metrics:               tel.Metrics,
		Semantics:             semEval,
	})

	cfg := bridgecore.Config{
		BridgeName:            "azure-cosmos-nosql",
		ServiceVersion:        "test",
		ListenAddr:            "127.0.0.1:0",
		AuthMode:              auth.AuthModeWorkloadPassthrough,
		GCPProjectID:          "test-project",
		SchemaMode:            codec.SchemaModeBilingualNative,
		Semantics:             semantics.DefaultConfig(),
		MaxResidualScanDocs:   maxResidual,
		UnlimitedResidualScan: unlimited,
		CPGuard: cpguard.Config{
			AutoProvisionDev:    true,
			AllowDestructiveDev: true,
			BridgeName:          "azure-cosmos-nosql",
			TerraformModule:     "//terraform/modules/azure-cosmos-nosql",
		},
	}

	p, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config:               cfg,
		Telemetry:            tel,
		AuditEmitter:         emitter,
		OperationClassifier:  handler.OperationClassifier,
		AuditTargetExtractor: handler.AuditTargetExtractor,
		GCPBackendName:       store.BackendName(),
		ErrorHandler:         handler.HandleError,
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	return p, tel.Metrics
}

// fakePushdownFirestore simulates Firestore RunQuery (evaluating __name__ + FieldFilter)
// and optional FailedPrecondition composite index errors for 2,000-doc spy read tests.
type fakePushdownFirestore struct {
	firestorepb.UnimplementedFirestoreServer
	collections        map[string][]*firestorepb.Document
	failCompositeIndex atomic.Bool
	compositeAttempts  atomic.Int64
	fallbackScans      atomic.Int64
}

func (s *fakePushdownFirestore) RunQuery(req *firestorepb.RunQueryRequest, stream firestorepb.Firestore_RunQueryServer) error {
	sq := req.GetStructuredQuery()
	var collID string
	if len(sq.GetFrom()) > 0 {
		collID = sq.GetFrom()[0].GetCollectionId()
	}

	if s.failCompositeIndex.Load() && hasNonDocIDFilter(sq.GetWhere()) {
		s.compositeAttempts.Add(1)
		return status.Error(codes.FailedPrecondition, "The query requires a composite index.")
	}
	if hasNonDocIDFilter(sq.GetWhere()) {
		s.compositeAttempts.Add(1)
	} else {
		s.fallbackScans.Add(1)
	}

	docs := s.collections[collID]
	matched := make([]*firestorepb.Document, 0)
	for _, d := range docs {
		if evalFakeFSFilter(d, sq.GetWhere()) {
			matched = append(matched, d)
		}
	}

	if len(sq.GetOrderBy()) > 0 {
		ob := sq.GetOrderBy()[0]
		fp := ob.GetField().GetFieldPath()
		desc := ob.GetDirection() == firestorepb.StructuredQuery_DESCENDING
		sort.SliceStable(matched, func(i, j int) bool {
			var cmp int
			if fp == firestore.DocumentID {
				cmp = strings.Compare(matched[i].Name, matched[j].Name)
			} else {
				cmp = compareFSValues(matched[i].Fields[fp], matched[j].Fields[fp])
			}
			if desc {
				return cmp > 0
			}
			return cmp < 0
		})
	} else {
		sort.SliceStable(matched, func(i, j int) bool {
			return matched[i].Name < matched[j].Name
		})
	}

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

func hasNonDocIDFilter(f *firestorepb.StructuredQuery_Filter) bool {
	if f == nil {
		return false
	}
	switch ft := f.FilterType.(type) {
	case *firestorepb.StructuredQuery_Filter_CompositeFilter:
		for _, sub := range ft.CompositeFilter.GetFilters() {
			if hasNonDocIDFilter(sub) {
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

func evalFakeFSFilter(d *firestorepb.Document, f *firestorepb.StructuredQuery_Filter) bool {
	if f == nil {
		return true
	}
	switch ft := f.FilterType.(type) {
	case *firestorepb.StructuredQuery_Filter_CompositeFilter:
		for _, sub := range ft.CompositeFilter.GetFilters() {
			if !evalFakeFSFilter(d, sub) {
				return false
			}
		}
		return true
	case *firestorepb.StructuredQuery_Filter_FieldFilter:
		ff := ft.FieldFilter
		fp := ff.GetField().GetFieldPath()
		if fp == firestore.DocumentID {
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
			return true
		}
		actual, exists := d.Fields[fp]
		if !exists {
			return false
		}
		cmp := compareFSValues(actual, ff.GetValue())
		switch ff.Op {
		case firestorepb.StructuredQuery_FieldFilter_EQUAL:
			return cmp == 0
		case firestorepb.StructuredQuery_FieldFilter_NOT_EQUAL:
			return cmp != 0
		case firestorepb.StructuredQuery_FieldFilter_LESS_THAN:
			return cmp < 0
		case firestorepb.StructuredQuery_FieldFilter_LESS_THAN_OR_EQUAL:
			return cmp <= 0
		case firestorepb.StructuredQuery_FieldFilter_GREATER_THAN:
			return cmp > 0
		case firestorepb.StructuredQuery_FieldFilter_GREATER_THAN_OR_EQUAL:
			return cmp >= 0
		}
	}
	return true
}

func fsValueToFloat(v *firestorepb.Value) (float64, bool) {
	if v == nil {
		return 0, false
	}
	switch tv := v.ValueType.(type) {
	case *firestorepb.Value_IntegerValue:
		return float64(tv.IntegerValue), true
	case *firestorepb.Value_DoubleValue:
		return tv.DoubleValue, true
	}
	return 0, false
}

func compareFSValues(a, b *firestorepb.Value) int {
	if fa, okA := fsValueToFloat(a); okA {
		if fb, okB := fsValueToFloat(b); okB {
			if fa < fb {
				return -1
			}
			if fa > fb {
				return 1
			}
			return 0
		}
	}
	if sa, okA := a.ValueType.(*firestorepb.Value_StringValue); okA {
		if sb, okB := b.ValueType.(*firestorepb.Value_StringValue); okB {
			return strings.Compare(sa.StringValue, sb.StringValue)
		}
	}
	return 0
}

func TestCosmosAndTablePushdown2000DocsAndFailedPrecondition(t *testing.T) {
	ctx := context.Background()
	nowTS := timestamppb.Now()
	ordersPrefix := "projects/test-proj/databases/(default)/documents/orders/"
	tablePrefix := "projects/test-proj/databases/(default)/documents/vectable/"

	orderDocs := make([]*firestorepb.Document, 0, 2000)
	tableDocs := make([]*firestorepb.Document, 0, 2000)

	// Seed 2,000 Cosmos documents across 40 partitions (50 per partition) and
	// 2,000 Table entities across 40 partitions. Only 12 Cosmos docs have
	// status='open' AND amount > 100; only 6 Table entities in p1 have amount > 100.
	for i := 0; i < 2000; i++ {
		pk := fmt.Sprintf("p%d", i%40)
		id := fmt.Sprintf("doc-%04d", i)
		statusVal := "closed"
		amountVal := int64(50)
		if i < 12 {
			statusVal = "open"
			amountVal = int64(150 + i)
		}
		orderDocs = append(orderDocs, &firestorepb.Document{
			Name:       ordersPrefix + CosmosDocID(pk, id),
			CreateTime: nowTS,
			UpdateTime: nowTS,
			Fields: map[string]*firestorepb.Value{
				"id":     {ValueType: &firestorepb.Value_StringValue{StringValue: id}},
				"pk":     {ValueType: &firestorepb.Value_StringValue{StringValue: pk}},
				"status": {ValueType: &firestorepb.Value_StringValue{StringValue: statusVal}},
				"amount": {ValueType: &firestorepb.Value_IntegerValue{IntegerValue: amountVal}},
			},
		})

		rk := fmt.Sprintf("rk-%04d", i)
		tAmount := int64(20)
		if pk == "p1" && i < 240 { // 6 docs in p1 with i < 240
			tAmount = int64(200 + i)
		}
		tableDocs = append(tableDocs, &firestorepb.Document{
			Name:       tablePrefix + tableEntityDocID(pk, rk),
			CreateTime: nowTS,
			UpdateTime: nowTS,
			Fields: map[string]*firestorepb.Value{
				"PartitionKey": {ValueType: &firestorepb.Value_StringValue{StringValue: pk}},
				"RowKey":       {ValueType: &firestorepb.Value_StringValue{StringValue: rk}},
				"amount":       {ValueType: &firestorepb.Value_IntegerValue{IntegerValue: tAmount}},
			},
		})
	}

	fake := &fakePushdownFirestore{
		collections: map[string][]*firestorepb.Document{
			"orders":   orderDocs,
			"vectable": tableDocs,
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

	fs, err := nosqlstore.NewFirestoreStore(ctx, nosqlstore.FirestoreConfig{
		ProjectID:     "test-proj",
		DatabaseID:    "(default)",
		ClientOptions: []option.ClientOption{option.WithGRPCConn(conn)},
	})
	if err != nil {
		t.Fatalf("NewFirestoreStore: %v", err)
	}
	defer fs.Close()

	spy := nosqlstore.NewSpyStore(fs)
	pipe, metrics := newTestCosmosPipelineWithStore(t, spy, 50, false)

	// 1. Selective cross-partition Cosmos SQL pushes WHERE to FirestoreStore.Query -> reads O(matched) = 12 << 2000.
	spy.Reset()
	rSQL := doCosmosReq(t, pipe, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":            "application/query+json",
		"x-ms-documentdb-isquery": "true",
	}, []byte(`{"query":"SELECT * FROM c WHERE c.status = 'open' AND c.amount > 100 ORDER BY c.amount DESC"}`))
	if rSQL.Code != http.StatusOK {
		t.Fatalf("selective SQL status=%d body=%s", rSQL.Code, rSQL.Body.String())
	}
	var sqlResp struct {
		Documents []map[string]any `json:"Documents"`
		Count     int              `json:"_count"`
	}
	if err := json.Unmarshal(rSQL.Body.Bytes(), &sqlResp); err != nil {
		t.Fatalf("unmarshal SQL resp: %v", err)
	}
	if sqlResp.Count != 12 {
		t.Fatalf("expected 12 matched docs, got %d", sqlResp.Count)
	}
	if spy.ScannedRows.Load() != 12 {
		t.Fatalf("Cosmos SQL selective pushdown scanned %d rows, want 12 (<< 2000)", spy.ScannedRows.Load())
	}
	if got := scrapeCounterValue(t, metrics, telemetry.MetricNoSQLScanDocsTotal, "bridge", "azure-cosmos-nosql", "backend", "firestore", "mode", "pushdown"); got != 12 {
		t.Fatalf("scan docs metric = %v, want 12", got)
	}

	// 2. Table OData (PartitionKey eq 'p1' and amount gt 100) reads O(matched) = 6 << 2000.
	spy.Reset()
	rOData := doCosmosReq(t, pipe, http.MethodGet, "/vectable()?$filter=PartitionKey%20eq%20'p1'%20and%20amount%20gt%20100", nil, nil)
	if rOData.Code != http.StatusOK {
		t.Fatalf("OData pushdown status=%d body=%s", rOData.Code, rOData.Body.String())
	}
	var odataResp struct {
		Value []map[string]any `json:"value"`
	}
	if err := json.Unmarshal(rOData.Body.Bytes(), &odataResp); err != nil {
		t.Fatalf("unmarshal OData resp: %v", err)
	}
	if len(odataResp.Value) != 6 {
		t.Fatalf("expected 6 matched OData entities, got %d", len(odataResp.Value))
	}
	if spy.ScannedRows.Load() != 6 {
		t.Fatalf("OData pushdown scanned %d rows, want 6 (<< 2000)", spy.ScannedRows.Load())
	}

	// 3. Cross-partition unindexed query with MaxResidualScanDocs=50 rejects with 400 + bridge-semantic-strict.
	spy.Reset()
	rUnidx := doCosmosReq(t, pipe, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":            "application/query+json",
		"x-ms-documentdb-isquery": "true",
	}, []byte(`{"query":"SELECT * FROM c WHERE CONTAINS(c.status, 'op')"}`))
	if rUnidx.Code != http.StatusBadRequest {
		t.Fatalf("unindexed scan limit status=%d, want 400 body=%s", rUnidx.Code, rUnidx.Body.String())
	}
	if got := rUnidx.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
		t.Fatalf("%s = %q, want %q", errmap.HeaderBridgeErrorOrigin, got, errmap.OriginBridgeSemanticStrict)
	}
	if got := scrapeCounterValue(t, metrics, telemetry.MetricSemanticRejectionsTotal, "source_op", "QueryItems", "semantic_guard", semantics.GuardNoSQLResidualScanLimitExceeded, "mode", semantics.MetricModeStrictRejected); got != 1 {
		t.Fatalf("residual scan guard metric = %v, want 1", got)
	}

	// 4. FailedPrecondition fallback on single partition (50 docs <= MaxResidualScanDocs=50) preserves exact results + emits fallback metric.
	fake.failCompositeIndex.Store(true)
	spy.Reset()
	rFallback := doCosmosReq(t, pipe, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":            "application/query+json",
		"x-ms-documentdb-isquery": "true",
	}, []byte(`{"query":"SELECT * FROM c WHERE c.pk = 'p1' AND c.status = 'open' AND c.amount > 100"}`))
	if rFallback.Code != http.StatusOK {
		t.Fatalf("FailedPrecondition fallback status=%d body=%s", rFallback.Code, rFallback.Body.String())
	}
	var fbResp struct {
		Documents []map[string]any `json:"Documents"`
		Count     int              `json:"_count"`
	}
	_ = json.Unmarshal(rFallback.Body.Bytes(), &fbResp)
	if fbResp.Count != 1 || fbResp.Documents[0]["id"] != "doc-0001" {
		t.Fatalf("fallback unexpected docs: %+v", fbResp)
	}
	if got := scrapeCounterValue(t, metrics, telemetry.MetricNoSQLPushdownFallbacksTotal, "bridge", "azure-cosmos-nosql", "reason", "missing_composite_index"); got != 1 {
		t.Fatalf("missing_composite_index fallback metric = %v, want 1", got)
	}
}

func TestCosmosMemoryStorePKPushdownAndSubqueryStrictGuard(t *testing.T) {
	ctx := context.Background()
	mem := nosqlstore.NewMemoryStore()
	defer mem.Close()

	// Seed 2,000 docs across 40 partitions (50 per partition).
	for i := 0; i < 2000; i++ {
		pk := fmt.Sprintf("p%d", i%40)
		id := fmt.Sprintf("doc-%04d", i)
		statusVal := "closed"
		amountVal := int64(50)
		if pk == "p7" && i < 200 {
			statusVal = "open"
			amountVal = int64(250)
		}
		if _, err := mem.Put(ctx, &nosqlstore.Document{
			Collection: "orders",
			ID:         CosmosDocID(pk, id),
			Fields: map[string]any{
				"id":     id,
				"pk":     pk,
				"status": statusVal,
				"amount": amountVal,
			},
		}, nosqlstore.Precondition{}); err != nil {
			t.Fatalf("Put order: %v", err)
		}
	}

	spy := nosqlstore.NewSpyStore(mem)
	pipe, metrics := newTestCosmosPipelineWithStore(t, spy, 50, false)

	// Single-PK equality derived from WHERE (no partition header) reads only 50 docs (<< 2,000).
	spy.Reset()
	rPK := doCosmosReq(t, pipe, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":            "application/query+json",
		"x-ms-documentdb-isquery": "true",
	}, []byte(`{"query":"SELECT * FROM c WHERE c.pk = 'p7' AND c.status = 'open' AND c.amount > 100"}`))
	if rPK.Code != http.StatusOK {
		t.Fatalf("single-PK WHERE pushdown status=%d body=%s", rPK.Code, rPK.Body.String())
	}
	if spy.ScannedRows.Load() != 50 {
		t.Fatalf("single-PK WHERE scanned %d rows, want 50 (<< 2000)", spy.ScannedRows.Load())
	}

	// Subquery strict rejections: EXISTS(SELECT ...), ARRAY(SELECT ...), IN (SELECT ...).
	subqueries := []string{
		`SELECT * FROM c WHERE EXISTS(SELECT VALUE t FROM t IN c.tags)`,
		`SELECT ARRAY(SELECT VALUE t FROM t IN c.tags) AS tags FROM c`,
		`SELECT * FROM c WHERE c.id IN (SELECT VALUE o.id FROM o)`,
	}
	for _, q := range subqueries {
		body, _ := json.Marshal(map[string]any{"query": q})
		rr := doCosmosReq(t, pipe, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
			"Content-Type":                 "application/query+json",
			"x-ms-documentdb-isquery":      "true",
			"x-ms-documentdb-partitionkey": `["p7"]`,
		}, body)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("subquery %q status=%d, want 400 body=%s", q, rr.Code, rr.Body.String())
		}
		if rr.Header().Get("x-ms-substatus") != "1001" {
			t.Fatalf("subquery %q substatus=%q, want 1001", q, rr.Header().Get("x-ms-substatus"))
		}
		if rr.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeSemanticStrict) {
			t.Fatalf("subquery %q origin=%q, want %q", q, rr.Header().Get(errmap.HeaderBridgeErrorOrigin), errmap.OriginBridgeSemanticStrict)
		}
	}
	if got := scrapeCounterValue(t, metrics, telemetry.MetricSemanticRejectionsTotal, "source_op", "QueryItems", "semantic_guard", semantics.GuardCosmosUnsupportedSQLBuiltin, "mode", semantics.MetricModeStrictRejected); got != float64(len(subqueries)) {
		t.Fatalf("subquery semantic rejection metric = %v, want %d", got, len(subqueries))
	}
}

func TestCosmosSQLSection81BuiltinsAndODataBinaryLiteral(t *testing.T) {
	docs := []map[string]any{
		{
			"id":       "d1",
			"score":    85,
			"dt":       "2024-03-15T10:30:00Z",
			"dtEnd":    "2024-03-18T12:30:00Z",
			"nullable": nil,
			"present":  "ok",
			"payload":  "deadbeef",
		},
	}

	req := SQLQueryRequest{
		Query: `SELECT
			IIF(c.score >= 80, 'pass', 'fail') AS grade,
			(c.missing ?? c.nullable ?? 'fallback') AS coalNull,
			(c.missing ?? c.present ?? 'fallback') AS coalVal,
			DateTimeAdd('dd', 2, c.dt) AS added,
			DateTimeDiff('dd', c.dt, c.dtEnd) AS diffDays,
			DateTimeFromParts(2024, 3, 15, 10, 30, 0, 0) AS built,
			DateTimePart('mm', c.dt) AS monthNum,
			DateTimeToTicks('1970-01-01T00:00:00Z') AS epochTicks,
			DateTimeToTimestamp('1970-01-01T00:00:01Z') AS tsMs
		FROM c`,
	}
	res, _, err := ExecuteCosmosSQL(req, docs, 0, "")
	if err != nil {
		t.Fatalf("ExecuteCosmosSQL: %v", err)
	}
	if len(res) != 1 {
		t.Fatalf("expected 1 row, got %d", len(res))
	}
	row := res[0].(map[string]any)
	if row["grade"] != "pass" {
		t.Fatalf("IIF grade = %v, want pass", row["grade"])
	}
	if row["coalNull"] != nil {
		t.Fatalf("??(undefined, null, 'fallback') = %v, want nil", row["coalNull"])
	}
	if row["coalVal"] != "ok" {
		t.Fatalf("??(undefined, 'ok', 'fallback') = %v, want ok", row["coalVal"])
	}
	// Real Cosmos DB rejects SQL COALESCE(...) (uses ?? instead); verify UnsupportedSQLBuiltinError.
	qCoal, err := ParseCosmosSQL(`SELECT COALESCE(c.missing, 'fallback') FROM c`)
	if err != nil {
		t.Fatalf("ParseCosmosSQL COALESCE: %v", err)
	}
	var uerr *UnsupportedSQLBuiltinError
	if verr := ValidateCosmosSQLAST(qCoal); !errors.As(verr, &uerr) {
		t.Fatalf("expected UnsupportedSQLBuiltinError for COALESCE, got %v", verr)
	}
	if row["added"] != "2024-03-17T10:30:00.0000000Z" {
		t.Fatalf("DateTimeAdd = %v", row["added"])
	}
	if row["diffDays"] != int64(3) {
		t.Fatalf("DateTimeDiff = %v", row["diffDays"])
	}
	if row["built"] != "2024-03-15T10:30:00.0000000Z" {
		t.Fatalf("DateTimeFromParts = %v", row["built"])
	}
	if row["monthNum"] != int64(3) {
		t.Fatalf("DateTimePart = %v", row["monthNum"])
	}
	if row["epochTicks"] != int64(621355968000000000) {
		t.Fatalf("DateTimeToTicks = %v", row["epochTicks"])
	}
	if row["tsMs"] != int64(1000) {
		t.Fatalf("DateTimeToTimestamp = %v", row["tsMs"])
	}

	// Verify OData binary'...' literal alias parses and evaluates identically to X'...'.
	expr, err := parseODataFilter(`PartitionKey eq 'p1' and payload eq binary'deadbeef'`)
	if err != nil {
		t.Fatalf("parseODataFilter binary'...': %v", err)
	}
	if !isTruthy(evalODataFilter(expr, map[string]any{"PartitionKey": "p1", "payload": "3q2+7w=="})) {
		t.Fatal("expected binary'deadbeef' filter to match base64 Edm.Binary")
	}
}

func TestPlanCosmosPushdownConservativeOrderAndLimit(t *testing.T) {
	schema := ContainerSchema{
		ID:           "orders",
		PartitionKey: PartitionKeyDef{Paths: []string{"/pk"}},
	}

	// Conjunctive flat query pushes Filters, OrderBy, and Limit.
	qFlat, err := ParseCosmosSQL(`SELECT TOP 5 * FROM c WHERE c.status = 'open' AND c.amount > 10 ORDER BY c.amount DESC`)
	if err != nil {
		t.Fatalf("ParseCosmosSQL flat: %v", err)
	}
	pFlat := planCosmosPushdown(qFlat, schema, nil, "", false, codec.SchemaModeBilingualNative, 0, "", 100)
	if pFlat.hasResidual || !pFlat.canPushLimit || pFlat.query.Limit != 5 || len(pFlat.query.OrderBy) != 1 || len(pFlat.query.Filters) != 2 {
		t.Fatalf("unexpected flat pushdown plan: %+v", pFlat)
	}

	// Non-conjunctive OR keeps hasResidual=true and withholds Limit/OrderBy.
	qOr, err := ParseCosmosSQL(`SELECT TOP 5 * FROM c WHERE c.status = 'open' OR c.amount > 10 ORDER BY c.amount DESC`)
	if err != nil {
		t.Fatalf("ParseCosmosSQL OR: %v", err)
	}
	pOr := planCosmosPushdown(qOr, schema, nil, "", false, codec.SchemaModeBilingualNative, 0, "", 100)
	if !pOr.hasResidual || pOr.canPushLimit || pOr.query.Limit != 0 || len(pOr.query.OrderBy) != 0 {
		t.Fatalf("unexpected OR pushdown plan: %+v", pOr)
	}

	// DISTINCT withholds Limit pushdown.
	qDist, err := ParseCosmosSQL(`SELECT DISTINCT TOP 5 c.status FROM c WHERE c.amount > 10`)
	if err != nil {
		t.Fatalf("ParseCosmosSQL DISTINCT: %v", err)
	}
	pDist := planCosmosPushdown(qDist, schema, nil, "", false, codec.SchemaModeBilingualNative, 0, "", 100)
	if pDist.canPushLimit || pDist.query.Limit != 0 {
		t.Fatalf("DISTINCT must not push Limit: %+v", pDist)
	}
}

func TestCosmosRemediationRegressionSuites(t *testing.T) {
	mem := nosqlstore.NewMemoryStore()
	defer mem.Close()
	spy := nosqlstore.NewSpyStore(mem)
	pipe, _ := newTestCosmosPipelineWithStore(t, spy, 100, false)

	// 1. > 1 MiB AUTO_CHUNK doc found by filtered SQL query pushdown.
	bigBlob := strings.Repeat("x", 1100*1024)
	bigDocRaw, _ := json.Marshal(map[string]any{
		"id":     "big-1",
		"pk":     "pbig",
		"status": "open",
		"amount": 500,
		"blob":   bigBlob,
	})
	rrCreateBig := doCosmosReq(t, pipe, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["pbig"]`,
	}, bigDocRaw)
	if rrCreateBig.Code != http.StatusCreated {
		t.Fatalf("create >1MiB doc status=%d body=%s", rrCreateBig.Code, rrCreateBig.Body.String())
	}

	rrSmall := doCosmosReq(t, pipe, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["pbig"]`,
	}, []byte(`{"id":"small-1","pk":"pbig","status":"open","amount":200}`))
	if rrSmall.Code != http.StatusCreated {
		t.Fatalf("create small doc status=%d body=%s", rrSmall.Code, rrSmall.Body.String())
	}

	rrQueryBig := doCosmosReq(t, pipe, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/query+json",
		"x-ms-documentdb-isquery":      "true",
		"x-ms-documentdb-partitionkey": `["pbig"]`,
	}, []byte(`{"query":"SELECT VALUE c.id FROM c WHERE c.status = 'open' ORDER BY c.amount DESC"}`))
	if rrQueryBig.Code != http.StatusOK {
		t.Fatalf("query >1MiB doc status=%d body=%s", rrQueryBig.Code, rrQueryBig.Body.String())
	}
	var qBigResp struct {
		Documents []string `json:"Documents"`
	}
	if err := json.Unmarshal(rrQueryBig.Body.Bytes(), &qBigResp); err != nil {
		t.Fatalf("unmarshal >1MiB query resp: %v", err)
	}
	if len(qBigResp.Documents) != 2 || qBigResp.Documents[0] != "big-1" || qBigResp.Documents[1] != "small-1" {
		t.Fatalf("AUTO_CHUNK query docs = %v, want [big-1 small-1]", qBigResp.Documents)
	}

	// 2. Cross-type < / > / BETWEEN parity (must return empty/undefined, never rank-compare strings > numbers).
	rrCrossSeed := doCosmosReq(t, pipe, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["pcmp"]`,
	}, []byte(`{"id":"cmp-str","pk":"pcmp","str":"hello","num":9007199254740993}`))
	if rrCrossSeed.Code != http.StatusCreated {
		t.Fatalf("seed pcmp doc status=%d body=%s", rrCrossSeed.Code, rrCrossSeed.Body.String())
	}
	rrCrossSeed2 := doCosmosReq(t, pipe, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["pcmp"]`,
	}, []byte(`{"id":"cmp-num2","pk":"pcmp","str":"world","num":9007199254740992}`))
	if rrCrossSeed2.Code != http.StatusCreated {
		t.Fatalf("seed pcmp doc2 status=%d body=%s", rrCrossSeed2.Code, rrCrossSeed2.Body.String())
	}

	rrCrossType := doCosmosReq(t, pipe, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/query+json",
		"x-ms-documentdb-isquery":      "true",
		"x-ms-documentdb-partitionkey": `["pcmp"]`,
	}, []byte(`{"query":"SELECT VALUE c.id FROM c WHERE c.str > 10 OR c.str < 999 OR c.str BETWEEN 1 AND 'z'"}`))
	if rrCrossType.Code != http.StatusOK {
		t.Fatalf("cross-type query status=%d body=%s", rrCrossType.Code, rrCrossType.Body.String())
	}
	var crossResp struct {
		Documents []string `json:"Documents"`
	}
	_ = json.Unmarshal(rrCrossType.Body.Bytes(), &crossResp)
	if len(crossResp.Documents) != 0 {
		t.Fatalf("cross-type comparison returned %v, want []", crossResp.Documents)
	}

	// 3. 2^53+1 inequality + parameterized query (> 9007199254740992 matches ONLY 9007199254740993).
	rrInt64 := doCosmosReq(t, pipe, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/query+json",
		"x-ms-documentdb-isquery":      "true",
		"x-ms-documentdb-partitionkey": `["pcmp"]`,
	}, []byte(`{"query":"SELECT VALUE c.id FROM c WHERE c.num > @min ORDER BY c.num DESC","parameters":[{"name":"@min","value":9007199254740992}]}`))
	if rrInt64.Code != http.StatusOK {
		t.Fatalf("2^53+1 query status=%d body=%s", rrInt64.Code, rrInt64.Body.String())
	}
	var int64Resp struct {
		Documents []string `json:"Documents"`
	}
	_ = json.Unmarshal(rrInt64.Body.Bytes(), &int64Resp)
	if len(int64Resp.Documents) != 1 || int64Resp.Documents[0] != "cmp-str" {
		t.Fatalf("2^53+1 > @min returned %v, want [cmp-str]", int64Resp.Documents)
	}

	// 4. Patch missing leading '/' enforces RFC 6901 -> 400 + X-Bridge-Error-Origin: bridge-semantic-strict.
	rrPatchNoSlash := doCosmosReq(t, pipe, http.MethodPatch, "/dbs/shop/colls/orders/docs/cmp-str", map[string]string{
		"Content-Type":                 "application/json_patch+json",
		"x-ms-documentdb-partitionkey": `["pcmp"]`,
	}, []byte(`{"operations":[{"op":"set","path":"no-leading-slash","value":1}]}`))
	if rrPatchNoSlash.Code != http.StatusBadRequest {
		t.Fatalf("patch missing leading slash status=%d, want 400 body=%s", rrPatchNoSlash.Code, rrPatchNoSlash.Body.String())
	}
	if got := rrPatchNoSlash.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
		t.Fatalf("patch missing slash %s = %q, want %q", errmap.HeaderBridgeErrorOrigin, got, errmap.OriginBridgeSemanticStrict)
	}

	// 5. Table OData: RowKey lt with ~x~ keys, RowKey eq ~x~, 2^53+1 entity query, cross-type lt, malformed $filter strict origin.
	for _, ent := range []string{
		`{"PartitionKey":"pt","RowKey":"a01","n":9007199254740992,"s":"hello"}`,
		`{"PartitionKey":"pt","RowKey":"a 1","n":9007199254740993,"s":"hello"}`,
		`{"PartitionKey":"pt","RowKey":"c01","n":10,"s":"hello"}`,
	} {
		rrIns := doCosmosReq(t, pipe, http.MethodPost, "/vectable", map[string]string{
			"Content-Type": "application/json",
			"Accept":       "application/json;odata=minimalmetadata",
		}, []byte(ent))
		if rrIns.Code != http.StatusCreated {
			t.Fatalf("insert OData entity status=%d body=%s", rrIns.Code, rrIns.Body.String())
		}
	}

	rrODataLt := doCosmosReq(t, pipe, http.MethodGet, `/vectable()?$filter=PartitionKey%20eq%20'pt'%20and%20RowKey%20lt%20'b'`, nil, nil)
	if rrODataLt.Code != http.StatusOK {
		t.Fatalf("OData RowKey lt status=%d body=%s", rrODataLt.Code, rrODataLt.Body.String())
	}
	var odLtResp struct {
		Value []map[string]any `json:"value"`
	}
	_ = json.Unmarshal(rrODataLt.Body.Bytes(), &odLtResp)
	if len(odLtResp.Value) != 2 || odLtResp.Value[0]["RowKey"] != "a 1" || odLtResp.Value[1]["RowKey"] != "a01" {
		t.Fatalf("OData RowKey lt 'b' got %+v, want [a 1, a01]", odLtResp.Value)
	}

	rrODataEqX := doCosmosReq(t, pipe, http.MethodGet, `/vectable()?$filter=PartitionKey%20eq%20'pt'%20and%20RowKey%20eq%20'a%201'`, nil, nil)
	if rrODataEqX.Code != http.StatusOK {
		t.Fatalf("OData RowKey eq ~x~ status=%d body=%s", rrODataEqX.Code, rrODataEqX.Body.String())
	}
	var odEqResp struct {
		Value []map[string]any `json:"value"`
	}
	_ = json.Unmarshal(rrODataEqX.Body.Bytes(), &odEqResp)
	if len(odEqResp.Value) != 1 || odEqResp.Value[0]["RowKey"] != "a 1" {
		t.Fatalf("OData RowKey eq 'a 1' got %+v, want [a 1]", odEqResp.Value)
	}

	rrODataInt64 := doCosmosReq(t, pipe, http.MethodGet, `/vectable()?$filter=PartitionKey%20eq%20'pt'%20and%20n%20gt%209007199254740992L%20and%20not%20(s%20gt%2010)`, nil, nil)
	if rrODataInt64.Code != http.StatusOK {
		t.Fatalf("OData 2^53+1 status=%d body=%s", rrODataInt64.Code, rrODataInt64.Body.String())
	}
	var odI64Resp struct {
		Value []map[string]any `json:"value"`
	}
	_ = json.Unmarshal(rrODataInt64.Body.Bytes(), &odI64Resp)
	if len(odI64Resp.Value) != 1 || odI64Resp.Value[0]["RowKey"] != "a 1" {
		t.Fatalf("OData n > 2^53 got %+v, want [a 1]", odI64Resp.Value)
	}

	rrODataBad := doCosmosReq(t, pipe, http.MethodGet, `/vectable()?$filter=PartitionKey%20eq%20'unterminated`, nil, nil)
	if rrODataBad.Code != http.StatusBadRequest {
		t.Fatalf("OData malformed $filter status=%d, want 400 body=%s", rrODataBad.Code, rrODataBad.Body.String())
	}
	if got := rrODataBad.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
		t.Fatalf("OData malformed $filter %s = %q, want %q", errmap.HeaderBridgeErrorOrigin, got, errmap.OriginBridgeSemanticStrict)
	}
}

var _ = time.UTC
