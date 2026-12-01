package ddb

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"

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

func newSpyTestPipeline(t *testing.T, maxScanDocs int, unlimited bool, backendProfile string) (*bridgecore.Pipeline, *nosqlstore.SpyStore, *Handler, *telemetry.Metrics) {
	t.Helper()
	mem := nosqlstore.NewMemoryStore()
	spy := nosqlstore.NewSpyStore(mem)
	t.Cleanup(func() { _ = spy.Close() })

	tel, err := telemetry.Init(context.Background(), telemetry.Config{
		ServiceName: "aws-dynamodb-pushdown-test",
		BridgeName:  "aws-dynamodb",
	})
	if err != nil {
		t.Fatalf("telemetry.Init: %v", err)
	}
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	semEval, err := semantics.NewEvaluator(semantics.DefaultConfig(), "aws-dynamodb", tel.Metrics, tel.Logger)
	if err != nil {
		t.Fatalf("semantics.NewEvaluator: %v", err)
	}

	emitter, err := audit.NewEmitter(audit.Config{
		Sink: audit.NewJSONWriterSink(io.Discard),
	})
	if err != nil {
		t.Fatalf("audit.NewEmitter: %v", err)
	}

	handler := NewHandler(spy, NewDefaultCatalog(), Config{
		BridgeName:            "aws-dynamodb",
		TerraformModule:       "//terraform/modules/aws-dynamodb",
		SchemaMode:            codec.SchemaModeBilingualNative,
		BackendProfile:        backendProfile,
		StrictItemLimit:       true,
		MaxResidualScanDocs:   maxScanDocs,
		UnlimitedResidualScan: unlimited,
		AdvertisedEndpoint:    "127.0.0.1:8081",
		Metrics:               tel.Metrics,
		Semantics:             semEval,
	})

	cfg := bridgecore.Config{
		BridgeName:            "aws-dynamodb",
		ServiceVersion:        "test",
		ListenAddr:            "127.0.0.1:0",
		AuthMode:              auth.AuthModeWorkloadPassthrough,
		GCPProjectID:          "test-project",
		SchemaMode:            codec.SchemaModeBilingualNative,
		MaxResidualScanDocs:   maxScanDocs,
		UnlimitedResidualScan: unlimited,
		Semantics:             semantics.DefaultConfig(),
		CPGuard: cpguard.Config{
			AutoProvisionDev:    true,
			AllowDestructiveDev: true,
			BridgeName:          "aws-dynamodb",
			TerraformModule:     "//terraform/modules/aws-dynamodb",
		},
	}

	p, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config:               cfg,
		Telemetry:            tel,
		AuditEmitter:         emitter,
		OperationClassifier:  handler.OperationClassifier,
		AuditTargetExtractor: handler.AuditTargetExtractor,
		GCPBackendName:       spy.BackendName(),
		ErrorHandler:         handler.HandleError,
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	return p, spy, handler, tel.Metrics
}

func seed2000Orders(t *testing.T, p *bridgecore.Pipeline) {
	t.Helper()
	// Seed 2,000 documents: 20 partitions (P#00..P#19) x 100 sort keys (SK#000..SK#099).
	// GSI1PK spans 100 tenants (TENANT#000..TENANT#099), 20 items each, with GSI1SK = ORD#0000..ORD#1999.
	const batchSize = 25
	var batch []map[string]any
	flush := func() {
		if len(batch) == 0 {
			return
		}
		rr := doJSONOp(t, p, "BatchWriteItem", map[string]any{
			"RequestItems": map[string]any{
				"Orders": batch,
			},
		})
		if rr.Code != http.StatusOK {
			t.Fatalf("BatchWriteItem seed status=%d body=%s", rr.Code, rr.Body.String())
		}
		batch = batch[:0]
	}

	for i := 0; i < 2000; i++ {
		part := i / 100
		seq := i % 100
		tenant := i % 100
		item := Item{
			"PK":     StringAV(fmt.Sprintf("P#%02d", part)),
			"SK":     StringAV(fmt.Sprintf("SK#%03d", seq)),
			"GSI1PK": StringAV(fmt.Sprintf("TENANT#%03d", tenant)),
			"GSI1SK": StringAV(fmt.Sprintf("ORD#%04d", i)),
			"amount": NumAV(fmt.Sprintf("%d", (i%50)+1)),
			"status": StringAV([]string{"open", "closed"}[i%2]),
		}
		batch = append(batch, map[string]any{
			"PutRequest": map[string]any{"Item": item},
		})
		if len(batch) == batchSize {
			flush()
		}
	}
	flush()
}

func TestDDB2000DocPushdownSpyGates(t *testing.T) {
	p, spy, _, metrics := newSpyTestPipeline(t, 50, false, "")
	seed2000Orders(t, p)

	// 1) Base-table Query with SK BETWEEN + Limit: 10 -> ScannedRows <= 15, Scans == 1.
	t.Run("BaseTable_Query_SK_Between_Limit10", func(t *testing.T) {
		spy.Reset()
		rr := doJSONOp(t, p, "Query", map[string]any{
			"TableName":              "Orders",
			"KeyConditionExpression": "PK = :pk AND SK BETWEEN :lo AND :hi",
			"ExpressionAttributeValues": Item{
				":pk": StringAV("P#05"),
				":lo": StringAV("SK#020"),
				":hi": StringAV("SK#050"),
			},
			"Limit": 10,
		})
		if rr.Code != http.StatusOK {
			t.Fatalf("Query status=%d body=%s", rr.Code, rr.Body.String())
		}
		var out struct {
			Items            []Item `json:"Items"`
			Count            int    `json:"Count"`
			ScannedCount     int    `json:"ScannedCount"`
			LastEvaluatedKey Item   `json:"LastEvaluatedKey"`
		}
		if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
			t.Fatalf("unmarshal Query: %v", err)
		}
		if out.Count != 10 || out.ScannedCount != 10 || len(out.Items) != 10 {
			t.Fatalf("unexpected counts: count=%d scanned=%d len=%d", out.Count, out.ScannedCount, len(out.Items))
		}
		if *out.Items[0]["SK"].S != "SK#020" || *out.Items[9]["SK"].S != "SK#029" {
			t.Fatalf("unexpected SK range: first=%s last=%s", *out.Items[0]["SK"].S, *out.Items[9]["SK"].S)
		}
		if len(out.LastEvaluatedKey) == 0 {
			t.Fatal("expected LastEvaluatedKey for Limit=10")
		}
		if gotScans := spy.Scans.Load(); gotScans < 1 || gotScans > 2 {
			t.Fatalf("spy.Scans = %d, want 1 or 2", gotScans)
		}
		if gotRows := spy.ScannedRows.Load(); gotRows > 15 {
			t.Fatalf("spy.ScannedRows = %d, want <= 15", gotRows)
		}

		// Paginate page 2 with ExclusiveStartKey.
		spy.Reset()
		rr2 := doJSONOp(t, p, "Query", map[string]any{
			"TableName":              "Orders",
			"KeyConditionExpression": "PK = :pk AND SK BETWEEN :lo AND :hi",
			"ExpressionAttributeValues": Item{
				":pk": StringAV("P#05"),
				":lo": StringAV("SK#020"),
				":hi": StringAV("SK#050"),
			},
			"ExclusiveStartKey": out.LastEvaluatedKey,
			"Limit":             10,
		})
		if rr2.Code != http.StatusOK {
			t.Fatalf("Query page2 status=%d body=%s", rr2.Code, rr2.Body.String())
		}
		var out2 struct {
			Items []Item `json:"Items"`
		}
		_ = json.Unmarshal(rr2.Body.Bytes(), &out2)
		if len(out2.Items) != 10 || *out2.Items[0]["SK"].S != "SK#030" {
			t.Fatalf("unexpected page2 first item: %+v", out2.Items)
		}
		if spy.ScannedRows.Load() > 15 {
			t.Fatalf("page2 spy.ScannedRows = %d, want <= 15", spy.ScannedRows.Load())
		}

		// Exact base-table PK = AND SK = -> 1 read via Get (0 scans).
		spy.Reset()
		rrExact := doJSONOp(t, p, "Query", map[string]any{
			"TableName":              "Orders",
			"KeyConditionExpression": "PK = :pk AND SK = :sk",
			"ExpressionAttributeValues": Item{
				":pk": StringAV("P#05"),
				":sk": StringAV("SK#042"),
			},
		})
		if rrExact.Code != http.StatusOK {
			t.Fatalf("exact Query status=%d body=%s", rrExact.Code, rrExact.Body.String())
		}
		var exactOut struct {
			Items []Item `json:"Items"`
		}
		_ = json.Unmarshal(rrExact.Body.Bytes(), &exactOut)
		if len(exactOut.Items) != 1 || *exactOut.Items[0]["SK"].S != "SK#042" {
			t.Fatalf("unexpected exact Query items: %+v", exactOut.Items)
		}
		if spy.Gets.Load() != 1 || spy.Scans.Load() != 0 {
			t.Fatalf("exact Query spy Gets=%d Scans=%d, want 1 and 0", spy.Gets.Load(), spy.Scans.Load())
		}
	})

	// 2) GSI Query -> ScannedRows <= matched + 2 (O(matched), << 2,000).
	t.Run("GSI_Query_ShadowIndex_Pushdown", func(t *testing.T) {
		spy.Reset()
		rr := doJSONOp(t, p, "Query", map[string]any{
			"TableName":              "Orders",
			"IndexName":              "GSI1",
			"KeyConditionExpression": "GSI1PK = :gpk AND GSI1SK BETWEEN :lo AND :hi",
			"ExpressionAttributeValues": Item{
				":gpk": StringAV("TENANT#005"),
				":lo":  StringAV("ORD#0200"),
				":hi":  StringAV("ORD#0700"),
			},
		})
		if rr.Code != http.StatusOK {
			t.Fatalf("GSI Query status=%d body=%s", rr.Code, rr.Body.String())
		}
		var out struct {
			Items []Item `json:"Items"`
			Count int    `json:"Count"`
		}
		if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
			t.Fatalf("unmarshal GSI Query: %v", err)
		}
		// TENANT#005 has i = 5, 105, 205, 305, 405, 505, 605, 705... -> [205..605] = 5 items.
		if out.Count != 5 {
			t.Fatalf("GSI Query Count = %d, want 5 (items=%+v)", out.Count, out.Items)
		}
		if gotRows := spy.ScannedRows.Load(); gotRows > int64(out.Count+2) {
			t.Fatalf("GSI Query spy.ScannedRows = %d, want <= %d (O(matched))", gotRows, out.Count+2)
		}
	})

	// 3) PartiQL SELECT WHERE PK = ? -> ScannedRows <= partitionSize (100, << 2,000),
	//    and WHERE PK = ? AND SK = ? -> 1 read (Gets == 1, Scans == 0).
	t.Run("PartiQL_PK_And_Exact_Routing", func(t *testing.T) {
		spy.Reset()
		rrPK := doJSONOp(t, p, "ExecuteStatement", map[string]any{
			"Statement":  `SELECT * FROM "Orders" WHERE PK = ?`,
			"Parameters": []AttributeValue{StringAV("P#05")},
		})
		if rrPK.Code != http.StatusOK {
			t.Fatalf("PartiQL PK status=%d body=%s", rrPK.Code, rrPK.Body.String())
		}
		var pkOut struct {
			Items []Item `json:"Items"`
		}
		_ = json.Unmarshal(rrPK.Body.Bytes(), &pkOut)
		if len(pkOut.Items) != 100 {
			t.Fatalf("PartiQL PK len(Items) = %d, want 100", len(pkOut.Items))
		}
		if gotRows := spy.ScannedRows.Load(); gotRows > 105 {
			t.Fatalf("PartiQL PK spy.ScannedRows = %d, want <= 105 (<< 2000)", gotRows)
		}

		spy.Reset()
		rrExact := doJSONOp(t, p, "ExecuteStatement", map[string]any{
			"Statement":  `SELECT * FROM "Orders" WHERE PK = ? AND SK = ?`,
			"Parameters": []AttributeValue{StringAV("P#05"), StringAV("SK#042")},
		})
		if rrExact.Code != http.StatusOK {
			t.Fatalf("PartiQL exact status=%d body=%s", rrExact.Code, rrExact.Body.String())
		}
		var exOut struct {
			Items []Item `json:"Items"`
		}
		_ = json.Unmarshal(rrExact.Body.Bytes(), &exOut)
		if len(exOut.Items) != 1 || *exOut.Items[0]["SK"].S != "SK#042" {
			t.Fatalf("PartiQL exact unexpected items: %+v", exOut.Items)
		}
		if spy.Gets.Load() != 1 || spy.Scans.Load() != 0 {
			t.Fatalf("PartiQL exact spy Gets=%d Scans=%d, want 1 and 0", spy.Gets.Load(), spy.Scans.Load())
		}

		// PartiQL "Table"."Index" query also routes to shadow index!
		spy.Reset()
		rrIdx := doJSONOp(t, p, "ExecuteStatement", map[string]any{
			"Statement":  `SELECT * FROM "Orders"."GSI1" WHERE GSI1PK = ? AND GSI1SK BETWEEN ? AND ?`,
			"Parameters": []AttributeValue{StringAV("TENANT#005"), StringAV("ORD#0200"), StringAV("ORD#0700")},
		})
		if rrIdx.Code != http.StatusOK {
			t.Fatalf("PartiQL GSI status=%d body=%s", rrIdx.Code, rrIdx.Body.String())
		}
		var idxOut struct {
			Items []Item `json:"Items"`
		}
		_ = json.Unmarshal(rrIdx.Body.Bytes(), &idxOut)
		if len(idxOut.Items) != 5 {
			t.Fatalf("PartiQL GSI len(Items) = %d, want 5", len(idxOut.Items))
		}
		if spy.ScannedRows.Load() > 7 {
			t.Fatalf("PartiQL GSI spy.ScannedRows = %d, want <= 7", spy.ScannedRows.Load())
		}
	})

	// 4) Unindexed Scan / PartiQL scan with MaxResidualScanDocs=50 -> 400 + bridge-semantic-strict + metric.
	t.Run("ResidualScanLimitExceeded_StrictGuard", func(t *testing.T) {
		assertLimitRejected := func(rr *httptest.ResponseRecorder, op string) {
			t.Helper()
			if rr.Code != http.StatusBadRequest {
				t.Fatalf("%s status = %d, want 400 body=%s", op, rr.Code, rr.Body.String())
			}
			if got := rr.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
				t.Fatalf("%s %s = %q, want %q", op, errmap.HeaderBridgeErrorOrigin, got, errmap.OriginBridgeSemanticStrict)
			}
			if !strings.Contains(rr.Body.String(), "ValidationException") {
				t.Fatalf("%s body missing ValidationException: %s", op, rr.Body.String())
			}
		}

		rrScan := doJSONOp(t, p, "Scan", map[string]any{
			"TableName": "Orders",
		})
		assertLimitRejected(rrScan, "Scan")

		rrPartiQL := doJSONOp(t, p, "ExecuteStatement", map[string]any{
			"Statement": `SELECT * FROM "Orders" WHERE status = 'open'`,
		})
		assertLimitRejected(rrPartiQL, "ExecuteStatement")

		if got := scrapeMetricCount(t, metrics, telemetry.MetricSemanticRejectionsTotal,
			"source_op", "Scan", "semantic_guard", semantics.GuardNoSQLResidualScanLimitExceeded, "mode", semantics.MetricModeStrictRejected); got != 1 {
			t.Fatalf("Scan residual_scan_limit_exceeded metric = %v, want 1", got)
		}
		if got := scrapeMetricCount(t, metrics, telemetry.MetricSemanticRejectionsTotal,
			"source_op", "ExecuteStatement", "semantic_guard", semantics.GuardNoSQLResidualScanLimitExceeded, "mode", semantics.MetricModeStrictRejected); got != 1 {
			t.Fatalf("ExecuteStatement residual_scan_limit_exceeded metric = %v, want 1", got)
		}
		if got := scrapeMetricCount(t, metrics, telemetry.MetricNoSQLPushdownFallbacksTotal,
			"bridge", "aws-dynamodb", "reason", "scan_limit_exceeded"); got < 2 {
			t.Fatalf("nosql_pushdown_fallbacks_total{scan_limit_exceeded} = %v, want >= 2", got)
		}

		// Scan on GSI with Limit=5 succeeds within MaxResidualScanDocs=50.
		spy.Reset()
		rrGSIScan := doJSONOp(t, p, "Scan", map[string]any{
			"TableName": "Orders",
			"IndexName": "GSI1",
			"Limit":     5,
		})
		if rrGSIScan.Code != http.StatusOK {
			t.Fatalf("GSI Scan Limit=5 status=%d body=%s", rrGSIScan.Code, rrGSIScan.Body.String())
		}
		var gsiScanOut struct {
			Items            []Item `json:"Items"`
			LastEvaluatedKey Item   `json:"LastEvaluatedKey"`
		}
		_ = json.Unmarshal(rrGSIScan.Body.Bytes(), &gsiScanOut)
		if len(gsiScanOut.Items) != 5 || len(gsiScanOut.LastEvaluatedKey) == 0 {
			t.Fatalf("unexpected GSI Scan Limit=5 output: len=%d lek=%+v", len(gsiScanOut.Items), gsiScanOut.LastEvaluatedKey)
		}
		if spy.ScannedRows.Load() > 10 {
			t.Fatalf("GSI Scan Limit=5 spy.ScannedRows = %d, want <= 10", spy.ScannedRows.Load())
		}
	})
}

func TestDDBShadowIndexSparseProjectionsBackfillTxAndCleanup(t *testing.T) {
	ctx := context.Background()
	p, spy, _, _ := newSpyTestPipeline(t, 10000, false, "")

	// CreateTable with 2 GSIs: KeysOnlyGSI (KEYS_ONLY) and IncludeGSI (INCLUDE: ["keep"]).
	rrCreate := doJSONOp(t, p, "CreateTable", map[string]any{
		"TableName": "IdxTest",
		"KeySchema": []map[string]any{
			{"AttributeName": "PK", "KeyType": "HASH"},
			{"AttributeName": "SK", "KeyType": "RANGE"},
		},
		"AttributeDefinitions": []map[string]any{
			{"AttributeName": "PK", "AttributeType": "S"},
			{"AttributeName": "SK", "AttributeType": "S"},
			{"AttributeName": "GPK", "AttributeType": "S"},
			{"AttributeName": "GSK", "AttributeType": "N"},
		},
		"GlobalSecondaryIndexes": []map[string]any{
			{
				"IndexName": "KeysOnlyGSI",
				"KeySchema": []map[string]any{
					{"AttributeName": "GPK", "KeyType": "HASH"},
					{"AttributeName": "GSK", "KeyType": "RANGE"},
				},
				"Projection": map[string]any{"ProjectionType": "KEYS_ONLY"},
			},
			{
				"IndexName": "IncludeGSI",
				"KeySchema": []map[string]any{
					{"AttributeName": "GPK", "KeyType": "HASH"},
				},
				"Projection": map[string]any{
					"ProjectionType":   "INCLUDE",
					"NonKeyAttributes": []string{"keep"},
				},
			},
		},
	})
	if rrCreate.Code != http.StatusOK {
		t.Fatalf("CreateTable status=%d body=%s", rrCreate.Code, rrCreate.Body.String())
	}

	// Put 1 complete item, 1 sparse-omitted item (missing GSK for KeysOnlyGSI, present for IncludeGSI),
	// and 1 wrong-type item (GPK is N instead of S -> omitted from both).
	puts := []Item{
		{"PK": StringAV("A"), "SK": StringAV("1"), "GPK": StringAV("G1"), "GSK": NumAV("10"), "keep": StringAV("yes"), "drop": StringAV("secret")},
		{"PK": StringAV("A"), "SK": StringAV("2"), "GPK": StringAV("G1"), "keep": StringAV("yes2"), "drop": StringAV("secret2")},
		{"PK": StringAV("A"), "SK": StringAV("3"), "GPK": NumAV("999"), "GSK": NumAV("20"), "keep": StringAV("no")},
	}
	for _, it := range puts {
		rr := doJSONOp(t, p, "PutItem", map[string]any{"TableName": "IdxTest", "Item": it})
		if rr.Code != http.StatusOK {
			t.Fatalf("PutItem status=%d body=%s", rr.Code, rr.Body.String())
		}
	}

	// KeysOnlyGSI has only item A/1, with only key attrs (no "keep" or "drop").
	rrKO := doJSONOp(t, p, "Query", map[string]any{
		"TableName":                 "IdxTest",
		"IndexName":                 "KeysOnlyGSI",
		"KeyConditionExpression":    "GPK = :g",
		"ExpressionAttributeValues": Item{":g": StringAV("G1")},
	})
	if rrKO.Code != http.StatusOK {
		t.Fatalf("Query KeysOnlyGSI status=%d body=%s", rrKO.Code, rrKO.Body.String())
	}
	var koOut struct {
		Items []Item `json:"Items"`
	}
	_ = json.Unmarshal(rrKO.Body.Bytes(), &koOut)
	if len(koOut.Items) != 1 {
		t.Fatalf("KeysOnlyGSI len=%d, want 1 (%+v)", len(koOut.Items), koOut.Items)
	}
	if _, hasKeep := koOut.Items[0]["keep"]; hasKeep {
		t.Fatalf("KeysOnlyGSI must not project non-key attribute 'keep': %+v", koOut.Items[0])
	}

	// IncludeGSI (no SK) has A/1 and A/2, with "keep" projected and "drop" omitted.
	rrInc := doJSONOp(t, p, "Query", map[string]any{
		"TableName":                 "IdxTest",
		"IndexName":                 "IncludeGSI",
		"KeyConditionExpression":    "GPK = :g",
		"ExpressionAttributeValues": Item{":g": StringAV("G1")},
	})
	if rrInc.Code != http.StatusOK {
		t.Fatalf("Query IncludeGSI status=%d body=%s", rrInc.Code, rrInc.Body.String())
	}
	var incOut struct {
		Items []Item `json:"Items"`
	}
	_ = json.Unmarshal(rrInc.Body.Bytes(), &incOut)
	if len(incOut.Items) != 2 {
		t.Fatalf("IncludeGSI len=%d, want 2 (%+v)", len(incOut.Items), incOut.Items)
	}
	for _, it := range incOut.Items {
		if _, hasKeep := it["keep"]; !hasKeep {
			t.Fatalf("IncludeGSI missing 'keep': %+v", it)
		}
		if _, hasDrop := it["drop"]; hasDrop {
			t.Fatalf("IncludeGSI must not project 'drop': %+v", it)
		}
	}

	// UpdateItem changes GPK of A/1 from G1 to G2 -> stale entry removed from G1, new entry in G2.
	rrUpd := doJSONOp(t, p, "UpdateItem", map[string]any{
		"TableName":                 "IdxTest",
		"Key":                       Item{"PK": StringAV("A"), "SK": StringAV("1")},
		"UpdateExpression":          "SET GPK = :g2",
		"ExpressionAttributeValues": Item{":g2": StringAV("G2")},
	})
	if rrUpd.Code != http.StatusOK {
		t.Fatalf("UpdateItem status=%d body=%s", rrUpd.Code, rrUpd.Body.String())
	}
	rrG1 := doJSONOp(t, p, "Query", map[string]any{
		"TableName":                 "IdxTest",
		"IndexName":                 "KeysOnlyGSI",
		"KeyConditionExpression":    "GPK = :g",
		"ExpressionAttributeValues": Item{":g": StringAV("G1")},
	})
	var g1Out struct {
		Items []Item `json:"Items"`
	}
	_ = json.Unmarshal(rrG1.Body.Bytes(), &g1Out)
	if len(g1Out.Items) != 0 {
		t.Fatalf("expected stale KeysOnlyGSI entry removed from G1, got %+v", g1Out.Items)
	}

	// TransactWriteItems rollback: failed ConditionCheck must NOT modify shadow index.
	rrTxFail := doJSONOp(t, p, "TransactWriteItems", map[string]any{
		"TransactItems": []map[string]any{
			{
				"Put": map[string]any{
					"TableName": "IdxTest",
					"Item":      Item{"PK": StringAV("A"), "SK": StringAV("9"), "GPK": StringAV("G_ROLLBACK"), "GSK": NumAV("1")},
				},
			},
			{
				"ConditionCheck": map[string]any{
					"TableName":                 "IdxTest",
					"Key":                       Item{"PK": StringAV("A"), "SK": StringAV("1")},
					"ConditionExpression":       "GPK = :nope",
					"ExpressionAttributeValues": Item{":nope": StringAV("MISSING")},
				},
			},
		},
	})
	if rrTxFail.Code != http.StatusBadRequest {
		t.Fatalf("TransactWriteItems expected 400, got %d %s", rrTxFail.Code, rrTxFail.Body.String())
	}
	idxDocs, _, _ := spy.ScanRange(ctx, nosqlstore.KeyRange{
		Collection: IndexCollectionName("IdxTest", "KeysOnlyGSI"),
		PrefixID:   "G_ROLLBACK!~!",
	})
	if len(idxDocs) != 0 {
		t.Fatalf("expected rolled-back shadow index to have 0 docs, got %d", len(idxDocs))
	}

	// UpdateTable Create GSI -> backfills existing items into __idx__IdxTest__BackfillGSI.
	rrCreateIdx := doJSONOp(t, p, "UpdateTable", map[string]any{
		"TableName": "IdxTest",
		"AttributeDefinitions": []map[string]any{
			{"AttributeName": "keep", "AttributeType": "S"},
		},
		"GlobalSecondaryIndexUpdates": []map[string]any{
			{
				"Create": map[string]any{
					"IndexName": "BackfillGSI",
					"KeySchema": []map[string]any{
						{"AttributeName": "keep", "KeyType": "HASH"},
					},
					"Projection": map[string]any{"ProjectionType": "ALL"},
				},
			},
		},
	})
	if rrCreateIdx.Code != http.StatusOK {
		t.Fatalf("UpdateTable Create GSI status=%d body=%s", rrCreateIdx.Code, rrCreateIdx.Body.String())
	}
	rrBF := doJSONOp(t, p, "Query", map[string]any{
		"TableName":                 "IdxTest",
		"IndexName":                 "BackfillGSI",
		"KeyConditionExpression":    "keep = :k",
		"ExpressionAttributeValues": Item{":k": StringAV("yes")},
	})
	if rrBF.Code != http.StatusOK {
		t.Fatalf("Query BackfillGSI status=%d body=%s", rrBF.Code, rrBF.Body.String())
	}
	var bfOut struct {
		Items []Item `json:"Items"`
	}
	_ = json.Unmarshal(rrBF.Body.Bytes(), &bfOut)
	if len(bfOut.Items) != 1 || *bfOut.Items[0]["PK"].S != "A" || *bfOut.Items[0]["SK"].S != "1" {
		t.Fatalf("BackfillGSI unexpected items: %+v", bfOut.Items)
	}

	// UpdateTable Delete GSI -> removes __idx__IdxTest__BackfillGSI.
	rrDelIdx := doJSONOp(t, p, "UpdateTable", map[string]any{
		"TableName": "IdxTest",
		"GlobalSecondaryIndexUpdates": []map[string]any{
			{"Delete": map[string]any{"IndexName": "BackfillGSI"}},
		},
	})
	if rrDelIdx.Code != http.StatusOK {
		t.Fatalf("UpdateTable Delete GSI status=%d body=%s", rrDelIdx.Code, rrDelIdx.Body.String())
	}
	if exists, _ := spy.CollectionExists(ctx, IndexCollectionName("IdxTest", "BackfillGSI")); exists {
		t.Fatal("expected BackfillGSI collection to be deleted")
	}

	// DeleteTable -> deletes table and all remaining shadow index collections.
	rrDelTbl := doJSONOp(t, p, "DeleteTable", map[string]any{"TableName": "IdxTest"})
	if rrDelTbl.Code != http.StatusOK {
		t.Fatalf("DeleteTable status=%d body=%s", rrDelTbl.Code, rrDelTbl.Body.String())
	}
	for _, idxName := range []string{"KeysOnlyGSI", "IncludeGSI"} {
		if exists, _ := spy.CollectionExists(ctx, IndexCollectionName("IdxTest", idxName)); exists {
			t.Fatalf("expected %s shadow index collection to be deleted after DeleteTable", idxName)
		}
	}
}

func TestDDBStringSKUnsafeFallbackAndPartiQLCompleteness(t *testing.T) {
	p, _, _, metrics := newSpyTestPipeline(t, 1000, false, "")

	// Seed items including unsafe space-containing SK ("B item"), nested paths, NULL, MISSING.
	seed := []Item{
		{
			"PK":     StringAV("PQL"),
			"SK":     StringAV("A"),
			"status": StringAV("open"),
			"score":  NumAV("10"),
			"meta":   MapAV(map[string]AttributeValue{"tags": ListAV([]AttributeValue{StringAV("vip"), StringAV("fast")})}),
			"opt":    NullAV(),
		},
		{
			"PK":     StringAV("PQL"),
			"SK":     StringAV("B item"),
			"status": StringAV("closed"),
			"score":  NumAV("30"),
			"meta":   MapAV(map[string]AttributeValue{"tags": ListAV([]AttributeValue{StringAV("std")})}),
			"opt":    StringAV("present"),
		},
		{
			"PK":     StringAV("PQL"),
			"SK":     StringAV("C"),
			"status": StringAV("pending"),
			"score":  NumAV("20"),
			// opt is MISSING
		},
	}
	for _, it := range seed {
		rr := doJSONOp(t, p, "PutItem", map[string]any{"TableName": "Orders", "Item": it})
		if rr.Code != http.StatusOK {
			t.Fatalf("PutItem status=%d body=%s", rr.Code, rr.Body.String())
		}
	}

	// 1. Unsafe ~x~ string SK BETWEEN query must still find "B item" and record fallback metric.
	rrUnsafe := doJSONOp(t, p, "Query", map[string]any{
		"TableName":              "Orders",
		"KeyConditionExpression": "PK = :pk AND SK BETWEEN :lo AND :hi",
		"ExpressionAttributeValues": Item{
			":pk": StringAV("PQL"),
			":lo": StringAV("A "),
			":hi": StringAV("B z"),
		},
	})
	if rrUnsafe.Code != http.StatusOK {
		t.Fatalf("unsafe SK Query status=%d body=%s", rrUnsafe.Code, rrUnsafe.Body.String())
	}
	var unsafeOut struct {
		Items []Item `json:"Items"`
	}
	_ = json.Unmarshal(rrUnsafe.Body.Bytes(), &unsafeOut)
	if len(unsafeOut.Items) != 1 || *unsafeOut.Items[0]["SK"].S != "B item" {
		t.Fatalf("expected 'B item' via ~x~ fallback, got %+v", unsafeOut.Items)
	}
	if got := scrapeMetricCount(t, metrics, telemetry.MetricNoSQLPushdownFallbacksTotal,
		"bridge", "aws-dynamodb", "reason", "unsupported_expr"); got < 1 {
		t.Fatalf("expected unsupported_expr fallback metric >= 1, got %v", got)
	}

	// 2. PartiQL 3-valued MISSING/NULL semantics:
	// - WHERE opt IS NULL -> A
	// - WHERE opt IS MISSING -> C
	// - WHERE NOT (opt = 'present') -> B is false, C (MISSING) is UNKNOWN (omitted), A (NULL) is false -> NOT false = true ([A])
	execPQL := func(stmt string, limit int, nextTok string, params ...AttributeValue) ([]Item, string) {
		t.Helper()
		body := map[string]any{"Statement": stmt}
		if len(params) > 0 {
			body["Parameters"] = params
		}
		if limit > 0 {
			body["Limit"] = limit
		}
		if nextTok != "" {
			body["NextToken"] = nextTok
		}
		rr := doJSONOp(t, p, "ExecuteStatement", body)
		if rr.Code != http.StatusOK {
			t.Fatalf("PartiQL %q status=%d body=%s", stmt, rr.Code, rr.Body.String())
		}
		var out struct {
			Items     []Item `json:"Items"`
			NextToken string `json:"NextToken"`
		}
		_ = json.Unmarshal(rr.Body.Bytes(), &out)
		return out.Items, out.NextToken
	}

	if items, _ := execPQL(`SELECT SK FROM "Orders" WHERE PK = 'PQL' AND opt IS NULL`, 0, ""); len(items) != 1 || *items[0]["SK"].S != "A" {
		t.Fatalf("IS NULL got %+v, want [A]", items)
	}
	if items, _ := execPQL(`SELECT SK FROM "Orders" WHERE PK = 'PQL' AND opt IS MISSING`, 0, ""); len(items) != 1 || *items[0]["SK"].S != "C" {
		t.Fatalf("IS MISSING got %+v, want [C]", items)
	}
	if items, _ := execPQL(`SELECT SK FROM "Orders" WHERE PK = 'PQL' AND NOT (opt = 'present')`, 0, ""); len(items) != 1 || *items[0]["SK"].S != "A" {
		t.Fatalf("3-valued NOT (opt = 'present') got %+v, want [A] (C with MISSING omitted)", items)
	}

	// 3. PartiQL IN, BETWEEN, EXISTS, contains, begins_with, attribute_type, nested path, ORDER BY + NextToken.
	if items, _ := execPQL(`SELECT SK FROM "Orders" WHERE PK = 'PQL' AND status IN ('open', 'pending') ORDER BY score DESC`, 0, ""); len(items) != 2 || *items[0]["SK"].S != "C" || *items[1]["SK"].S != "A" {
		t.Fatalf("IN + ORDER BY DESC got %+v, want [C, A]", items)
	}
	if items, _ := execPQL(`SELECT SK FROM "Orders" WHERE PK = 'PQL' AND meta.tags[0] = 'vip' AND attribute_exists(opt) AND attribute_type(score, 'N')`, 0, ""); len(items) != 1 || *items[0]["SK"].S != "A" {
		t.Fatalf("nested path + attribute_exists + attribute_type got %+v, want [A]", items)
	}
	// EXISTS() is rejected in ExecuteStatement SELECT (ExecuteTransaction write-only per DynamoDB).
	rrExistsSel := doJSONOp(t, p, "ExecuteStatement", map[string]any{
		"Statement": `SELECT SK FROM "Orders" WHERE PK = 'PQL' AND EXISTS(opt)`,
	})
	if rrExistsSel.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for EXISTS() in ExecuteStatement SELECT, got %d %s", rrExistsSel.Code, rrExistsSel.Body.String())
	}
	if items, _ := execPQL(`SELECT SK FROM "Orders" WHERE PK = 'PQL' AND score BETWEEN 15 AND 35 AND begins_with(status, 'c')`, 0, ""); len(items) != 1 || *items[0]["SK"].S != "B item" {
		t.Fatalf("BETWEEN + begins_with got %+v, want [B item]", items)
	}
	if items, _ := execPQL(`SELECT SK FROM "Orders" WHERE PK = 'PQL' AND contains(meta.tags, 'fast')`, 0, ""); len(items) != 1 || *items[0]["SK"].S != "A" {
		t.Fatalf("contains got %+v, want [A]", items)
	}

	// NextToken pagination with ORDER BY
	p1, tok1 := execPQL(`SELECT SK FROM "Orders" WHERE PK = 'PQL' ORDER BY score ASC`, 2, "")
	if len(p1) != 2 || *p1[0]["SK"].S != "A" || *p1[1]["SK"].S != "C" || tok1 == "" {
		t.Fatalf("PartiQL page1 got %+v tok=%q", p1, tok1)
	}
	p2, tok2 := execPQL(`SELECT SK FROM "Orders" WHERE PK = 'PQL' ORDER BY score ASC`, 2, tok1)
	if len(p2) != 1 || *p2[0]["SK"].S != "B item" || tok2 != "" {
		t.Fatalf("PartiQL page2 got %+v tok=%q", p2, tok2)
	}

	// Bigtable best-effort GSI update (no ErrTxUnsupported on single-row PutItem/UpdateItem/DeleteItem)
	pBT, _, _, _ := newSpyTestPipeline(t, 1000, false, "BIGTABLE")
	rrBTPut := doJSONOp(t, pBT, "PutItem", map[string]any{
		"TableName": "Orders",
		"Item":      Item{"PK": StringAV("BT1"), "SK": StringAV("S1"), "GSI1PK": StringAV("BTG1"), "GSI1SK": StringAV("1")},
	})
	if rrBTPut.Code != http.StatusOK {
		t.Fatalf("Bigtable PutItem status=%d body=%s", rrBTPut.Code, rrBTPut.Body.String())
	}
	rrBTQ := doJSONOp(t, pBT, "Query", map[string]any{
		"TableName":                 "Orders",
		"IndexName":                 "GSI1",
		"KeyConditionExpression":    "GSI1PK = :g",
		"ExpressionAttributeValues": Item{":g": StringAV("BTG1")},
	})
	if rrBTQ.Code != http.StatusOK || !strings.Contains(rrBTQ.Body.String(), `"BT1"`) {
		t.Fatalf("Bigtable GSI Query status=%d body=%s", rrBTQ.Code, rrBTQ.Body.String())
	}

	// 4. PartiQL INSERT -> UPDATE (nested SET + REMOVE) -> DELETE maintains GSI1 shadow index atomically.
	rrPIns := doJSONOp(t, p, "ExecuteStatement", map[string]any{
		"Statement": `INSERT INTO "Orders" VALUE {'PK': 'PQLIDX', 'SK': '1', 'GSI1PK': 'GI1', 'GSI1SK': 'GS1', 'meta': {'tier': 'silver'}, 'dropme': 'bye'}`,
	})
	if rrPIns.Code != http.StatusOK {
		t.Fatalf("PartiQL INSERT status=%d body=%s", rrPIns.Code, rrPIns.Body.String())
	}
	rrPUpd := doJSONOp(t, p, "ExecuteStatement", map[string]any{
		"Statement":  `UPDATE "Orders" SET meta.tier = ? SET GSI1PK = ? REMOVE dropme WHERE PK = ? AND SK = ?`,
		"Parameters": []AttributeValue{StringAV("gold"), StringAV("GI2"), StringAV("PQLIDX"), StringAV("1")},
	})
	if rrPUpd.Code != http.StatusOK {
		t.Fatalf("PartiQL UPDATE status=%d body=%s", rrPUpd.Code, rrPUpd.Body.String())
	}
	if items, _ := execPQL(`SELECT PK, meta.tier FROM "Orders"."GSI1" WHERE GSI1PK = 'GI1'`, 0, ""); len(items) != 0 {
		t.Fatalf("expected old GSI1PK='GI1' removed, got %+v", items)
	}
	if items, _ := execPQL(`SELECT PK, meta.tier FROM "Orders"."GSI1" WHERE GSI1PK = 'GI2'`, 0, ""); len(items) != 1 || *items[0]["tier"].S != "gold" {
		t.Fatalf("expected updated GSI1PK='GI2' with tier='gold', got %+v", items)
	}
	rrPDel := doJSONOp(t, p, "ExecuteStatement", map[string]any{
		"Statement":  `DELETE FROM "Orders" WHERE PK = ? AND SK = ?`,
		"Parameters": []AttributeValue{StringAV("PQLIDX"), StringAV("1")},
	})
	if rrPDel.Code != http.StatusOK {
		t.Fatalf("PartiQL DELETE status=%d body=%s", rrPDel.Code, rrPDel.Body.String())
	}
	if items, _ := execPQL(`SELECT PK FROM "Orders"."GSI1" WHERE GSI1PK = 'GI2'`, 0, ""); len(items) != 0 {
		t.Fatalf("expected GSI1PK='GI2' deleted, got %+v", items)
	}

	// 5. DynamoDB FilterExpression '<>' with missing attribute returns true when one side exists, false when both missing.
	condOneMissing, err := ParseConditionExpression("missing_attr <> :v", nil, Item{":v": StringAV("x")})
	if err != nil {
		t.Fatalf("ParseConditionExpression: %v", err)
	}
	if ok, cerr := condOneMissing.Eval(Item{"PK": StringAV("1")}); cerr != nil || !ok {
		t.Fatalf("missing_attr <> :v got (%v, %v), want (true, nil)", ok, cerr)
	}
	condBothMissing, err := ParseConditionExpression("missing_a <> missing_b", nil, nil)
	if err != nil {
		t.Fatalf("ParseConditionExpression both missing: %v", err)
	}
	if ok, cerr := condBothMissing.Eval(Item{"PK": StringAV("1")}); cerr != nil || ok {
		t.Fatalf("missing_a <> missing_b got (%v, %v), want (false, nil)", ok, cerr)
	}
}

func TestDDBStringSKHexSubspaceBetweenBeginsWithPaginationAndScanLimit(t *testing.T) {
	p, _, _, _ := newSpyTestPipeline(t, 50, false, "")

	// Mix plain-ASCII and unsafe (~x~) sort keys under PK="XPART" in UTF-8 order:
	// "a01" < "b 1" < "b 2" < "c01" < "d 1" < "e01" < "z 9"
	// Plus items with shared prefix "pfx" ("pfx01", "pfx 1", "pfx 2", "pfx09")
	sks := []string{"a01", "b 1", "b 2", "c01", "d 1", "e01", "z 9", "pfx01", "pfx 1", "pfx 2", "pfx09"}
	for _, sk := range sks {
		rr := doJSONOp(t, p, "PutItem", map[string]any{
			"TableName": "Orders",
			"Item": Item{
				"PK": StringAV("XPART"),
				"SK": StringAV(sk),
			},
		})
		if rr.Code != http.StatusOK {
			t.Fatalf("PutItem(%q) status=%d body=%s", sk, rr.Code, rr.Body.String())
		}
	}

	collectPages := func(req map[string]any) []string {
		t.Helper()
		var got []string
		var lek Item
		for page := 0; page < 20; page++ {
			body := make(map[string]any, len(req)+1)
			for k, v := range req {
				body[k] = v
			}
			if len(lek) > 0 {
				body["ExclusiveStartKey"] = lek
			}
			rr := doJSONOp(t, p, "Query", body)
			if rr.Code != http.StatusOK {
				t.Fatalf("Query page=%d status=%d body=%s", page, rr.Code, rr.Body.String())
			}
			var out struct {
				Items            []Item `json:"Items"`
				LastEvaluatedKey Item   `json:"LastEvaluatedKey"`
			}
			if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
				t.Fatalf("unmarshal Query: %v", err)
			}
			for _, it := range out.Items {
				got = append(got, *it["SK"].S)
			}
			if len(out.LastEvaluatedKey) == 0 {
				break
			}
			lek = out.LastEvaluatedKey
		}
		return got
	}

	// 1) Asc BETWEEN with plain bounds ("a01".."e01"), Limit=2, crossing both plain and ~x~ cursors.
	ascBetween := collectPages(map[string]any{
		"TableName":              "Orders",
		"KeyConditionExpression": "PK = :pk AND SK BETWEEN :lo AND :hi",
		"ExpressionAttributeValues": Item{
			":pk": StringAV("XPART"),
			":lo": StringAV("a01"),
			":hi": StringAV("e01"),
		},
		"Limit":            2,
		"ScanIndexForward": true,
	})
	wantAscBetween := []string{"a01", "b 1", "b 2", "c01", "d 1", "e01"}
	if strings.Join(ascBetween, ",") != strings.Join(wantAscBetween, ",") {
		t.Fatalf("Asc BETWEEN got %v, want %v", ascBetween, wantAscBetween)
	}

	// 2) Desc BETWEEN with plain bounds ("a01".."e01"), Limit=2.
	descBetween := collectPages(map[string]any{
		"TableName":              "Orders",
		"KeyConditionExpression": "PK = :pk AND SK BETWEEN :lo AND :hi",
		"ExpressionAttributeValues": Item{
			":pk": StringAV("XPART"),
			":lo": StringAV("a01"),
			":hi": StringAV("e01"),
		},
		"Limit":            2,
		"ScanIndexForward": false,
	})
	wantDescBetween := []string{"e01", "d 1", "c01", "b 2", "b 1", "a01"}
	if strings.Join(descBetween, ",") != strings.Join(wantDescBetween, ",") {
		t.Fatalf("Desc BETWEEN got %v, want %v", descBetween, wantDescBetween)
	}

	// 3) Asc begins_with("pfx"), Limit=2 (UTF-8: "pfx 1" < "pfx 2" < "pfx01" < "pfx09").
	ascBegins := collectPages(map[string]any{
		"TableName":              "Orders",
		"KeyConditionExpression": "PK = :pk AND begins_with(SK, :p)",
		"ExpressionAttributeValues": Item{
			":pk": StringAV("XPART"),
			":p":  StringAV("pfx"),
		},
		"Limit":            2,
		"ScanIndexForward": true,
	})
	wantAscBegins := []string{"pfx 1", "pfx 2", "pfx01", "pfx09"}
	if strings.Join(ascBegins, ",") != strings.Join(wantAscBegins, ",") {
		t.Fatalf("Asc begins_with got %v, want %v", ascBegins, wantAscBegins)
	}

	// 4) Desc begins_with("pfx"), Limit=2.
	descBegins := collectPages(map[string]any{
		"TableName":              "Orders",
		"KeyConditionExpression": "PK = :pk AND begins_with(SK, :p)",
		"ExpressionAttributeValues": Item{
			":pk": StringAV("XPART"),
			":p":  StringAV("pfx"),
		},
		"Limit":            2,
		"ScanIndexForward": false,
	})
	wantDescBegins := []string{"pfx09", "pfx01", "pfx 2", "pfx 1"}
	if strings.Join(descBegins, ",") != strings.Join(wantDescBegins, ",") {
		t.Fatalf("Desc begins_with got %v, want %v", descBegins, wantDescBegins)
	}

	// 5) Scan with Limit == MaxResidualScanDocs (50) on >50-doc table succeeds cleanly.
	for i := 0; i < 60; i++ {
		rr := doJSONOp(t, p, "PutItem", map[string]any{
			"TableName": "Orders",
			"Item": Item{
				"PK": StringAV(fmt.Sprintf("SCANP#%02d", i)),
				"SK": StringAV("001"),
			},
		})
		if rr.Code != http.StatusOK {
			t.Fatalf("PutItem scan seed %d status=%d", i, rr.Code)
		}
	}
	rrScan := doJSONOp(t, p, "Scan", map[string]any{
		"TableName": "Orders",
		"Limit":     50,
	})
	if rrScan.Code != http.StatusOK {
		t.Fatalf("Scan(Limit==MaxScanDocs=50) status=%d body=%s", rrScan.Code, rrScan.Body.String())
	}
	var scanOut struct {
		Items            []Item `json:"Items"`
		LastEvaluatedKey Item   `json:"LastEvaluatedKey"`
	}
	if err := json.Unmarshal(rrScan.Body.Bytes(), &scanOut); err != nil {
		t.Fatalf("unmarshal Scan: %v", err)
	}
	if len(scanOut.Items) != 50 || len(scanOut.LastEvaluatedKey) == 0 {
		t.Fatalf("Scan(Limit=50) got len=%d lek=%+v, want 50 with LastEvaluatedKey", len(scanOut.Items), scanOut.LastEvaluatedKey)
	}
}

func TestDDBMixedPlainAndHexSKGreaterEqualNoSKPaginationAndGSI(t *testing.T) {
	p, _, _, _ := newSpyTestPipeline(t, 100, false, "")

	// Exact challenger_m7c_2 dataset: plain-ASCII ("c01".."c05") + ~x~ ("a 1", "b 1", "d 1", "🚀")
	// UTF-8 order: "a 1" < "b 1" < "c01" < "c02" < "c03" < "c04" < "c05" < "d 1" < "🚀"
	sks := []string{"c01", "c02", "c03", "c04", "c05", "a 1", "b 1", "d 1", "🚀"}
	wantAsc := []string{"a 1", "b 1", "c01", "c02", "c03", "c04", "c05", "d 1", "🚀"}
	wantDesc := []string{"🚀", "d 1", "c05", "c04", "c03", "c02", "c01", "b 1", "a 1"}

	for i, sk := range sks {
		rr := doJSONOp(t, p, "PutItem", map[string]any{
			"TableName": "Orders",
			"Item": Item{
				"PK":     StringAV("MIXED_BASE"),
				"SK":     StringAV(sk),
				"GSI1PK": StringAV("MIXED_GSI"),
				"GSI1SK": StringAV(sk),
				"seq":    NumAV(fmt.Sprintf("%d", i)),
			},
		})
		if rr.Code != http.StatusOK {
			t.Fatalf("PutItem(%q) status=%d body=%s", sk, rr.Code, rr.Body.String())
		}
	}

	// Also seed reviewer_m7c_2 scenario ("a 0" before "a1".."a5") under separate PK.
	for _, sk := range []string{"a1", "a2", "a3", "a4", "a5", "a 0"} {
		rr := doJSONOp(t, p, "PutItem", map[string]any{
			"TableName": "Orders",
			"Item": Item{
				"PK":     StringAV("REV_NOSK"),
				"SK":     StringAV(sk),
				"GSI1PK": StringAV("REV_GSI"),
				"GSI1SK": StringAV(sk),
			},
		})
		if rr.Code != http.StatusOK {
			t.Fatalf("PutItem(%q) status=%d body=%s", sk, rr.Code, rr.Body.String())
		}
	}

	collectPages := func(req map[string]any, skAttrName string) []string {
		t.Helper()
		var got []string
		var lek Item
		for page := 0; page < 25; page++ {
			body := make(map[string]any, len(req)+1)
			for k, v := range req {
				body[k] = v
			}
			if len(lek) > 0 {
				body["ExclusiveStartKey"] = lek
			}
			rr := doJSONOp(t, p, "Query", body)
			if rr.Code != http.StatusOK {
				t.Fatalf("Query page=%d status=%d body=%s", page, rr.Code, rr.Body.String())
			}
			var out struct {
				Items            []Item `json:"Items"`
				LastEvaluatedKey Item   `json:"LastEvaluatedKey"`
			}
			if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
				t.Fatalf("unmarshal Query: %v", err)
			}
			for _, it := range out.Items {
				got = append(got, *it[skAttrName].S)
			}
			if len(out.LastEvaluatedKey) == 0 {
				return got
			}
			lek = out.LastEvaluatedKey
		}
		t.Fatalf("pagination did not terminate within 25 pages; collected=%v", got)
		return nil
	}

	baseCases := []struct {
		name    string
		kce     string
		vals    Item
		forward bool
		want    []string
	}{
		{
			name:    "Base_GE_Asc_Limit2",
			kce:     "PK = :pk AND SK >= :lo",
			vals:    Item{":pk": StringAV("MIXED_BASE"), ":lo": StringAV("a")},
			forward: true,
			want:    wantAsc,
		},
		{
			name:    "Base_GE_Desc_Limit2",
			kce:     "PK = :pk AND SK >= :lo",
			vals:    Item{":pk": StringAV("MIXED_BASE"), ":lo": StringAV("a")},
			forward: false,
			want:    wantDesc,
		},
		{
			name:    "Base_GT_Asc_Limit2",
			kce:     "PK = :pk AND SK > :lo",
			vals:    Item{":pk": StringAV("MIXED_BASE"), ":lo": StringAV("a")},
			forward: true,
			want:    wantAsc,
		},
		{
			name:    "Base_GT_Desc_Limit2",
			kce:     "PK = :pk AND SK > :lo",
			vals:    Item{":pk": StringAV("MIXED_BASE"), ":lo": StringAV("a")},
			forward: false,
			want:    wantDesc,
		},
		{
			name:    "Base_NoSK_Asc_Limit2",
			kce:     "PK = :pk",
			vals:    Item{":pk": StringAV("MIXED_BASE")},
			forward: true,
			want:    wantAsc,
		},
		{
			name:    "Base_NoSK_Desc_Limit2",
			kce:     "PK = :pk",
			vals:    Item{":pk": StringAV("MIXED_BASE")},
			forward: false,
			want:    wantDesc,
		},
	}

	for _, tc := range baseCases {
		t.Run(tc.name, func(t *testing.T) {
			got := collectPages(map[string]any{
				"TableName":                 "Orders",
				"KeyConditionExpression":    tc.kce,
				"ExpressionAttributeValues": tc.vals,
				"Limit":                     2,
				"ScanIndexForward":          tc.forward,
			}, "SK")
			if strings.Join(got, ",") != strings.Join(tc.want, ",") {
				t.Fatalf("%s got %v, want %v", tc.name, got, tc.want)
			}
		})
	}

	gsiCases := []struct {
		name    string
		kce     string
		vals    Item
		forward bool
		want    []string
	}{
		{
			name:    "GSI_GE_Asc_Limit2",
			kce:     "GSI1PK = :gpk AND GSI1SK >= :lo",
			vals:    Item{":gpk": StringAV("MIXED_GSI"), ":lo": StringAV("a")},
			forward: true,
			want:    wantAsc,
		},
		{
			name:    "GSI_GE_Desc_Limit2",
			kce:     "GSI1PK = :gpk AND GSI1SK >= :lo",
			vals:    Item{":gpk": StringAV("MIXED_GSI"), ":lo": StringAV("a")},
			forward: false,
			want:    wantDesc,
		},
		{
			name:    "GSI_GT_Asc_Limit2",
			kce:     "GSI1PK = :gpk AND GSI1SK > :lo",
			vals:    Item{":gpk": StringAV("MIXED_GSI"), ":lo": StringAV("a")},
			forward: true,
			want:    wantAsc,
		},
		{
			name:    "GSI_GT_Desc_Limit2",
			kce:     "GSI1PK = :gpk AND GSI1SK > :lo",
			vals:    Item{":gpk": StringAV("MIXED_GSI"), ":lo": StringAV("a")},
			forward: false,
			want:    wantDesc,
		},
		{
			name:    "GSI_NoSK_Asc_Limit2",
			kce:     "GSI1PK = :gpk",
			vals:    Item{":gpk": StringAV("MIXED_GSI")},
			forward: true,
			want:    wantAsc,
		},
		{
			name:    "GSI_NoSK_Desc_Limit2",
			kce:     "GSI1PK = :gpk",
			vals:    Item{":gpk": StringAV("MIXED_GSI")},
			forward: false,
			want:    wantDesc,
		},
	}

	for _, tc := range gsiCases {
		t.Run(tc.name, func(t *testing.T) {
			got := collectPages(map[string]any{
				"TableName":                 "Orders",
				"IndexName":                 "GSI1",
				"KeyConditionExpression":    tc.kce,
				"ExpressionAttributeValues": tc.vals,
				"Limit":                     2,
				"ScanIndexForward":          tc.forward,
			}, "GSI1SK")
			if strings.Join(got, ",") != strings.Join(tc.want, ",") {
				t.Fatalf("%s got %v, want %v", tc.name, got, tc.want)
			}
		})
	}

	// Verify reviewer_m7c_2 "a 0" + "a1".."a5" Limit=5 first page on both base table and GSI.
	for _, isGSI := range []bool{false, true} {
		req := map[string]any{
			"TableName":                 "Orders",
			"KeyConditionExpression":    "PK = :pk",
			"ExpressionAttributeValues": Item{":pk": StringAV("REV_NOSK")},
			"Limit":                     5,
			"ScanIndexForward":          true,
		}
		skCol := "SK"
		if isGSI {
			req["IndexName"] = "GSI1"
			req["KeyConditionExpression"] = "GSI1PK = :pk"
			req["ExpressionAttributeValues"] = Item{":pk": StringAV("REV_GSI")}
			skCol = "GSI1SK"
		}
		rr := doJSONOp(t, p, "Query", req)
		if rr.Code != http.StatusOK {
			t.Fatalf("REV_NOSK gsi=%v status=%d body=%s", isGSI, rr.Code, rr.Body.String())
		}
		var out struct {
			Items            []Item `json:"Items"`
			LastEvaluatedKey Item   `json:"LastEvaluatedKey"`
		}
		_ = json.Unmarshal(rr.Body.Bytes(), &out)
		var gotPage1 []string
		for _, it := range out.Items {
			gotPage1 = append(gotPage1, *it[skCol].S)
		}
		wantPage1 := []string{"a 0", "a1", "a2", "a3", "a4"}
		if strings.Join(gotPage1, ",") != strings.Join(wantPage1, ",") || len(out.LastEvaluatedKey) == 0 {
			t.Fatalf("REV_NOSK gsi=%v page1 got %v lek=%+v, want %v", isGSI, gotPage1, out.LastEvaluatedKey, wantPage1)
		}
	}

	// Verify PartiQL PK-only query returns all 9 mixed plain-ASCII + ~x~ items.
	rrPQL := doJSONOp(t, p, "ExecuteStatement", map[string]any{
		"Statement":  `SELECT SK FROM "Orders" WHERE PK = ?`,
		"Parameters": []AttributeValue{StringAV("MIXED_BASE")},
	})
	if rrPQL.Code != http.StatusOK {
		t.Fatalf("PartiQL PK-only status=%d body=%s", rrPQL.Code, rrPQL.Body.String())
	}
	var pqlOut struct {
		Items []Item `json:"Items"`
	}
	_ = json.Unmarshal(rrPQL.Body.Bytes(), &pqlOut)
	if len(pqlOut.Items) != len(wantAsc) {
		t.Fatalf("PartiQL PK-only count=%d, want %d (items=%+v)", len(pqlOut.Items), len(wantAsc), pqlOut.Items)
	}
}

func TestDDBShadowIndexDelimiterAndHashSortKeyRegression(t *testing.T) {
	p, _, _, _ := newSpyTestPipeline(t, 500, false, "")

	ts := TableSchema{
		Name: "HashIdxTable",
		PK:   KeyAttr{Name: "PK", Type: "S"},
		SK:   &KeyAttr{Name: "SK", Type: "S"},
		GSIs: map[string]IndexSchema{
			"GSI1": {
				Name:           "GSI1",
				PK:             KeyAttr{Name: "GPK", Type: "S"},
				SK:             &KeyAttr{Name: "GSK", Type: "S"},
				ProjectionType: "ALL",
			},
		},
		LSIs: map[string]IndexSchema{
			"LSI1": {
				Name:           "LSI1",
				PK:             KeyAttr{Name: "PK", Type: "S"},
				SK:             &KeyAttr{Name: "LSK", Type: "S"},
				ProjectionType: "ALL",
			},
		},
	}

	// 1) Direct unit check on IndexDocID / PrefixForIndexPK delimiter order & prefix isolation.
	t.Run("IndexDocID_DelimiterOrder_And_PKIsolation", func(t *testing.T) {
		gsi := ts.GSIs["GSI1"]
		idOrder, ok1, err := IndexDocID(ts, gsi, Item{"PK": StringAV("p1"), "SK": StringAV("1"), "GPK": StringAV("gp"), "GSK": StringAV("ORDER")}, "")
		if err != nil || !ok1 {
			t.Fatalf("IndexDocID(ORDER) failed: ok=%v err=%v", ok1, err)
		}
		idOrder1, ok2, err := IndexDocID(ts, gsi, Item{"PK": StringAV("p2"), "SK": StringAV("2"), "GPK": StringAV("gp"), "GSK": StringAV("ORDER#1")}, "")
		if err != nil || !ok2 {
			t.Fatalf("IndexDocID(ORDER#1) failed: ok=%v err=%v", ok2, err)
		}
		idOrder2, ok3, err := IndexDocID(ts, gsi, Item{"PK": StringAV("p3"), "SK": StringAV("3"), "GPK": StringAV("gp"), "GSK": StringAV("ORDER#2")}, "")
		if err != nil || !ok3 {
			t.Fatalf("IndexDocID(ORDER#2) failed: ok=%v err=%v", ok3, err)
		}
		idTab, ok4, err := IndexDocID(ts, gsi, Item{"PK": StringAV("p4"), "SK": StringAV("4"), "GPK": StringAV("gp"), "GSK": StringAV("a\t1")}, "")
		if err != nil || !ok4 {
			t.Fatalf("IndexDocID(a\\t1) failed: ok=%v err=%v", ok4, err)
		}
		if !(idOrder < idOrder1 && idOrder1 < idOrder2 && idOrder2 < "gp!~!~" && "gp!~!~" < idTab) {
			t.Fatalf("unexpected IndexDocID order: %q < %q < %q < %q < %q", idOrder, idOrder1, idOrder2, "gp!~!~", idTab)
		}
		if strings.HasPrefix(idOrder, "gp!~!ORDER#") {
			t.Fatalf("PrefixID gp!~!ORDER# must NOT match %q", idOrder)
		}
		if !strings.HasPrefix(idOrder1, "gp!~!ORDER#") || !strings.HasPrefix(idOrder2, "gp!~!ORDER#") {
			t.Fatalf("PrefixID gp!~!ORDER# must match %q and %q", idOrder1, idOrder2)
		}
		pfxGP, err := PrefixForIndexPK(gsi, StringAV("gp"))
		if err != nil || pfxGP != "gp!~!" {
			t.Fatalf("PrefixForIndexPK(gp) = %q, %v; want gp!~!", pfxGP, err)
		}
		idGPHash, _, _ := IndexDocID(ts, gsi, Item{"PK": StringAV("p5"), "SK": StringAV("5"), "GPK": StringAV("gp#1"), "GSK": StringAV("ORDER")}, "")
		if strings.HasPrefix(idGPHash, pfxGP) {
			t.Fatalf("PrefixForIndexPK(%q) must NOT match GPK=gp#1 doc %q", pfxGP, idGPHash)
		}
	})

	rrCreate := doJSONOp(t, p, "CreateTable", map[string]any{
		"TableName": "HashIdxTable",
		"KeySchema": []map[string]any{
			{"AttributeName": "PK", "KeyType": "HASH"},
			{"AttributeName": "SK", "KeyType": "RANGE"},
		},
		"AttributeDefinitions": []map[string]any{
			{"AttributeName": "PK", "AttributeType": "S"},
			{"AttributeName": "SK", "AttributeType": "S"},
			{"AttributeName": "GPK", "AttributeType": "S"},
			{"AttributeName": "GSK", "AttributeType": "S"},
			{"AttributeName": "LSK", "AttributeType": "S"},
		},
		"GlobalSecondaryIndexes": []map[string]any{
			{
				"IndexName": "GSI1",
				"KeySchema": []map[string]any{
					{"AttributeName": "GPK", "KeyType": "HASH"},
					{"AttributeName": "GSK", "KeyType": "RANGE"},
				},
				"Projection": map[string]any{"ProjectionType": "ALL"},
			},
		},
		"LocalSecondaryIndexes": []map[string]any{
			{
				"IndexName": "LSI1",
				"KeySchema": []map[string]any{
					{"AttributeName": "PK", "KeyType": "HASH"},
					{"AttributeName": "LSK", "KeyType": "RANGE"},
				},
				"Projection": map[string]any{"ProjectionType": "ALL"},
			},
		},
	})
	if rrCreate.Code != http.StatusOK {
		t.Fatalf("CreateTable status=%d body=%s", rrCreate.Code, rrCreate.Body.String())
	}

	seedDataset := func(pkVal string, gpkVal string, sks []string) {
		t.Helper()
		for i, sk := range sks {
			rr := doJSONOp(t, p, "PutItem", map[string]any{
				"TableName": "HashIdxTable",
				"Item": Item{
					"PK":  StringAV(pkVal),
					"SK":  StringAV(fmt.Sprintf("%s#%02d", pkVal, i)),
					"GPK": StringAV(gpkVal),
					"GSK": StringAV(sk),
					"LSK": StringAV(sk),
				},
			})
			if rr.Code != http.StatusOK {
				t.Fatalf("PutItem(%s,%q) status=%d body=%s", pkVal, sk, rr.Code, rr.Body.String())
			}
		}
	}

	// Seed datasets on both GSI1 and LSI1:
	// - Pure plain-ASCII Single-Table Design: ["ORDER", "ORDER#1", "ORDER#2"] (+ decoy GPK="gp#1" for isolation)
	seedDataset("LSI_ORD", "gp", []string{"ORDER", "ORDER#1", "ORDER#2"})
	seedDataset("LSI_DECOY", "gp#1", []string{"ORDER", "ORDER#1"})
	// - Pure plain-ASCII ["a", "a#1", "a#2"]
	seedDataset("LSI_A", "gpA", []string{"a", "a#1", "a#2"})
	// - Mixed # + ~x~ (including "A 1" < "a" < "a\t1" < "a 1" < "a!1" < "a#1" < "a#2" < "a01" < "b" < "d" < "🚀")
	mixedDataset := []string{"a", "a\t1", "a 1", "a!1", "a#1", "a#2", "a01", "b", "d", "🚀"}
	seedDataset("LSI_MIX", "gpMix", mixedDataset)
	mixedWithBeforeDataset := []string{"A 1", "a", "a\t1", "a 1", "a!1", "a#1", "a#2", "a01", "b", "d", "🚀"}
	seedDataset("LSI_MIX_PRE", "gpMixPre", mixedWithBeforeDataset)

	collectIndexPages := func(indexName string, kce string, vals Item, skAttr string, limit int, forward bool) []string {
		t.Helper()
		var got []string
		seenKeys := make(map[string]int)
		var lek Item
		for page := 0; page < 30; page++ {
			body := map[string]any{
				"TableName":                 "HashIdxTable",
				"IndexName":                 indexName,
				"KeyConditionExpression":    kce,
				"ExpressionAttributeValues": vals,
				"Limit":                     limit,
				"ScanIndexForward":          forward,
			}
			if len(lek) > 0 {
				body["ExclusiveStartKey"] = lek
			}
			rr := doJSONOp(t, p, "Query", body)
			if rr.Code != http.StatusOK {
				t.Fatalf("Query(%s, %q, lim=%d, fwd=%v) page=%d status=%d body=%s", indexName, kce, limit, forward, page, rr.Code, rr.Body.String())
			}
			var out struct {
				Items            []Item `json:"Items"`
				LastEvaluatedKey Item   `json:"LastEvaluatedKey"`
			}
			if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
				t.Fatalf("unmarshal Query: %v", err)
			}
			for _, it := range out.Items {
				skVal := *it[skAttr].S
				itemKey := *it["PK"].S + "|" + *it["SK"].S
				seenKeys[itemKey]++
				if seenKeys[itemKey] > 1 {
					t.Fatalf("DUPLICATE item %q (%s=%q) at page=%d! collected=%v", itemKey, skAttr, skVal, page, got)
				}
				got = append(got, skVal)
			}
			if len(out.LastEvaluatedKey) == 0 {
				return got
			}
			lek = out.LastEvaluatedKey
		}
		t.Fatalf("pagination did not terminate within 30 pages; collected=%v", got)
		return nil
	}

	assertExact := func(name string, got, want []string) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s len=%d got=%q, want=%q", name, len(got), got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s[%d] got=%q, want=%q (full got=%q want=%q)", name, i, got[i], want[i], got, want)
			}
		}
	}

	reversed := func(in []string) []string {
		out := append([]string(nil), in...)
		for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
			out[i], out[j] = out[j], out[i]
		}
		return out
	}

	filterSort := func(items []string, pred func(string) bool) []string {
		var out []string
		for _, s := range items {
			if pred(s) {
				out = append(out, s)
			}
		}
		sort.Strings(out)
		return out
	}

	type idxSpec struct {
		indexName string
		pkAttr    string
		skAttr    string
	}
	bothIndexes := []idxSpec{
		{indexName: "GSI1", pkAttr: "GPK", skAttr: "GSK"},
		{indexName: "LSI1", pkAttr: "PK", skAttr: "LSK"},
	}

	// 2) Pure plain-ASCII ["ORDER", "ORDER#1", "ORDER#2"] across GSI1 & LSI1.
	t.Run("PlainASCII_ORDER_Hash", func(t *testing.T) {
		for _, idx := range bothIndexes {
			pkVal := "gp"
			if idx.indexName == "LSI1" {
				pkVal = "LSI_ORD"
			}
			cases := []struct {
				name string
				kce  string
				vals Item
				want []string
			}{
				{
					name: "NoSK",
					kce:  idx.pkAttr + " = :pk",
					vals: Item{":pk": StringAV(pkVal)},
					want: []string{"ORDER", "ORDER#1", "ORDER#2"},
				},
				{
					name: "Eq_ORDER",
					kce:  idx.pkAttr + " = :pk AND " + idx.skAttr + " = :v1",
					vals: Item{":pk": StringAV(pkVal), ":v1": StringAV("ORDER")},
					want: []string{"ORDER"},
				},
				{
					name: "BW_ORDER_Hash",
					kce:  idx.pkAttr + " = :pk AND begins_with(" + idx.skAttr + ", :p)",
					vals: Item{":pk": StringAV(pkVal), ":p": StringAV("ORDER#")},
					want: []string{"ORDER#1", "ORDER#2"},
				},
				{
					name: "GE_ORDER",
					kce:  idx.pkAttr + " = :pk AND " + idx.skAttr + " >= :v1",
					vals: Item{":pk": StringAV(pkVal), ":v1": StringAV("ORDER")},
					want: []string{"ORDER", "ORDER#1", "ORDER#2"},
				},
				{
					name: "GT_ORDER",
					kce:  idx.pkAttr + " = :pk AND " + idx.skAttr + " > :v1",
					vals: Item{":pk": StringAV(pkVal), ":v1": StringAV("ORDER")},
					want: []string{"ORDER#1", "ORDER#2"},
				},
				{
					name: "LT_ORDER2",
					kce:  idx.pkAttr + " = :pk AND " + idx.skAttr + " < :v1",
					vals: Item{":pk": StringAV(pkVal), ":v1": StringAV("ORDER#2")},
					want: []string{"ORDER", "ORDER#1"},
				},
				{
					name: "LE_ORDER1",
					kce:  idx.pkAttr + " = :pk AND " + idx.skAttr + " <= :v1",
					vals: Item{":pk": StringAV(pkVal), ":v1": StringAV("ORDER#1")},
					want: []string{"ORDER", "ORDER#1"},
				},
				{
					name: "BETWEEN_ORDER_ORDER2",
					kce:  idx.pkAttr + " = :pk AND " + idx.skAttr + " BETWEEN :v1 AND :v2",
					vals: Item{":pk": StringAV(pkVal), ":v1": StringAV("ORDER"), ":v2": StringAV("ORDER#2")},
					want: []string{"ORDER", "ORDER#1", "ORDER#2"},
				},
			}
			for _, tc := range cases {
				for _, limit := range []int{1, 2} {
					for _, fwd := range []bool{true, false} {
						want := tc.want
						if !fwd {
							want = reversed(want)
						}
						got := collectIndexPages(idx.indexName, tc.kce, tc.vals, idx.skAttr, limit, fwd)
						assertExact(fmt.Sprintf("%s_%s_lim%d_fwd%v", idx.indexName, tc.name, limit, fwd), got, want)
					}
				}
			}
		}
	})

	// 3) Pure plain-ASCII ["a", "a#1", "a#2"] across GSI1 & LSI1.
	t.Run("PlainASCII_a_Hash", func(t *testing.T) {
		for _, idx := range bothIndexes {
			pkVal := "gpA"
			if idx.indexName == "LSI1" {
				pkVal = "LSI_A"
			}
			cases := []struct {
				name string
				kce  string
				vals Item
				want []string
			}{
				{
					name: "NoSK",
					kce:  idx.pkAttr + " = :pk",
					vals: Item{":pk": StringAV(pkVal)},
					want: []string{"a", "a#1", "a#2"},
				},
				{
					name: "GE_a",
					kce:  idx.pkAttr + " = :pk AND " + idx.skAttr + " >= :v1",
					vals: Item{":pk": StringAV(pkVal), ":v1": StringAV("a")},
					want: []string{"a", "a#1", "a#2"},
				},
				{
					name: "LT_a2",
					kce:  idx.pkAttr + " = :pk AND " + idx.skAttr + " < :v1",
					vals: Item{":pk": StringAV(pkVal), ":v1": StringAV("a#2")},
					want: []string{"a", "a#1"},
				},
				{
					name: "LE_a1",
					kce:  idx.pkAttr + " = :pk AND " + idx.skAttr + " <= :v1",
					vals: Item{":pk": StringAV(pkVal), ":v1": StringAV("a#1")},
					want: []string{"a", "a#1"},
				},
				{
					name: "BETWEEN_a_a2",
					kce:  idx.pkAttr + " = :pk AND " + idx.skAttr + " BETWEEN :v1 AND :v2",
					vals: Item{":pk": StringAV(pkVal), ":v1": StringAV("a"), ":v2": StringAV("a#2")},
					want: []string{"a", "a#1", "a#2"},
				},
				{
					name: "BW_aHash",
					kce:  idx.pkAttr + " = :pk AND begins_with(" + idx.skAttr + ", :p)",
					vals: Item{":pk": StringAV(pkVal), ":p": StringAV("a#")},
					want: []string{"a#1", "a#2"},
				},
			}
			for _, tc := range cases {
				for _, limit := range []int{1, 2} {
					for _, fwd := range []bool{true, false} {
						want := tc.want
						if !fwd {
							want = reversed(want)
						}
						got := collectIndexPages(idx.indexName, tc.kce, tc.vals, idx.skAttr, limit, fwd)
						assertExact(fmt.Sprintf("%s_%s_lim%d_fwd%v", idx.indexName, tc.name, limit, fwd), got, want)
					}
				}
			}
		}
	})

	// 4) Mixed # + ~x~ dataset across GSI1 & LSI1 (Limit=1, 2; Asc & Desc).
	t.Run("MixedHashAndHexSubspace", func(t *testing.T) {
		for _, idx := range bothIndexes {
			pkVal := "gpMix"
			if idx.indexName == "LSI1" {
				pkVal = "LSI_MIX"
			}
			cases := []struct {
				name string
				kce  string
				vals Item
				want []string
			}{
				{
					name: "NoSK",
					kce:  idx.pkAttr + " = :pk",
					vals: Item{":pk": StringAV(pkVal)},
					want: filterSort(mixedDataset, func(string) bool { return true }),
				},
				{
					name: "GE_a",
					kce:  idx.pkAttr + " = :pk AND " + idx.skAttr + " >= :v1",
					vals: Item{":pk": StringAV(pkVal), ":v1": StringAV("a")},
					want: filterSort(mixedDataset, func(s string) bool { return s >= "a" }),
				},
				{
					name: "LE_a1",
					kce:  idx.pkAttr + " = :pk AND " + idx.skAttr + " <= :v1",
					vals: Item{":pk": StringAV(pkVal), ":v1": StringAV("a#1")},
					want: filterSort(mixedDataset, func(s string) bool { return s <= "a#1" }),
				},
				{
					name: "LT_z",
					kce:  idx.pkAttr + " = :pk AND " + idx.skAttr + " < :v1",
					vals: Item{":pk": StringAV(pkVal), ":v1": StringAV("z")},
					want: filterSort(mixedDataset, func(s string) bool { return s < "z" }),
				},
				{
					name: "BETWEEN_a_z",
					kce:  idx.pkAttr + " = :pk AND " + idx.skAttr + " BETWEEN :v1 AND :v2",
					vals: Item{":pk": StringAV(pkVal), ":v1": StringAV("a"), ":v2": StringAV("z")},
					want: filterSort(mixedDataset, func(s string) bool { return s >= "a" && s <= "z" }),
				},
				{
					name: "BETWEEN_a_a2",
					kce:  idx.pkAttr + " = :pk AND " + idx.skAttr + " BETWEEN :v1 AND :v2",
					vals: Item{":pk": StringAV(pkVal), ":v1": StringAV("a"), ":v2": StringAV("a#2")},
					want: filterSort(mixedDataset, func(s string) bool { return s >= "a" && s <= "a#2" }),
				},
				{
					name: "BW_a",
					kce:  idx.pkAttr + " = :pk AND begins_with(" + idx.skAttr + ", :p)",
					vals: Item{":pk": StringAV(pkVal), ":p": StringAV("a")},
					want: filterSort(mixedDataset, func(s string) bool { return strings.HasPrefix(s, "a") }),
				},
				{
					name: "BW_aHash",
					kce:  idx.pkAttr + " = :pk AND begins_with(" + idx.skAttr + ", :p)",
					vals: Item{":pk": StringAV(pkVal), ":p": StringAV("a#")},
					want: filterSort(mixedDataset, func(s string) bool { return strings.HasPrefix(s, "a#") }),
				},
			}
			for _, tc := range cases {
				for _, limit := range []int{1, 2} {
					for _, fwd := range []bool{true, false} {
						want := tc.want
						if !fwd {
							want = reversed(want)
						}
						got := collectIndexPages(idx.indexName, tc.kce, tc.vals, idx.skAttr, limit, fwd)
						assertExact(fmt.Sprintf("%s_%s_lim%d_fwd%v", idx.indexName, tc.name, limit, fwd), got, want)
					}
				}
			}
		}

		// Explicit check with "A 1" (< "a") and "a\t1" (> "a") present: paginating Limit=1 Asc & Desc
		// through ESK="a" and ESK="a#1" never re-emits earlier ~x~ items.
		for _, idx := range bothIndexes {
			pkVal := "gpMixPre"
			if idx.indexName == "LSI1" {
				pkVal = "LSI_MIX_PRE"
			}
			wantPre := filterSort(mixedWithBeforeDataset, func(string) bool { return true })
			gotAsc := collectIndexPages(idx.indexName, idx.pkAttr+" = :pk", Item{":pk": StringAV(pkVal)}, idx.skAttr, 1, true)
			assertExact(idx.indexName+"_MixedWithBefore_Asc_Lim1", gotAsc, wantPre)
			gotDesc := collectIndexPages(idx.indexName, idx.pkAttr+" = :pk", Item{":pk": StringAV(pkVal)}, idx.skAttr, 1, false)
			assertExact(idx.indexName+"_MixedWithBefore_Desc_Lim1", gotDesc, reversed(wantPre))
		}
	})
}
