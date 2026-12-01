package ddb

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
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

type backendNameOverrideStore struct {
	nosqlstore.Store
	backend string
}

func (s *backendNameOverrideStore) BackendName() string {
	return s.backend
}

func newTestPipelineWithProfile(t *testing.T, backendOverride string, backendProfile string, semCfg semantics.Config) (*bridgecore.Pipeline, *telemetry.Metrics) {
	t.Helper()
	var store nosqlstore.Store = nosqlstore.NewMemoryStore()
	t.Cleanup(func() { _ = store.Close() })
	if backendOverride != "" {
		store = &backendNameOverrideStore{Store: store, backend: backendOverride}
	}

	tel, err := telemetry.Init(context.Background(), telemetry.Config{
		ServiceName: "aws-dynamodb-test",
		BridgeName:  "aws-dynamodb",
	})
	if err != nil {
		t.Fatalf("telemetry.Init: %v", err)
	}
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	semEval, err := semantics.NewEvaluator(semCfg, "aws-dynamodb", tel.Metrics, tel.Logger)
	if err != nil {
		t.Fatalf("semantics.NewEvaluator: %v", err)
	}

	emitter, err := audit.NewEmitter(audit.Config{
		Sink: audit.NewJSONWriterSink(io.Discard),
	})
	if err != nil {
		t.Fatalf("audit.NewEmitter: %v", err)
	}

	handler := NewHandler(store, NewDefaultCatalog(), Config{
		BridgeName:         "aws-dynamodb",
		TerraformModule:    "//terraform/modules/aws-dynamodb",
		SchemaMode:         codec.SchemaModeBilingualNative,
		BackendProfile:     backendProfile,
		StrictItemLimit:    true,
		AdvertisedEndpoint: "127.0.0.1:8081",
		Metrics:            tel.Metrics,
		Semantics:          semEval,
	})

	cfg := bridgecore.Config{
		BridgeName:     "aws-dynamodb",
		ServiceVersion: "test",
		ListenAddr:     "127.0.0.1:0",
		AuthMode:       auth.AuthModeWorkloadPassthrough,
		GCPProjectID:   "test-project",
		SchemaMode:     codec.SchemaModeBilingualNative,
		Semantics:      semCfg,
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
		GCPBackendName:       store.BackendName(),
		ErrorHandler:         handler.HandleError,
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	return p, tel.Metrics
}

func newTestPipelineWithSemantics(t *testing.T, backendOverride string, semCfg semantics.Config) (*bridgecore.Pipeline, *telemetry.Metrics) {
	t.Helper()
	return newTestPipelineWithProfile(t, backendOverride, "", semCfg)
}

func scrapeMetricCount(t *testing.T, m *telemetry.Metrics, name string, labels ...string) float64 {
	t.Helper()
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, metric := range mf.GetMetric() {
			if len(labels) == 0 {
				return metric.GetCounter().GetValue()
			}
			// Match label values in order of pairs.
			matched := true
			for i := 0; i+1 < len(labels); i += 2 {
				k, v := labels[i], labels[i+1]
				found := false
				for _, lp := range metric.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == v {
						found = true
						break
					}
				}
				if !found {
					matched = false
					break
				}
			}
			if matched {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func TestDDBGSIConsistentReadStrictAndRelaxed(t *testing.T) {
	// 1. Strict mode rejects Query & Scan on GSI (both JSON & CBOR) and ConsistentRead on Bigtable.
	pStrict, mStrict := newTestPipelineWithSemantics(t, "", semantics.DefaultConfig())

	assertStrict := func(rr *httptest.ResponseRecorder, op string) {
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

	rrQuery := doJSONOp(t, pStrict, "Query", map[string]any{
		"TableName":                 "Orders",
		"IndexName":                 "GSI1",
		"ConsistentRead":            true,
		"KeyConditionExpression":    "GSI1PK = :pk",
		"ExpressionAttributeValues": Item{":pk": StringAV("A")},
	})
	assertStrict(rrQuery, "Query.JSON")

	rrQueryCBOR := doCBOROp(t, pStrict, "Query", map[string]any{
		"TableName":                 "Orders",
		"IndexName":                 "GSI1",
		"ConsistentRead":            true,
		"KeyConditionExpression":    "GSI1PK = :pk",
		"ExpressionAttributeValues": Item{":pk": StringAV("A")},
	})
	if rrQueryCBOR.Code != http.StatusBadRequest {
		t.Fatalf("Query.CBOR status = %d, want 400", rrQueryCBOR.Code)
	}
	if got := rrQueryCBOR.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
		t.Fatalf("Query.CBOR %s = %q, want %q", errmap.HeaderBridgeErrorOrigin, got, errmap.OriginBridgeSemanticStrict)
	}

	rrScan := doJSONOp(t, pStrict, "Scan", map[string]any{
		"TableName":      "Orders",
		"IndexName":      "GSI1",
		"ConsistentRead": true,
	})
	assertStrict(rrScan, "Scan.JSON")

	if got := scrapeMetricCount(t, mStrict, telemetry.MetricSemanticRejectionsTotal,
		"source_op", "Query", "semantic_guard", semantics.GuardDDBGSIConsistentRead, "mode", semantics.MetricModeStrictRejected); got != 2 {
		t.Fatalf("Query strict_rejected metric = %v, want 2", got)
	}
	if got := scrapeMetricCount(t, mStrict, telemetry.MetricSemanticRejectionsTotal,
		"source_op", "Scan", "semantic_guard", semantics.GuardDDBGSIConsistentRead, "mode", semantics.MetricModeStrictRejected); got != 1 {
		t.Fatalf("Scan strict_rejected metric = %v, want 1", got)
	}

	// Bigtable eventually-consistent profile rejects ConsistentRead=true even on base table GetItem/Query/Scan.
	pBT, mBT := newTestPipelineWithSemantics(t, "bigtable", semantics.DefaultConfig())
	assertStrict(doJSONOp(t, pBT, "GetItem", map[string]any{
		"TableName":      "Orders",
		"Key":            Item{"PK": StringAV("1"), "SK": StringAV("1")},
		"ConsistentRead": true,
	}), "Bigtable.GetItem")
	assertStrict(doJSONOp(t, pBT, "Query", map[string]any{
		"TableName":                 "Orders",
		"ConsistentRead":            true,
		"KeyConditionExpression":    "PK = :pk",
		"ExpressionAttributeValues": Item{":pk": StringAV("1")},
	}), "Bigtable.Query")
	assertStrict(doJSONOp(t, pBT, "Scan", map[string]any{
		"TableName":      "Orders",
		"ConsistentRead": true,
	}), "Bigtable.Scan")
	if got := scrapeMetricCount(t, mBT, telemetry.MetricSemanticRejectionsTotal,
		"source_op", "GetItem", "semantic_guard", semantics.GuardDDBGSIConsistentRead, "mode", semantics.MetricModeStrictRejected); got != 1 {
		t.Fatalf("Bigtable GetItem strict_rejected metric = %v, want 1", got)
	}

	// 2. Relaxed allowlist permits GSI ConsistentRead and Bigtable ConsistentRead with warning metrics.
	pRelax, mRelax := newTestPipelineWithSemantics(t, "bigtable", semantics.Config{
		Mode:         semantics.ModeStrict,
		AllowRelaxed: []string{semantics.GuardDDBGSIConsistentRead},
	})
	for _, tc := range []struct {
		op   string
		body map[string]any
	}{
		{"GetItem", map[string]any{"TableName": "Orders", "Key": Item{"PK": StringAV("1"), "SK": StringAV("1")}, "ConsistentRead": true}},
		{"Query", map[string]any{"TableName": "Orders", "IndexName": "GSI1", "ConsistentRead": true, "KeyConditionExpression": "GSI1PK = :pk", "ExpressionAttributeValues": Item{":pk": StringAV("A")}}},
		{"Scan", map[string]any{"TableName": "Orders", "IndexName": "GSI1", "ConsistentRead": true}},
	} {
		rr := doJSONOp(t, pRelax, tc.op, tc.body)
		if rr.Code != http.StatusOK {
			t.Fatalf("relaxed %s status = %d body=%s", tc.op, rr.Code, rr.Body.String())
		}
		if got := scrapeMetricCount(t, mRelax, telemetry.MetricSemanticRejectionsTotal,
			"source_op", tc.op, "semantic_guard", semantics.GuardDDBGSIConsistentRead, "mode", semantics.MetricModeRelaxedAllowed); got != 1 {
			t.Fatalf("relaxed %s relaxed_allowed metric = %v, want 1", tc.op, got)
		}
	}
	if got := scrapeMetricCount(t, mRelax, telemetry.MetricUnmappedFeatureWarningsTotal,
		"feature", semantics.GuardDDBGSIConsistentRead); got != 3 {
		t.Fatalf("relaxed unmapped_feature_warnings_total = %v, want 3", got)
	}
}

func TestDDBTransactLimitExceededNonRelaxable(t *testing.T) {
	relaxedCfg := semantics.Config{
		Mode:         semantics.ModeRelaxedAll,
		AllowRelaxed: []string{semantics.GuardDDBTransactLimitExceeded},
	}

	// 1. >100 items on any backend is non-relaxable.
	pMem, mMem := newTestPipelineWithSemantics(t, "", relaxedCfg)
	writes101 := make([]map[string]any, 101)
	gets101 := make([]map[string]any, 101)
	stmts101 := make([]map[string]any, 101)
	for i := 0; i < 101; i++ {
		writes101[i] = map[string]any{"Put": map[string]any{"TableName": "Orders", "Item": Item{"PK": StringAV("P"), "SK": StringAV("S")}}}
		gets101[i] = map[string]any{"Get": map[string]any{"TableName": "Orders", "Key": Item{"PK": StringAV("P"), "SK": StringAV("S")}}}
		stmts101[i] = map[string]any{"Statement": `SELECT * FROM "Orders" WHERE PK = 'P'`}
	}

	for _, tc := range []struct {
		op   string
		body map[string]any
	}{
		{"TransactWriteItems", map[string]any{"TransactItems": writes101}},
		{"TransactGetItems", map[string]any{"TransactItems": gets101}},
		{"ExecuteTransaction", map[string]any{"TransactStatements": stmts101}},
	} {
		rr := doJSONOp(t, pMem, tc.op, tc.body)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("%s >100 status = %d, want 400 body=%s", tc.op, rr.Code, rr.Body.String())
		}
		if got := rr.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
			t.Fatalf("%s >100 origin = %q, want %q", tc.op, got, errmap.OriginBridgeSemanticStrict)
		}
		if got := scrapeMetricCount(t, mMem, telemetry.MetricSemanticRejectionsTotal,
			"source_op", tc.op, "semantic_guard", semantics.GuardDDBTransactLimitExceeded, "mode", semantics.MetricModeStrictRejected); got != 1 {
			t.Fatalf("%s >100 strict_rejected metric = %v, want 1", tc.op, got)
		}
	}

	// 2. Multi-row (>1) transactions on bigtable backend are non-relaxable even under relaxed_all.
	pBT, mBT := newTestPipelineWithSemantics(t, "bigtable", relaxedCfg)
	for _, tc := range []struct {
		op   string
		body map[string]any
	}{
		{"TransactWriteItems", map[string]any{"TransactItems": writes101[:2]}},
		{"TransactGetItems", map[string]any{"TransactItems": gets101[:2]}},
		{"ExecuteTransaction", map[string]any{"TransactStatements": stmts101[:2]}},
	} {
		rr := doJSONOp(t, pBT, tc.op, tc.body)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("Bigtable %s >1 status = %d, want 400 body=%s", tc.op, rr.Code, rr.Body.String())
		}
		if got := rr.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
			t.Fatalf("Bigtable %s >1 origin = %q, want %q", tc.op, got, errmap.OriginBridgeSemanticStrict)
		}
		if !strings.Contains(rr.Body.String(), "bigtable") {
			t.Fatalf("Bigtable %s >1 expected explanation mentioning bigtable, got %s", tc.op, rr.Body.String())
		}
		if got := scrapeMetricCount(t, mBT, telemetry.MetricSemanticRejectionsTotal,
			"source_op", tc.op, "semantic_guard", semantics.GuardDDBTransactLimitExceeded, "mode", semantics.MetricModeStrictRejected); got != 1 {
			t.Fatalf("Bigtable %s >1 strict_rejected metric = %v, want 1", tc.op, got)
		}
	}
}

func TestDDBBigtableProfileSemanticsInMemoryMode(t *testing.T) {
	// Verify that BACKEND_PROFILE=bigtable enforces Bigtable semantics even when
	// the underlying store is MemoryStore (store.BackendName() == "memory").
	cases := []struct {
		name       string
		envProfile string
		cfgProfile string
	}{
		{name: "ConfigBackendProfile", cfgProfile: "BIGTABLE"},
		{name: "EnvBackendProfile", envProfile: "bigtable"},
		{name: "EnvCloudBigtableProfile", envProfile: "cloud-bigtable"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.envProfile != "" {
				t.Setenv("BACKEND_PROFILE", tc.envProfile)
			}

			// 1. Strict mode rejects base-table ConsistentRead=true.
			pStrict, mStrict := newTestPipelineWithProfile(t, "", tc.cfgProfile, semantics.DefaultConfig())
			for _, op := range []struct {
				name string
				body map[string]any
			}{
				{"GetItem", map[string]any{"TableName": "Orders", "Key": Item{"PK": StringAV("1"), "SK": StringAV("1")}, "ConsistentRead": true}},
				{"Query", map[string]any{"TableName": "Orders", "ConsistentRead": true, "KeyConditionExpression": "PK = :pk", "ExpressionAttributeValues": Item{":pk": StringAV("1")}}},
				{"Scan", map[string]any{"TableName": "Orders", "ConsistentRead": true}},
			} {
				rr := doJSONOp(t, pStrict, op.name, op.body)
				if rr.Code != http.StatusBadRequest {
					t.Fatalf("%s status = %d, want 400 body=%s", op.name, rr.Code, rr.Body.String())
				}
				if got := rr.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
					t.Fatalf("%s origin = %q, want %q", op.name, got, errmap.OriginBridgeSemanticStrict)
				}
				if !strings.Contains(rr.Body.String(), "bigtable") {
					t.Fatalf("%s expected explanation mentioning bigtable, got %s", op.name, rr.Body.String())
				}
				if got := scrapeMetricCount(t, mStrict, telemetry.MetricSemanticRejectionsTotal,
					"source_op", op.name, "semantic_guard", semantics.GuardDDBGSIConsistentRead, "mode", semantics.MetricModeStrictRejected); got != 1 {
					t.Fatalf("%s strict_rejected metric = %v, want 1", op.name, got)
				}
			}

			// 2. Multi-row (>1) transactions are rejected even under relaxed_all.
			relaxedCfg := semantics.Config{
				Mode:         semantics.ModeRelaxedAll,
				AllowRelaxed: []string{semantics.GuardDDBTransactLimitExceeded},
			}
			pRelaxed, mRelaxed := newTestPipelineWithProfile(t, "", tc.cfgProfile, relaxedCfg)
			writes2 := []map[string]any{
				{"Put": map[string]any{"TableName": "Orders", "Item": Item{"PK": StringAV("P1"), "SK": StringAV("S1")}}},
				{"Put": map[string]any{"TableName": "Orders", "Item": Item{"PK": StringAV("P2"), "SK": StringAV("S2")}}},
			}
			gets2 := []map[string]any{
				{"Get": map[string]any{"TableName": "Orders", "Key": Item{"PK": StringAV("P1"), "SK": StringAV("S1")}}},
				{"Get": map[string]any{"TableName": "Orders", "Key": Item{"PK": StringAV("P2"), "SK": StringAV("S2")}}},
			}
			stmts2 := []map[string]any{
				{"Statement": `SELECT * FROM "Orders" WHERE PK = 'P1'`},
				{"Statement": `SELECT * FROM "Orders" WHERE PK = 'P2'`},
			}
			for _, txOp := range []struct {
				name string
				body map[string]any
			}{
				{"TransactWriteItems", map[string]any{"TransactItems": writes2}},
				{"TransactGetItems", map[string]any{"TransactItems": gets2}},
				{"ExecuteTransaction", map[string]any{"TransactStatements": stmts2}},
			} {
				rr := doJSONOp(t, pRelaxed, txOp.name, txOp.body)
				if rr.Code != http.StatusBadRequest {
					t.Fatalf("%s >1 status = %d, want 400 body=%s", txOp.name, rr.Code, rr.Body.String())
				}
				if got := rr.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
					t.Fatalf("%s >1 origin = %q, want %q", txOp.name, got, errmap.OriginBridgeSemanticStrict)
				}
				if !strings.Contains(rr.Body.String(), "bigtable") {
					t.Fatalf("%s >1 expected explanation mentioning bigtable, got %s", txOp.name, rr.Body.String())
				}
				if got := scrapeMetricCount(t, mRelaxed, telemetry.MetricSemanticRejectionsTotal,
					"source_op", txOp.name, "semantic_guard", semantics.GuardDDBTransactLimitExceeded, "mode", semantics.MetricModeStrictRejected); got != 1 {
					t.Fatalf("%s >1 strict_rejected metric = %v, want 1", txOp.name, got)
				}
			}
		})
	}
}
