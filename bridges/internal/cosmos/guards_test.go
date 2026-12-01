package cosmos

import (
	"bytes"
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

type backendOverrideStore struct {
	nosqlstore.Store
	backend string
}

func (s *backendOverrideStore) BackendName() string { return s.backend }

func newTestCosmosPipelineWithSemantics(t *testing.T, backendOverride string, semCfg semantics.Config) (*bridgecore.Pipeline, *telemetry.Metrics) {
	t.Helper()
	var store nosqlstore.Store = nosqlstore.NewMemoryStore()
	t.Cleanup(func() { _ = store.Close() })
	if backendOverride != "" {
		store = &backendOverrideStore{Store: store, backend: backendOverride}
	}

	tel, err := telemetry.Init(context.Background(), telemetry.Config{
		ServiceName: "azure-cosmos-nosql-test",
		BridgeName:  "azure-cosmos-nosql",
	})
	if err != nil {
		t.Fatalf("telemetry.Init: %v", err)
	}
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	semEval, err := semantics.NewEvaluator(semCfg, "azure-cosmos-nosql", tel.Metrics, tel.Logger)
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
	cat.EnsureDatabase("appdb")
	cat.EnsureContainer("appdb", ContainerSchema{
		ID:           "items",
		PartitionKey: PartitionKeyDef{Paths: []string{"/pk"}},
	})
	_ = store.EnsureCollection(context.Background(), "items")

	handler := NewHandler(store, cat, Config{
		BridgeName:         "azure-cosmos-nosql",
		TerraformModule:    "//terraform/modules/azure-cosmos-nosql",
		SchemaMode:         codec.SchemaModeBilingualNative,
		OverflowMode:       OverflowAutoChunk,
		StrictLimit:        true,
		AdvertisedEndpoint: "127.0.0.1:8082",
		Metrics:            tel.Metrics,
		Semantics:          semEval,
	})

	cfg := bridgecore.Config{
		BridgeName:     "azure-cosmos-nosql",
		ServiceVersion: "test",
		ListenAddr:     "127.0.0.1:0",
		AuthMode:       auth.AuthModeWorkloadPassthrough,
		GCPProjectID:   "test-project",
		SchemaMode:     codec.SchemaModeBilingualNative,
		Semantics:      semCfg,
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

func doCosmosReq(t *testing.T, p *bridgecore.Pipeline, method, path string, hdrs map[string]string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req := httptest.NewRequest(method, path, r)
	req.Header.Set("x-ms-version", "2020-07-15")
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	rr := httptest.NewRecorder()
	p.ServeHTTP(rr, req)
	return rr
}

func scrapeCounterValue(t *testing.T, m *telemetry.Metrics, name string, labels ...string) float64 {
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

func TestCosmosASTParsesDottedCallsAndWindowClauses(t *testing.T) {
	qUDF, err := ParseCosmosSQL("SELECT udf.myFunc(c.x, 1) FROM c")
	if err != nil {
		t.Fatalf("ParseCosmosSQL udf.myFunc failed: %v", err)
	}
	call, ok := qUDF.Projections[0].Expr.(CallExpr)
	if !ok || call.Name != "udf.myFunc" || len(call.Args) != 2 {
		t.Fatalf("unexpected AST node for udf.myFunc: %#v", qUDF.Projections[0].Expr)
	}

	qWin, err := ParseCosmosSQL("SELECT SUM(c.val) OVER (PARTITION BY c.pk ORDER BY c.id) AS running FROM c")
	if err != nil {
		t.Fatalf("ParseCosmosSQL OVER failed: %v", err)
	}
	win, ok := qWin.Projections[0].Expr.(WindowExpr)
	if !ok || win.Call.Name != "SUM" || !strings.Contains(win.Spec, "PARTITION BY") {
		t.Fatalf("unexpected AST node for OVER: %#v", qWin.Projections[0].Expr)
	}
}

func TestCosmosUnsupportedSQLBuiltinNonRelaxable(t *testing.T) {
	// Even under relaxed_all, cosmos.unsupported_sql_builtin MUST reject strictly.
	p, m := newTestCosmosPipelineWithSemantics(t, "", semantics.Config{
		Mode:         semantics.ModeRelaxedAll,
		AllowRelaxed: []string{semantics.GuardCosmosUnsupportedSQLBuiltin},
	})

	cases := []struct {
		name         string
		query        string
		expectedNode string
	}{
		{
			name:         "spatial ST_DISTANCE",
			query:        `SELECT * FROM c WHERE ST_DISTANCE(c.loc, {"type":"Point","coordinates":[0,0]}) < 100`,
			expectedNode: "ST_DISTANCE",
		},
		{
			name:         "UDF dotted call",
			query:        `SELECT udf.myFunc(c.x) FROM c`,
			expectedNode: "udf.myFunc",
		},
		{
			name:         "window OVER clause",
			query:        `SELECT SUM(c.amount) OVER (PARTITION BY c.pk ORDER BY c.id) AS tot FROM c`,
			expectedNode: "OVER",
		},
		{
			name:         "unknown SQL builtin",
			query:        `SELECT TOTALLY_UNKNOWN_FN(c.x) FROM c`,
			expectedNode: "TOTALLY_UNKNOWN_FN",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := []byte(`{"query":` + `"` + strings.ReplaceAll(tc.query, `"`, `\"`) + `"}`)
			rr := doCosmosReq(t, p, http.MethodPost, "/dbs/appdb/colls/items/docs", map[string]string{
				"Content-Type":                 "application/query+json",
				"x-ms-documentdb-isquery":      "true",
				"x-ms-documentdb-partitionkey": `["p1"]`,
			}, body)
			if rr.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 body=%s", rr.Code, rr.Body.String())
			}
			if got := rr.Header().Get("x-ms-substatus"); got != "1001" {
				t.Fatalf("x-ms-substatus = %q, want 1001", got)
			}
			if got := rr.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
				t.Fatalf("%s = %q, want %q", errmap.HeaderBridgeErrorOrigin, got, errmap.OriginBridgeSemanticStrict)
			}
			if !strings.Contains(rr.Body.String(), tc.expectedNode) {
				t.Fatalf("expected node %q in error body: %s", tc.expectedNode, rr.Body.String())
			}
		})
	}

	if got := scrapeCounterValue(t, m, telemetry.MetricSemanticRejectionsTotal,
		"source_op", "QueryItems", "semantic_guard", semantics.GuardCosmosUnsupportedSQLBuiltin, "mode", semantics.MetricModeStrictRejected); got != float64(len(cases)) {
		t.Fatalf("strict_rejected metric = %v, want %d", got, len(cases))
	}
}

func TestCosmosConsistencyLevelMismatchAndBearerAuthOrigin(t *testing.T) {
	// 1. Strict mode on non-Spanner (firestore/memory) rejects Linearizable and Strong.
	pStrict, mStrict := newTestCosmosPipelineWithSemantics(t, "firestore", semantics.DefaultConfig())

	for _, lvl := range []string{"Linearizable", "Strong"} {
		rr := doCosmosReq(t, pStrict, http.MethodGet, "/dbs/appdb/colls/items/docs", map[string]string{
			"x-ms-consistency-level": lvl,
		}, nil)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("consistency %s status = %d, want 400 body=%s", lvl, rr.Code, rr.Body.String())
		}
		if got := rr.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
			t.Fatalf("consistency %s origin = %q, want %q", lvl, got, errmap.OriginBridgeSemanticStrict)
		}
	}
	if got := scrapeCounterValue(t, mStrict, telemetry.MetricSemanticRejectionsTotal,
		"source_op", "ReadFeed", "semantic_guard", semantics.GuardCosmosConsistencyLevelMismatch, "mode", semantics.MetricModeStrictRejected); got != 2 {
		t.Fatalf("consistency strict_rejected metric = %v, want 2", got)
	}

	// 2. Spanner backend allows Strong and Linearizable.
	pSpanner, _ := newTestCosmosPipelineWithSemantics(t, "spanner", semantics.DefaultConfig())
	for _, lvl := range []string{"Linearizable", "Strong"} {
		rr := doCosmosReq(t, pSpanner, http.MethodGet, "/dbs/appdb/colls/items/docs", map[string]string{
			"x-ms-consistency-level": lvl,
		}, nil)
		if rr.Code != http.StatusOK {
			t.Fatalf("spanner consistency %s status = %d, want 200 body=%s", lvl, rr.Code, rr.Body.String())
		}
	}

	// 3. Relaxed allowlist allows Linearizable on non-Spanner with relaxed_allowed + warning metric.
	pRelax, mRelax := newTestCosmosPipelineWithSemantics(t, "firestore", semantics.Config{
		Mode:         semantics.ModeStrict,
		AllowRelaxed: []string{semantics.GuardCosmosConsistencyLevelMismatch},
	})
	rrRelax := doCosmosReq(t, pRelax, http.MethodGet, "/dbs/appdb/colls/items/docs", map[string]string{
		"x-ms-consistency-level": "Linearizable",
	}, nil)
	if rrRelax.Code != http.StatusOK {
		t.Fatalf("relaxed consistency status = %d, want 200 body=%s", rrRelax.Code, rrRelax.Body.String())
	}
	if got := scrapeCounterValue(t, mRelax, telemetry.MetricSemanticRejectionsTotal,
		"source_op", "ReadFeed", "semantic_guard", semantics.GuardCosmosConsistencyLevelMismatch, "mode", semantics.MetricModeRelaxedAllowed); got != 1 {
		t.Fatalf("consistency relaxed_allowed metric = %v, want 1", got)
	}
	if got := scrapeCounterValue(t, mRelax, telemetry.MetricUnmappedFeatureWarningsTotal,
		"feature", semantics.GuardCosmosConsistencyLevelMismatch); got != 1 {
		t.Fatalf("consistency unmapped warning metric = %v, want 1", got)
	}

	// 4. Forged Bearer token stamps OriginBridgeAuth.
	rrAuth := doCosmosReq(t, pStrict, http.MethodGet, "/dbs/appdb/colls/items/docs", map[string]string{
		"Authorization": "Bearer invalid.jwt.token",
	}, nil)
	if rrAuth.Code != http.StatusUnauthorized {
		t.Fatalf("forged bearer status = %d, want 401", rrAuth.Code)
	}
	if got := rrAuth.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeAuth) {
		t.Fatalf("forged bearer origin = %q, want %q", got, errmap.OriginBridgeAuth)
	}
}
