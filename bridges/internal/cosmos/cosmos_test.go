package cosmos

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func newTestPipeline(t *testing.T, schemaMode codec.SchemaMode, overflow OverflowMode) (*bridgecore.Pipeline, *Handler, nosqlstore.Store) {
	t.Helper()
	store := nosqlstore.NewMemoryStore()
	t.Cleanup(func() { _ = store.Close() })

	var h *Handler
	cfg := bridgecore.Config{
		BridgeName: "azure-cosmos-nosql",
		ListenAddr: "127.0.0.1:8082",
		AuthMode:   auth.AuthModeWorkloadPassthrough,
		SchemaMode: schemaMode,
		CPGuard: cpguard.Config{
			TerraformModule: "//terraform/modules/azure-cosmos-nosql",
		},
	}
	p, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config:         cfg,
		GCPBackendName: "firestore",
		OperationClassifier: func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
			return h.OperationClassifier(r, cls)
		},
		AuditTargetExtractor: func(r *http.Request, cls protocol.Classification) audit.TargetInfo {
			return h.AuditTargetExtractor(r, cls)
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request) error {
			return h.HandleError(w, r)
		},
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	h = NewHandler(store, NewDefaultCatalog(), Config{
		BridgeName:   "azure-cosmos-nosql",
		SchemaMode:   schemaMode,
		OverflowMode: overflow,
		StrictLimit:  true,
		Metrics:      p.Telemetry.Metrics,
	})
	return p, h, store
}

func doReq(p *bridgecore.Pipeline, method, path string, hdrs map[string]string, body []byte) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "http://127.0.0.1:8082"+path, bytes.NewReader(body))
	req.Header.Set("x-ms-version", "2020-07-15")
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, req)
	return rec
}

func TestCosmosGatewayDiscoveryCRUDTTLAndErrors(t *testing.T) {
	p, _, store := newTestPipeline(t, codec.SchemaModeBilingualNative, OverflowAutoChunk)

	// GET / -> DatabaseAccount
	rRoot := doReq(p, http.MethodGet, "/", map[string]string{"Content-Type": "application/json"}, nil)
	if rRoot.Code != http.StatusOK {
		t.Fatalf("GET / status=%d body=%s", rRoot.Code, rRoot.Body.String())
	}
	if rRoot.Header().Get("X-Ms-Version") != "2020-07-15" || rRoot.Header().Get("X-Ms-Activity-Id") == "" {
		t.Fatalf("missing cosmos common headers: %v", rRoot.Header())
	}

	// POST /addresses -> 400 Gateway guardrail
	rAddr := doReq(p, http.MethodPost, "/addresses", map[string]string{"Content-Type": "application/json"}, []byte(`{}`))
	if rAddr.Code != http.StatusBadRequest || !strings.Contains(strings.ToLower(rAddr.Body.String()), "rntbd") {
		t.Fatalf("POST /addresses got %d %s", rAddr.Code, rAddr.Body.String())
	}

	// .../sprocs -> 501
	rSp := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/sprocs/p1", nil, []byte(`{}`))
	if rSp.Code != http.StatusNotImplemented {
		t.Fatalf("POST sprocs got %d", rSp.Code)
	}

	// Missing container -> 404 substatus 1003
	rMissColl := doReq(p, http.MethodGet, "/dbs/shop/colls/nope/docs/d1", map[string]string{
		"x-ms-documentdb-partitionkey": `["pk1"]`,
	}, nil)
	if rMissColl.Code != http.StatusNotFound || rMissColl.Header().Get("X-Ms-Substatus") != "1003" {
		t.Fatalf("missing coll got %d substatus=%q", rMissColl.Code, rMissColl.Header().Get("X-Ms-Substatus"))
	}

	// Missing doc -> 404 substatus 0
	rMissDoc := doReq(p, http.MethodGet, "/dbs/shop/colls/orders/docs/nope", map[string]string{
		"x-ms-documentdb-partitionkey": `["pk1"]`,
	}, nil)
	if rMissDoc.Code != http.StatusNotFound || rMissDoc.Header().Get("X-Ms-Substatus") != "0" {
		t.Fatalf("missing doc got %d substatus=%q", rMissDoc.Code, rMissDoc.Header().Get("X-Ms-Substatus"))
	}

	// Create doc with ttl: -1, verify exact collection name "orders" in store & readback
	rCr := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["TENANT#1"]`,
	}, []byte(`{"id":"ord-1","pk":"TENANT#1","ttl":-1,"total":42}`))
	if rCr.Code != http.StatusCreated {
		t.Fatalf("Create got %d %s", rCr.Code, rCr.Body.String())
	}
	// Verify exact Firestore collection name "orders" (E2E-T3-09)
	stored, err := store.Get(context.Background(), "orders", CosmosDocID("TENANT#1", "ord-1"))
	if err != nil || stored.ExpireAt != nil {
		t.Fatalf("expected stored doc in 'orders' with nil ExpireAt, got %v err=%v", stored, err)
	}

	// Duplicate create -> 409 substatus 0
	rDup := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["TENANT#1"]`,
	}, []byte(`{"id":"ord-1","pk":"TENANT#1"}`))
	if rDup.Code != http.StatusConflict || rDup.Header().Get("X-Ms-Substatus") != "0" {
		t.Fatalf("duplicate create got %d substatus=%q", rDup.Code, rDup.Header().Get("X-Ms-Substatus"))
	}

	// Readback preserves ttl: -1 and system props
	rGet := doReq(p, http.MethodGet, "/dbs/shop/colls/orders/docs/ord-1", map[string]string{
		"x-ms-documentdb-partitionkey": `["TENANT#1"]`,
	}, nil)
	if rGet.Code != http.StatusOK {
		t.Fatalf("GET doc got %d %s", rGet.Code, rGet.Body.String())
	}
	var gotDoc map[string]any
	_ = json.Unmarshal(rGet.Body.Bytes(), &gotDoc)
	if gotDoc["ttl"] != float64(-1) || gotDoc["_etag"] == nil || gotDoc["_ts"] == nil || gotDoc["_rid"] == nil || gotDoc["_self"] == nil {
		t.Fatalf("unexpected doc fields: %+v", gotDoc)
	}

	// Replace with stale If-Match -> 412
	r412 := doReq(p, http.MethodPut, "/dbs/shop/colls/orders/docs/ord-1", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["TENANT#1"]`,
		"If-Match":                     `"00000000000000000001"`,
	}, []byte(`{"id":"ord-1","pk":"TENANT#1","total":99}`))
	if r412.Code != http.StatusPreconditionFailed {
		t.Fatalf("stale If-Match got %d", r412.Code)
	}

	// CPGuard: unprovisioned DB create -> 403
	rCP := doReq(p, http.MethodPost, "/dbs", map[string]string{"Content-Type": "application/json"}, []byte(`{"id":"unprovisioned"}`))
	if rCP.Code != http.StatusForbidden {
		t.Fatalf("unprovisioned DB create got %d %s", rCP.Code, rCP.Body.String())
	}
	// CPGuard: pre-seeded DB create -> 201 idempotent
	rCPExist := doReq(p, http.MethodPost, "/dbs", map[string]string{"Content-Type": "application/json"}, []byte(`{"id":"shop"}`))
	if rCPExist.Code != http.StatusCreated {
		t.Fatalf("existing DB create got %d %s", rCPExist.Code, rCPExist.Body.String())
	}
}

func TestCosmosPatchOverflowAndStrictEnvelope(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeStrictEnvelope, OverflowReject413)

	// Overflow > 1 MiB under REJECT_413 -> 413
	bigPayload, _ := json.Marshal(map[string]any{
		"id":   "big1",
		"pk":   "P1",
		"blob": strings.Repeat("A", FirestoreNativeLimitBytes+1024),
	})
	r413 := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["P1"]`,
	}, bigPayload)
	if r413.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("REJECT_413 got %d %s", r413.Code, r413.Body.String())
	}

	// AUTO_CHUNK stores >1 MiB <=2 MiB transparently
	pChunk, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, OverflowAutoChunk)
	rChunk := doReq(pChunk, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["P1"]`,
	}, bigPayload)
	if rChunk.Code != http.StatusCreated {
		t.Fatalf("AUTO_CHUNK create got %d %s", rChunk.Code, rChunk.Body.String())
	}
	rChunkGet := doReq(pChunk, http.MethodGet, "/dbs/shop/colls/orders/docs/big1", map[string]string{
		"x-ms-documentdb-partitionkey": `["P1"]`,
	}, nil)
	if rChunkGet.Code != http.StatusOK || !strings.Contains(rChunkGet.Body.String(), strings.Repeat("A", 1000)) {
		t.Fatalf("AUTO_CHUNK readback failed: %d", rChunkGet.Code)
	}

	// Patch: add, /-, set, replace, remove, incr, move, condition, >10 ops
	_ = doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["P1"]`,
	}, []byte(`{"id":"pat1","pk":"P1","creditLimit":200,"cnt":1,"old":"v","tags":["A"],"src":"moved"}`))

	// Condition false -> 412
	rCondFail := doReq(p, http.MethodPatch, "/dbs/shop/colls/orders/docs/pat1", map[string]string{
		"Content-Type":                 "application/json_patch+json",
		"x-ms-documentdb-partitionkey": `["P1"]`,
	}, []byte(`{"condition":"from c where c.creditLimit >= 500","operations":[{"op":"incr","path":"/cnt","value":1}]}`))
	if rCondFail.Code != http.StatusPreconditionFailed {
		t.Fatalf("patch condition false got %d", rCondFail.Code)
	}

	// >10 ops -> 400
	ops11 := make([]PatchOperation, 11)
	for i := range ops11 {
		ops11[i] = PatchOperation{Op: "set", Path: fmt.Sprintf("/k%d", i), Value: i}
	}
	b11, _ := json.Marshal(PatchRequest{Operations: ops11})
	r11 := doReq(p, http.MethodPatch, "/dbs/shop/colls/orders/docs/pat1", map[string]string{
		"Content-Type":                 "application/json_patch+json",
		"x-ms-documentdb-partitionkey": `["P1"]`,
	}, b11)
	if r11.Code != http.StatusBadRequest {
		t.Fatalf(">10 patch ops got %d", r11.Code)
	}

	// Valid patch ops
	rPatch := doReq(p, http.MethodPatch, "/dbs/shop/colls/orders/docs/pat1", map[string]string{
		"Content-Type":                 "application/json_patch+json",
		"x-ms-documentdb-partitionkey": `["P1"]`,
	}, []byte(`{
		"condition": "from c where c.creditLimit >= 100",
		"operations": [
			{"op":"incr","path":"/cnt","value":2},
			{"op":"set","path":"/status","value":"OK"},
			{"op":"replace","path":"/creditLimit","value":300},
			{"op":"add","path":"/tags/-","value":"VIP"},
			{"op":"remove","path":"/old"},
			{"op":"move","from":"/src","path":"/dst"}
		]
	}`))
	if rPatch.Code != http.StatusOK {
		t.Fatalf("valid patch got %d %s", rPatch.Code, rPatch.Body.String())
	}
	var pDoc map[string]any
	_ = json.Unmarshal(rPatch.Body.Bytes(), &pDoc)
	if pDoc["cnt"] != float64(3) || pDoc["status"] != "OK" || pDoc["creditLimit"] != float64(300) || pDoc["dst"] != "moved" {
		t.Fatalf("unexpected patched doc: %+v", pDoc)
	}
	if _, hasOld := pDoc["old"]; hasOld {
		t.Fatalf("expected 'old' to be removed")
	}
}

func TestCosmosSQLQueryPlanJoinAggregatesAndPagination(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, OverflowAutoChunk)
	pk := "SQLPK"
	seed := []string{
		`{"id":"d1","pk":"SQLPK","cat":"A","price":10,"nullField":null,"tags":["x","gold"],"items":[{"sku":"S1","qty":2},{"sku":"S2","qty":10}]}`,
		`{"id":"d2","pk":"SQLPK","cat":"A","price":20,"tags":["y","gold"],"items":[{"sku":"S3","qty":15}]}`,
		`{"id":"d3","pk":"SQLPK","cat":"B","price":30,"tags":["z"],"items":[]}`,
	}
	for _, s := range seed {
		r := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
			"Content-Type":                 "application/json",
			"x-ms-documentdb-partitionkey": `["SQLPK"]`,
		}, []byte(s))
		if r.Code != http.StatusCreated {
			t.Fatalf("seed failed: %d %s", r.Code, r.Body.String())
		}
	}

	// Query Plan v2
	rPlan := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                      "application/query+json",
		"x-ms-documentdb-isquery":           "True",
		"x-ms-cosmos-is-query-plan-request": "True",
	}, []byte(`{"query":"SELECT DISTINCT c.cat FROM c ORDER BY c.cat DESC OFFSET 0 LIMIT 5"}`))
	if rPlan.Code != http.StatusOK {
		t.Fatalf("query plan failed: %d %s", rPlan.Code, rPlan.Body.String())
	}
	var plan map[string]any
	_ = json.Unmarshal(rPlan.Body.Bytes(), &plan)
	if plan["partitionedQueryExecutionInfoVersion"] != float64(2) {
		t.Fatalf("expected query plan v2, got %+v", plan)
	}

	// JOIN + @param
	rJoin := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/query+json",
		"x-ms-documentdb-isquery":      "True",
		"x-ms-documentdb-partitionkey": `["` + pk + `"]`,
	}, []byte(`{"query":"SELECT c.id, t.sku FROM c JOIN t IN c.items WHERE t.qty >= @q ORDER BY t.sku ASC","parameters":[{"name":"@q","value":10}]}`))
	if rJoin.Code != http.StatusOK {
		t.Fatalf("JOIN failed: %d %s", rJoin.Code, rJoin.Body.String())
	}
	var jRes struct {
		Documents []map[string]any `json:"Documents"`
	}
	_ = json.Unmarshal(rJoin.Body.Bytes(), &jRes)
	if len(jRes.Documents) != 2 || jRes.Documents[0]["sku"] != "S2" || jRes.Documents[1]["sku"] != "S3" {
		t.Fatalf("unexpected JOIN docs: %+v", jRes.Documents)
	}

	// IS_DEFINED vs null + ARRAY_CONTAINS + SELECT VALUE + pagination
	rPage1 := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/query+json",
		"x-ms-documentdb-isquery":      "True",
		"x-ms-documentdb-partitionkey": `["SQLPK"]`,
		"x-ms-max-item-count":          "1",
	}, []byte(`{"query":"SELECT VALUE c.id FROM c WHERE ARRAY_CONTAINS(c.tags, @t) AND IS_DEFINED(c.nullField)","parameters":[{"name":"@t","value":"gold"}]}`))
	if rPage1.Code != http.StatusOK {
		t.Fatalf("IS_DEFINED query failed: %d %s", rPage1.Code, rPage1.Body.String())
	}
	var p1Res struct {
		Documents []string `json:"Documents"`
	}
	_ = json.Unmarshal(rPage1.Body.Bytes(), &p1Res)
	if len(p1Res.Documents) != 1 || p1Res.Documents[0] != "d1" {
		t.Fatalf("expected [d1] (nullField is defined even though null), got %+v", p1Res.Documents)
	}

	// GROUP BY + aggregates (COUNT/SUM/AVG/MIN/MAX)
	rGrp := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/query+json",
		"x-ms-documentdb-isquery":      "True",
		"x-ms-documentdb-partitionkey": `["SQLPK"]`,
	}, []byte(`{"query":"SELECT c.cat, COUNT(1) AS cnt, SUM(c.price) AS tot, AVG(c.price) AS avgP, MIN(c.price) AS minP, MAX(c.price) AS maxP FROM c GROUP BY c.cat ORDER BY c.cat ASC"}`))
	if rGrp.Code != http.StatusOK {
		t.Fatalf("GROUP BY failed: %d %s", rGrp.Code, rGrp.Body.String())
	}
	var gRes struct {
		Documents []map[string]any `json:"Documents"`
	}
	_ = json.Unmarshal(rGrp.Body.Bytes(), &gRes)
	if len(gRes.Documents) != 2 || gRes.Documents[0]["cat"] != "A" || gRes.Documents[0]["tot"] != float64(30) || gRes.Documents[0]["avgP"] != float64(15) {
		t.Fatalf("unexpected GROUP BY result: %+v", gRes.Documents)
	}
}

func TestCosmosTransactionalBatchAndChangeFeed(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, OverflowAutoChunk)

	// Seed existing doc for 412 rollback test
	_ = doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["PKTB"]`,
	}, []byte(`{"id":"ex1","pk":"PKTB","v":1}`))

	// Atomic rollback: Create + stale Replace -> 424 + 412, sibling Create rolled back
	rFail := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["PKTB"]`,
		"x-ms-cosmos-is-batch-request": "True",
		"x-ms-cosmos-batch-atomic":     "True",
	}, []byte(`[
		{"operationType":"Create","resourceBody":{"id":"rb1","pk":"PKTB","v":1}},
		{"operationType":"Replace","id":"ex1","ifMatch":"\"00000000000000000001\"","resourceBody":{"id":"ex1","pk":"PKTB","v":2}}
	]`))
	var rbRes []TransactionalBatchResult
	_ = json.Unmarshal(rFail.Body.Bytes(), &rbRes)
	if len(rbRes) != 2 || rbRes[0].StatusCode != 424 || rbRes[1].StatusCode != 412 {
		t.Fatalf("expected [424, 412], got %+v", rbRes)
	}
	rChk := doReq(p, http.MethodGet, "/dbs/shop/colls/orders/docs/rb1", map[string]string{
		"x-ms-documentdb-partitionkey": `["PKTB"]`,
	}, nil)
	if rChk.Code != http.StatusNotFound {
		t.Fatalf("rolled-back doc should not exist, got %d", rChk.Code)
	}

	// Change Feed poll 1 -> 200, poll 2 -> 304
	rCF1 := doReq(p, http.MethodGet, "/dbs/shop/colls/orders/docs", map[string]string{
		"A-IM":                                "Incremental feed",
		"x-ms-documentdb-partitionkeyrangeid": "0",
	}, nil)
	if rCF1.Code != http.StatusOK || !strings.Contains(rCF1.Body.String(), "ex1") {
		t.Fatalf("Change Feed poll 1 got %d %s", rCF1.Code, rCF1.Body.String())
	}
	cfETag := rCF1.Header().Get("ETag")
	rCF2 := doReq(p, http.MethodGet, "/dbs/shop/colls/orders/docs", map[string]string{
		"A-IM":                                "Incremental feed",
		"x-ms-documentdb-partitionkeyrangeid": "0",
		"If-None-Match":                       cfETag,
	}, nil)
	if rCF2.Code != http.StatusNotModified {
		t.Fatalf("Change Feed poll 2 expected 304, got %d", rCF2.Code)
	}
}

func TestAzureTableODataAndBatchAtomicity(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, OverflowAutoChunk)

	// POST /vectable -> 201 + OData Content-Type + ETag
	rPost := doReq(p, http.MethodPost, "/vectable", map[string]string{
		"x-ms-version":           "2019-02-02",
		"Accept":                 "application/json;odata=minimalmetadata",
		"Content-Type":           "application/json",
		"x-ms-client-request-id": "cid-1",
	}, []byte(`{"PartitionKey":"pk1","RowKey":"rk1","qty":10}`))
	if rPost.Code != http.StatusCreated || rPost.Header().Get("ETag") == "" ||
		rPost.Header().Get("Content-Type") != protocol.ContentTypeAzureODataMinimal {
		t.Fatalf("Table POST got %d headers=%v body=%s", rPost.Code, rPost.Header(), rPost.Body.String())
	}

	// PATCH -> 204 empty body + ETag
	rPatch := doReq(p, http.MethodPatch, "/vectable(PartitionKey='pk1',RowKey='rk1')", map[string]string{
		"x-ms-version": "2019-02-02",
		"Accept":       "application/json;odata=minimalmetadata",
		"Content-Type": "application/json",
		"If-Match":     "*",
	}, []byte(`{"qty":42}`))
	if rPatch.Code != http.StatusNoContent || rPatch.Body.Len() != 0 || rPatch.Header().Get("ETag") == "" {
		t.Fatalf("Table PATCH got %d bodyLen=%d", rPatch.Code, rPatch.Body.Len())
	}

	// $filter query
	rQ := doReq(p, http.MethodGet, "/vectable()?$filter=PartitionKey%20eq%20'pk1'%20and%20qty%20ge%2040", map[string]string{
		"x-ms-version": "2019-02-02",
		"Accept":       "application/json;odata=minimalmetadata",
	}, nil)
	if rQ.Code != http.StatusOK || !strings.Contains(rQ.Body.String(), `"qty":42`) {
		t.Fatalf("Table $filter got %d %s", rQ.Code, rQ.Body.String())
	}

	// Cross-PK $batch -> 400 and ZERO writes persisted
	crossBatch := strings.Join([]string{
		"--batch_1",
		"Content-Type: multipart/mixed; boundary=cs_1",
		"",
		"--cs_1",
		"Content-Type: application/http",
		"Content-Transfer-Encoding: binary",
		"Content-ID: 1",
		"",
		"POST http://127.0.0.1:8082/vectable HTTP/1.1",
		"Content-Type: application/json",
		"",
		`{"PartitionKey":"pka","RowKey":"r1"}`,
		"--cs_1",
		"Content-Type: application/http",
		"Content-Transfer-Encoding: binary",
		"Content-ID: 2",
		"",
		"POST http://127.0.0.1:8082/vectable HTTP/1.1",
		"Content-Type: application/json",
		"",
		`{"PartitionKey":"pkb","RowKey":"r1"}`,
		"--cs_1--",
		"--batch_1--",
	}, "\r\n")
	rX := doReq(p, http.MethodPost, "/$batch", map[string]string{
		"x-ms-version": "2019-02-02",
		"Content-Type": "multipart/mixed; boundary=batch_1",
	}, []byte(crossBatch))
	if rX.Code != http.StatusBadRequest {
		t.Fatalf("Cross-PK $batch expected 400, got %d %s", rX.Code, rX.Body.String())
	}
	for _, pk := range []string{"pka", "pkb"} {
		rg := doReq(p, http.MethodGet, fmt.Sprintf("/vectable(PartitionKey='%s',RowKey='r1')", pk), map[string]string{
			"x-ms-version": "2019-02-02",
			"Accept":       "application/json;odata=minimalmetadata",
		}, nil)
		if rg.Code != http.StatusNotFound {
			t.Fatalf("rejected cross-PK entity %s persisted (%d)", pk, rg.Code)
		}
	}

	// Valid single-PK $batch -> 202
	okBatch := strings.Join([]string{
		"--batch_2",
		"Content-Type: multipart/mixed; boundary=cs_2",
		"",
		"--cs_2",
		"Content-Type: application/http",
		"Content-Transfer-Encoding: binary",
		"Content-ID: 1",
		"",
		"POST /bridge/vectable HTTP/1.1",
		"Content-Type: application/json",
		"",
		`{"PartitionKey":"pkok","RowKey":"b1","qty":1}`,
		"--cs_2",
		"Content-Type: application/http",
		"Content-Transfer-Encoding: binary",
		"Content-ID: 2",
		"",
		"POST /bridge/vectable HTTP/1.1",
		"Content-Type: application/json",
		"",
		`{"PartitionKey":"pkok","RowKey":"b2","qty":2}`,
		"--cs_2--",
		"--batch_2--",
	}, "\r\n")
	rOK := doReq(p, http.MethodPost, "/$batch", map[string]string{
		"x-ms-version": "2019-02-02",
		"Content-Type": "multipart/mixed; boundary=batch_2",
	}, []byte(okBatch))
	if rOK.Code != http.StatusAccepted || !strings.Contains(rOK.Body.String(), "HTTP/1.1 201 Created") {
		t.Fatalf("Single-PK $batch expected 202, got %d %s", rOK.Code, rOK.Body.String())
	}
}

type captureAuditSink struct {
	mu      sync.Mutex
	records []audit.Record
}

func (s *captureAuditSink) Emit(_ context.Context, rec audit.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, rec)
	return nil
}

func (s *captureAuditSink) Records() []audit.Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]audit.Record, len(s.records))
	copy(out, s.records)
	return out
}

func makeCosmosTestHS256JWT(kid, secret, sub string) string {
	hdr, _ := json.Marshal(map[string]string{"alg": "HS256", "typ": "JWT", "kid": kid})
	claims, _ := json.Marshal(map[string]any{
		"sub": sub,
		"aud": "cloud-migration-bridges",
		"iss": "https://issuer.e2e.local",
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	input := base64.RawURLEncoding.EncodeToString(hdr) + "." + base64.RawURLEncoding.EncodeToString(claims)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(input))
	return input + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func TestCosmosWorkloadPassthroughExplicitBearerVerification(t *testing.T) {
	store := nosqlstore.NewMemoryStore()
	defer func() { _ = store.Close() }()

	sink := &captureAuditSink{}
	emitter, err := audit.NewEmitter(audit.Config{
		Profile: audit.ProfileMutationsAndDenials,
		Sink:    sink,
	})
	if err != nil {
		t.Fatalf("NewEmitter: %v", err)
	}

	jwksVerifier, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		TestHMACSecret:   []byte("e2e-test-hmac-secret-0123456789abcdef"),
		TestHMACKeyID:    "e2e-test-key",
		AllowedAudiences: []string{"cloud-migration-bridges"},
	})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	defer func() { _ = jwksVerifier.Close() }()

	var h *Handler
	cfg := bridgecore.Config{
		BridgeName: "azure-cosmos-nosql",
		ListenAddr: "127.0.0.1:8082",
		AuthMode:   auth.AuthModeWorkloadPassthrough,
		SchemaMode: codec.SchemaModeBilingualNative,
		CPGuard: cpguard.Config{
			TerraformModule: "//terraform/modules/azure-cosmos-nosql",
		},
	}
	p, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config:         cfg,
		AuditEmitter:   emitter,
		GCPBackendName: "firestore",
		OperationClassifier: func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
			return h.OperationClassifier(r, cls)
		},
		AuditTargetExtractor: func(r *http.Request, cls protocol.Classification) audit.TargetInfo {
			return h.AuditTargetExtractor(r, cls)
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request) error {
			return h.HandleError(w, r)
		},
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	h = NewHandler(store, NewDefaultCatalog(), Config{
		BridgeName:   "azure-cosmos-nosql",
		SchemaMode:   codec.SchemaModeBilingualNative,
		OverflowMode: OverflowAutoChunk,
		StrictLimit:  true,
		Metrics:      p.Telemetry.Metrics,
		JWKSVerifier: jwksVerifier,
	})

	// 1. Unauthenticated request succeeds in WORKLOAD_PASSTHROUGH.
	rAnon := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["pk-anon"]`,
	}, []byte(`{"id":"d-anon","pk":"pk-anon"}`))
	if rAnon.Code != http.StatusCreated {
		t.Fatalf("unauthenticated WORKLOAD_PASSTHROUGH expected 201, got %d %s", rAnon.Code, rAnon.Body.String())
	}

	// 2. Forged Bearer token MUST fail closed with 401 and emit L4 deny audit.
	rForged := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["pk-bad"]`,
		"Authorization":                "Bearer forged.bad.jwt",
	}, []byte(`{"id":"d-bad","pk":"pk-bad"}`))
	if rForged.Code != http.StatusUnauthorized {
		t.Fatalf("forged Bearer expected 401, got %d %s", rForged.Code, rForged.Body.String())
	}

	// 3. Empty Bearer or forged type=aad MUST fail closed with 401.
	rEmpty := doReq(p, http.MethodGet, "/dbs/shop/colls/orders/docs", map[string]string{
		"Authorization": "Bearer",
	}, nil)
	if rEmpty.Code != http.StatusUnauthorized {
		t.Fatalf("empty Bearer expected 401, got %d %s", rEmpty.Code, rEmpty.Body.String())
	}
	rAAD := doReq(p, http.MethodGet, "/dbs/shop/colls/orders/docs", map[string]string{
		"Authorization": "type=aad&ver=1.0&sig=forged.bad.jwt",
	}, nil)
	if rAAD.Code != http.StatusUnauthorized {
		t.Fatalf("forged type=aad expected 401, got %d %s", rAAD.Code, rAAD.Body.String())
	}

	// 4. Valid Bearer token succeeds and attributes CallerPrincipal in L4 allow audit.
	tok := makeCosmosTestHS256JWT("e2e-test-key", "e2e-test-hmac-secret-0123456789abcdef", "alice@corp.com")
	rValid := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["pk-good"]`,
		"Authorization":                "Bearer " + tok,
	}, []byte(`{"id":"d-good","pk":"pk-good"}`))
	if rValid.Code != http.StatusCreated {
		t.Fatalf("valid Bearer expected 201, got %d %s", rValid.Code, rValid.Body.String())
	}

	recs := sink.Records()
	var sawDeny, sawVerifiedAllow bool
	for _, rec := range recs {
		if rec.Category == audit.CategoryDeny && rec.ErrorCode == "Unauthorized" {
			sawDeny = true
		}
		if rec.Category == audit.CategoryDataWrite && rec.ActorVerified && rec.SourcePrincipal.FederatedSubject == "alice@corp.com" {
			sawVerifiedAllow = true
		}
	}
	if !sawDeny {
		t.Fatalf("expected L4 deny audit record for forged Bearer, got %+v", recs)
	}
	if !sawVerifiedAllow {
		t.Fatalf("expected L4 allow audit record with ActorVerified=true and alice@corp.com, got %+v", recs)
	}

	// 5. Even when JWKSVerifier is nil, explicit Bearer tokens MUST fail closed.
	pNoJWKS, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, OverflowAutoChunk)
	rNoJWKS := doReq(pNoJWKS, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["pk-nil"]`,
		"Authorization":                "Bearer " + tok,
	}, []byte(`{"id":"d-nil","pk":"pk-nil"}`))
	if rNoJWKS.Code != http.StatusUnauthorized {
		t.Fatalf("Bearer with nil JWKSVerifier expected 401, got %d %s", rNoJWKS.Code, rNoJWKS.Body.String())
	}
}

func TestCosmosMultiHeaderAuthSmugglingAndReorderedAAD(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, OverflowAutoChunk)

	// 1. Multi-header Authorization smuggling [Custom dummy, Bearer forged.bad.jwt] MUST return 401.
	reqDual := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8082/", nil)
	reqDual.Header.Set("x-ms-version", "2020-07-15")
	reqDual.Header.Add("Authorization", "Custom dummy")
	reqDual.Header.Add("Authorization", "Bearer forged.bad.jwt")
	rrDual := httptest.NewRecorder()
	p.ServeHTTP(rrDual, reqDual)
	if rrDual.Code != http.StatusUnauthorized {
		t.Fatalf("multi-Auth header status = %d, want 401 (body=%s)", rrDual.Code, rrDual.Body.String())
	}

	// 2. Reordered type=aad, type%3daad with invalid %ZZ in sig, duplicate type= masking,
	//    and bare/HTAB Bearer headers MUST all fail closed with 401.
	for _, hdr := range []string{
		"ver=1.0&type=aad&sig=forged.bad.jwt",
		"ver=1.0&type%3daad&sig=forged%ZZ",
		"ver%3D1.0%26type%3Daad%26sig%3Dforged%ZZ",
		"type=aad&ver=1.0&sig=forged.bad.jwt&type=master",
		"type=master&ver=1.0&sig=forged.bad.jwt&type=aad",
		"Bearer",
		"Bearer\t",
		"Bearer\tforged.bad.jwt",
	} {
		reqReordered := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8082/", nil)
		reqReordered.Header.Set("x-ms-version", "2020-07-15")
		reqReordered.Header.Set("Authorization", hdr)
		rrReordered := httptest.NewRecorder()
		p.ServeHTTP(rrReordered, reqReordered)
		if rrReordered.Code != http.StatusUnauthorized {
			t.Fatalf("Cosmos AAD header %q status = %d, want 401 (body=%s)", hdr, rrReordered.Code, rrReordered.Body.String())
		}
	}
}

func TestCosmosDatabaseAccountQueryEngineConfigStringAndGoSDKQueryHeaders(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, OverflowAutoChunk)

	// 1. GET / must serialize queryEngineConfiguration as a JSON-encoded string (for .NET Newtonsoft.Json).
	rAcct := doReq(p, http.MethodGet, "/", map[string]string{"Content-Type": "application/json"}, nil)
	if rAcct.Code != http.StatusOK {
		t.Fatalf("GET / status=%d body=%s", rAcct.Code, rAcct.Body.String())
	}
	var acct map[string]any
	if err := json.Unmarshal(rAcct.Body.Bytes(), &acct); err != nil {
		t.Fatalf("unmarshal GET /: %v", err)
	}
	qecRaw, ok := acct["queryEngineConfiguration"]
	if !ok {
		t.Fatalf("missing queryEngineConfiguration in GET / response: %+v", acct)
	}
	qecStr, ok := qecRaw.(string)
	if !ok {
		t.Fatalf("queryEngineConfiguration must be a JSON string, got %T (%#v)", qecRaw, qecRaw)
	}
	var qecParsed map[string]any
	if err := json.Unmarshal([]byte(qecStr), &qecParsed); err != nil {
		t.Fatalf("queryEngineConfiguration string %q is not valid JSON: %v", qecStr, err)
	}
	if qecParsed["maxSqlQueryInputLength"] != float64(262144) {
		t.Fatalf("unexpected parsed queryEngineConfiguration: %+v", qecParsed)
	}

	// 2. Seed item and verify azcosmos Go SDK query headers (x-ms-documentdb-query: True + application/query+json).
	rSeed := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["tenant-go"]`,
	}, []byte(`{"id":"go-q1","pk":"tenant-go","val":123}`))
	if rSeed.Code != http.StatusCreated {
		t.Fatalf("seed doc failed: %d %s", rSeed.Code, rSeed.Body.String())
	}

	for _, hdrs := range []map[string]string{
		{
			"Content-Type":                 "application/query+json",
			"x-ms-documentdb-query":        "True",
			"x-ms-documentdb-partitionkey": `["tenant-go"]`,
		},
		{
			"Content-Type":                 "application/query+json; charset=utf-8",
			"x-ms-documentdb-partitionkey": `["tenant-go"]`,
		},
	} {
		rQuery := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", hdrs,
			[]byte(`{"query":"SELECT * FROM c WHERE c.pk = @pk","parameters":[{"name":"@pk","value":"tenant-go"}]}`))
		if rQuery.Code != http.StatusOK {
			t.Fatalf("query with headers %v failed: %d %s", hdrs, rQuery.Code, rQuery.Body.String())
		}
		var res struct {
			Documents []map[string]any `json:"Documents"`
			Count     int              `json:"_count"`
		}
		if err := json.Unmarshal(rQuery.Body.Bytes(), &res); err != nil {
			t.Fatalf("unmarshal query response: %v", err)
		}
		if res.Count != 1 || len(res.Documents) != 1 || res.Documents[0]["id"] != "go-q1" {
			t.Fatalf("unexpected query result for %v: %+v", hdrs, res)
		}
	}

	// 3. Normal document insert without query headers still rejects missing id with 400.
	rBadInsert := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["tenant-go"]`,
	}, []byte(`{"query":"SELECT * FROM c"}`))
	if rBadInsert.Code != http.StatusBadRequest {
		t.Fatalf("non-query insert without id expected 400, got %d %s", rBadInsert.Code, rBadInsert.Body.String())
	}
}

func decodeCosmosRID(t *testing.T, rid string) []byte {
	t.Helper()
	if len(rid) == 0 || len(rid)%4 != 0 {
		t.Fatalf("cosmos _rid %q length=%d must be non-empty and divisible by 4", rid, len(rid))
	}
	if strings.Contains(rid, "_") {
		t.Fatalf("cosmos _rid %q must not contain URL-base64 '_' character", rid)
	}
	b, err := base64.StdEncoding.DecodeString(strings.ReplaceAll(rid, "-", "/"))
	if err != nil {
		t.Fatalf("cosmos _rid %q failed base64 decode: %v", rid, err)
	}
	return b
}

func TestCosmosResourceIdFormatAndForwardedProtoScheme(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, OverflowAutoChunk)

	// 1. X-Forwarded-Proto: https produces https:// endpoint URLs and valid 4-byte _rid on GET /.
	rAcct := doReq(p, http.MethodGet, "/", map[string]string{
		"Content-Type":      "application/json",
		"X-Forwarded-Proto": "https",
	}, nil)
	if rAcct.Code != http.StatusOK {
		t.Fatalf("GET / status=%d body=%s", rAcct.Code, rAcct.Body.String())
	}
	var acct struct {
		RID               string `json:"_rid"`
		WritableLocations []struct {
			DatabaseAccountEndpoint string `json:"databaseAccountEndpoint"`
		} `json:"writableLocations"`
		ReadableLocations []struct {
			DatabaseAccountEndpoint string `json:"databaseAccountEndpoint"`
		} `json:"readableLocations"`
	}
	if err := json.Unmarshal(rAcct.Body.Bytes(), &acct); err != nil {
		t.Fatalf("unmarshal GET /: %v", err)
	}
	acctRIDBytes := decodeCosmosRID(t, acct.RID)
	if len(acctRIDBytes) != 4 {
		t.Fatalf("GET / _rid decoded length=%d, want 4", len(acctRIDBytes))
	}
	if len(acct.WritableLocations) == 0 || !strings.HasPrefix(acct.WritableLocations[0].DatabaseAccountEndpoint, "https://") {
		t.Fatalf("expected https:// writableLocation with X-Forwarded-Proto=https, got %+v", acct.WritableLocations)
	}
	if len(acct.ReadableLocations) == 0 || !strings.HasPrefix(acct.ReadableLocations[0].DatabaseAccountEndpoint, "https://") {
		t.Fatalf("expected https:// readableLocation with X-Forwarded-Proto=https, got %+v", acct.ReadableLocations)
	}

	// 2. Database (4 bytes), Container (8 bytes, coll flag bit), and Document (16 bytes) _rid format & prefix hierarchy.
	rDB := doReq(p, http.MethodGet, "/dbs/shop", nil, nil)
	if rDB.Code != http.StatusOK {
		t.Fatalf("GET /dbs/shop status=%d", rDB.Code)
	}
	var dbObj struct {
		RID string `json:"_rid"`
	}
	_ = json.Unmarshal(rDB.Body.Bytes(), &dbObj)
	dbRIDBytes := decodeCosmosRID(t, dbObj.RID)
	if len(dbRIDBytes) != 4 {
		t.Fatalf("DB _rid decoded length=%d, want 4", len(dbRIDBytes))
	}

	rColl := doReq(p, http.MethodGet, "/dbs/shop/colls/orders", nil, nil)
	if rColl.Code != http.StatusOK {
		t.Fatalf("GET /dbs/shop/colls/orders status=%d", rColl.Code)
	}
	var collObj struct {
		RID string `json:"_rid"`
	}
	_ = json.Unmarshal(rColl.Body.Bytes(), &collObj)
	collRIDBytes := decodeCosmosRID(t, collObj.RID)
	if len(collRIDBytes) != 8 || (collRIDBytes[4]&0x80) == 0 || !bytes.Equal(collRIDBytes[0:4], dbRIDBytes) {
		t.Fatalf("Container _rid invalid: %x (db=%x)", collRIDBytes, dbRIDBytes)
	}

	rDoc := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["pk-rid"]`,
	}, []byte(`{"id":"rid-doc-1","pk":"pk-rid"}`))
	if rDoc.Code != http.StatusCreated {
		t.Fatalf("POST doc status=%d %s", rDoc.Code, rDoc.Body.String())
	}
	var docObj struct {
		RID string `json:"_rid"`
	}
	_ = json.Unmarshal(rDoc.Body.Bytes(), &docObj)
	docRIDBytes := decodeCosmosRID(t, docObj.RID)
	if len(docRIDBytes) != 16 || (docRIDBytes[15]&0xf0) != 0 || !bytes.Equal(docRIDBytes[0:8], collRIDBytes) {
		t.Fatalf("Document _rid invalid: %x (coll=%x)", docRIDBytes, collRIDBytes)
	}
}

func TestCosmosRIDRoutingAndPKRangesFallback(t *testing.T) {
	p, h, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, OverflowAutoChunk)

	// Provision a single-container database to verify both _rid routing and db.RID pkranges fallback.
	db := h.Catalog().EnsureDatabase("canary_db")
	coll := h.Catalog().EnsureContainer("canary_db", ContainerSchema{
		ID: "items",
		PartitionKey: PartitionKeyDef{
			Paths:   []string{"/pk"},
			Kind:    "Hash",
			Version: 2,
		},
	})

	// 1. Resolve database and container via _rid across GET, /colls, /pkranges, /docs, and SQL query.
	rDB := doReq(p, http.MethodGet, "/dbs/"+db.RID, nil, nil)
	if rDB.Code != http.StatusOK {
		t.Fatalf("GET /dbs/{rid} status=%d body=%s", rDB.Code, rDB.Body.String())
	}
	rColls := doReq(p, http.MethodGet, "/dbs/"+db.RID+"/colls", nil, nil)
	if rColls.Code != http.StatusOK {
		t.Fatalf("GET /dbs/{rid}/colls status=%d body=%s", rColls.Code, rColls.Body.String())
	}
	var collsBody struct {
		RID                 string           `json:"_rid"`
		DocumentCollections []map[string]any `json:"DocumentCollections"`
		Count               int              `json:"_count"`
	}
	if err := json.Unmarshal(rColls.Body.Bytes(), &collsBody); err != nil {
		t.Fatalf("unmarshal /colls: %v", err)
	}
	if collsBody.RID != db.RID || collsBody.Count != 1 {
		t.Fatalf("unexpected /colls body: %+v", collsBody)
	}

	rColl := doReq(p, http.MethodGet, "/dbs/"+db.RID+"/colls/"+coll.RID, nil, nil)
	if rColl.Code != http.StatusOK {
		t.Fatalf("GET /dbs/{rid}/colls/{collRid} status=%d body=%s", rColl.Code, rColl.Body.String())
	}
	rPutColl := doReq(p, http.MethodPut, "/dbs/"+db.RID+"/colls/"+coll.RID, nil, []byte(`{"id":"items"}`))
	if rPutColl.Code != http.StatusOK {
		t.Fatalf("PUT /dbs/{rid}/colls/{collRid} status=%d body=%s", rPutColl.Code, rPutColl.Body.String())
	}

	rPK := doReq(p, http.MethodGet, "/dbs/"+db.RID+"/colls/"+coll.RID+"/pkranges", nil, nil)
	if rPK.Code != http.StatusOK {
		t.Fatalf("GET /dbs/{rid}/colls/{collRid}/pkranges status=%d body=%s", rPK.Code, rPK.Body.String())
	}
	var pkBody struct {
		RID                string           `json:"_rid"`
		PartitionKeyRanges []map[string]any `json:"PartitionKeyRanges"`
		Count              int              `json:"_count"`
	}
	if err := json.Unmarshal(rPK.Body.Bytes(), &pkBody); err != nil {
		t.Fatalf("unmarshal pkranges: %v", err)
	}
	if pkBody.RID != coll.RID || pkBody.Count != 1 || len(pkBody.PartitionKeyRanges) != 1 {
		t.Fatalf("unexpected pkranges body: %+v", pkBody)
	}

	// 2. Single-container fallback when client requests /dbs/{db.RID}/colls/{db.RID}/pkranges.
	rPKFallback := doReq(p, http.MethodGet, "/dbs/"+db.RID+"/colls/"+db.RID+"/pkranges", nil, nil)
	if rPKFallback.Code != http.StatusOK {
		t.Fatalf("GET /dbs/{rid}/colls/{dbRid}/pkranges single-container fallback status=%d body=%s", rPKFallback.Code, rPKFallback.Body.String())
	}
	var pkFB struct {
		RID   string `json:"_rid"`
		Count int    `json:"_count"`
	}
	_ = json.Unmarshal(rPKFallback.Body.Bytes(), &pkFB)
	if pkFB.RID != coll.RID || pkFB.Count != 1 {
		t.Fatalf("unexpected pkranges fallback body: %+v", pkFB)
	}

	// Multi-container DB ("shop" has orders + leases) MUST NOT guess on collName == db.RID -> 404 substatus 1003.
	shopDB, _ := h.Catalog().GetDatabase("shop")
	rPKMulti := doReq(p, http.MethodGet, "/dbs/"+shopDB.RID+"/colls/"+shopDB.RID+"/pkranges", nil, nil)
	if rPKMulti.Code != http.StatusNotFound || rPKMulti.Header().Get("X-Ms-Substatus") != "1003" {
		t.Fatalf("multi-container pkranges with db.RID expected 404 substatus 1003, got %d substatus=%q", rPKMulti.Code, rPKMulti.Header().Get("X-Ms-Substatus"))
	}

	// 3. Document CRUD and query via _rid paths preserve canonical _self and _rid.
	rDoc := doReq(p, http.MethodPost, "/dbs/"+db.RID+"/colls/"+coll.RID+"/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["t1"]`,
	}, []byte(`{"id":"doc-1","pk":"t1","val":42}`))
	if rDoc.Code != http.StatusCreated {
		t.Fatalf("POST /docs via _rid status=%d body=%s", rDoc.Code, rDoc.Body.String())
	}
	var created map[string]any
	_ = json.Unmarshal(rDoc.Body.Bytes(), &created)
	if self, _ := created["_self"].(string); !strings.HasPrefix(self, "dbs/canary_db/colls/items/docs/") {
		t.Fatalf("expected canonical _self prefix, got %q", self)
	}
	docRID := decodeCosmosRID(t, created["_rid"].(string))
	collRID := decodeCosmosRID(t, coll.RID)
	if len(docRID) != 16 || !bytes.Equal(docRID[:8], collRID) {
		t.Fatalf("doc _rid %x does not share 8-byte prefix with coll _rid %x", docRID, collRID)
	}

	rGet := doReq(p, http.MethodGet, "/dbs/"+db.RID+"/colls/"+coll.RID+"/docs/doc-1", map[string]string{
		"x-ms-documentdb-partitionkey": `["t1"]`,
	}, nil)
	if rGet.Code != http.StatusOK {
		t.Fatalf("GET /docs/doc-1 via _rid status=%d body=%s", rGet.Code, rGet.Body.String())
	}

	rQ := doReq(p, http.MethodPost, "/dbs/"+db.RID+"/colls/"+coll.RID+"/docs", map[string]string{
		"Content-Type":                 "application/query+json",
		"x-ms-documentdb-isquery":      "True",
		"x-ms-documentdb-partitionkey": `["t1"]`,
	}, []byte(`{"query":"SELECT * FROM c WHERE c.pk = @pk","parameters":[{"name":"@pk","value":"t1"}]}`))
	if rQ.Code != http.StatusOK {
		t.Fatalf("query via _rid status=%d body=%s", rQ.Code, rQ.Body.String())
	}
	var qRes struct {
		Documents []map[string]any `json:"Documents"`
	}
	_ = json.Unmarshal(rQ.Body.Bytes(), &qRes)
	if len(qRes.Documents) != 1 || qRes.Documents[0]["id"] != "doc-1" {
		t.Fatalf("unexpected query result via _rid: %+v", qRes.Documents)
	}
}

func TestCosmosPKRangesETagAndIfNoneMatch304(t *testing.T) {
	p, h, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, OverflowAutoChunk)

	db := h.Catalog().EnsureDatabase("pkr_db")
	coll := h.Catalog().EnsureContainer("pkr_db", ContainerSchema{
		ID: "items",
		PartitionKey: PartitionKeyDef{
			Paths:   []string{"/pk"},
			Kind:    "Hash",
			Version: 2,
		},
	})

	pkPath := "/dbs/" + db.RID + "/colls/" + coll.RID + "/pkranges"

	// 1. Initial A-IM: Incremental Feed request returns 200 OK with ETag header, _etag and lsn on range.
	r1 := doReq(p, http.MethodGet, pkPath, map[string]string{
		"A-IM": "Incremental Feed",
	}, nil)
	if r1.Code != http.StatusOK {
		t.Fatalf("initial GET pkranges status=%d body=%s", r1.Code, r1.Body.String())
	}
	etag := r1.Header().Get("ETag")
	if etag == "" || !strings.HasPrefix(etag, `"`) || !strings.HasSuffix(etag, `"`) {
		t.Fatalf("expected quoted ETag header on pkranges 200 response, got %q", etag)
	}
	if cnt := r1.Header().Get("x-ms-item-count"); cnt != "1" {
		t.Fatalf("expected x-ms-item-count=1, got %q", cnt)
	}
	var body1 struct {
		RID                string           `json:"_rid"`
		PartitionKeyRanges []map[string]any `json:"PartitionKeyRanges"`
		Count              int              `json:"_count"`
	}
	if err := json.Unmarshal(r1.Body.Bytes(), &body1); err != nil {
		t.Fatalf("unmarshal pkranges: %v", err)
	}
	if body1.RID != coll.RID || body1.Count != 1 || len(body1.PartitionKeyRanges) != 1 {
		t.Fatalf("unexpected pkranges body: %+v", body1)
	}
	if rngETag, _ := body1.PartitionKeyRanges[0]["_etag"].(string); rngETag != etag {
		t.Fatalf("range _etag=%q, want header ETag %q", rngETag, etag)
	}
	if lsnVal, ok := body1.PartitionKeyRanges[0]["lsn"].(float64); !ok || lsnVal < 1 {
		t.Fatalf("expected positive lsn on PartitionKeyRanges[0], got %#v", body1.PartitionKeyRanges[0]["lsn"])
	}

	// 2. Subsequent A-IM: Incremental Feed with matching If-None-Match returns 304 Not Modified, ETag, x-ms-item-count=0, empty body.
	unquoted := strings.Trim(etag, `"`)
	for _, inm := range []string{etag, unquoted, "W/" + etag, `"other-tag", ` + etag} {
		r304 := doReq(p, http.MethodGet, pkPath, map[string]string{
			"A-IM":          "Incremental Feed",
			"If-None-Match": inm,
		}, nil)
		if r304.Code != http.StatusNotModified {
			t.Fatalf("If-None-Match=%q expected 304, got %d body=%s", inm, r304.Code, r304.Body.String())
		}
		if r304.Header().Get("ETag") != etag {
			t.Fatalf("304 ETag=%q, want %q", r304.Header().Get("ETag"), etag)
		}
		if r304.Header().Get("x-ms-item-count") != "0" {
			t.Fatalf("304 x-ms-item-count=%q, want 0", r304.Header().Get("x-ms-item-count"))
		}
		if r304.Body.Len() != 0 {
			t.Fatalf("304 response must have empty body, got %q", r304.Body.String())
		}
	}

	// 3. Stale/non-matching or wildcard If-None-Match returns 200 OK with full ranges.
	for _, inm := range []string{`"stale-etag"`, `*`} {
		r200 := doReq(p, http.MethodGet, pkPath, map[string]string{
			"A-IM":          "Incremental Feed",
			"If-None-Match": inm,
		}, nil)
		if r200.Code != http.StatusOK {
			t.Fatalf("If-None-Match=%q expected 200, got %d body=%s", inm, r200.Code, r200.Body.String())
		}
		if r200.Header().Get("ETag") != etag || r200.Header().Get("x-ms-item-count") != "1" {
			t.Fatalf("expected ETag=%q x-ms-item-count=1, got etag=%q count=%q", etag, r200.Header().Get("ETag"), r200.Header().Get("x-ms-item-count"))
		}
	}

	// 4. Multi-range container also returns matching ETag and 304 on If-None-Match.
	multi := h.Catalog().EnsureContainer("pkr_db", ContainerSchema{
		ID: "multi",
		PartitionKey: PartitionKeyDef{
			Paths:   []string{"/pk"},
			Kind:    "Hash",
			Version: 2,
		},
		ChangeFeedVirtualRanges: 4,
	})
	multiPath := "/dbs/" + db.RID + "/colls/" + multi.RID + "/pkranges"
	rMulti := doReq(p, http.MethodGet, multiPath, map[string]string{"A-IM": "Incremental Feed"}, nil)
	if rMulti.Code != http.StatusOK || rMulti.Header().Get("x-ms-item-count") != "4" {
		t.Fatalf("multi-range pkranges status=%d count=%q", rMulti.Code, rMulti.Header().Get("x-ms-item-count"))
	}
	multiETag := rMulti.Header().Get("ETag")
	rMulti304 := doReq(p, http.MethodGet, multiPath, map[string]string{
		"A-IM":          "Incremental Feed",
		"If-None-Match": multiETag,
	}, nil)
	if rMulti304.Code != http.StatusNotModified || rMulti304.Body.Len() != 0 {
		t.Fatalf("multi-range 304 status=%d len=%d", rMulti304.Code, rMulti304.Body.Len())
	}
}

func TestCosmosPostCreateETagIfMatchPutAdvancesETag(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, OverflowAutoChunk)

	hdrs := map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["PK-ETAG"]`,
	}
	rCreate := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", hdrs,
		[]byte(`{"id":"etag-doc-1","pk":"PK-ETAG","done":false}`))
	if rCreate.Code != http.StatusCreated {
		t.Fatalf("POST create status=%d body=%s", rCreate.Code, rCreate.Body.String())
	}
	etag1 := rCreate.Header().Get("ETag")
	if etag1 == "" {
		t.Fatalf("expected non-empty ETag response header on POST create")
	}

	rPut := doReq(p, http.MethodPut, "/dbs/shop/colls/orders/docs/etag-doc-1", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["PK-ETAG"]`,
		"If-Match":                     etag1,
	}, []byte(`{"id":"etag-doc-1","pk":"PK-ETAG","done":true}`))
	if rPut.Code != http.StatusOK {
		t.Fatalf("PUT with If-Match=%q expected 200, got %d body=%s", etag1, rPut.Code, rPut.Body.String())
	}
	etag2 := rPut.Header().Get("ETag")
	if etag2 == "" || etag2 == etag1 {
		t.Fatalf("expected ETag to advance after PUT: etag1=%q etag2=%q", etag1, etag2)
	}
	t1, err1 := ParseCosmosETag(etag1)
	t2, err2 := ParseCosmosETag(etag2)
	if err1 != nil || err2 != nil || !t2.After(t1) {
		t.Fatalf("expected parsed ETag timestamp to advance: t1=(%v,%v) t2=(%v,%v)", t1, err1, t2, err2)
	}

	// Reusing stale etag1 must fail with 412.
	rStale := doReq(p, http.MethodPut, "/dbs/shop/colls/orders/docs/etag-doc-1", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["PK-ETAG"]`,
		"If-Match":                     etag1,
	}, []byte(`{"id":"etag-doc-1","pk":"PK-ETAG","done":false}`))
	if rStale.Code != http.StatusPreconditionFailed {
		t.Fatalf("PUT with stale If-Match=%q expected 412, got %d body=%s", etag1, rStale.Code, rStale.Body.String())
	}
}

func TestCosmosAltContentPathHeaders(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, OverflowAutoChunk)

	rPostColl := doReq(p, http.MethodPost, "/dbs/shop/colls", map[string]string{
		"Content-Type": "application/json",
	}, []byte(`{"id":"orders","partitionKey":{"paths":["/pk"],"kind":"Hash"}}`))
	if rPostColl.Code != http.StatusCreated {
		t.Fatalf("POST /dbs/shop/colls expected 201, got %d body=%s", rPostColl.Code, rPostColl.Body.String())
	}
	if got := rPostColl.Header().Get("X-Ms-Alt-Content-Path"); got != "dbs/shop" {
		t.Fatalf("POST /dbs/shop/colls X-Ms-Alt-Content-Path=%q want %q", got, "dbs/shop")
	}

	rGetColl := doReq(p, http.MethodGet, "/dbs/shop/colls/orders", nil, nil)
	if rGetColl.Code != http.StatusOK {
		t.Fatalf("GET /dbs/shop/colls/orders expected 200, got %d", rGetColl.Code)
	}
	if got := rGetColl.Header().Get("X-Ms-Alt-Content-Path"); got != "dbs/shop" {
		t.Fatalf("GET /dbs/shop/colls/orders X-Ms-Alt-Content-Path=%q want %q", got, "dbs/shop")
	}

	rPostDoc := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["PK-ALT"]`,
	}, []byte(`{"id":"alt-1","pk":"PK-ALT","val":7}`))
	if rPostDoc.Code != http.StatusCreated {
		t.Fatalf("POST /docs expected 201, got %d body=%s", rPostDoc.Code, rPostDoc.Body.String())
	}
	if got := rPostDoc.Header().Get("X-Ms-Alt-Content-Path"); got != "dbs/shop/colls/orders" {
		t.Fatalf("POST /docs X-Ms-Alt-Content-Path=%q want %q", got, "dbs/shop/colls/orders")
	}

	rGetDoc := doReq(p, http.MethodGet, "/dbs/shop/colls/orders/docs/alt-1", map[string]string{
		"x-ms-documentdb-partitionkey": `["PK-ALT"]`,
	}, nil)
	if rGetDoc.Code != http.StatusOK {
		t.Fatalf("GET /docs/alt-1 expected 200, got %d", rGetDoc.Code)
	}
	if got := rGetDoc.Header().Get("X-Ms-Alt-Content-Path"); got != "dbs/shop/colls/orders" {
		t.Fatalf("GET /docs/alt-1 X-Ms-Alt-Content-Path=%q want %q", got, "dbs/shop/colls/orders")
	}

	rQuery := doReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/query+json",
		"x-ms-documentdb-isquery":      "True",
		"x-ms-documentdb-partitionkey": `["PK-ALT"]`,
	}, []byte(`{"query":"SELECT * FROM c WHERE c.pk = @pk","parameters":[{"name":"@pk","value":"PK-ALT"}]}`))
	if rQuery.Code != http.StatusOK {
		t.Fatalf("query expected 200, got %d body=%s", rQuery.Code, rQuery.Body.String())
	}
	if got := rQuery.Header().Get("X-Ms-Alt-Content-Path"); got != "dbs/shop/colls/orders" {
		t.Fatalf("query X-Ms-Alt-Content-Path=%q want %q", got, "dbs/shop/colls/orders")
	}
}
