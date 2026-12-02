package cosmos

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func newAutoProvisionCosmosPipeline(t *testing.T) *bridgecore.Pipeline {
	t.Helper()
	store := nosqlstore.NewMemoryStore()
	t.Cleanup(func() { _ = store.Close() })

	var h *Handler
	cfg := bridgecore.Config{
		BridgeName: "azure-cosmos-nosql",
		ListenAddr: "127.0.0.1:8082",
		AuthMode:   auth.AuthModeWorkloadPassthrough,
		SchemaMode: codec.SchemaModeBilingualNative,
		CPGuard: cpguard.Config{
			AutoProvisionDev: true,
			TerraformModule:  "//terraform/modules/azure-cosmos-nosql",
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
		SchemaMode:   codec.SchemaModeBilingualNative,
		OverflowMode: OverflowAutoChunk,
		StrictLimit:  true,
		Metrics:      p.Telemetry.Metrics,
	})
	return p
}

func doAutoReq(p *bridgecore.Pipeline, method, path string, hdrs map[string]string, body []byte) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "http://127.0.0.1:8082"+path, bytes.NewReader(body))
	req.Header.Set("x-ms-version", "2020-07-15")
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, req)
	return rec
}

func TestSinglePartitionLegacyTodoAppCompatibility(t *testing.T) {
	p := newAutoProvisionCosmosPipeline(t)

	// Create database ToDoList and container Items WITHOUT partitionKey.
	rDB := doAutoReq(p, http.MethodPost, "/dbs", map[string]string{
		"Content-Type": "application/json",
	}, []byte(`{"id":"ToDoList"}`))
	if rDB.Code != http.StatusCreated {
		t.Fatalf("CreateDatabase status=%d body=%s", rDB.Code, rDB.Body.String())
	}

	rColl := doAutoReq(p, http.MethodPost, "/dbs/ToDoList/colls", map[string]string{
		"Content-Type": "application/json",
	}, []byte(`{"id":"Items","partitionKey":{"paths":["/_partitionKey"]}}`))
	if rColl.Code != http.StatusCreated {
		t.Fatalf("CreateContainer status=%d body=%s", rColl.Code, rColl.Body.String())
	}

	rCollEmpty := doAutoReq(p, http.MethodPost, "/dbs/ToDoList/colls", map[string]string{
		"Content-Type": "application/json",
	}, []byte(`{"id":"ItemsNoPK"}`))
	if rCollEmpty.Code != http.StatusCreated {
		t.Fatalf("CreateContainer empty PK status=%d body=%s", rCollEmpty.Code, rCollEmpty.Body.String())
	}

	// Create document with undefined PK header [{}] (matching @azure/cosmos when item lacks pk).
	rCreate := doAutoReq(p, http.MethodPost, "/dbs/ToDoList/colls/Items/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `[{}]`,
	}, []byte(`{"id":"task-1","name":"Buy milk","category":"home","completed":false}`))
	if rCreate.Code != http.StatusCreated {
		t.Fatalf("CreateItem status=%d body=%s", rCreate.Code, rCreate.Body.String())
	}

	// Read with legacy single-partition key ["0"] (matching azure-cosmos-db-sql-api-nodejs-todo-app).
	rRead := doAutoReq(p, http.MethodGet, "/dbs/ToDoList/colls/Items/docs/task-1", map[string]string{
		"x-ms-documentdb-partitionkey": `["0"]`,
	}, nil)
	if rRead.Code != http.StatusOK {
		t.Fatalf("ReadItem with [\"0\"] status=%d body=%s", rRead.Code, rRead.Body.String())
	}
	var doc map[string]any
	if err := json.Unmarshal(rRead.Body.Bytes(), &doc); err != nil {
		t.Fatalf("Unmarshal ReadItem: %v", err)
	}
	doc["completed"] = true
	replacedBytes, _ := json.Marshal(doc)

	// Replace with ["0"] and confirm no duplicate document is created.
	rReplace := doAutoReq(p, http.MethodPut, "/dbs/ToDoList/colls/Items/docs/task-1", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `["0"]`,
	}, replacedBytes)
	if rReplace.Code != http.StatusOK {
		t.Fatalf("ReplaceItem with [\"0\"] status=%d body=%s", rReplace.Code, rReplace.Body.String())
	}

	rQuery := doAutoReq(p, http.MethodPost, "/dbs/ToDoList/colls/Items/docs", map[string]string{
		"Content-Type":            "application/query+json",
		"x-ms-documentdb-isquery": "True",
		"x-ms-documentdb-query":   "True",
	}, []byte(`{"query":"SELECT * FROM root r WHERE r.completed=@completed","parameters":[{"name":"@completed","value":true}]}`))
	if rQuery.Code != http.StatusOK {
		t.Fatalf("QueryItems status=%d body=%s", rQuery.Code, rQuery.Body.String())
	}
	var qResp struct {
		Count     int              `json:"_count"`
		Documents []map[string]any `json:"Documents"`
	}
	if err := json.Unmarshal(rQuery.Body.Bytes(), &qResp); err != nil {
		t.Fatalf("Unmarshal QueryItems: %v", err)
	}
	if qResp.Count != 1 || len(qResp.Documents) != 1 || qResp.Documents[0]["id"] != "task-1" {
		t.Fatalf("unexpected QueryItems response: %+v", qResp)
	}

	// Ensure explicitly partitioned containers ("shop"/"orders") do NOT allow cross-PK fallback.
	rOrd := doAutoReq(p, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
		"Content-Type":                 "application/json",
		"x-ms-documentdb-partitionkey": `[{}]`,
	}, []byte(`{"id":"strict-1"}`))
	if rOrd.Code != http.StatusCreated {
		t.Fatalf("Create strict-1 status=%d body=%s", rOrd.Code, rOrd.Body.String())
	}
	rOrdMiss := doAutoReq(p, http.MethodGet, "/dbs/shop/colls/orders/docs/strict-1", map[string]string{
		"x-ms-documentdb-partitionkey": `["0"]`,
	}, nil)
	if rOrdMiss.Code != http.StatusNotFound {
		t.Fatalf("explicitly partitioned container must stay isolated, got status=%d", rOrdMiss.Code)
	}
}
