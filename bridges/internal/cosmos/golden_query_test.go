package cosmos

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

type queryVectorFile struct {
	SchemaVersion string         `json:"schemaVersion"`
	DSL           string         `json:"dsl"`
	SeedDataset   string         `json:"seedDataset"`
	Oracle        map[string]any `json:"oracle"`
	Vectors       []queryVector  `json:"vectors"`
}

type queryVector struct {
	ID                 string         `json:"id"`
	DSL                string         `json:"dsl"`
	SubMode            string         `json:"subMode"`
	Source             string         `json:"source"`
	License            string         `json:"license"`
	StrictModeExpected bool           `json:"strictModeExpected"`
	StrictErrorOrigin  string         `json:"strictErrorOrigin"`
	Input              map[string]any `json:"input"`
	Expected           struct {
		Status      int            `json:"status"`
		ErrorCode   string         `json:"errorCode"`
		Substatus   int            `json:"substatus"`
		ErrorOrigin string         `json:"errorOrigin"`
		MatchedIDs  []string       `json:"matchedIds"`
		Items       []any          `json:"items"`
		Matched     *bool          `json:"matched"`
		Result      map[string]any `json:"result"`
	} `json:"expected"`
}

func loadGoldenQueryFile(t *testing.T, filename string) queryVectorFile {
	t.Helper()
	p := filepath.Join("..", "..", "..", "conformance", "vectors", "queries", filename)
	raw, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		t.Skipf("golden vector file %s not yet generated", p)
		return queryVectorFile{}
	}
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	var vf queryVectorFile
	if err := json.Unmarshal(raw, &vf); err != nil {
		t.Fatalf("unmarshal %s: %v", p, err)
	}
	if vf.SchemaVersion != "bridge.query.vector.v1" {
		t.Fatalf("%s schemaVersion = %q, want bridge.query.vector.v1", filename, vf.SchemaVersion)
	}
	if len(vf.Vectors) == 0 {
		t.Fatalf("%s contains 0 vectors", filename)
	}
	return vf
}

func loadSeedDocs(t *testing.T, seedPath string, keys ...string) []map[string]any {
	t.Helper()
	if strings.TrimSpace(seedPath) == "" {
		return nil
	}
	p := filepath.Join("..", "..", "..", filepath.FromSlash(seedPath))
	raw, err := os.ReadFile(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		t.Fatalf("read seedDataset %s: %v", p, err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var decoded any
	if err := dec.Decode(&decoded); err != nil {
		return nil
	}
	decoded = normalizeJSONNumbers(decoded)
	if arr, ok := decoded.([]any); ok && len(arr) > 0 {
		out := make([]map[string]any, 0, len(arr))
		for _, el := range arr {
			if m, ok := el.(map[string]any); ok {
				out = append(out, m)
			}
		}
		return out
	}
	asObj, ok := decoded.(map[string]any)
	if !ok {
		return nil
	}
	for _, k := range keys {
		if arr, ok := asObj[k].([]any); ok {
			out := make([]map[string]any, 0, len(arr))
			for _, el := range arr {
				if m, ok := el.(map[string]any); ok {
					out = append(out, m)
				}
			}
			return out
		}
	}
	return nil
}

type cosmosGoldenStoreHandle struct {
	name  string
	store nosqlstore.Store
}

func resolveCosmosGoldenStores(ctx context.Context, requireAll bool) ([]cosmosGoldenStoreHandle, error) {
	fsHost := strings.TrimSpace(os.Getenv(gcpclient.EnvFirestoreEmulator))
	spHost := strings.TrimSpace(os.Getenv(gcpclient.EnvSpannerEmulator))
	btHost := strings.TrimSpace(os.Getenv(gcpclient.EnvBigtableEmulator))
	if requireAll && (fsHost == "" || spHost == "" || btHost == "") {
		return nil, fmt.Errorf("NOSQL_REQUIRE_FOUR_WAY_EMULATORS requires %s, %s, and %s", gcpclient.EnvFirestoreEmulator, gcpclient.EnvSpannerEmulator, gcpclient.EnvBigtableEmulator)
	}

	stores := []cosmosGoldenStoreHandle{{name: "memory", store: nosqlstore.NewMemoryStore()}}
	cleanup := func() {
		for _, s := range stores {
			_ = s.store.Close()
		}
	}

	if fsHost != "" {
		st, err := nosqlstore.NewStore(ctx, nosqlstore.Config{
			Profile:   nosqlstore.ProfileFirestore,
			ProjectID: "demo-project",
			Emulators: gcpclient.EmulatorEndpoints{Firestore: fsHost},
		})
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("NewStore(firestore): %w", err)
		}
		stores = append(stores, cosmosGoldenStoreHandle{name: "firestore", store: st})
	}
	if spHost != "" {
		st, err := nosqlstore.NewStore(ctx, nosqlstore.Config{
			Profile:           nosqlstore.ProfileSpanner,
			ProjectID:         "demo-project",
			SpannerInstanceID: "bridge-instance",
			SpannerDatabaseID: "bridge-db",
			Emulators:         gcpclient.EmulatorEndpoints{Spanner: spHost},
		})
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("NewStore(spanner) [ensure -tags nosql_multi_backend]: %w", err)
		}
		stores = append(stores, cosmosGoldenStoreHandle{name: "spanner", store: st})
	}
	if btHost != "" {
		st, err := nosqlstore.NewStore(ctx, nosqlstore.Config{
			Profile:            nosqlstore.ProfileBigtable,
			ProjectID:          "demo-project",
			BigtableInstanceID: "bridge-instance",
			BigtableTableName:  "bridge_kv",
			Emulators:          gcpclient.EmulatorEndpoints{Bigtable: btHost},
		})
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("NewStore(bigtable) [ensure -tags nosql_multi_backend]: %w", err)
		}
		stores = append(stores, cosmosGoldenStoreHandle{name: "bigtable", store: st})
	}
	if requireAll && len(stores) < 4 {
		cleanup()
		return nil, fmt.Errorf("NOSQL_REQUIRE_FOUR_WAY_EMULATORS requires 4 stores, got %d", len(stores))
	}
	return stores, nil
}

func resolveGoldenStores(t *testing.T) []cosmosGoldenStoreHandle {
	t.Helper()
	rawReq := strings.TrimSpace(os.Getenv("NOSQL_REQUIRE_FOUR_WAY_EMULATORS"))
	requireAll := strings.EqualFold(rawReq, "1") || strings.EqualFold(rawReq, "true")
	stores, err := resolveCosmosGoldenStores(context.Background(), requireAll)
	if err != nil {
		t.Fatalf("resolveCosmosGoldenStores: %v", err)
	}
	t.Cleanup(func() {
		for _, s := range stores {
			_ = s.store.Close()
		}
	})
	return stores
}

func TestCosmosResolveFourWayFailClosed(t *testing.T) {
	t.Setenv(gcpclient.EnvFirestoreEmulator, "")
	t.Setenv(gcpclient.EnvSpannerEmulator, "")
	t.Setenv(gcpclient.EnvBigtableEmulator, "")

	if _, err := resolveCosmosGoldenStores(context.Background(), true); err == nil {
		t.Fatal("expected resolveCosmosGoldenStores(requireAll=true) to fail closed when emulator env vars are unset")
	}
}

func TestGoldenCosmosSQLVectors(t *testing.T) {
	vf := loadGoldenQueryFile(t, "cosmos-sql.golden.json")
	seedDocs := loadSeedDocs(t, vf.SeedDataset, "records", "cosmosDocs", "documents", "items")

	for _, sb := range resolveGoldenStores(t) {
		t.Run(sb.name, func(t *testing.T) {
			pipe, _ := newTestCosmosPipelineWithStore(t, sb.store, 0, true)

			for _, d := range seedDocs {
				docCopy := make(map[string]any, len(d))
				for k, v := range d {
					if k == "numDec" {
						continue
					}
					docCopy[k] = v
				}
				pkVal, _ := docCopy["pk"].(string)
				if pkVal == "" {
					pkVal = "default"
				}
				raw, _ := json.Marshal(docCopy)
				pkHdr, _ := json.Marshal([]any{pkVal})
				rr := doCosmosReq(t, pipe, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
					"Content-Type":                 "application/json",
					"x-ms-documentdb-is-upsert":    "true",
					"x-ms-documentdb-partitionkey": string(pkHdr),
				}, raw)
				if rr.Code != http.StatusCreated && rr.Code != http.StatusOK {
					t.Fatalf("seed doc %v failed: %d %s", d["id"], rr.Code, rr.Body.String())
				}
			}

			for idx, vec := range vf.Vectors {
				t.Run(vec.ID, func(t *testing.T) {
					collName := "orders"
					if inlineRaw, ok := vec.Input["documents"].([]any); ok && len(inlineRaw) > 0 {
						collName = fmt.Sprintf("vec_%d", idx)
						cr := doCosmosReq(t, pipe, http.MethodPost, "/dbs/shop/colls", map[string]string{
							"Content-Type": "application/json",
						}, []byte(fmt.Sprintf(`{"id":%q,"partitionKey":{"paths":["/pk"],"kind":"Hash","version":2}}`, collName)))
						if cr.Code != http.StatusCreated {
							t.Fatalf("create inline coll %s: %d %s", collName, cr.Code, cr.Body.String())
						}
						for _, el := range inlineRaw {
							m, ok := el.(map[string]any)
							if !ok {
								continue
							}
							pkVal, _ := m["pk"].(string)
							if pkVal == "" {
								pkVal = "default"
							}
							pkHdr, _ := json.Marshal([]any{pkVal})
							rawDoc, _ := json.Marshal(m)
							doCosmosReq(t, pipe, http.MethodPost, "/dbs/shop/colls/"+collName+"/docs", map[string]string{
								"Content-Type":                 "application/json",
								"x-ms-documentdb-is-upsert":    "true",
								"x-ms-documentdb-partitionkey": string(pkHdr),
							}, rawDoc)
						}
					}

					qText, _ := vec.Input["query"].(string)
					payload := map[string]any{"query": qText}
					if params, ok := vec.Input["parameters"]; ok && params != nil {
						payload["parameters"] = params
					}
					body, _ := json.Marshal(payload)

					hdrs := map[string]string{
						"Content-Type":            "application/query+json",
						"x-ms-documentdb-isquery": "true",
					}
					if pk, ok := vec.Input["partitionKey"].(string); ok && pk != "" {
						if strings.HasPrefix(strings.TrimSpace(pk), "[") {
							hdrs["x-ms-documentdb-partitionkey"] = pk
						} else {
							pkHdr, _ := json.Marshal([]any{pk})
							hdrs["x-ms-documentdb-partitionkey"] = string(pkHdr)
						}
					} else if pkArr, ok := vec.Input["partitionKey"].([]any); ok {
						pkHdr, _ := json.Marshal(pkArr)
						hdrs["x-ms-documentdb-partitionkey"] = string(pkHdr)
					}
					if mc, ok := vec.Input["maxItemCount"].(float64); ok && mc > 0 {
						hdrs["x-ms-max-item-count"] = strconv.Itoa(int(mc))
					}
					if cont, ok := vec.Input["continuation"].(string); ok && cont != "" {
						hdrs["x-ms-continuation"] = cont
					}

					rr := doCosmosReq(t, pipe, http.MethodPost, "/dbs/shop/colls/"+collName+"/docs", hdrs, body)
					if vec.StrictModeExpected {
						if rr.Code != http.StatusBadRequest && rr.Code != http.StatusNotImplemented {
							t.Fatalf("strictModeExpected status=%d, want 400 or 501 body=%s", rr.Code, rr.Body.String())
						}
						wantOrigin := vec.StrictErrorOrigin
						if wantOrigin == "" {
							wantOrigin = string(errmap.OriginBridgeSemanticStrict)
						}
						if got := rr.Header().Get(errmap.HeaderBridgeErrorOrigin); got != wantOrigin {
							t.Fatalf("%s = %q, want %q", errmap.HeaderBridgeErrorOrigin, got, wantOrigin)
						}
						if vec.Expected.Substatus > 0 && rr.Header().Get("x-ms-substatus") != strconv.Itoa(vec.Expected.Substatus) {
							t.Fatalf("x-ms-substatus = %q, want %d", rr.Header().Get("x-ms-substatus"), vec.Expected.Substatus)
						}
						return
					}

					wantStatus := vec.Expected.Status
					if wantStatus == 0 {
						wantStatus = http.StatusOK
					}
					if rr.Code != wantStatus {
						t.Fatalf("status=%d, want %d body=%s", rr.Code, wantStatus, rr.Body.String())
					}
					if wantStatus >= 400 {
						return
					}

					var resp struct {
						Documents []any `json:"Documents"`
					}
					if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
						t.Fatalf("unmarshal response: %v", err)
					}
					ordered := queryHasDistinguishingOrderBy(qText, seedDocs)
					if vec.Expected.Items != nil {
						assertCosmosItemsMatch(t, resp.Documents, vec.Expected.Items, ordered)
					}
					if vec.Expected.MatchedIDs != nil {
						gotIDs := make([]string, 0, len(resp.Documents))
						hasNonIDMap := false
						for _, d := range resp.Documents {
							switch tv := d.(type) {
							case map[string]any:
								if id, ok := tv["id"].(string); ok {
									gotIDs = append(gotIDs, id)
								} else {
									hasNonIDMap = true
								}
							case string:
								gotIDs = append(gotIDs, tv)
							case float64:
								if tv == float64(int64(tv)) {
									gotIDs = append(gotIDs, strconv.FormatInt(int64(tv), 10))
								} else {
									gotIDs = append(gotIDs, strconv.FormatFloat(tv, 'g', -1, 64))
								}
							case bool:
								gotIDs = append(gotIDs, strconv.FormatBool(tv))
							case nil:
								gotIDs = append(gotIDs, "None")
							}
						}
						if !hasNonIDMap && !(len(gotIDs) == 0 && len(vec.Expected.MatchedIDs) == 0) {
							wantIDs := append([]string(nil), vec.Expected.MatchedIDs...)
							if !ordered {
								sort.Strings(gotIDs)
								sort.Strings(wantIDs)
							}
							if !reflect.DeepEqual(gotIDs, wantIDs) {
								t.Fatalf("matchedIds = %v, want %v", gotIDs, wantIDs)
							}
						}
					}
				})
			}
		})
	}
}

func queryHasDistinguishingOrderBy(qText string, seedDocs []map[string]any) bool {
	pq, err := ParseCosmosSQL(qText)
	if err != nil || len(pq.OrderBy) == 0 {
		return false
	}
	alias := pq.RootAlias
	if alias == "" {
		alias = "c"
	}
	for _, ob := range pq.OrderBy {
		var first string
		hasFirst := false
		for _, doc := range seedDocs {
			v := evalSQLExpr(ob.Expr, evalEnv{bindings: map[string]any{alias: doc}})
			b, _ := json.Marshal(v)
			s := string(b)
			if isUndefined(v) {
				s = "__undef__"
			}
			if !hasFirst {
				first = s
				hasFirst = true
			} else if s != first {
				return true
			}
		}
	}
	return false
}

func assertCosmosItemsMatch(t *testing.T, gotDocs []any, wantItems []any, ordered bool) {
	t.Helper()
	if len(gotDocs) != len(wantItems) {
		t.Fatalf("items len = %d, want %d (got=%v want=%v)", len(gotDocs), len(wantItems), gotDocs, wantItems)
	}
	canon := func(v any) string {
		if m, ok := v.(map[string]any); ok {
			cleaned := make(map[string]any, len(m))
			for k, val := range m {
				if strings.HasPrefix(k, "_") {
					continue
				}
				cleaned[k] = val
			}
			b, _ := json.Marshal(cleaned)
			return string(b)
		}
		b, _ := json.Marshal(v)
		return string(b)
	}
	gotS := make([]string, len(gotDocs))
	wantS := make([]string, len(wantItems))
	for i := range gotDocs {
		gotS[i] = canon(gotDocs[i])
		wantS[i] = canon(wantItems[i])
	}
	if !ordered {
		sort.Strings(gotS)
		sort.Strings(wantS)
	}
	if !reflect.DeepEqual(gotS, wantS) {
		t.Fatalf("items mismatch (ordered=%v):\n  got:  %v\n  want: %v", ordered, gotS, wantS)
	}
}

func TestGoldenCosmosPatchVectors(t *testing.T) {
	vf := loadGoldenQueryFile(t, "cosmos-patch.golden.json")
	seedDocs := loadSeedDocs(t, vf.SeedDataset, "records", "cosmosDocs", "documents", "items")
	byID := make(map[string]map[string]any, len(seedDocs))

	mem := nosqlstore.NewMemoryStore()
	defer mem.Close()
	pipe, _ := newTestCosmosPipelineWithStore(t, mem, 0, true)

	upsertSeedDoc := func(d map[string]any) {
		docCopy := make(map[string]any, len(d))
		for k, v := range d {
			if k == "numDec" {
				continue
			}
			docCopy[k] = v
		}
		idStr, _ := docCopy["id"].(string)
		pkStr, _ := docCopy["pk"].(string)
		if pkStr == "" {
			pkStr = "default"
		}
		byID[idStr] = docCopy
		pkHdr, _ := json.Marshal([]any{pkStr})
		rawDoc, _ := json.Marshal(docCopy)
		cr := doCosmosReq(t, pipe, http.MethodPost, "/dbs/shop/colls/orders/docs", map[string]string{
			"Content-Type":                 "application/json",
			"x-ms-documentdb-is-upsert":    "true",
			"x-ms-documentdb-partitionkey": string(pkHdr),
		}, rawDoc)
		if cr.Code != http.StatusCreated && cr.Code != http.StatusOK {
			t.Fatalf("seed patch doc %s: %d %s", idStr, cr.Code, cr.Body.String())
		}
	}
	for _, d := range seedDocs {
		upsertSeedDoc(d)
	}

	for idx, vec := range vf.Vectors {
		t.Run(vec.ID, func(t *testing.T) {
			idStr, _ := vec.Input["targetId"].(string)
			pkStr, _ := vec.Input["partitionKey"].(string)
			if idStr == "" {
				docMap, _ := vec.Input["document"].(map[string]any)
				if docMap == nil {
					docMap = map[string]any{"id": fmt.Sprintf("patch-%d", idx), "pk": "P1"}
				}
				idStr, _ = docMap["id"].(string)
				pkStr, _ = docMap["pk"].(string)
				upsertSeedDoc(docMap)
			}
			if pkStr == "" {
				pkStr = "P1"
			}
			pkHdr, _ := json.Marshal([]any{pkStr})

			patchPayload := vec.Input["patch"]
			if patchPayload == nil {
				m := map[string]any{
					"operations": vec.Input["operations"],
				}
				if cond := vec.Input["filterPredicate"]; cond != nil {
					m["condition"] = cond
				} else if cond := vec.Input["condition"]; cond != nil {
					m["condition"] = cond
				}
				patchPayload = m
			}
			patchBytes, _ := json.Marshal(patchPayload)
			rr := doCosmosReq(t, pipe, http.MethodPatch, "/dbs/shop/colls/orders/docs/"+url.PathEscape(idStr), map[string]string{
				"Content-Type":                 "application/json_patch+json",
				"x-ms-documentdb-partitionkey": string(pkHdr),
			}, patchBytes)
			if vec.StrictModeExpected {
				if rr.Code != http.StatusBadRequest && rr.Code != http.StatusNotImplemented {
					t.Fatalf("strictModeExpected status=%d, want 400 or 501 body=%s", rr.Code, rr.Body.String())
				}
				wantOrigin := vec.StrictErrorOrigin
				if wantOrigin == "" {
					wantOrigin = string(errmap.OriginBridgeSemanticStrict)
				}
				if got := rr.Header().Get(errmap.HeaderBridgeErrorOrigin); got != wantOrigin {
					t.Fatalf("%s = %q, want %q", errmap.HeaderBridgeErrorOrigin, got, wantOrigin)
				}
				if vec.Expected.Substatus > 0 && rr.Header().Get("x-ms-substatus") != strconv.Itoa(vec.Expected.Substatus) {
					t.Fatalf("x-ms-substatus = %q, want %d", rr.Header().Get("x-ms-substatus"), vec.Expected.Substatus)
				}
				return
			}

			wantStatus := vec.Expected.Status
			if wantStatus == 0 {
				wantStatus = http.StatusOK
			}
			if rr.Code != wantStatus {
				t.Fatalf("patch status=%d, want %d body=%s", rr.Code, wantStatus, rr.Body.String())
			}
			if wantStatus == http.StatusOK && vec.Expected.Result != nil {
				var got map[string]any
				if err := json.Unmarshal(rr.Body.Bytes(), &got); err != nil {
					t.Fatalf("unmarshal patch result: %v", err)
				}
				for k, wantV := range vec.Expected.Result {
					if strings.HasPrefix(k, "_") {
						continue
					}
					gotJSON, _ := json.Marshal(got[k])
					wantJSON, _ := json.Marshal(wantV)
					if string(gotJSON) != string(wantJSON) {
						t.Fatalf("patch field %q = %s, want %s", k, gotJSON, wantJSON)
					}
				}
			}
			if rr.Code == http.StatusOK {
				if orig, ok := byID[idStr]; ok {
					upsertSeedDoc(orig)
				}
			}
		})
	}
}

func TestGoldenTableODataVectors(t *testing.T) {
	vf := loadGoldenQueryFile(t, "table-odata.golden.json")
	seedEntities := loadSeedDocs(t, vf.SeedDataset, "records", "tableEntities", "entities", "documents")

	for _, sb := range resolveGoldenStores(t) {
		t.Run(sb.name, func(t *testing.T) {
			pipe, _ := newTestCosmosPipelineWithStore(t, sb.store, 0, true)

			for _, ent := range seedEntities {
				entCopy := cloneMapAny(ent)
				if _, ok := entCopy["PartitionKey"]; !ok {
					if pk, okPK := entCopy["pk"].(string); okPK {
						pk = strings.ReplaceAll(strings.ReplaceAll(pk, "/", "_SLASH_"), "#", "_HASH_")
						entCopy["PartitionKey"] = pk
					}
				}
				if _, ok := entCopy["RowKey"]; !ok {
					if rk, okRK := entCopy["id"]; okRK {
						entCopy["RowKey"] = rk
					}
				}
				if vStr, hasStr := entCopy["str"]; hasStr && vStr == nil {
					delete(entCopy, "str")
				}
				if rawNum, hasNum := entCopy["num"]; hasNum {
					numDec, _ := entCopy["numDec"].(string)
					if numDec != "" && !strings.ContainsAny(numDec, ".eE") {
						if fNum, okF := toFloat64(rawNum); okF && (fNum > 9007199254740991 || fNum < -9007199254740991) {
							delete(entCopy, "num")
						}
					}
				}
				raw, _ := json.Marshal(entCopy)
				rr := doCosmosReq(t, pipe, http.MethodPost, "/vectable", map[string]string{
					"Content-Type":       "application/json",
					"Accept":             "application/json;odata=minimalmetadata",
					"DataServiceVersion": "3.0",
				}, raw)
				if rr.Code != http.StatusCreated && rr.Code != http.StatusConflict {
					t.Fatalf("seed entity failed: %d %s", rr.Code, rr.Body.String())
				}
			}

			for idx, vec := range vf.Vectors {
				t.Run(vec.ID, func(t *testing.T) {
					tblName := "vectable"
					if inlineEnts, ok := vec.Input["entities"].([]any); ok && len(inlineEnts) > 0 {
						tblName = fmt.Sprintf("vectbl%d", idx)
						doCosmosReq(t, pipe, http.MethodPost, "/Tables", map[string]string{
							"Content-Type":       "application/json",
							"Accept":             "application/json;odata=minimalmetadata",
							"DataServiceVersion": "3.0",
						}, []byte(fmt.Sprintf(`{"TableName":%q}`, tblName)))
						for _, el := range inlineEnts {
							raw, _ := json.Marshal(el)
							doCosmosReq(t, pipe, http.MethodPost, "/"+tblName, map[string]string{
								"Content-Type":       "application/json",
								"Accept":             "application/json;odata=minimalmetadata",
								"DataServiceVersion": "3.0",
							}, raw)
						}
					}

					q := url.Values{}
					if f, ok := vec.Input["filter"].(string); ok && f != "" {
						f = strings.ReplaceAll(strings.ReplaceAll(f, "P/SPECIAL", "P_SLASH_SPECIAL"), "P#🚀", "P_HASH_🚀")
						q.Set("$filter", f)
					}
					if sel, ok := vec.Input["select"].(string); ok && sel != "" {
						q.Set("$select", sel)
					}
					if top, ok := vec.Input["top"].(float64); ok && top > 0 {
						q.Set("$top", strconv.Itoa(int(top)))
					}
					path := "/" + tblName + "()"
					if enc := q.Encode(); enc != "" {
						path += "?" + enc
					}

					rr := doCosmosReq(t, pipe, http.MethodGet, path, map[string]string{
						"Accept":             "application/json;odata=minimalmetadata",
						"DataServiceVersion": "3.0",
					}, nil)
					if vec.StrictModeExpected {
						if rr.Code != http.StatusBadRequest && rr.Code != http.StatusNotImplemented {
							t.Fatalf("strictModeExpected status=%d, want 400/501 body=%s", rr.Code, rr.Body.String())
						}
						if got := rr.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
							t.Fatalf("%s = %q, want %q", errmap.HeaderBridgeErrorOrigin, got, errmap.OriginBridgeSemanticStrict)
						}
						return
					}

					wantStatus := vec.Expected.Status
					if wantStatus == 0 {
						wantStatus = http.StatusOK
					}
					if rr.Code != wantStatus {
						t.Fatalf("status=%d, want %d body=%s", rr.Code, wantStatus, rr.Body.String())
					}
					if wantStatus >= 400 {
						return
					}

					var resp struct {
						Value []map[string]any `json:"value"`
					}
					if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
						t.Fatalf("unmarshal OData resp: %v", err)
					}
					if vec.Expected.MatchedIDs != nil {
						gotIDs := make([]string, 0, len(resp.Value))
						for _, ent := range resp.Value {
							pk, _ := ent["PartitionKey"].(string)
							rk, _ := ent["RowKey"].(string)
							if len(vec.Expected.MatchedIDs) > 0 && strings.Contains(vec.Expected.MatchedIDs[0], "#") {
								gotIDs = append(gotIDs, pk+"#"+rk)
							} else {
								gotIDs = append(gotIDs, rk)
							}
						}
						sort.Strings(gotIDs)
						wantIDs := append([]string(nil), vec.Expected.MatchedIDs...)
						sort.Strings(wantIDs)
						if !(len(gotIDs) == 0 && len(wantIDs) == 0) && !reflect.DeepEqual(gotIDs, wantIDs) {
							t.Fatalf("matchedIds = %v, want %v", gotIDs, wantIDs)
						}
					}
				})
			}
		})
	}
}
