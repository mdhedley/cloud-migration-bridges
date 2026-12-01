package ddb

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/semantics"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

// Canonical bridge.query.vector.v1 JSON schema types.
type goldenQueryFile struct {
	SchemaVersion string              `json:"schemaVersion"`
	DSL           string              `json:"dsl"`
	SeedDataset   string              `json:"seedDataset"`
	Oracle        goldenOracleMeta    `json:"oracle"`
	Vectors       []goldenQueryVector `json:"vectors"`
}

type goldenOracleMeta struct {
	Engine      string `json:"engine"`
	ImageDigest string `json:"imageDigest"`
	RecordedAt  string `json:"recordedAt"`
}

type goldenQueryVector struct {
	ID                 string              `json:"id"`
	DSL                string              `json:"dsl"`
	SubMode            string              `json:"subMode"`
	Source             string              `json:"source"`
	License            string              `json:"license"`
	StrictModeExpected bool                `json:"strictModeExpected"`
	StrictErrorOrigin  string              `json:"strictErrorOrigin"`
	Input              json.RawMessage     `json:"input"`
	Expected           goldenQueryExpected `json:"expected"`
}

type goldenQueryExpected struct {
	Status      int              `json:"status"`
	ErrorCode   string           `json:"errorCode"`
	Substatus   int              `json:"substatus"`
	ErrorOrigin string           `json:"errorOrigin"`
	MatchedIDs  []string         `json:"matchedIds"`
	Items       []map[string]any `json:"items"`
	Matched     *bool            `json:"matched"`
	Result      map[string]any   `json:"result"`
}

type tortureSeedFile struct {
	SchemaVersion string           `json:"schemaVersion"`
	Records       []map[string]any `json:"records"`
}

func findRepoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "conformance")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("could not locate repo root containing conformance/ from %s", dir)
		}
		dir = parent
	}
}

func TestGoldenQueryVectorsDDB(t *testing.T) {
	root := findRepoRoot(t)
	dslFiles := []string{
		"conformance/vectors/queries/ddb-expr.golden.json",
		"conformance/vectors/queries/ddb-partiql.golden.json",
	}

	for _, relPath := range dslFiles {
		absPath := filepath.Join(root, relPath)
		raw, err := os.ReadFile(absPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				t.Logf("skipping %s (golden vector file not generated yet)", relPath)
				continue
			}
			t.Fatalf("ReadFile(%s): %v", absPath, err)
		}

		var gf goldenQueryFile
		if err := json.Unmarshal(raw, &gf); err != nil {
			t.Fatalf("Unmarshal(%s): %v", absPath, err)
		}
		if gf.SchemaVersion != "bridge.query.vector.v1" {
			t.Fatalf("%s schemaVersion = %q, want bridge.query.vector.v1", relPath, gf.SchemaVersion)
		}

		var seedItems []Item
		var byID map[string]Item
		if gf.SeedDataset != "" {
			seedItems, byID = loadTortureSeedItems(t, filepath.Join(root, gf.SeedDataset))
		}

		t.Run(gf.DSL, func(t *testing.T) {
			runDDBGoldenFile(t, gf, seedItems, byID)
		})
	}
}

func loadTortureSeedItems(t *testing.T, path string) ([]Item, map[string]Item) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile seedDataset %s: %v", path, err)
	}
	var sf tortureSeedFile
	if err := json.Unmarshal(raw, &sf); err != nil {
		t.Fatalf("Unmarshal seedDataset %s: %v", path, err)
	}
	out := make([]Item, 0, len(sf.Records))
	byID := make(map[string]Item, len(sf.Records))
	for _, rec := range sf.Records {
		item := tortureRecordToDDBItem(rec)
		norm, err := ValidateAndNormalizeItem(item)
		if err != nil {
			t.Fatalf("ValidateAndNormalizeItem(%v): %v", rec["id"], err)
		}
		out = append(out, norm)
		if id, ok := rec["id"].(string); ok {
			byID[id] = norm
		}
	}
	return out, byID
}

func tortureRecordToDDBItem(rec map[string]any) Item {
	out := make(Item, len(rec))
	for k, v := range rec {
		if k == "numDec" {
			continue
		}
		if k == "num" {
			if decStr, ok := rec["numDec"].(string); ok && decStr != "" {
				out["num"] = NumAV(decStr)
				continue
			}
		}
		if k == "bin" {
			if s, ok := v.(string); ok {
				if b, err := base64.StdEncoding.DecodeString(s); err == nil {
					out["bin"] = BytesAV(b)
					continue
				}
			}
		}
		if k == "sets" {
			if sm, ok := v.(map[string]any); ok {
				setsM := make(map[string]AttributeValue, 3)
				if rawSS, ok := sm["ss"].([]any); ok && len(rawSS) > 0 {
					ss := make([]string, 0, len(rawSS))
					for _, x := range rawSS {
						if s, ok := x.(string); ok {
							ss = append(ss, s)
						}
					}
					if len(ss) > 0 {
						setsM["ss"] = SSAV(ss)
					}
				}
				if rawNS, ok := sm["ns"].([]any); ok && len(rawNS) > 0 {
					ns := make([]string, 0, len(rawNS))
					for _, x := range rawNS {
						if s, ok := x.(string); ok {
							ns = append(ns, s)
						}
					}
					if len(ns) > 0 {
						setsM["ns"] = NSAV(ns)
					}
				}
				if rawBS, ok := sm["bs"].([]any); ok && len(rawBS) > 0 {
					bs := make([][]byte, 0, len(rawBS))
					for _, x := range rawBS {
						if s, ok := x.(string); ok {
							if b, err := base64.StdEncoding.DecodeString(s); err == nil {
								bs = append(bs, b)
							}
						}
					}
					if len(bs) > 0 {
						setsM["bs"] = BSAV(bs)
					}
				}
				out["sets"] = MapAV(setsM)
				continue
			}
		}
		out[k] = genericAnyToAV(v)
	}
	return out
}

func genericAnyToAV(v any) AttributeValue {
	switch tv := v.(type) {
	case nil:
		return NullAV()
	case bool:
		return BoolAV(tv)
	case string:
		return StringAV(tv)
	case float64:
		return NumAV(strconv.FormatFloat(tv, 'g', -1, 64))
	case int64:
		return NumAV(strconv.FormatInt(tv, 10))
	case int:
		return NumAV(strconv.Itoa(tv))
	case []any:
		list := make([]AttributeValue, len(tv))
		for i, x := range tv {
			list[i] = genericAnyToAV(x)
		}
		return ListAV(list)
	case map[string]any:
		if len(tv) == 1 {
			if raw, err := json.Marshal(tv); err == nil {
				var av AttributeValue
				if json.Unmarshal(raw, &av) == nil && av.TypeCode() != "" {
					return av
				}
			}
		}
		m := make(map[string]AttributeValue, len(tv))
		for k, x := range tv {
			m[k] = genericAnyToAV(x)
		}
		return MapAV(m)
	default:
		return StringAV(fmt.Sprintf("%v", tv))
	}
}

type ddbBackendHandle struct {
	name    string
	store   nosqlstore.Store
	profile string
}

func resolveDDBBackends(ctx context.Context, requireAll bool) ([]ddbBackendHandle, error) {
	fsHost := strings.TrimSpace(os.Getenv(gcpclient.EnvFirestoreEmulator))
	spHost := strings.TrimSpace(os.Getenv(gcpclient.EnvSpannerEmulator))
	btHost := strings.TrimSpace(os.Getenv(gcpclient.EnvBigtableEmulator))
	if requireAll && (fsHost == "" || spHost == "" || btHost == "") {
		return nil, fmt.Errorf("NOSQL_REQUIRE_FOUR_WAY_EMULATORS requires %s, %s, and %s", gcpclient.EnvFirestoreEmulator, gcpclient.EnvSpannerEmulator, gcpclient.EnvBigtableEmulator)
	}

	out := []ddbBackendHandle{
		{name: "memory", store: nosqlstore.NewMemoryStore()},
	}
	cleanup := func() {
		for _, b := range out {
			_ = b.store.Close()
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
		out = append(out, ddbBackendHandle{name: "firestore", store: st, profile: string(nosqlstore.ProfileFirestore)})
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
		out = append(out, ddbBackendHandle{name: "spanner", store: st, profile: string(nosqlstore.ProfileSpanner)})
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
		out = append(out, ddbBackendHandle{name: "bigtable", store: st, profile: string(nosqlstore.ProfileBigtable)})
	}
	if requireAll && len(out) < 4 {
		cleanup()
		return nil, fmt.Errorf("NOSQL_REQUIRE_FOUR_WAY_EMULATORS requires 4 stores, got %d", len(out))
	}
	return out, nil
}

func openAvailableDDBBackends(t *testing.T) []ddbBackendHandle {
	t.Helper()
	rawReq := strings.TrimSpace(os.Getenv("NOSQL_REQUIRE_FOUR_WAY_EMULATORS"))
	requireAll := strings.EqualFold(rawReq, "1") || strings.EqualFold(rawReq, "true")
	out, err := resolveDDBBackends(context.Background(), requireAll)
	if err != nil {
		t.Fatalf("resolveDDBBackends: %v", err)
	}
	t.Cleanup(func() {
		for _, b := range out {
			_ = b.store.Close()
		}
	})
	return out
}

func TestDDBResolveFourWayFailClosed(t *testing.T) {
	t.Setenv(gcpclient.EnvFirestoreEmulator, "")
	t.Setenv(gcpclient.EnvSpannerEmulator, "")
	t.Setenv(gcpclient.EnvBigtableEmulator, "")

	if _, err := resolveDDBBackends(context.Background(), true); err == nil {
		t.Fatal("expected resolveDDBBackends(requireAll=true) to fail closed when emulator env vars are unset")
	}
}

func newGoldenPipeline(t *testing.T, bh ddbBackendHandle, catalog *Catalog) *bridgecore.Pipeline {
	t.Helper()
	tel, err := telemetry.Init(context.Background(), telemetry.Config{
		ServiceName: "aws-dynamodb-golden-" + bh.name,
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
	emitter, err := audit.NewEmitter(audit.Config{Sink: audit.NewJSONWriterSink(io.Discard)})
	if err != nil {
		t.Fatalf("audit.NewEmitter: %v", err)
	}
	handler := NewHandler(bh.store, catalog, Config{
		BridgeName:          "aws-dynamodb",
		TerraformModule:     "//terraform/modules/aws-dynamodb",
		SchemaMode:          codec.SchemaModeBilingualNative,
		BackendProfile:      bh.profile,
		StrictItemLimit:     true,
		MaxResidualScanDocs: 10000,
		AdvertisedEndpoint:  "127.0.0.1:8081",
		Metrics:             tel.Metrics,
		Semantics:           semEval,
	})
	p, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName:          "aws-dynamodb",
			ServiceVersion:      "test",
			ListenAddr:          "127.0.0.1:0",
			AuthMode:            auth.AuthModeWorkloadPassthrough,
			GCPProjectID:        "test-project",
			SchemaMode:          codec.SchemaModeBilingualNative,
			MaxResidualScanDocs: 10000,
			Semantics:           semantics.DefaultConfig(),
			CPGuard: cpguard.Config{
				AutoProvisionDev:    true,
				AllowDestructiveDev: true,
				BridgeName:          "aws-dynamodb",
				TerraformModule:     "//terraform/modules/aws-dynamodb",
			},
		},
		Telemetry:            tel,
		AuditEmitter:         emitter,
		OperationClassifier:  handler.OperationClassifier,
		AuditTargetExtractor: handler.AuditTargetExtractor,
		GCPBackendName:       bh.store.BackendName(),
		ErrorHandler:         handler.HandleError,
	})
	if err != nil {
		t.Fatalf("NewPipeline(%s): %v", bh.name, err)
	}
	return p
}

func tortureTableSchema(name string) TableSchema {
	return TableSchema{
		Name: name,
		PK:   KeyAttr{Name: "pk", Type: "S"},
		SK:   &KeyAttr{Name: "sk", Type: "S"},
		GSIs: map[string]IndexSchema{
			"gsi_status": {
				Name:           "gsi_status",
				IsGSI:          true,
				PK:             KeyAttr{Name: "status", Type: "S"},
				SK:             &KeyAttr{Name: "count", Type: "N"},
				ProjectionType: "ALL",
			},
		},
	}
}

func runDDBGoldenFile(t *testing.T, gf goldenQueryFile, seedItems []Item, byID map[string]Item) {
	t.Helper()
	backends := openAvailableDDBBackends(t)
	for _, bh := range backends {
		t.Run(bh.name, func(t *testing.T) {
			// Seed "torture" once per backend for read-only Query/Scan/PartiQL SELECT vectors.
			readCat := NewDefaultCatalog()
			readCat.Put(tortureTableSchema("torture"))
			readCat.Put(tortureTableSchema("torture_mut"))
			_ = bh.store.DeleteCollection(context.Background(), "torture")
			_ = bh.store.DeleteCollection(context.Background(), IndexCollectionName("torture", "gsi_status"))

			readPipe := newGoldenPipeline(t, bh, readCat)
			for _, it := range seedItems {
				rr := doJSONOp(t, readPipe, "PutItem", map[string]any{
					"TableName": "torture",
					"Item":      it,
				})
				if rr.Code != http.StatusOK {
					t.Fatalf("seed PutItem failed: %d %s", rr.Code, rr.Body.String())
				}
			}

			for _, vec := range gf.Vectors {
				t.Run(vec.ID, func(t *testing.T) {
					var inMap map[string]any
					if len(vec.Input) > 0 {
						_ = json.Unmarshal(vec.Input, &inMap)
					}
					if inMap == nil {
						inMap = map[string]any{}
					}

					// Mutating vectors (PutItem, UpdateItem, PartiQL update) run in isolated
					// "torture_mut" state so read-only vectors share the 50-record seed cleanly.
					isMut := vec.SubMode == "condition" || vec.SubMode == "update" ||
						inMap["operation"] == "PutItem" || inMap["operation"] == "UpdateItem" || inMap["operation"] == "DeleteItem"
					if !isMut {
						executeGoldenVector(t, readPipe, "torture", vec, inMap, byID)
						return
					}

					var mutStore nosqlstore.Store = nosqlstore.NewMemoryStore()
					defer mutStore.Close()
					mutBh := ddbBackendHandle{name: bh.name, store: mutStore, profile: bh.profile}
					if bh.name != "memory" {
						// Clean torture_mut on shared emulator store.
						_ = bh.store.DeleteCollection(context.Background(), "torture_mut")
						_ = bh.store.DeleteCollection(context.Background(), IndexCollectionName("torture_mut", "gsi_status"))
						mutBh = bh
					}
					mutCat := NewDefaultCatalog()
					mutCat.Put(tortureTableSchema("torture"))
					mutCat.Put(tortureTableSchema("torture_mut"))
					mutPipe := newGoldenPipeline(t, mutBh, mutCat)

					if vec.DSL == "ddb-partiql" {
						n := 5
						if len(seedItems) < n {
							n = len(seedItems)
						}
						for _, it := range seedItems[:n] {
							rr := doJSONOp(t, mutPipe, "PutItem", map[string]any{
								"TableName": "torture_mut",
								"Item":      it,
							})
							if rr.Code != http.StatusOK {
								t.Fatalf("seed torture_mut failed: %d %s", rr.Code, rr.Body.String())
							}
						}
					} else {
						targetID, _ := inMap["targetId"].(string)
						if targetID == "" {
							targetID = "rec-00"
						}
						if targetItem, ok := byID[targetID]; ok {
							rr := doJSONOp(t, mutPipe, "PutItem", map[string]any{
								"TableName": "torture_mut",
								"Item":      targetItem,
							})
							if rr.Code != http.StatusOK {
								t.Fatalf("seed target %s failed: %d %s", targetID, rr.Code, rr.Body.String())
							}
						}
					}

					executeGoldenVector(t, mutPipe, "torture_mut", vec, inMap, byID)
				})
			}
		})
	}
}

func executeGoldenVector(t *testing.T, p *bridgecore.Pipeline, tableName string, vec goldenQueryVector, inMap map[string]any, byID map[string]Item) {
	t.Helper()
	var op string
	var body map[string]any

	if explicitOp, ok := inMap["operation"].(string); ok && explicitOp != "" {
		op = explicitOp
	} else {
		switch vec.SubMode {
		case "query":
			op = "Query"
		case "scan":
			op = "Scan"
		case "condition":
			op = "PutItem"
		case "update":
			if _, hasStmt := inMap["statement"]; hasStmt {
				op = "ExecuteStatement"
			} else if _, hasStmt2 := inMap["Statement"]; hasStmt2 {
				op = "ExecuteStatement"
			} else {
				op = "UpdateItem"
			}
		case "partiql-select", "partiql":
			op = "ExecuteStatement"
		default:
			t.Fatalf("unsupported subMode %q for vector %s", vec.SubMode, vec.ID)
		}
	}

	if op == "ExecuteStatement" {
		body = buildPartiQLOpBody(inMap)
		if tableName == "torture_mut" {
			if s, ok := body["Statement"].(string); ok {
				body["Statement"] = strings.ReplaceAll(s, `"torture"`, `"torture_mut"`)
			}
		}
	} else {
		body = buildDDBOpBody(tableName, inMap, op, vec.SubMode, byID)
	}

	rr := doJSONOp(t, p, op, body)

	wantStatus := vec.Expected.Status
	if wantStatus == 0 {
		wantStatus = http.StatusOK
	}
	if rr.Code != wantStatus {
		t.Fatalf("vector %s (%s): status=%d, want %d; body=%s", vec.ID, op, rr.Code, wantStatus, rr.Body.String())
	}

	if wantStatus >= 400 {
		if vec.Expected.ErrorCode != "" && !strings.Contains(rr.Body.String(), vec.Expected.ErrorCode) {
			t.Fatalf("vector %s: expected errorCode %q in body %s", vec.ID, vec.Expected.ErrorCode, rr.Body.String())
		}
		wantOrigin := vec.Expected.ErrorOrigin
		if wantOrigin == "" && vec.StrictModeExpected {
			wantOrigin = vec.StrictErrorOrigin
		}
		if wantOrigin != "" {
			if got := rr.Header().Get(errmap.HeaderBridgeErrorOrigin); got != wantOrigin {
				t.Fatalf("vector %s: %s=%q, want %q", vec.ID, errmap.HeaderBridgeErrorOrigin, got, wantOrigin)
			}
		}
		return
	}

	var respMap map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &respMap); err != nil {
		t.Fatalf("vector %s unmarshal response: %v", vec.ID, err)
	}

	if vec.Expected.Matched != nil && (op == "Scan" || op == "Query") {
		rawItems, _ := respMap["Items"].([]any)
		gotMatched := len(rawItems) > 0
		if gotMatched != *vec.Expected.Matched {
			t.Fatalf("vector %s: matched=%v, want %v", vec.ID, gotMatched, *vec.Expected.Matched)
		}
	}

	if vec.Expected.MatchedIDs != nil && (op == "Scan" || op == "Query" || op == "ExecuteStatement") {
		rawItems, _ := respMap["Items"].([]any)
		gotIDs := make([]string, 0, len(rawItems))
		for _, ri := range rawItems {
			if rm, ok := ri.(map[string]any); ok {
				if id := extractVectorItemID(rm); id != "" {
					gotIDs = append(gotIDs, id)
				}
			}
		}
		wantIDs := append([]string(nil), vec.Expected.MatchedIDs...)
		if op == "Scan" || (op == "ExecuteStatement" && !strings.Contains(strings.ToUpper(fmt.Sprint(body["Statement"])), "ORDER BY")) {
			sort.Strings(gotIDs)
			sort.Strings(wantIDs)
		}
		if !(len(gotIDs) == 0 && len(wantIDs) == 0) && !reflect.DeepEqual(gotIDs, wantIDs) {
			t.Fatalf("vector %s: matchedIds=%v, want %v", vec.ID, gotIDs, wantIDs)
		}
	}

	if len(vec.Expected.Items) > 0 && (op == "Scan" || op == "Query" || op == "ExecuteStatement") {
		rawItems, _ := respMap["Items"].([]any)
		if len(rawItems) != len(vec.Expected.Items) {
			t.Fatalf("vector %s: len(Items)=%d, want %d", vec.ID, len(rawItems), len(vec.Expected.Items))
		}
	}
}

func extractVectorItemID(m map[string]any) string {
	if raw, ok := m["id"].(map[string]any); ok {
		if s, ok := raw["S"].(string); ok {
			return s
		}
		if n, ok := raw["N"].(string); ok {
			return n
		}
	}
	return ""
}

func buildDDBOpBody(tableName string, inMap map[string]any, op, subMode string, byID map[string]Item) map[string]any {
	out := make(map[string]any, len(inMap)+2)
	out["TableName"] = tableName
	for k, v := range inMap {
		switch k {
		case "useTortureSeed", "upstreamFile", "seedItems", "tableName", "TableName", "operation", "targetId":
			continue
		case "keyConditionExpression":
			out["KeyConditionExpression"] = v
		case "filterExpression":
			out["FilterExpression"] = v
		case "conditionExpression":
			out["ConditionExpression"] = v
		case "updateExpression":
			out["UpdateExpression"] = v
		case "projectionExpression":
			out["ProjectionExpression"] = v
		case "expressionAttributeNames":
			out["ExpressionAttributeNames"] = v
		case "expressionAttributeValues":
			out["ExpressionAttributeValues"] = v
		case "scanIndexForward":
			out["ScanIndexForward"] = v
		case "limit":
			out["Limit"] = v
		case "indexName":
			out["IndexName"] = v
		case "consistentRead":
			out["ConsistentRead"] = v
		case "expression":
			switch op {
			case "Query":
				if _, exists := inMap["keyConditionExpression"]; !exists {
					out["KeyConditionExpression"] = v
				}
			case "Scan":
				if _, exists := inMap["filterExpression"]; !exists {
					out["FilterExpression"] = v
				}
			case "PutItem", "DeleteItem":
				if _, exists := inMap["conditionExpression"]; !exists {
					out["ConditionExpression"] = v
				}
			case "UpdateItem":
				if _, exists := inMap["updateExpression"]; !exists {
					out["UpdateExpression"] = v
				}
			}
		default:
			out[k] = v
		}
	}

	targetID, _ := inMap["targetId"].(string)
	if targetID == "" {
		targetID = "rec-00"
	}
	if op == "PutItem" {
		if _, hasItem := out["Item"]; !hasItem {
			if targetItem, ok := byID[targetID]; ok {
				out["Item"] = targetItem
			}
		}
	}
	if op == "UpdateItem" || op == "DeleteItem" {
		if _, hasKey := out["Key"]; !hasKey {
			if targetItem, ok := byID[targetID]; ok {
				out["Key"] = Item{
					"pk": CloneAV(targetItem["pk"]),
					"sk": CloneAV(targetItem["sk"]),
				}
			}
		}
		if op == "UpdateItem" {
			if _, hasRV := out["ReturnValues"]; !hasRV {
				out["ReturnValues"] = "ALL_NEW"
			}
		}
	}
	_ = subMode
	return out
}

func buildPartiQLOpBody(inMap map[string]any) map[string]any {
	out := make(map[string]any, 4)
	if s, ok := inMap["Statement"]; ok {
		out["Statement"] = s
	} else if s, ok := inMap["statement"]; ok {
		out["Statement"] = s
	}
	if p, ok := inMap["Parameters"]; ok {
		out["Parameters"] = p
	} else if p, ok := inMap["parameters"]; ok {
		out["Parameters"] = p
	}
	if nt, ok := inMap["NextToken"]; ok {
		out["NextToken"] = nt
	} else if nt, ok := inMap["nextToken"]; ok {
		out["NextToken"] = nt
	}
	if lim, ok := inMap["Limit"]; ok {
		out["Limit"] = lim
	} else if lim, ok := inMap["limit"]; ok {
		out["Limit"] = lim
	}
	return out
}
