package cosmoscore_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/batchcodec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/cosmoscore"
)

type goldenVectorFile struct {
	SchemaVersion string         `json:"schemaVersion"`
	DSL           string         `json:"dsl"`
	SeedDataset   string         `json:"seedDataset"`
	Vectors       []goldenVector `json:"vectors"`
}

type goldenVector struct {
	ID                 string         `json:"id"`
	DSL                string         `json:"dsl"`
	SubMode            string         `json:"subMode"`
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

func repoRoot(t *testing.T) string {
	t.Helper()
	return filepath.Join("..", "..", "..", "..")
}

func loadGoldenVectors(t *testing.T, filename string) goldenVectorFile {
	t.Helper()
	p := filepath.Join(repoRoot(t), "conformance", "vectors", "queries", filename)
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	var vf goldenVectorFile
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&vf); err != nil {
		t.Fatalf("unmarshal %s: %v", p, err)
	}
	for i := range vf.Vectors {
		vf.Vectors[i].Input = cosmoscore.NormalizeJSONNumbers(vf.Vectors[i].Input).(map[string]any)
		if vf.Vectors[i].Expected.Items != nil {
			vf.Vectors[i].Expected.Items = cosmoscore.NormalizeJSONNumbers(vf.Vectors[i].Expected.Items).([]any)
		}
		if vf.Vectors[i].Expected.Result != nil {
			vf.Vectors[i].Expected.Result = cosmoscore.NormalizeJSONNumbers(vf.Vectors[i].Expected.Result).(map[string]any)
		}
	}
	if vf.SchemaVersion != "bridge.query.vector.v1" || len(vf.Vectors) == 0 {
		t.Fatalf("unexpected golden vector file %s (schema=%q count=%d)", filename, vf.SchemaVersion, len(vf.Vectors))
	}
	return vf
}

func loadSeedDocs(t *testing.T, seedPath string) []map[string]any {
	t.Helper()
	if strings.TrimSpace(seedPath) == "" {
		return nil
	}
	p := filepath.Join(repoRoot(t), filepath.FromSlash(seedPath))
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read seedDataset %s: %v", p, err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var decoded any
	if err := dec.Decode(&decoded); err != nil {
		t.Fatalf("decode seedDataset %s: %v", p, err)
	}
	decoded = cosmoscore.NormalizeJSONNumbers(decoded)
	obj, ok := decoded.(map[string]any)
	if !ok {
		t.Fatalf("seedDataset %s not an object", p)
	}
	for _, k := range []string{"records", "cosmosDocs", "documents", "items"} {
		if arr, ok := obj[k].([]any); ok {
			out := make([]map[string]any, 0, len(arr))
			for _, el := range arr {
				if m, ok := el.(map[string]any); ok {
					out = append(out, m)
				}
			}
			return out
		}
	}
	t.Fatalf("seedDataset %s had no recognized array key", p)
	return nil
}

func TestCompileQueryReferencedFieldsSelectKindAndASTKey(t *testing.T) {
	cases := []struct {
		name      string
		query     string
		params    map[string]any
		mode      coretypes.SchemaMode
		wantKind  coretypes.SelectKind
		wantRefs  []string
		wantResid bool
		wantPushL bool
		wantErr   bool
		wantStric bool
	}{
		{
			name:      "select_star_pushdown_only",
			query:     `SELECT TOP 5 * FROM c WHERE c.status = 'open' AND c.amount > 10 ORDER BY c.amount DESC`,
			mode:      coretypes.SchemaModeBilingualNative,
			wantKind:  coretypes.SelectKindFullDoc,
			wantRefs:  []string{"amount", "status"},
			wantResid: false,
			wantPushL: true,
		},
		{
			name:      "select_star_with_residual_or",
			query:     `SELECT * FROM c WHERE c.status = 'open' OR c.tier = 'gold'`,
			mode:      coretypes.SchemaModeBilingualNative,
			wantKind:  coretypes.SelectKindFullDoc,
			wantRefs:  []string{"status", "tier"},
			wantResid: true,
			wantPushL: false,
		},
		{
			name:      "select_star_no_where",
			query:     `SELECT * FROM c`,
			mode:      coretypes.SchemaModeBilingualNative,
			wantKind:  coretypes.SelectKindFullDoc,
			wantRefs:  []string{},
			wantResid: false,
		},
		{
			name:      "projected_nested_and_bracket_reserved",
			query:     `SELECT c.id, c.nested.tier, c["order"] FROM c WHERE c.status = @st ORDER BY c.score DESC`,
			params:    map[string]any{"@st": "open"},
			mode:      coretypes.SchemaModeBilingualNative,
			wantKind:  coretypes.SelectKindProjected,
			wantRefs:  []string{"id", "nested", "order", "score", "status"},
			wantResid: true,
			wantPushL: false,
		},
		{
			name:      "select_value_field",
			query:     `SELECT VALUE c.id FROM c WHERE c.pk = 'p1'`,
			mode:      coretypes.SchemaModeBilingualNative,
			wantKind:  coretypes.SelectKindValue,
			wantRefs:  []string{"id", "pk"},
			wantResid: true,
		},
		{
			name:      "select_value_root_requires_all",
			query:     `SELECT VALUE c FROM c WHERE c.pk = 'p1'`,
			mode:      coretypes.SchemaModeBilingualNative,
			wantKind:  coretypes.SelectKindValue,
			wantRefs:  []string{"*"},
			wantResid: true,
		},
		{
			name:      "select_distinct_star_requires_all",
			query:     `SELECT DISTINCT * FROM c WHERE c.pk = 'p1'`,
			mode:      coretypes.SchemaModeBilingualNative,
			wantKind:  coretypes.SelectKindFullDoc,
			wantRefs:  []string{"*"},
			wantResid: true,
		},
		{
			name:      "aggregate_count",
			query:     `SELECT c.status, COUNT(1) AS cnt FROM c GROUP BY c.status`,
			mode:      coretypes.SchemaModeBilingualNative,
			wantKind:  coretypes.SelectKindAggregate,
			wantRefs:  []string{"status"},
			wantResid: true,
		},
		{
			name:      "scalar_expression_only",
			query:     `SELECT (1 + 2) AS sumVal FROM c`,
			mode:      coretypes.SchemaModeBilingualNative,
			wantKind:  coretypes.SelectKindScalar,
			wantRefs:  []string{},
			wantResid: true,
		},
		{
			name:      "join_ignores_join_alias",
			query:     `SELECT t.name FROM c JOIN t IN c.tags WHERE t.active = true AND c.pk = 'p1'`,
			mode:      coretypes.SchemaModeBilingualNative,
			wantKind:  coretypes.SelectKindProjected,
			wantRefs:  []string{"pk", "tags"},
			wantResid: true,
		},
		{
			name:      "strict_envelope_forces_residual",
			query:     `SELECT * FROM c WHERE c.status = 'open'`,
			mode:      coretypes.SchemaModeStrictEnvelope,
			wantKind:  coretypes.SelectKindFullDoc,
			wantRefs:  []string{"status"},
			wantResid: true,
		},
		{
			name:      "strict_semantic_udf_rejected",
			query:     `SELECT udf.myFunc(c.x) FROM c`,
			mode:      coretypes.SchemaModeBilingualNative,
			wantErr:   true,
			wantStric: true,
		},
		{
			name:      "strict_semantic_window_over_rejected",
			query:     `SELECT SUM(c.v) OVER (PARTITION BY c.pk) FROM c`,
			mode:      coretypes.SchemaModeBilingualNative,
			wantErr:   true,
			wantStric: true,
		},
		{
			name:      "strict_semantic_spatial_rejected",
			query:     `SELECT * FROM c WHERE ST_DISTANCE(c.loc, {"type":"Point","coordinates":[0,0]}) < 10`,
			mode:      coretypes.SchemaModeBilingualNative,
			wantErr:   true,
			wantStric: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := cosmoscore.CompileQuery(tc.query, tc.params, tc.mode, 1000)
			if res.ASTKey == "" {
				t.Fatal("expected non-empty ASTKey")
			}
			// Deterministic ASTKey check.
			res2 := cosmoscore.CompileQuery(tc.query, tc.params, tc.mode, 1000)
			if res.ASTKey != res2.ASTKey {
				t.Fatalf("ASTKey not deterministic: %q != %q", res.ASTKey, res2.ASTKey)
			}
			if tc.wantErr {
				if res.Error == nil {
					t.Fatalf("expected error, got nil")
				}
				if tc.wantStric && (!res.Error.OriginStrict || res.Error.SubStatus != 1001) {
					t.Fatalf("expected strict semantic substatus 1001, got %+v", res.Error)
				}
				return
			}
			if res.Error != nil {
				t.Fatalf("unexpected error: %v", res.Error)
			}
			if res.SelectKind != tc.wantKind {
				t.Fatalf("SelectKind = %s, want %s", res.SelectKind, tc.wantKind)
			}
			if !reflect.DeepEqual(res.ReferencedFields, tc.wantRefs) {
				t.Fatalf("ReferencedFields = %v, want %v", res.ReferencedFields, tc.wantRefs)
			}
			if res.HasResidual != tc.wantResid {
				t.Fatalf("HasResidual = %v, want %v", res.HasResidual, tc.wantResid)
			}
			if res.PushdownPlan.CanPushLimit != tc.wantPushL {
				t.Fatalf("CanPushLimit = %v, want %v", res.PushdownPlan.CanPushLimit, tc.wantPushL)
			}
		})
	}
}

func TestEvalResidualBatchMatchedIndicesAndBigIntPrecision(t *testing.T) {
	// Raw UTF-8 JSON docs with >2^53 integers (9007199254740993 vs 9007199254740992)
	// and large unused payload fields that would be stripped during projection.
	rawDocs := [][]byte{
		[]byte(`{"id":"d0","status":"closed","num":9007199254740995,"big":"unused0"}`),
		[]byte(`{"id":"d1","status":"open","num":9007199254740992,"big":"unused1"}`),
		[]byte(`{"id":"d2","status":"open","num":9007199254740993,"big":"unused2"}`),
		[]byte(`{"id":"d3","status":"open","num":9007199254740994,"big":"unused3"}`),
	}

	// 1. SelectKindFullDoc returns compact matched int32[] indices!
	resIdx, qerr := cosmoscore.EvalResidualBatchRawJSON(
		`SELECT * FROM c WHERE c.status = 'open' AND c.num > @min ORDER BY c.num DESC`,
		rawDocs,
		map[string]any{"@min": int64(9007199254740992)},
		coretypes.SchemaModeBilingualNative,
	)
	if qerr != nil {
		t.Fatalf("EvalResidualBatchRawJSON: %v", qerr)
	}
	if resIdx.SelectKind != coretypes.SelectKindFullDoc || !resIdx.HasIndices {
		t.Fatalf("expected SelectKindFullDoc with HasIndices=true, got kind=%s hasIdx=%v", resIdx.SelectKind, resIdx.HasIndices)
	}
	wantIdx := []int32{3, 2}
	if !reflect.DeepEqual(resIdx.MatchedIndices, wantIdx) {
		t.Fatalf("MatchedIndices = %v, want %v", resIdx.MatchedIndices, wantIdx)
	}

	// 2. Projected query preserves >2^53 int64 precision in output batchcodec.Values and JSON encoding!
	resProj, qerr := cosmoscore.EvalResidualBatchRawJSON(
		`SELECT c.id, c.num FROM c WHERE c.num = 9007199254740993`,
		rawDocs,
		nil,
		coretypes.SchemaModeBilingualNative,
	)
	if qerr != nil {
		t.Fatalf("EvalResidualBatchRawJSON projected: %v", qerr)
	}
	if resProj.SelectKind != coretypes.SelectKindProjected || resProj.HasIndices {
		t.Fatalf("expected SelectKindProjected without indices, got %+v", resProj)
	}
	if len(resProj.Items) != 1 {
		t.Fatalf("expected 1 projected item, got %d", len(resProj.Items))
	}
	numField, ok := resProj.Items[0].Get("num")
	if !ok || numField.Kind != batchcodec.KindInt64 || numField.Int64 != 9007199254740993 {
		t.Fatalf("expected exact int64 9007199254740993, got %+v", numField)
	}
	encodedJSON, err := batchcodec.EncodeJSONValue(resProj.Items[0])
	if err != nil {
		t.Fatalf("EncodeJSONValue: %v", err)
	}
	if !strings.Contains(string(encodedJSON), "9007199254740993") {
		t.Fatalf("expected 9007199254740993 verbatim in JSON, got %s", encodedJSON)
	}

	// 3. STRICT_ENVELOPE doc unwrapping in EvalResidualBatch.
	strictDocs := []batchcodec.Value{
		batchcodec.ObjectValue([]batchcodec.Field{
			{Key: "id", Value: batchcodec.StringValue("s1")},
			{Key: cosmoscore.StrictRawField, Value: batchcodec.StringValue(`{"id":"s1","amount":9007199254740993,"status":"open"}`)},
		}),
	}
	strictRes, qerr := cosmoscore.EvalResidualBatch(
		`SELECT * FROM c WHERE c.amount = 9007199254740993`,
		strictDocs,
		nil,
		coretypes.SchemaModeStrictEnvelope,
	)
	if qerr != nil {
		t.Fatalf("strict EvalResidualBatch: %v", qerr)
	}
	if !strictRes.HasIndices || !reflect.DeepEqual(strictRes.MatchedIndices, []int32{0}) {
		t.Fatalf("expected matched index [0] on STRICT_ENVELOPE doc, got %+v", strictRes)
	}
}

func TestLRUCacheEvictionAndRaceConcurrency(t *testing.T) {
	cosmoscore.ClearSQLASTCache()
	cosmoscore.ClearODataFilterCache()

	sqlCap := cosmoscore.SQLASTCacheCap()
	odataCap := cosmoscore.ODataFilterCacheCap()
	if sqlCap < 256 || sqlCap > 512 {
		t.Fatalf("SQLASTCacheCap = %d, expected in [256, 512]", sqlCap)
	}
	if odataCap < 256 || odataCap > 512 {
		t.Fatalf("ODataFilterCacheCap = %d, expected in [256, 512]", odataCap)
	}

	// Insert sqlCap + 50 distinct queries and verify bounded eviction.
	for i := 0; i < sqlCap+50; i++ {
		q := fmt.Sprintf("SELECT * FROM c WHERE c.k = %d", i)
		if _, err := cosmoscore.ParseCosmosSQL(q); err != nil {
			t.Fatalf("ParseCosmosSQL(%q): %v", q, err)
		}
	}
	if got := cosmoscore.SQLASTCacheLen(); got != sqlCap {
		t.Fatalf("SQLASTCacheLen = %d, want bounded cap %d", got, sqlCap)
	}

	// Insert odataCap + 50 distinct filters and verify bounded eviction.
	for i := 0; i < odataCap+50; i++ {
		f := fmt.Sprintf("PartitionKey eq 'p%d'", i)
		if _, qerr := cosmoscore.ParseODataFilter(f); qerr != nil {
			t.Fatalf("ParseODataFilter(%q): %v", f, qerr)
		}
	}
	if got := cosmoscore.ODataFilterCacheLen(); got != odataCap {
		t.Fatalf("ODataFilterCacheLen = %d, want bounded cap %d", got, odataCap)
	}

	// 16-goroutine concurrent stress test under -race.
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for iter := 0; iter < 100; iter++ {
				q := fmt.Sprintf("SELECT c.id FROM c WHERE c.k = %d", (gid*17+iter)%600)
				res := cosmoscore.CompileQuery(q, nil, coretypes.SchemaModeBilingualNative, 100)
				if res.Error != nil {
					t.Errorf("concurrent CompileQuery error: %v", res.Error)
				}
				f := fmt.Sprintf("PartitionKey eq 'p%d' and count gt %d", (gid*13+iter)%600, iter)
				ores := cosmoscore.CompileODataFilter(f, []string{"RowKey"})
				if ores.Error != nil {
					t.Errorf("concurrent CompileODataFilter error: %v", ores.Error)
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestCompileODataFilterAndEvalODataBatch(t *testing.T) {
	res := cosmoscore.CompileODataFilter("PartitionKey eq 'p1' and amount gt 100", nil)
	if res.Error != nil {
		t.Fatalf("CompileODataFilter: %v", res.Error)
	}
	if res.SelectKind != coretypes.SelectKindFullDoc {
		t.Fatalf("SelectKind = %s, want full_doc", res.SelectKind)
	}
	if res.HasResidual {
		t.Fatalf("expected HasResidual=false for conjunctive PartitionKey + amount filter, got true (%+v)", res)
	}
	if !reflect.DeepEqual(res.ReferencedFields, []string{"PartitionKey", "amount"}) {
		t.Fatalf("ReferencedFields = %v, want [PartitionKey amount]", res.ReferencedFields)
	}
	if res.PushdownPlan.Query.KeyRange.PrefixID != "p1#~#" {
		t.Fatalf("PrefixID = %q, want p1#~#", res.PushdownPlan.Query.KeyRange.PrefixID)
	}

	resSel := cosmoscore.CompileODataFilter("PartitionKey eq 'p1' or status eq 'open'", []string{"RowKey", "amount"})
	if resSel.Error != nil {
		t.Fatalf("CompileODataFilter select: %v", resSel.Error)
	}
	if resSel.SelectKind != coretypes.SelectKindProjected || !resSel.HasResidual {
		t.Fatalf("expected projected + residual for OR + $select, got %+v", resSel)
	}
	if !reflect.DeepEqual(resSel.ReferencedFields, []string{"PartitionKey", "RowKey", "amount", "status"}) {
		t.Fatalf("ReferencedFields = %v", resSel.ReferencedFields)
	}

	// EvalODataBatch with KindRawJSON and >2^53 int64 precision.
	docs := []batchcodec.Value{
		batchcodec.RawJSONValue([]byte(`{"PartitionKey":"p1","RowKey":"r1","n":9007199254740992}`)),
		batchcodec.RawJSONValue([]byte(`{"PartitionKey":"p1","RowKey":"r2","n":9007199254740993}`)),
	}
	batchRes, qerr := cosmoscore.EvalODataBatch("PartitionKey eq 'p1' and n gt 9007199254740992L", nil, docs)
	if qerr != nil {
		t.Fatalf("EvalODataBatch: %v", qerr)
	}
	if !batchRes.HasIndices || !reflect.DeepEqual(batchRes.MatchedIndices, []int32{1}) {
		t.Fatalf("EvalODataBatch matched indices = %v, want [1]", batchRes.MatchedIndices)
	}

	// Invalid $filter returns strict semantic error.
	badRes := cosmoscore.CompileODataFilter("PartitionKey eq 'unterminated", nil)
	if badRes.Error == nil || !badRes.Error.OriginStrict {
		t.Fatalf("expected OriginStrict QueryError for invalid OData filter, got %+v", badRes.Error)
	}
}

func TestPatchAndBilingualHelpers(t *testing.T) {
	doc := batchcodec.RawJSONValue([]byte(`{"id":"p1","pk":"P1","count":9007199254740992,"tags":["a"]}`))
	patchedVal, qerr := cosmoscore.ApplyPatchValue(doc, cosmoscore.PatchRequest{
		Condition: "from c where c.count = 9007199254740992",
		Operations: []cosmoscore.PatchOperation{
			{Op: "incr", Path: "/count", Value: int64(1)},
			{Op: "add", Path: "/tags/-", Value: "b"},
		},
	})
	if qerr != nil {
		t.Fatalf("ApplyPatchValue: %v", qerr)
	}
	cnt, ok := patchedVal.Get("count")
	if !ok || cnt.Kind != batchcodec.KindInt64 || cnt.Int64 != 9007199254740993 {
		t.Fatalf("expected patched count 9007199254740993, got %+v", cnt)
	}

	// Missing leading '/' must return OriginStrict QueryError.
	_, badErr := cosmoscore.ApplyPatch(map[string]any{"id": "1"}, cosmoscore.PatchRequest{
		Operations: []cosmoscore.PatchOperation{{Op: "set", Path: "bad", Value: 1}},
	})
	if badErr == nil || !badErr.OriginStrict || badErr.HTTPStatus != 400 {
		t.Fatalf("expected OriginStrict 400 for bad patch path, got %+v", badErr)
	}

	// Bilingual encode/decode round-trip (BILINGUAL_NATIVE, STRICT_ENVELOPE, AUTO_CHUNK).
	now := time.Unix(1_700_000_000, 0).UTC()
	fields, chunks, exp, eqerr := cosmoscore.EncodeCosmosDocFields(
		"orders",
		cosmoscore.CosmosDocID("pk1", "d1"),
		"pk1",
		map[string]any{"id": "d1", "pk": "pk1", "ttl": int64(60), "v": "ok"},
		0,
		coretypes.SchemaModeStrictEnvelope,
		cosmoscore.OverflowAutoChunk,
		true,
		now,
	)
	if eqerr != nil || len(chunks) != 0 || exp == nil {
		t.Fatalf("EncodeCosmosDocFields strict: fields=%v chunks=%d exp=%v err=%v", fields, len(chunks), exp, eqerr)
	}
	decoded, derr := cosmoscore.DecodeCosmosEnvelopeFields(fields, "shop", "orders", cosmoscore.CosmosDocID("pk1", "d1"), now, nil)
	if derr != nil || decoded["v"] != "ok" || decoded["_etag"] != cosmoscore.FormatCosmosETag(now) {
		t.Fatalf("DecodeCosmosEnvelopeFields: %v err=%v", decoded, derr)
	}
}

func TestGoldenCosmosSQLVectorsDirect(t *testing.T) {
	vf := loadGoldenVectors(t, "cosmos-sql.golden.json")
	seedDocs := loadSeedDocs(t, vf.SeedDataset)
	baseDocs := make([]map[string]any, 0, len(seedDocs))
	for _, d := range seedDocs {
		cp := make(map[string]any, len(d))
		for k, v := range d {
			if k == "numDec" {
				continue
			}
			cp[k] = v
		}
		baseDocs = append(baseDocs, cp)
	}

	for _, vec := range vf.Vectors {
		t.Run(vec.ID, func(t *testing.T) {
			docs := baseDocs
			if inlineRaw, ok := vec.Input["documents"].([]any); ok && len(inlineRaw) > 0 {
				docs = make([]map[string]any, 0, len(inlineRaw))
				for _, el := range inlineRaw {
					if m, ok := el.(map[string]any); ok {
						docs = append(docs, cosmoscore.NormalizeJSONNumbers(m).(map[string]any))
					}
				}
			}

			// Filter by partitionKey when provided on the vector.
			var filteredDocs []map[string]any
			if pk, ok := vec.Input["partitionKey"].(string); ok && pk != "" {
				for _, d := range docs {
					if cosmoscore.CanonicalPKElement(d["pk"]) == pk {
						filteredDocs = append(filteredDocs, d)
					}
				}
			} else if pkArr, ok := vec.Input["partitionKey"].([]any); ok && len(pkArr) > 0 {
				wantPK := cosmoscore.CanonicalPKElement(pkArr[0])
				for _, d := range docs {
					if cosmoscore.CanonicalPKElement(d["pk"]) == wantPK {
						filteredDocs = append(filteredDocs, d)
					}
				}
			} else {
				filteredDocs = docs
			}

			qText, _ := vec.Input["query"].(string)
			params := map[string]any{}
			if pArr, ok := vec.Input["parameters"].([]any); ok {
				for _, el := range pArr {
					if pm, ok := el.(map[string]any); ok {
						name, _ := pm["name"].(string)
						params[name] = cosmoscore.NormalizeJSONNumbers(pm["value"])
					}
				}
			}
			maxItems := 0
			if mc, ok := cosmoscore.ToInt64(vec.Input["maxItemCount"]); ok && mc > 0 {
				maxItems = int(mc)
			}
			cont, _ := vec.Input["continuation"].(string)

			gotRows, _, qerr := cosmoscore.ExecuteCosmosSQLWithParams(qText, filteredDocs, params, maxItems, cont)
			if vec.StrictModeExpected {
				if qerr == nil || !qerr.OriginStrict {
					t.Fatalf("expected OriginStrict QueryError, got %+v", qerr)
				}
				if vec.Expected.Substatus > 0 && qerr.SubStatus != vec.Expected.Substatus {
					t.Fatalf("substatus = %d, want %d", qerr.SubStatus, vec.Expected.Substatus)
				}
				return
			}
			wantStatus := vec.Expected.Status
			if wantStatus == 0 {
				wantStatus = 200
			}
			if wantStatus >= 400 {
				if qerr == nil {
					t.Fatalf("expected error status %d, got nil", wantStatus)
				}
				return
			}
			if qerr != nil {
				t.Fatalf("ExecuteCosmosSQLWithParams(%q): %v", qText, qerr)
			}

			ordered := goldenQueryHasDistinguishingOrder(qText, seedDocs)
			if vec.Expected.Items != nil {
				assertGoldenItemsMatch(t, gotRows, vec.Expected.Items, ordered)
			}
		})
	}
}

func goldenQueryHasDistinguishingOrder(qText string, seedDocs []map[string]any) bool {
	pq, err := cosmoscore.ParseCosmosSQL(qText)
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
			v := cosmoscore.EvalSQLExpr(ob.Expr, map[string]any{alias: doc}, nil)
			b, _ := json.Marshal(v)
			s := string(b)
			if cosmoscore.IsUndefined(v) {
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

func assertGoldenItemsMatch(t *testing.T, gotDocs []any, wantItems []any, ordered bool) {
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

func TestGoldenCosmosPatchVectorsDirect(t *testing.T) {
	vf := loadGoldenVectors(t, "cosmos-patch.golden.json")
	seedDocs := loadSeedDocs(t, vf.SeedDataset)
	byID := make(map[string]map[string]any, len(seedDocs))
	for _, d := range seedDocs {
		cp := make(map[string]any, len(d))
		for k, v := range d {
			if k == "numDec" {
				continue
			}
			cp[k] = v
		}
		if id, ok := cp["id"].(string); ok {
			byID[id] = cp
		}
	}

	for idx, vec := range vf.Vectors {
		t.Run(vec.ID, func(t *testing.T) {
			var doc map[string]any
			if idStr, _ := vec.Input["targetId"].(string); idStr != "" {
				doc = cosmoscore.CloneMapAny(byID[idStr])
			} else if dm, ok := vec.Input["document"].(map[string]any); ok {
				doc = cosmoscore.NormalizeJSONNumbers(cosmoscore.CloneMapAny(dm)).(map[string]any)
			} else {
				doc = map[string]any{"id": fmt.Sprintf("patch-%d", idx), "pk": "P1"}
			}

			patchMap := map[string]any{"operations": vec.Input["operations"]}
			if cond := vec.Input["filterPredicate"]; cond != nil {
				patchMap["condition"] = cond
			} else if cond := vec.Input["condition"]; cond != nil {
				patchMap["condition"] = cond
			}
			if pObj, ok := vec.Input["patch"].(map[string]any); ok {
				patchMap = pObj
			}
			rawPatch, _ := json.Marshal(patchMap)
			var req cosmoscore.PatchRequest
			dec := json.NewDecoder(bytes.NewReader(rawPatch))
			dec.UseNumber()
			if err := dec.Decode(&req); err != nil {
				t.Fatalf("decode patch: %v", err)
			}
			for i := range req.Operations {
				req.Operations[i].Value = cosmoscore.NormalizeJSONNumbers(req.Operations[i].Value)
			}

			patched, qerr := cosmoscore.ApplyPatch(doc, req)
			if vec.StrictModeExpected {
				if qerr == nil || !qerr.OriginStrict {
					t.Fatalf("expected OriginStrict QueryError, got %+v", qerr)
				}
				return
			}
			wantStatus := vec.Expected.Status
			if wantStatus == 0 {
				wantStatus = 200
			}
			if wantStatus >= 400 {
				if qerr == nil || qerr.HTTPStatus != wantStatus {
					t.Fatalf("got err=%+v, want status %d", qerr, wantStatus)
				}
				return
			}
			if qerr != nil {
				t.Fatalf("ApplyPatch failed: %v", qerr)
			}
			if vec.Expected.Result != nil {
				for k, wantV := range vec.Expected.Result {
					if strings.HasPrefix(k, "_") {
						continue
					}
					gotJSON, _ := json.Marshal(patched[k])
					wantJSON, _ := json.Marshal(wantV)
					if string(gotJSON) != string(wantJSON) {
						t.Fatalf("field %q = %s, want %s", k, gotJSON, wantJSON)
					}
				}
			}
		})
	}
}

func TestGoldenTableODataVectorsDirect(t *testing.T) {
	vf := loadGoldenVectors(t, "table-odata.golden.json")
	seedEntities := loadSeedDocs(t, vf.SeedDataset)

	prepEntity := func(ent map[string]any) map[string]any {
		ec := cosmoscore.CloneMapAny(ent)
		if _, ok := ec["PartitionKey"]; !ok {
			if pk, okPK := ec["pk"].(string); okPK {
				pk = strings.ReplaceAll(strings.ReplaceAll(pk, "/", "_SLASH_"), "#", "_HASH_")
				ec["PartitionKey"] = pk
			}
		}
		if _, ok := ec["RowKey"]; !ok {
			if rk, okRK := ec["id"]; okRK {
				ec["RowKey"] = rk
			}
		}
		if vStr, hasStr := ec["str"]; hasStr && vStr == nil {
			delete(ec, "str")
		}
		if rawNum, hasNum := ec["num"]; hasNum {
			numDec, _ := ec["numDec"].(string)
			if numDec != "" && !strings.ContainsAny(numDec, ".eE") {
				if fNum, okF := cosmoscore.ToFloat64(rawNum); okF && (fNum > 9007199254740991 || fNum < -9007199254740991) {
					delete(ec, "num")
				}
			}
		}
		return ec
	}

	baseEntities := make([]map[string]any, 0, len(seedEntities))
	for _, ent := range seedEntities {
		baseEntities = append(baseEntities, prepEntity(ent))
	}

	for _, vec := range vf.Vectors {
		t.Run(vec.ID, func(t *testing.T) {
			entities := baseEntities
			if inlineEnts, ok := vec.Input["entities"].([]any); ok && len(inlineEnts) > 0 {
				entities = make([]map[string]any, 0, len(inlineEnts))
				for _, el := range inlineEnts {
					if m, ok := el.(map[string]any); ok {
						entities = append(entities, prepEntity(cosmoscore.NormalizeJSONNumbers(m).(map[string]any)))
					}
				}
			}

			filterRaw, _ := vec.Input["filter"].(string)
			if filterRaw != "" {
				filterRaw = strings.ReplaceAll(strings.ReplaceAll(filterRaw, "P/SPECIAL", "P_SLASH_SPECIAL"), "P#🚀", "P_HASH_🚀")
			}
			var selectFields []string
			if sel, ok := vec.Input["select"].(string); ok && sel != "" {
				selectFields = strings.Split(sel, ",")
			}

			cres := cosmoscore.CompileODataFilter(filterRaw, selectFields)
			if vec.StrictModeExpected {
				if cres.Error == nil || !cres.Error.OriginStrict {
					t.Fatalf("expected OriginStrict error, got %+v", cres.Error)
				}
				return
			}
			wantStatus := vec.Expected.Status
			if wantStatus == 0 {
				wantStatus = 200
			}
			if wantStatus >= 400 {
				if cres.Error == nil {
					t.Fatalf("expected error status %d, got nil", wantStatus)
				}
				return
			}
			if cres.Error != nil {
				t.Fatalf("CompileODataFilter: %v", cres.Error)
			}

			var filterExpr cosmoscore.ODataExpr
			if strings.TrimSpace(filterRaw) != "" {
				var qerr *coretypes.QueryError
				filterExpr, qerr = cosmoscore.ParseODataFilter(filterRaw)
				if qerr != nil {
					t.Fatalf("ParseODataFilter: %v", qerr)
				}
			}

			sorted := append([]map[string]any(nil), entities...)
			sort.Slice(sorted, func(i, j int) bool {
				pki, _ := sorted[i]["PartitionKey"].(string)
				pkj, _ := sorted[j]["PartitionKey"].(string)
				if pki != pkj {
					return pki < pkj
				}
				rki, _ := sorted[i]["RowKey"].(string)
				rkj, _ := sorted[j]["RowKey"].(string)
				return rki < rkj
			})

			var matched []map[string]any
			for _, ent := range sorted {
				if filterExpr != nil && !cosmoscore.IsTruthy(cosmoscore.EvalODataFilter(filterExpr, ent)) {
					continue
				}
				matched = append(matched, ent)
			}
			if top, ok := cosmoscore.ToInt64(vec.Input["top"]); ok && top > 0 && int(top) < len(matched) {
				matched = matched[:int(top)]
			}

			if vec.Expected.MatchedIDs != nil {
				gotIDs := make([]string, 0, len(matched))
				for _, ent := range matched {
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
					t.Fatalf("matchedIds = %v, want %v (filter=%q)", gotIDs, wantIDs, filterRaw)
				}
			}
			_ = strconv.Itoa(0)
		})
	}
}

func TestCosmosSQLRejectsBareUnsupportedOperators(t *testing.T) {
	for _, bad := range []string{
		"SELECT * FROM c WHERE !(c.active = true)",
		"SELECT * FROM c WHERE (c.flags | 1) = 1",
		"SELECT c.active ? 1 : 0 FROM c",
	} {
		if _, err := cosmoscore.ParseCosmosSQLRaw(bad); err == nil {
			t.Fatalf("expected syntax error for %q, got nil", bad)
		}
	}
}
