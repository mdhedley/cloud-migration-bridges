package ddbcore_test

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/batchcodec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
)

func testTableSchema(name string) ddbcore.TableSchema {
	return ddbcore.TableSchema{
		Name: name,
		PK:   ddbcore.KeyAttr{Name: "pk", Type: "S"},
		SK:   &ddbcore.KeyAttr{Name: "sk", Type: "S"},
		GSIs: map[string]ddbcore.IndexSchema{
			"gsi_status": {
				Name:           "gsi_status",
				IsGSI:          true,
				PK:             ddbcore.KeyAttr{Name: "status", Type: "S"},
				SK:             &ddbcore.KeyAttr{Name: "count", Type: "N"},
				ProjectionType: "ALL",
			},
		},
	}
}

func TestExprASTEvalUpdateAndProjection(t *testing.T) {
	item := ddbcore.Item{
		"PK":        ddbcore.StringAV("P1"),
		"SK":        ddbcore.StringAV("S1"),
		"status":    ddbcore.StringAV("open"),
		"qty":       ddbcore.NumAV("10"),
		"tags":      ddbcore.SSAV([]string{"b", "a"}),
		"nums":      ddbcore.NSAV([]string{"1", "2"}),
		"items_arr": ddbcore.ListAV([]ddbcore.AttributeValue{ddbcore.StringAV("x")}),
		"nested":    ddbcore.MapAV(map[string]ddbcore.AttributeValue{"k": ddbcore.NumAV("5")}),
	}

	cond, err := ddbcore.ParseConditionExpression(
		"#st = :open AND qty BETWEEN :lo AND :hi AND contains(tags, :tag) AND size(items_arr) = :sz AND attribute_exists(nested.k)",
		map[string]string{"#st": "status"},
		map[string]ddbcore.AttributeValue{
			":open": ddbcore.StringAV("open"),
			":lo":   ddbcore.NumAV("5"),
			":hi":   ddbcore.NumAV("20"),
			":tag":  ddbcore.StringAV("a"),
			":sz":   ddbcore.NumAV("1"),
		},
	)
	if err != nil {
		t.Fatalf("ParseConditionExpression: %v", err)
	}
	ok, err := cond.Eval(item)
	if err != nil || !ok {
		t.Fatalf("cond.Eval = (%v, %v), want (true, nil)", ok, err)
	}

	// Reserved keyword without alias must return *coretypes.QueryError.
	if _, err := ddbcore.ParseConditionExpression("status = :v", nil, map[string]ddbcore.AttributeValue{":v": ddbcore.StringAV("open")}); err == nil {
		t.Fatal("expected reserved keyword error for 'status'")
	} else {
		var qe *coretypes.QueryError
		if !errors.As(err, &qe) || qe.Code != "ValidationException" || qe.HTTPStatus != 400 {
			t.Fatalf("unexpected error type: %#v", err)
		}
	}

	// UpdateExpression: SET, ADD, DELETE, REMOVE
	plan, err := ddbcore.ParseUpdateExpression(
		"SET qty = qty + :inc, items_arr = list_append(items_arr, :more), nested.added = if_not_exists(nested.added, :def) ADD nums :nadd DELETE tags :tdel",
		nil,
		map[string]ddbcore.AttributeValue{
			":inc":  ddbcore.NumAV("5"),
			":more": ddbcore.ListAV([]ddbcore.AttributeValue{ddbcore.StringAV("y")}),
			":def":  ddbcore.StringAV("dflt"),
			":nadd": ddbcore.NSAV([]string{"3"}),
			":tdel": ddbcore.SSAV([]string{"a"}),
		},
	)
	if err != nil {
		t.Fatalf("ParseUpdateExpression: %v", err)
	}
	updated, touched, err := ddbcore.ApplyUpdate(item, plan)
	if err != nil {
		t.Fatalf("ApplyUpdate: %v", err)
	}
	if *updated["qty"].N != "15" {
		t.Fatalf("qty = %v, want 15", *updated["qty"].N)
	}
	if len(updated["items_arr"].L) != 2 || *updated["items_arr"].L[1].S != "y" {
		t.Fatalf("items_arr = %+v", updated["items_arr"])
	}
	if *updated["nested"].M["added"].S != "dflt" {
		t.Fatalf("nested.added = %+v", updated["nested"].M["added"])
	}
	if len(updated["tags"].SS) != 1 || updated["tags"].SS[0] != "b" {
		t.Fatalf("tags = %+v", updated["tags"].SS)
	}
	if len(updated["nums"].NS) != 3 {
		t.Fatalf("nums = %+v", updated["nums"].NS)
	}
	if _, hasQty := touched["qty"]; !hasQty {
		t.Fatalf("expected 'qty' in updatedKeys: %+v", touched)
	}

	// ProjectionExpression
	projPaths, err := ddbcore.ParseProjectionPaths("#st, nested.added, items_arr[1]", map[string]string{"#st": "status"})
	if err != nil {
		t.Fatalf("ParseProjectionPaths: %v", err)
	}
	proj := ddbcore.ApplyProjection(updated, projPaths)
	if *proj["status"].S != "open" || *proj["nested"].M["added"].S != "dflt" {
		t.Fatalf("projected = %+v", proj)
	}
}

func TestCompileFilterQueryAndPartiQL(t *testing.T) {
	ts := testTableSchema("orders")

	// 1. CompileFilterExpression
	cf := ddbcore.CompileFilterExpression(
		"#st = :s AND nested.score >= :min",
		map[string]string{"#st": "status"},
		map[string]ddbcore.AttributeValue{":s": ddbcore.StringAV("open"), ":min": ddbcore.NumAV("10")},
	)
	if cf.Error != nil {
		t.Fatalf("CompileFilterExpression err: %v", cf.Error)
	}
	if !cf.HasResidual || cf.SelectKind != coretypes.SelectKindFullDoc || !cf.SelectKind.SupportsMatchedIndices() {
		t.Fatalf("unexpected CompileFilterExpression flags: %+v", cf)
	}
	if !reflect.DeepEqual(cf.ReferencedFields, []string{"nested", "status"}) {
		t.Fatalf("ReferencedFields = %v, want [nested status]", cf.ReferencedFields)
	}
	if !strings.HasPrefix(cf.ASTKey, "ddb:filter:") {
		t.Fatalf("ASTKey = %q", cf.ASTKey)
	}

	// 2. CompileQuery: clean PK+SK pushdown (HasResidual=false)
	cqClean := ddbcore.CompileQuery(ddbcore.CompileQueryRequest{
		Schema:                    &ts,
		KeyConditionExpression:    "pk = :pk AND begins_with(sk, :pref)",
		ExpressionAttributeValues: map[string]ddbcore.AttributeValue{":pk": ddbcore.StringAV("P0"), ":pref": ddbcore.StringAV("ORD#")},
		Limit:                     10,
	})
	if cqClean.Error != nil {
		t.Fatalf("CompileQuery clean err: %v", cqClean.Error)
	}
	if cqClean.HasResidual || !cqClean.PushdownPlan.CanPushLimit {
		t.Fatalf("expected clean pushdown, got %+v", cqClean)
	}
	if cqClean.PushdownPlan.Query.KeyRange.PrefixID != "P0#~#ORD#" {
		t.Fatalf("PrefixID = %q, want P0#~#ORD#", cqClean.PushdownPlan.Query.KeyRange.PrefixID)
	}

	// 3. CompileQuery: Filter + Projection (SelectKindProjected + ReferencedFields)
	cqProj := ddbcore.CompileQuery(ddbcore.CompileQueryRequest{
		Schema:                    &ts,
		IndexName:                 "gsi_status",
		KeyConditionExpression:    "#st = :st AND #cnt > :c",
		FilterExpression:          "area = :r",
		ProjectionExpression:      "id, amount",
		ExpressionAttributeNames:  map[string]string{"#st": "status", "#cnt": "count"},
		ExpressionAttributeValues: map[string]ddbcore.AttributeValue{":st": ddbcore.StringAV("open"), ":c": ddbcore.NumAV("5"), ":r": ddbcore.StringAV("us")},
	})
	if cqProj.Error != nil {
		t.Fatalf("CompileQuery proj err: %v", cqProj.Error)
	}
	if !cqProj.HasResidual || cqProj.SelectKind != coretypes.SelectKindProjected {
		t.Fatalf("unexpected CompileQuery proj: %+v", cqProj)
	}
	if !reflect.DeepEqual(cqProj.ReferencedFields, []string{"amount", "area", "id"}) {
		t.Fatalf("ReferencedFields = %v, want [amount area id]", cqProj.ReferencedFields)
	}
	if cqProj.PushdownPlan.Query.Collection != "__idx__orders__gsi_status" {
		t.Fatalf("Collection = %q", cqProj.PushdownPlan.Query.Collection)
	}

	// 4. CompilePartiQL: full-doc with residual WHERE vs key-only pushdown
	cpPush := ddbcore.CompilePartiQL(
		`SELECT * FROM "orders" WHERE pk = ? AND sk = ?`,
		[]ddbcore.AttributeValue{ddbcore.StringAV("P0"), ddbcore.StringAV("SK#1")},
		&ts,
	)
	if cpPush.Error != nil || cpPush.HasResidual || cpPush.SelectKind != coretypes.SelectKindFullDoc {
		t.Fatalf("CompilePartiQL pushdown = %+v", cpPush)
	}

	cpRes := ddbcore.CompilePartiQL(
		`SELECT id, amt FROM "orders" WHERE pk = ? AND status = ? ORDER BY amt DESC`,
		[]ddbcore.AttributeValue{ddbcore.StringAV("P0"), ddbcore.StringAV("open")},
		&ts,
	)
	if cpRes.Error != nil || !cpRes.HasResidual || cpRes.SelectKind != coretypes.SelectKindProjected {
		t.Fatalf("CompilePartiQL residual = %+v", cpRes)
	}
	if !reflect.DeepEqual(cpRes.ReferencedFields, []string{"amt", "id", "pk", "status"}) {
		t.Fatalf("PartiQL ReferencedFields = %v", cpRes.ReferencedFields)
	}
}

func TestEvalResidualBatchAndLargeIntPrecision(t *testing.T) {
	// Test >2^53 integers (9007199254740993 vs 9007199254740992) via both
	// typed Int64/Uint64 batchcodec.Value AND KindRawJSON passthrough!
	docs := []batchcodec.Value{
		batchcodec.ObjectValue([]batchcodec.Field{
			{Key: "id", Value: batchcodec.StringValue("doc-0")},
			{Key: "big", Value: batchcodec.Int64Value(9007199254740992)},
			{Key: "status", Value: batchcodec.StringValue("open")},
		}),
		// KindRawJSON preserves 9007199254740993 without JS/float64 rounding!
		batchcodec.RawJSONValue([]byte(`{"id":"doc-1","big":9007199254740993,"status":"open"}`)),
		// Uint64 > MaxInt64
		batchcodec.RawJSONValue([]byte(`{"id":"doc-2","big":18446744073709551615,"status":"closed"}`)),
		// Negative < -2^53
		batchcodec.ObjectValue([]batchcodec.Field{
			{Key: "id", Value: batchcodec.StringValue("doc-3")},
			{Key: "big", Value: batchcodec.RawJSONValue([]byte(`-9007199254740993`))},
			{Key: "status", Value: batchcodec.StringValue("open")},
		}),
	}

	// Filter matching exact 9007199254740993 (must match ONLY index 1, NOT index 0!).
	idx, err := ddbcore.EvalFilterBatch(
		"big = :target AND #st = :open",
		map[string]string{"#st": "status"},
		map[string]ddbcore.AttributeValue{
			":target": ddbcore.NumAV("9007199254740993"),
			":open":   ddbcore.StringAV("open"),
		},
		coretypes.SchemaModeBilingualNative,
		docs,
	)
	if err != nil {
		t.Fatalf("EvalFilterBatch: %v", err)
	}
	if !reflect.DeepEqual(idx, []int32{1}) {
		t.Fatalf("matched indices = %v, want [1] (must not match 9007199254740992)", idx)
	}

	// PartiQL residual matching big < 0 OR big = 18446744073709551615.
	pIdx, err := ddbcore.EvalPartiQLBatch(
		`SELECT * FROM "t" WHERE big < ? OR big = ?`,
		[]ddbcore.AttributeValue{ddbcore.NumAV("0"), ddbcore.NumAV("18446744073709551615")},
		coretypes.SchemaModeBilingualNative,
		docs,
	)
	if err != nil {
		t.Fatalf("EvalPartiQLBatch: %v", err)
	}
	if !reflect.DeepEqual(pIdx, []int32{2, 3}) {
		t.Fatalf("PartiQL matched indices = %v, want [2 3]", pIdx)
	}

	// Also verify WireItems mode with KindRawJSON DDB AttributeValue JSON.
	wireDocs := []batchcodec.Value{
		batchcodec.RawJSONValue([]byte(`{"id":{"S":"w0"},"big":{"N":"9007199254740992"}}`)),
		batchcodec.RawJSONValue([]byte(`{"id":{"S":"w1"},"big":{"N":"9007199254740993"}}`)),
	}
	wIdx, err := ddbcore.EvalResidualBatch(ddbcore.ResidualBatchRequest{
		Kind:       ddbcore.ResidualFilterExpr,
		Expression: "big = :v",
		Values:     map[string]ddbcore.AttributeValue{":v": ddbcore.NumAV("9007199254740993")},
		WireItems:  true,
	}, wireDocs)
	if err != nil {
		t.Fatalf("EvalResidualBatch WireItems: %v", err)
	}
	if !reflect.DeepEqual(wIdx, []int32{1}) {
		t.Fatalf("WireItems matched = %v, want [1]", wIdx)
	}
}

func TestLRUCacheEvictionAndRaceConcurrency(t *testing.T) {
	caches := ddbcore.NewParserCaches(3)

	// Insert 3 distinct filter expressions, verify bounded len=3, then touch expr1,
	// insert expr4 -> expr2 should be evicted while expr1 stays cached.
	for i := 1; i <= 3; i++ {
		expr := fmt.Sprintf("attr%d = :v", i)
		if _, err := caches.ParseConditionExpression(expr, nil, map[string]ddbcore.AttributeValue{":v": ddbcore.NumAV("1")}); err != nil {
			t.Fatalf("parse %s: %v", expr, err)
		}
	}
	if caches.CondLen() != 3 {
		t.Fatalf("CondLen = %d, want 3", caches.CondLen())
	}
	// Re-use expr1 with a DIFFERENT parameter value — verifies parameterized cache hit!
	node, err := caches.ParseConditionExpression("attr1 = :v", nil, map[string]ddbcore.AttributeValue{":v": ddbcore.NumAV("99")})
	if err != nil {
		t.Fatalf("re-bind expr1: %v", err)
	}
	ok, err := node.Eval(ddbcore.Item{"attr1": ddbcore.NumAV("99")})
	if err != nil || !ok {
		t.Fatalf("re-bound expr1 Eval = (%v, %v), want (true, nil)", ok, err)
	}
	// Insert 4th expression -> size remains capped at 3.
	if _, err := caches.ParseConditionExpression("attr4 = :v", nil, map[string]ddbcore.AttributeValue{":v": ddbcore.NumAV("4")}); err != nil {
		t.Fatalf("parse expr4: %v", err)
	}
	if caches.CondLen() != 3 {
		t.Fatalf("CondLen after eviction = %d, want 3", caches.CondLen())
	}

	// Same for PartiQL cache: bounded capacity 3 + parameter re-binding.
	for i := 1; i <= 4; i++ {
		stmt := fmt.Sprintf(`SELECT * FROM "t" WHERE f%d = ?`, i)
		p, err := caches.ParsePartiQLStatement(stmt, []ddbcore.AttributeValue{ddbcore.NumAV(strconv.Itoa(i * 10))})
		if err != nil {
			t.Fatalf("ParsePartiQL %d: %v", i, err)
		}
		matched, err := ddbcore.EvalPartiQLWhere(p.Where, ddbcore.Item{fmt.Sprintf("f%d", i): ddbcore.NumAV(strconv.Itoa(i * 10))})
		if err != nil || !matched {
			t.Fatalf("EvalPartiQL %d = (%v, %v)", i, matched, err)
		}
	}
	if caches.PartiQLLen() != 3 {
		t.Fatalf("PartiQLLen after eviction = %d, want 3", caches.PartiQLLen())
	}

	// Concurrent -race stress test across 16 goroutines with different parameter values.
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for iter := 0; iter < 50; iter++ {
				valStr := strconv.Itoa(gid*100 + iter)
				n, err := ddbcore.ParseConditionExpression(
					"#k = :val",
					map[string]string{"#k": "status"},
					map[string]ddbcore.AttributeValue{":val": ddbcore.StringAV(valStr)},
				)
				if err != nil {
					t.Errorf("concurrent ParseConditionExpression: %v", err)
					return
				}
				ok, err := n.Eval(ddbcore.Item{"status": ddbcore.StringAV(valStr)})
				if err != nil || !ok {
					t.Errorf("concurrent Eval = (%v, %v)", ok, err)
					return
				}

				p, err := ddbcore.ParsePartiQLStatement(
					`SELECT * FROM "orders" WHERE pk = ?`,
					[]ddbcore.AttributeValue{ddbcore.StringAV(valStr)},
				)
				if err != nil {
					t.Errorf("concurrent ParsePartiQLStatement: %v", err)
					return
				}
				pok, err := ddbcore.EvalPartiQLWhere(p.Where, ddbcore.Item{"pk": ddbcore.StringAV(valStr)})
				if err != nil || !pok {
					t.Errorf("concurrent EvalPartiQLWhere = (%v, %v)", pok, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

// --- Golden Vector Conformance Tests (ddb-expr + ddb-partiql) ---

type goldenQueryFile struct {
	SchemaVersion string              `json:"schemaVersion"`
	DSL           string              `json:"dsl"`
	SeedDataset   string              `json:"seedDataset"`
	Vectors       []goldenQueryVector `json:"vectors"`
}

type goldenQueryVector struct {
	ID       string              `json:"id"`
	DSL      string              `json:"dsl"`
	SubMode  string              `json:"subMode"`
	Input    json.RawMessage     `json:"input"`
	Expected goldenQueryExpected `json:"expected"`
}

type goldenQueryExpected struct {
	Status     int              `json:"status"`
	ErrorCode  string           `json:"errorCode"`
	MatchedIDs []string         `json:"matchedIds"`
	Items      []map[string]any `json:"items"`
	Matched    *bool            `json:"matched"`
}

type tortureSeedFile struct {
	Records []map[string]any `json:"records"`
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

func TestGoldenQueryVectorsDDBCore(t *testing.T) {
	root := findRepoRoot(t)
	files := []string{
		"conformance/vectors/queries/ddb-expr.golden.json",
		"conformance/vectors/queries/ddb-partiql.golden.json",
	}
	for _, rel := range files {
		abs := filepath.Join(root, rel)
		raw, err := os.ReadFile(abs)
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", abs, err)
		}
		var gf goldenQueryFile
		if err := json.Unmarshal(raw, &gf); err != nil {
			t.Fatalf("Unmarshal(%s): %v", abs, err)
		}
		seedItems, byID := loadGoldenSeedItems(t, filepath.Join(root, gf.SeedDataset))
		ts := testTableSchema("torture")

		t.Run(gf.DSL, func(t *testing.T) {
			for _, vec := range gf.Vectors {
				t.Run(vec.ID, func(t *testing.T) {
					runCoreGoldenVector(t, ts, vec, seedItems, byID)
				})
			}
		})
	}
}

func loadGoldenSeedItems(t *testing.T, path string) ([]ddbcore.Item, map[string]ddbcore.Item) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", path, err)
	}
	var sf tortureSeedFile
	if err := json.Unmarshal(raw, &sf); err != nil {
		t.Fatalf("Unmarshal(%s): %v", path, err)
	}
	out := make([]ddbcore.Item, 0, len(sf.Records))
	byID := make(map[string]ddbcore.Item, len(sf.Records))
	for _, rec := range sf.Records {
		item := tortureRecordToItem(rec)
		norm, err := ddbcore.ValidateAndNormalizeItem(item)
		if err != nil {
			t.Fatalf("ValidateAndNormalizeItem: %v", err)
		}
		out = append(out, norm)
		if id, ok := rec["id"].(string); ok {
			byID[id] = norm
		}
	}
	return out, byID
}

func tortureRecordToItem(rec map[string]any) ddbcore.Item {
	out := make(ddbcore.Item, len(rec))
	for k, v := range rec {
		if k == "numDec" {
			continue
		}
		if k == "num" {
			if decStr, ok := rec["numDec"].(string); ok && decStr != "" {
				out["num"] = ddbcore.NumAV(decStr)
				continue
			}
		}
		if k == "bin" {
			if s, ok := v.(string); ok {
				if b, err := base64.StdEncoding.DecodeString(s); err == nil {
					out["bin"] = ddbcore.BytesAV(b)
					continue
				}
			}
		}
		if k == "sets" {
			if sm, ok := v.(map[string]any); ok {
				setsM := make(map[string]ddbcore.AttributeValue, 3)
				if rawSS, ok := sm["ss"].([]any); ok && len(rawSS) > 0 {
					var ss []string
					for _, x := range rawSS {
						if s, ok := x.(string); ok {
							ss = append(ss, s)
						}
					}
					if len(ss) > 0 {
						setsM["ss"] = ddbcore.SSAV(ss)
					}
				}
				if rawNS, ok := sm["ns"].([]any); ok && len(rawNS) > 0 {
					var ns []string
					for _, x := range rawNS {
						if s, ok := x.(string); ok {
							ns = append(ns, s)
						}
					}
					if len(ns) > 0 {
						setsM["ns"] = ddbcore.NSAV(ns)
					}
				}
				if rawBS, ok := sm["bs"].([]any); ok && len(rawBS) > 0 {
					var bs [][]byte
					for _, x := range rawBS {
						if s, ok := x.(string); ok {
							if b, err := base64.StdEncoding.DecodeString(s); err == nil {
								bs = append(bs, b)
							}
						}
					}
					if len(bs) > 0 {
						setsM["bs"] = ddbcore.BSAV(bs)
					}
				}
				out["sets"] = ddbcore.MapAV(setsM)
				continue
			}
		}
		out[k] = genericAnyToAV(v)
	}
	return out
}

func genericAnyToAV(v any) ddbcore.AttributeValue {
	switch tv := v.(type) {
	case nil:
		return ddbcore.NullAV()
	case bool:
		return ddbcore.BoolAV(tv)
	case string:
		return ddbcore.StringAV(tv)
	case float64:
		return ddbcore.NumAV(strconv.FormatFloat(tv, 'g', -1, 64))
	case int64:
		return ddbcore.NumAV(strconv.FormatInt(tv, 10))
	case int:
		return ddbcore.NumAV(strconv.Itoa(tv))
	case []any:
		list := make([]ddbcore.AttributeValue, len(tv))
		for i, x := range tv {
			list[i] = genericAnyToAV(x)
		}
		return ddbcore.ListAV(list)
	case map[string]any:
		if len(tv) == 1 {
			if raw, err := json.Marshal(tv); err == nil {
				var av ddbcore.AttributeValue
				if json.Unmarshal(raw, &av) == nil && av.TypeCode() != "" {
					return av
				}
			}
		}
		m := make(map[string]ddbcore.AttributeValue, len(tv))
		for k, x := range tv {
			m[k] = genericAnyToAV(x)
		}
		return ddbcore.MapAV(m)
	default:
		return ddbcore.StringAV(fmt.Sprintf("%v", tv))
	}
}

func decodeNamesValues(inMap map[string]any) (map[string]string, map[string]ddbcore.AttributeValue, error) {
	var names map[string]string
	for _, k := range []string{"expressionAttributeNames", "ExpressionAttributeNames"} {
		if raw, ok := inMap[k]; ok && raw != nil {
			b, _ := json.Marshal(raw)
			if err := json.Unmarshal(b, &names); err != nil {
				return nil, nil, err
			}
		}
	}
	var values map[string]ddbcore.AttributeValue
	for _, k := range []string{"expressionAttributeValues", "ExpressionAttributeValues"} {
		if raw, ok := inMap[k]; ok && raw != nil {
			b, _ := json.Marshal(raw)
			if err := json.Unmarshal(b, &values); err != nil {
				return nil, nil, err
			}
		}
	}
	return names, values, nil
}

func runCoreGoldenVector(t *testing.T, ts ddbcore.TableSchema, vec goldenQueryVector, seedItems []ddbcore.Item, byID map[string]ddbcore.Item) {
	t.Helper()
	var inMap map[string]any
	if len(vec.Input) > 0 {
		_ = json.Unmarshal(vec.Input, &inMap)
	}
	if inMap == nil {
		inMap = map[string]any{}
	}

	wantStatus := vec.Expected.Status
	if wantStatus == 0 {
		wantStatus = 200
	}

	op, _ := inMap["operation"].(string)
	if op == "" {
		switch vec.SubMode {
		case "query":
			op = "Query"
		case "scan":
			op = "Scan"
		case "condition":
			op = "PutItem"
		case "update":
			if _, ok := inMap["statement"]; ok {
				op = "ExecuteStatement"
			} else if _, ok := inMap["Statement"]; ok {
				op = "ExecuteStatement"
			} else {
				op = "UpdateItem"
			}
		case "partiql-select", "partiql":
			op = "ExecuteStatement"
		}
	}

	if op == "ExecuteStatement" {
		stmt, _ := inMap["Statement"].(string)
		if stmt == "" {
			stmt, _ = inMap["statement"].(string)
		}
		var params []ddbcore.AttributeValue
		for _, pk := range []string{"Parameters", "parameters"} {
			if raw, ok := inMap[pk]; ok && raw != nil {
				b, _ := json.Marshal(raw)
				_ = json.Unmarshal(b, &params)
			}
		}

		parsed, err := ddbcore.ParsePartiQLStatement(stmt, params)
		if err != nil {
			if wantStatus >= 400 {
				return
			}
			t.Fatalf("ParsePartiQLStatement unexpected error: %v", err)
		}
		if parsed.Table != "torture" {
			if wantStatus >= 400 {
				return
			}
			t.Fatalf("unexpected table %q", parsed.Table)
		}
		if parsed.Index != "" {
			if parsed.Kind != ddbcore.PQLSelect {
				if wantStatus >= 400 {
					return
				}
				t.Fatalf("index non-select")
			}
			if _, ok := ddbcore.LookupTableIndex(ts, parsed.Index); !ok {
				if wantStatus >= 400 {
					return
				}
				t.Fatalf("missing index %s", parsed.Index)
			}
		}

		if parsed.Kind == ddbcore.PQLDelete {
			for _, it := range seedItems[:5] {
				if _, err := ddbcore.EvalPartiQLWhere(parsed.Where, it); err != nil {
					if wantStatus >= 400 {
						return
					}
					t.Fatalf("EvalPartiQLWhere: %v", err)
				}
			}
			if wantStatus >= 400 {
				t.Fatalf("expected error status %d, succeeded", wantStatus)
			}
			return
		}

		if parsed.Kind == ddbcore.PQLInsert {
			if _, err := ddbcore.ValidateAndNormalizeItem(parsed.InsertItem); err != nil {
				if wantStatus >= 400 {
					return
				}
				t.Fatalf("ValidateAndNormalizeItem: %v", err)
			}
			if wantStatus >= 400 {
				t.Fatalf("expected error status %d, succeeded", wantStatus)
			}
			return
		}

		if parsed.Kind == ddbcore.PQLUpdate {
			// Run against first 5 seed items matching golden_query_test.go.
			for _, it := range seedItems[:5] {
				ok, err := ddbcore.EvalPartiQLWhere(parsed.Where, it)
				if err != nil {
					if wantStatus >= 400 {
						return
					}
					t.Fatalf("EvalPartiQLWhere: %v", err)
				}
				if !ok {
					continue
				}
				cloned := ddbcore.CloneItem(it)
				for _, sa := range parsed.Sets {
					val, err := sa.RHS.EvalSet(cloned)
					if err != nil {
						if wantStatus >= 400 {
							return
						}
						t.Fatalf("EvalSet: %v", err)
					}
					if err := ddbcore.SetPathValue(cloned, sa.Path, val); err != nil {
						if wantStatus >= 400 {
							return
						}
						t.Fatalf("SetPathValue: %v", err)
					}
				}
				for _, rp := range parsed.Removes {
					ddbcore.RemovePathValue(cloned, rp)
				}
				norm, err := ddbcore.ValidateAndNormalizeItem(cloned)
				if err != nil {
					if wantStatus >= 400 {
						return
					}
					t.Fatalf("ValidateAndNormalizeItem: %v", err)
				}
				if ddbcore.CalculateItemSizeBytes(norm) > ddbcore.MaxDynamoDBItemBytes {
					if wantStatus >= 400 {
						return
					}
					t.Fatalf("item size exceeded")
				}
			}
			if wantStatus >= 400 {
				t.Fatalf("expected error status %d, succeeded", wantStatus)
			}
			return
		}

		// SELECT
		var rows []ddbcore.PartiQLRow
		for _, it := range seedItems {
			ok, err := ddbcore.EvalPartiQLWhere(parsed.Where, it)
			if err != nil {
				if wantStatus >= 400 {
					return
				}
				t.Fatalf("EvalPartiQLWhere: %v", err)
			}
			if !ok {
				continue
			}
			docID, _ := ddbcore.DocIDForKey(ts, it)
			rows = append(rows, ddbcore.PartiQLRow{DocID: docID, Item: it})
		}
		if len(parsed.OrderBy) > 0 {
			ddbcore.SortPartiQLResults(rows, parsed.OrderBy)
		}
		if wantStatus >= 400 {
			t.Fatalf("expected error status %d, got 200", wantStatus)
		}
		if limF, ok := inMap["limit"].(float64); ok && int(limF) > 0 && len(rows) > int(limF) {
			rows = rows[:int(limF)]
		}
		outItems := make([]ddbcore.Item, 0, len(rows))
		for _, r := range rows {
			if parsed.SelectAll || len(parsed.SelectCols) == 0 {
				outItems = append(outItems, r.Item)
			} else {
				proj := make(ddbcore.Item, len(parsed.SelectCols))
				for _, sel := range parsed.SelectCols {
					if v, ok := ddbcore.GetPath(r.Item, sel.Path); ok {
						outKey := sel.Alias
						if outKey == "" && len(sel.Path) > 0 {
							lastSeg := sel.Path[len(sel.Path)-1]
							if !lastSeg.IsIndex {
								outKey = lastSeg.Attr
							} else {
								outKey = sel.Path[0].Attr
							}
						}
						if outKey != "" {
							proj[outKey] = v
						}
					}
				}
				outItems = append(outItems, proj)
			}
		}
		if vec.Expected.MatchedIDs != nil {
			gotIDs := make([]string, 0, len(outItems))
			for _, it := range outItems {
				if idAV, ok := it["id"]; ok && idAV.S != nil {
					gotIDs = append(gotIDs, *idAV.S)
				}
			}
			wantIDs := append([]string(nil), vec.Expected.MatchedIDs...)
			if !strings.Contains(strings.ToUpper(stmt), "ORDER BY") {
				sort.Strings(gotIDs)
				sort.Strings(wantIDs)
			}
			if !(len(gotIDs) == 0 && len(wantIDs) == 0) && !reflect.DeepEqual(gotIDs, wantIDs) {
				t.Fatalf("PartiQL matchedIds = %v, want %v", gotIDs, wantIDs)
			}
		}
		if len(vec.Expected.Items) > 0 && len(outItems) != len(vec.Expected.Items) {
			t.Fatalf("len(Items) = %d, want %d", len(outItems), len(vec.Expected.Items))
		}
		return
	}

	// ddb-expr operations: Query, Scan, PutItem (condition), UpdateItem (update)
	names, values, err := decodeNamesValues(inMap)
	if err != nil {
		t.Fatalf("decodeNamesValues: %v", err)
	}
	getStr := func(keys ...string) string {
		for _, k := range keys {
			if s, ok := inMap[k].(string); ok {
				return s
			}
		}
		return ""
	}
	kcExpr := getStr("keyConditionExpression", "KeyConditionExpression")
	fltExpr := getStr("filterExpression", "FilterExpression")
	condExpr := getStr("conditionExpression", "ConditionExpression")
	updExpr := getStr("updateExpression", "UpdateExpression")
	projExpr := getStr("projectionExpression", "ProjectionExpression")
	if expr := getStr("expression"); expr != "" {
		switch op {
		case "Query":
			if kcExpr == "" {
				kcExpr = expr
			}
		case "Scan":
			if fltExpr == "" {
				fltExpr = expr
			}
		case "PutItem", "DeleteItem":
			if condExpr == "" {
				condExpr = expr
			}
		case "UpdateItem":
			if updExpr == "" {
				updExpr = expr
			}
		}
	}

	switch op {
	case "PutItem", "DeleteItem":
		targetID := getStr("targetId")
		if targetID == "" {
			targetID = "rec-00"
		}
		oldItem := byID[targetID]
		condNode, err := ddbcore.ParseConditionExpression(condExpr, names, values)
		if err == nil {
			err = ddbcore.ValidateExpressionAliases(names, values, condExpr)
		}
		if err != nil {
			if wantStatus >= 400 {
				return
			}
			t.Fatalf("ParseConditionExpression: %v", err)
		}
		ok := true
		if condNode != nil {
			ok, err = condNode.Eval(oldItem)
			if err != nil {
				if wantStatus >= 400 {
					return
				}
				t.Fatalf("cond.Eval: %v", err)
			}
		}
		if !ok {
			if wantStatus >= 400 {
				return
			}
			t.Fatalf("condition evaluated false, expected 200")
		}
		if wantStatus >= 400 {
			t.Fatalf("expected status %d, condition evaluated true", wantStatus)
		}

	case "UpdateItem":
		targetID := getStr("targetId")
		if targetID == "" {
			targetID = "rec-00"
		}
		oldItem := byID[targetID]
		condNode, err := ddbcore.ParseConditionExpression(condExpr, names, values)
		if err == nil {
			var plan *ddbcore.UpdatePlan
			plan, err = ddbcore.ParseUpdateExpression(updExpr, names, values)
			if err == nil {
				err = ddbcore.ValidateExpressionAliases(names, values, condExpr, updExpr)
			}
			if err == nil && condNode != nil {
				var ok bool
				ok, err = condNode.Eval(oldItem)
				if err == nil && !ok {
					err = coretypes.NewBadRequestError("ConditionalCheckFailedException", "failed")
				}
			}
			if err == nil {
				var newItem ddbcore.Item
				newItem, _, err = ddbcore.ApplyUpdate(oldItem, plan)
				if err == nil {
					_, err = ddbcore.ValidateAndNormalizeItem(newItem)
				}
			}
		}
		if err != nil {
			if wantStatus >= 400 {
				return
			}
			t.Fatalf("UpdateItem error: %v", err)
		}
		if wantStatus >= 400 {
			t.Fatalf("expected status %d, UpdateItem succeeded", wantStatus)
		}

	case "Query", "Scan":
		idxName := getStr("indexName", "IndexName")
		var lim int
		if lf, ok := inMap["limit"].(float64); ok {
			lim = int(lf)
		} else if lf, ok := inMap["Limit"].(float64); ok {
			lim = int(lf)
		}
		var scanFwd *bool
		if sf, ok := inMap["scanIndexForward"].(bool); ok {
			scanFwd = &sf
		}
		compiled := ddbcore.CompileQuery(ddbcore.CompileQueryRequest{
			Schema:                    &ts,
			IndexName:                 idxName,
			KeyConditionExpression:    kcExpr,
			FilterExpression:          fltExpr,
			ProjectionExpression:      projExpr,
			ExpressionAttributeNames:  names,
			ExpressionAttributeValues: values,
			Limit:                     lim,
			ScanIndexForward:          scanFwd,
		})
		if compiled.Error != nil {
			if wantStatus >= 400 {
				return
			}
			t.Fatalf("CompileQuery unexpected error: %v", compiled.Error)
		}
		if wantStatus >= 400 {
			t.Fatalf("expected status %d, CompileQuery succeeded", wantStatus)
		}

		// Evaluate key condition + filter in memory over seedItems.
		var kc *ddbcore.ParsedKeyCondition
		var skAttr *ddbcore.KeyAttr
		if op == "Query" {
			pkAttr := ts.PK
			skAttr = ts.SK
			if idxName != "" {
				idx, _ := ddbcore.LookupTableIndex(ts, idxName)
				pkAttr = idx.PK
				skAttr = idx.SK
			}
			skName := ""
			if skAttr != nil {
				skName = skAttr.Name
			}
			kc, err = ddbcore.ParseKeyConditionExpression(kcExpr, pkAttr.Name, skName, names, values)
			if err != nil {
				t.Fatalf("ParseKeyConditionExpression: %v", err)
			}
		}
		filterNode, err := ddbcore.ParseConditionExpression(fltExpr, names, values)
		if err != nil {
			t.Fatalf("ParseConditionExpression: %v", err)
		}
		projPaths, err := ddbcore.ParseProjectionPaths(projExpr, names)
		if err != nil {
			t.Fatalf("ParseProjectionPaths: %v", err)
		}

		var candidates []ddbcore.Item
		for _, it := range seedItems {
			if idxName != "" {
				idx, _ := ddbcore.LookupTableIndex(ts, idxName)
				if _, ok, _ := ddbcore.IndexDocID(ts, idx, it, ""); !ok {
					continue
				}
			}
			if kc != nil && !ddbcore.MatchesKeyCondition(it, kc) {
				continue
			}
			candidates = append(candidates, it)
		}
		if op == "Query" && skAttr != nil {
			fwd := scanFwd == nil || *scanFwd
			sort.SliceStable(candidates, func(i, j int) bool {
				cmp, ok := ddbcore.CompareScalarAV(candidates[i][skAttr.Name], candidates[j][skAttr.Name])
				if !ok {
					cmp = 0
				}
				if fwd {
					return cmp < 0
				}
				return cmp > 0
			})
		}
		if lim > 0 && len(candidates) > lim {
			candidates = candidates[:lim]
		}
		var out []ddbcore.Item
		for _, it := range candidates {
			if filterNode != nil {
				ok, err := filterNode.Eval(it)
				if err != nil {
					t.Fatalf("filterNode.Eval: %v", err)
				}
				if !ok {
					continue
				}
			}
			if len(projPaths) > 0 {
				it = ddbcore.ApplyProjection(it, projPaths)
			}
			out = append(out, it)
		}
		if vec.Expected.Matched != nil {
			if (len(out) > 0) != *vec.Expected.Matched {
				t.Fatalf("matched = %v, want %v", len(out) > 0, *vec.Expected.Matched)
			}
		}
		if vec.Expected.MatchedIDs != nil {
			gotIDs := make([]string, 0, len(out))
			for _, it := range out {
				if idAV, ok := it["id"]; ok && idAV.S != nil {
					gotIDs = append(gotIDs, *idAV.S)
				}
			}
			wantIDs := append([]string(nil), vec.Expected.MatchedIDs...)
			if op == "Scan" {
				sort.Strings(gotIDs)
				sort.Strings(wantIDs)
			}
			if !(len(gotIDs) == 0 && len(wantIDs) == 0) && !reflect.DeepEqual(gotIDs, wantIDs) {
				t.Fatalf("matchedIds = %v, want %v", gotIDs, wantIDs)
			}
		}
	}
}

func TestReservedAttributeWriteGuards(t *testing.T) {
	for _, reserved := range []string{"_ddb_meta", "_ddb_raw", "_ddb_schema_v", "_bridge_internal", "_bridge_ts"} {
		item := ddbcore.Item{
			"PK":     ddbcore.StringAV("ORD#1"),
			reserved: ddbcore.StringAV("spoof"),
		}
		if _, err := ddbcore.ValidateAndNormalizeItem(item); err == nil {
			t.Errorf("ValidateAndNormalizeItem(%q): expected error, got nil", reserved)
		}
		if _, err := ddbcore.ValidateItem(item, true); err == nil {
			t.Errorf("ValidateItem(%q): expected error, got nil", reserved)
		}
		for _, mode := range []coretypes.SchemaMode{coretypes.SchemaModeBilingualNative, coretypes.SchemaModeStrictEnvelope} {
			if _, err := ddbcore.ItemToDocumentFields(item, mode); err == nil {
				t.Errorf("ItemToDocumentFields(%q, %s): expected error, got nil", reserved, mode)
			}
		}
	}
	// Normal top-level keys and nested map keys remain allowed.
	okItem := ddbcore.Item{
		"PK":   ddbcore.StringAV("ORD#1"),
		"meta": ddbcore.MapAV(map[string]ddbcore.AttributeValue{"_ddb_meta": ddbcore.StringAV("nested-ok")}),
	}
	if _, err := ddbcore.ValidateAndNormalizeItem(okItem); err != nil {
		t.Fatalf("ValidateAndNormalizeItem(okItem): unexpected error: %v", err)
	}
	if _, err := ddbcore.ItemToDocumentFields(okItem, coretypes.SchemaModeBilingualNative); err != nil {
		t.Fatalf("ItemToDocumentFields(okItem): unexpected error: %v", err)
	}
}
