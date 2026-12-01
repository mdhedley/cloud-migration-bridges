package azcosmos_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/sdks/go/azcosmos"
)

type queryGoldenFile struct {
	SchemaVersion string              `json:"schemaVersion"`
	DSL           string              `json:"dsl"`
	Vectors       []queryGoldenVector `json:"vectors"`
}

type queryGoldenVector struct {
	ID                 string         `json:"id"`
	DSL                string         `json:"dsl"`
	SubMode            string         `json:"subMode"`
	StrictModeExpected bool           `json:"strictModeExpected"`
	Input              cosmosSQLInput `json:"input"`
	Expected           cosmosExpected `json:"expected"`
}

type cosmosSQLInput struct {
	Query        string         `json:"query"`
	Parameters   []sqlParamItem `json:"parameters"`
	PartitionKey any            `json:"partitionKey"`
}

type sqlParamItem struct {
	Name  string `json:"name"`
	Value any    `json:"value"`
}

type cosmosExpected struct {
	Status     int      `json:"status"`
	MatchedIDs []string `json:"matchedIds"`
	Items      []any    `json:"items"`
}

type tortureSeedFile struct {
	Records []map[string]any `json:"records"`
}

func isTierASupportedCosmosSQL(q string) bool {
	upper := strings.ToUpper(q)
	// Exclude Stage 1-only extensions not part of Stage 2 Tier-A SQL subset
	for _, ext := range []string{
		"DISTINCT",
		"GROUP BY",
		"COUNT(",
		"MAX(",
		"MIN(",
		"SUM(",
		"FAMILIES.",
		"REGEXMATCH",
		"IIF(",
		"DATETIME",
		"ST_DISTANCE",
		"UDF.",
		"OVER ",
		"EXISTS(",
		"ARRAY(SELECT",
		"FROM R",
		"{",
	} {
		if strings.Contains(upper, ext) {
			return false
		}
	}
	return true
}

func stripSystemUnderscoreFields(v any) any {
	switch tv := v.(type) {
	case []any:
		out := make([]any, len(tv))
		for i, el := range tv {
			if m, ok := el.(map[string]any); ok {
				cleaned := make(map[string]any, len(m))
				for k, val := range m {
					if strings.HasPrefix(k, "_") {
						continue
					}
					cleaned[k] = val
				}
				out[i] = cleaned
			} else {
				out[i] = el
			}
		}
		return out
	default:
		return v
	}
}

func queryHasDistinguishingOrderBy(ctx context.Context, container *azcosmos.ContainerClient, query string) bool {
	upper := strings.ToUpper(query)
	idx := strings.Index(upper, "ORDER BY")
	if idx < 0 {
		return false
	}
	rest := strings.TrimSpace(query[idx+len("ORDER BY"):])
	upperRest := strings.ToUpper(rest)
	if offIdx := strings.Index(upperRest, "OFFSET"); offIdx >= 0 {
		rest = strings.TrimSpace(rest[:offIdx])
	}
	for _, term := range strings.Split(rest, ",") {
		expr := strings.TrimSpace(term)
		upTerm := strings.ToUpper(expr)
		if strings.HasSuffix(upTerm, " DESC") {
			expr = strings.TrimSpace(expr[:len(expr)-5])
		} else if strings.HasSuffix(upTerm, " ASC") {
			expr = strings.TrimSpace(expr[:len(expr)-4])
		}
		if expr == "" {
			continue
		}
		rows, err := container.QueryItems(ctx, "SELECT ("+expr+") AS v FROM c", nil, nil)
		if err != nil {
			return true
		}
		seen := make(map[string]struct{})
		for _, r := range rows {
			seen[stringify(r)] = struct{}{}
			if len(seen) > 1 {
				return true
			}
		}
	}
	return false
}

func decodePreservingInt64(v any) any {
	switch tv := v.(type) {
	case json.Number:
		if iv, err := strconv.ParseInt(tv.String(), 10, 64); err == nil {
			return iv
		}
		if fv, err := tv.Float64(); err == nil {
			return fv
		}
		return tv.String()
	case map[string]any:
		out := make(map[string]any, len(tv))
		for k, val := range tv {
			out[k] = decodePreservingInt64(val)
		}
		return out
	case []any:
		out := make([]any, len(tv))
		for i, val := range tv {
			out[i] = decodePreservingInt64(val)
		}
		return out
	default:
		return v
	}
}

func normalizeJSONValue(v any) any {
	raw, _ := json.Marshal(v)
	var out any
	_ = json.Unmarshal(raw, &out)
	return out
}

func TestCosmosSQLOracleParity(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	goldenPath := filepath.Join(root, "conformance", "vectors", "queries", "cosmos-sql.golden.json")
	rawGolden, err := os.ReadFile(goldenPath)
	if os.IsNotExist(err) {
		t.Skipf("cosmos-sql.golden.json not recorded yet: %v", err)
	}
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	var gf queryGoldenFile
	if err := json.Unmarshal(rawGolden, &gf); err != nil {
		t.Fatalf("parse golden: %v", err)
	}

	seedPath := filepath.Join(root, "conformance", "queries", "datasets", "torture-seed.v1.json")
	rawSeed, err := os.ReadFile(seedPath)
	if err != nil {
		t.Fatalf("read seed: %v", err)
	}
	var sf tortureSeedFile
	dec := json.NewDecoder(bytes.NewReader(rawSeed))
	dec.UseNumber()
	if err := dec.Decode(&sf); err != nil {
		t.Fatalf("parse seed: %v", err)
	}
	for i := range sf.Records {
		sf.Records[i] = decodePreservingInt64(sf.Records[i]).(map[string]any)
	}

	backend := newMemBackend()
	client, err := azcosmos.NewClient(context.Background(), azcosmos.ClientOptions{
		ProjectID: "parity-test",
		Backend:   backend,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = client.Close() }()

	container := client.Database("conformance").Container("torture")
	ctx := context.Background()
	for _, rec := range sf.Records {
		doc := make(map[string]any, len(rec))
		for k, v := range rec {
			if k == "numDec" {
				continue
			}
			doc[k] = v
		}
		if _, err := container.CreateItem(ctx, rec["pk"], doc); err != nil {
			t.Fatalf("CreateItem(%v): %v", rec["id"], err)
		}
	}

	tested := 0
	for _, vec := range gf.Vectors {
		if !isTierASupportedCosmosSQL(vec.Input.Query) {
			continue
		}
		// Skip strict-mode/bad-syntax vectors tested separately or verify 400 error parity
		params := map[string]any{}
		for _, p := range vec.Input.Parameters {
			params[p.Name] = p.Value
		}

		res, qerr := container.QueryItems(ctx, vec.Input.Query, params, vec.Input.PartitionKey)
		tested++
		if vec.Expected.Status >= 400 {
			if qerr == nil {
				t.Errorf("[%s] query %q expected error status %d, got nil error (res=%v)", vec.ID, vec.Input.Query, vec.Expected.Status, res)
			}
			continue
		}
		if qerr != nil {
			t.Errorf("[%s] query %q unexpected error: %v", vec.ID, vec.Input.Query, qerr)
			continue
		}

		gotNorm := stripSystemUnderscoreFields(normalizeJSONValue(res))
		if gotNorm == nil {
			gotNorm = []any{}
		}
		wantNorm := stripSystemUnderscoreFields(normalizeJSONValue(vec.Expected.Items))
		if wantNorm == nil {
			wantNorm = []any{}
		}
		if !queryHasDistinguishingOrderBy(ctx, container, vec.Input.Query) {
			if gs, ok := gotNorm.([]any); ok {
				if ws, ok2 := wantNorm.([]any); ok2 {
					sort.Slice(gs, func(i, j int) bool { return strings.Compare(stringify(gs[i]), stringify(gs[j])) < 0 })
					sort.Slice(ws, func(i, j int) bool { return strings.Compare(stringify(ws[i]), stringify(ws[j])) < 0 })
				}
			}
		}
		if !reflect.DeepEqual(gotNorm, wantNorm) {
			t.Errorf("[%s] query %q (pk=%v):\n  got:  %v\n  want: %v", vec.ID, vec.Input.Query, vec.Input.PartitionKey, gotNorm, wantNorm)
		}
	}
	if tested < 100 {
		t.Fatalf("expected >= 100 Tier-A parity vectors tested, got %d", tested)
	}
	t.Logf("Verified %d Cosmos SQL oracle parity vectors in Go azcosmos", tested)
}

func stringify(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}
