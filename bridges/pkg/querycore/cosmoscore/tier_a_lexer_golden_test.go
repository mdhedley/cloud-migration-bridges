package cosmoscore

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

type cosmosSQLLexerGolden struct {
	SQLLexerInvalid []struct {
		Name        string `json:"name"`
		Query       string `json:"query"`
		ExpectError bool   `json:"expectError"`
	} `json:"sqlLexerInvalid"`
}

func TestTierAGoldenSQLLexerInvalidVectors(t *testing.T) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	var raw []byte
	dir := filepath.Dir(file)
	for range 10 {
		cand := filepath.Join(dir, "conformance", "vectors", "tier-a", "azure-cosmos-nosql.golden.json")
		if data, err := os.ReadFile(cand); err == nil {
			raw = data
			break
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	if len(raw) == 0 {
		t.Fatal("azure-cosmos-nosql.golden.json not found")
	}
	var g cosmosSQLLexerGolden
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatalf("unmarshal azure-cosmos-nosql.golden.json: %v", err)
	}
	if len(g.SQLLexerInvalid) == 0 {
		t.Fatal("expected non-empty sqlLexerInvalid vectors")
	}
	for _, tc := range g.SQLLexerInvalid {
		_, err := ParseCosmosSQLRaw(tc.Query)
		if (err != nil) != tc.ExpectError {
			t.Errorf("%s (%q): err=%v, expectError=%v", tc.Name, tc.Query, err, tc.ExpectError)
		}
	}
}
