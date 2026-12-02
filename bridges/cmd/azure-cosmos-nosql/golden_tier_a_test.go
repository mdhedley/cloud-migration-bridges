package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/cosmos"
)

type cosmosCmdTierAGolden struct {
	SchemaVersion  string `json:"schemaVersion"`
	BridgeID       string `json:"bridgeId"`
	DocKeyEncoding []struct {
		Name                string `json:"name"`
		PartitionKey        string `json:"partitionKey"`
		ItemID              string `json:"itemId"`
		ExpectedCosmosDocID string `json:"expectedCosmosDocId"`
	} `json:"docKeyEncoding"`
	ETag struct {
		RoundTrip []struct {
			Name         string `json:"name"`
			TsNs         int64  `json:"tsNs"`
			ExpectedEtag string `json:"expectedEtag"`
			WeakEtag     string `json:"weakEtag"`
		} `json:"roundTrip"`
		Invalid []struct {
			Name        string `json:"name"`
			Input       string `json:"input"`
			ExpectError bool   `json:"expectError"`
		} `json:"invalid"`
	} `json:"etag"`
}

func loadCosmosCmdTierAGolden(t *testing.T) cosmosCmdTierAGolden {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	for range 10 {
		cand := filepath.Join(dir, "conformance", "vectors", "tier-a", "azure-cosmos-nosql.golden.json")
		if raw, err := os.ReadFile(cand); err == nil {
			var g cosmosCmdTierAGolden
			if err := json.Unmarshal(raw, &g); err != nil {
				t.Fatalf("unmarshal %s: %v", cand, err)
			}
			return g
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	t.Fatal("azure-cosmos-nosql.golden.json not found")
	return cosmosCmdTierAGolden{}
}

func TestTierAGoldenVectorsViaStage1Cosmos(t *testing.T) {
	g := loadCosmosCmdTierAGolden(t)
	if g.SchemaVersion != "tier-a.vectors.v1" || g.BridgeID != "azure-cosmos-nosql" {
		t.Fatalf("unexpected header: %+v", g)
	}
	for _, tc := range g.DocKeyEncoding {
		if got := cosmos.CosmosDocID(tc.PartitionKey, tc.ItemID); got != tc.ExpectedCosmosDocID {
			t.Errorf("%s CosmosDocID: got %q, want %q", tc.Name, got, tc.ExpectedCosmosDocID)
		}
	}
	for _, tc := range g.ETag.RoundTrip {
		if got := cosmos.FormatCosmosETag(time.Unix(0, tc.TsNs).UTC()); got != tc.ExpectedEtag {
			t.Errorf("%s FormatCosmosETag: got %q, want %q", tc.Name, got, tc.ExpectedEtag)
		}
		if parsed, err := cosmos.ParseCosmosETag(tc.WeakEtag); err != nil || parsed.UnixNano() != tc.TsNs {
			t.Errorf("%s ParseCosmosETag(weak): got (%v, %v), want %d", tc.Name, parsed, err, tc.TsNs)
		}
	}
	for _, inv := range g.ETag.Invalid {
		if _, err := cosmos.ParseCosmosETag(inv.Input); (err != nil) != inv.ExpectError {
			t.Errorf("%s: err=%v, expectError=%v", inv.Name, err, inv.ExpectError)
		}
	}
}
