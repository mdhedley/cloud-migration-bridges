package azcosmos_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/sdks/go/azcosmos"
)

type cosmosGolden struct {
	SchemaVersion  string `json:"schemaVersion"`
	BridgeID       string `json:"bridgeId"`
	DocKeyEncoding []struct {
		Name                string `json:"name"`
		PartitionKey        string `json:"partitionKey"`
		ItemID              string `json:"itemId"`
		ExpectedCosmosDocID string `json:"expectedCosmosDocId"`
		PKIsPlainSafe       bool   `json:"pkIsPlainSafe"`
		PKDocKey            string `json:"pkDocKey"`
		PKOrderedKey        string `json:"pkOrderedKey"`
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
	DeterministicRid []struct {
		Name           string `json:"name"`
		DatabaseID     string `json:"databaseId"`
		ContainerID    string `json:"containerId"`
		DocID          string `json:"docId"`
		ExpectedStage1 string `json:"expectedStage1Rid"`
	} `json:"deterministicRid"`
	DeterministicRidHierarchy []struct {
		Name        string   `json:"name"`
		Parts       []string `json:"parts"`
		ExpectedRid string   `json:"expectedRid"`
	} `json:"deterministicRidHierarchy"`
}

func loadCosmosGolden(t *testing.T) cosmosGolden {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	for range 10 {
		cand := filepath.Join(dir, "conformance", "vectors", "tier-a", "azure-cosmos-nosql.golden.json")
		if raw, err := os.ReadFile(cand); err == nil {
			var g cosmosGolden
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
	return cosmosGolden{}
}

func TestGoldenVectors(t *testing.T) {
	g := loadCosmosGolden(t)
	if g.SchemaVersion != "tier-a.vectors.v1" || g.BridgeID != "azure-cosmos-nosql" {
		t.Fatalf("unexpected header: %+v", g)
	}

	for _, tc := range g.DocKeyEncoding {
		if got := azcosmos.IsPlainSafeKey(tc.PartitionKey); got != tc.PKIsPlainSafe {
			t.Errorf("%s IsPlainSafeKey: got %v, want %v", tc.Name, got, tc.PKIsPlainSafe)
		}
		if got := azcosmos.EncodeDocKeyComponent(tc.PartitionKey); got != tc.PKDocKey {
			t.Errorf("%s EncodeDocKeyComponent: got %q, want %q", tc.Name, got, tc.PKDocKey)
		}
		if got := azcosmos.EncodeOrderedStringKey(tc.PartitionKey); got != tc.PKOrderedKey {
			t.Errorf("%s EncodeOrderedStringKey: got %q, want %q", tc.Name, got, tc.PKOrderedKey)
		}
		if got := azcosmos.CosmosDocID(tc.PartitionKey, tc.ItemID); got != tc.ExpectedCosmosDocID {
			t.Errorf("%s CosmosDocID: got %q, want %q", tc.Name, got, tc.ExpectedCosmosDocID)
		}
	}

	for _, tc := range g.ETag.RoundTrip {
		if got := azcosmos.FormatCosmosETag(tc.TsNs); got != tc.ExpectedEtag {
			t.Errorf("%s FormatCosmosETag: got %q, want %q", tc.Name, got, tc.ExpectedEtag)
		}
		if got, err := azcosmos.ParseCosmosETag(tc.ExpectedEtag); err != nil || got != tc.TsNs {
			t.Errorf("%s ParseCosmosETag: got (%d, %v), want %d", tc.Name, got, err, tc.TsNs)
		}
		if got, err := azcosmos.ParseCosmosETag(tc.WeakEtag); err != nil || got != tc.TsNs {
			t.Errorf("%s ParseCosmosETag(weak): got (%d, %v), want %d", tc.Name, got, err, tc.TsNs)
		}
	}

	for _, inv := range g.ETag.Invalid {
		if _, err := azcosmos.ParseCosmosETag(inv.Input); (err != nil) != inv.ExpectError {
			t.Errorf("%s: err=%v, expectError=%v", inv.Name, err, inv.ExpectError)
		}
	}

	for _, tc := range g.DeterministicRid {
		item, err := azcosmos.DocumentFieldsToCosmosItem(
			map[string]any{"id": tc.DocID},
			tc.DatabaseID,
			tc.ContainerID,
			tc.DocID,
			1700000000123456789,
		)
		if err != nil {
			t.Fatalf("%s DocumentFieldsToCosmosItem: %v", tc.Name, err)
		}
		if item["_rid"] != tc.ExpectedStage1 {
			t.Errorf("%s _rid: got %v, want %q", tc.Name, item["_rid"], tc.ExpectedStage1)
		}
	}

	for _, tc := range g.DeterministicRidHierarchy {
		if got := azcosmos.DeterministicRID(tc.Parts...); got != tc.ExpectedRid {
			t.Errorf("%s DeterministicRID(%v): got %q, want %q", tc.Name, tc.Parts, got, tc.ExpectedRid)
		}
	}
}
