package cosmoscore

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

type cosmosTierAGolden struct {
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
		Name            string `json:"name"`
		DatabaseID      string `json:"databaseId"`
		ContainerID     string `json:"containerId"`
		DocID           string `json:"docId"`
		ExpectedStage1  string `json:"expectedStage1Rid"`
		ExpectedStage2  string `json:"expectedStage2Rid"`
	} `json:"deterministicRid"`
	DeterministicRidHierarchy []struct {
		Name        string   `json:"name"`
		Parts       []string `json:"parts"`
		ExpectedRid string   `json:"expectedRid"`
	} `json:"deterministicRidHierarchy"`
}

func loadCosmosTierAGolden(t *testing.T) cosmosTierAGolden {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	for range 10 {
		cand := filepath.Join(dir, "conformance", "vectors", "tier-a", "azure-cosmos-nosql.golden.json")
		if raw, err := os.ReadFile(cand); err == nil {
			var g cosmosTierAGolden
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
	return cosmosTierAGolden{}
}

func TestTierAGoldenVectors(t *testing.T) {
	g := loadCosmosTierAGolden(t)
	if g.SchemaVersion != "tier-a.vectors.v1" || g.BridgeID != "azure-cosmos-nosql" {
		t.Fatalf("unexpected header: %+v", g)
	}

	t.Run("docKeyEncoding", func(t *testing.T) {
		for _, tc := range g.DocKeyEncoding {
			if got := coretypes.IsPlainSafeKey(tc.PartitionKey); got != tc.PKIsPlainSafe {
				t.Errorf("%s IsPlainSafeKey: got %v, want %v", tc.Name, got, tc.PKIsPlainSafe)
			}
			if got := coretypes.EncodeDocKeyComponent(tc.PartitionKey); got != tc.PKDocKey {
				t.Errorf("%s EncodeDocKeyComponent: got %q, want %q", tc.Name, got, tc.PKDocKey)
			}
			if got := coretypes.EncodeOrderedStringKey(tc.PartitionKey); got != tc.PKOrderedKey {
				t.Errorf("%s EncodeOrderedStringKey: got %q, want %q", tc.Name, got, tc.PKOrderedKey)
			}
			if got := CosmosDocID(tc.PartitionKey, tc.ItemID); got != tc.ExpectedCosmosDocID {
				t.Errorf("%s CosmosDocID: got %q, want %q", tc.Name, got, tc.ExpectedCosmosDocID)
			}
		}
	})

	t.Run("etag", func(t *testing.T) {
		for _, tc := range g.ETag.RoundTrip {
			got := FormatCosmosETag(time.Unix(0, tc.TsNs).UTC())
			if got != tc.ExpectedEtag {
				t.Errorf("%s FormatCosmosETag: got %q, want %q", tc.Name, got, tc.ExpectedEtag)
			}
			parsed, qerr := ParseCosmosETag(tc.ExpectedEtag)
			if qerr != nil || parsed.UnixNano() != tc.TsNs {
				t.Errorf("%s ParseCosmosETag: got (%v, %v), want %d", tc.Name, parsed, qerr, tc.TsNs)
			}
			weakParsed, qerr := ParseCosmosETag(tc.WeakEtag)
			if qerr != nil || weakParsed.UnixNano() != tc.TsNs {
				t.Errorf("%s ParseCosmosETag(weak): got (%v, %v), want %d", tc.Name, weakParsed, qerr, tc.TsNs)
			}
		}
		for _, inv := range g.ETag.Invalid {
			if _, qerr := ParseCosmosETag(inv.Input); (qerr != nil) != inv.ExpectError {
				t.Errorf("%s: qerr=%v, expectError=%v", inv.Name, qerr, inv.ExpectError)
			}
		}
	})

	t.Run("deterministicRid", func(t *testing.T) {
		for _, tc := range g.DeterministicRid {
			got := DeterministicRID("doc", tc.DatabaseID, tc.ContainerID, tc.DocID)
			if got != tc.ExpectedStage1 {
				t.Errorf("%s DeterministicRID: got %q, want %q", tc.Name, got, tc.ExpectedStage1)
			}
		}
		for _, tc := range g.DeterministicRidHierarchy {
			if got := DeterministicRID(tc.Parts...); got != tc.ExpectedRid {
				t.Errorf("%s DeterministicRID(%v): got %q, want %q", tc.Name, tc.Parts, got, tc.ExpectedRid)
			}
		}
	})
}
