package azblob

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

type azblobTierAGolden struct {
	SchemaVersion  string `json:"schemaVersion"`
	BridgeID       string `json:"bridgeId"`
	CRC64NvmeAzure []struct {
		Name        string `json:"name"`
		InputBase64 string `json:"inputBase64"`
		Expected    string `json:"expected"`
	} `json:"crc64NvmeAzure"`
	MD5Base64 []struct {
		Name        string `json:"name"`
		InputBase64 string `json:"inputBase64"`
		Expected    string `json:"expected"`
	} `json:"md5Base64"`
	PageRangeValidation []struct {
		Name        string `json:"name"`
		Offset      int64  `json:"offset"`
		Length      int64  `json:"length"`
		ExpectError bool   `json:"expectError"`
	} `json:"pageRangeValidation"`
	RangeCRC64Validation []struct {
		Name        string `json:"name"`
		Length      int64  `json:"length"`
		ExpectError bool   `json:"expectError"`
	} `json:"rangeCrc64Validation"`
}

func loadAzblobTierAGolden(t *testing.T) azblobTierAGolden {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	for range 10 {
		cand := filepath.Join(dir, "conformance", "vectors", "tier-a", "azure-blob-storage.golden.json")
		if raw, err := os.ReadFile(cand); err == nil {
			var g azblobTierAGolden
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
	t.Fatal("azure-blob-storage.golden.json not found")
	return azblobTierAGolden{}
}

func TestTierAGoldenVectors(t *testing.T) {
	g := loadAzblobTierAGolden(t)
	if g.SchemaVersion != "tier-a.vectors.v1" || g.BridgeID != "azure-blob-storage" {
		t.Fatalf("unexpected header: %+v", g)
	}

	t.Run("crc64NvmeAzure", func(t *testing.T) {
		for _, tc := range g.CRC64NvmeAzure {
			raw, err := base64.StdEncoding.DecodeString(tc.InputBase64)
			if err != nil {
				t.Fatalf("%s: decode base64: %v", tc.Name, err)
			}
			if got := protocol.ChecksumAzureCRC64Base64(raw); got != tc.Expected {
				t.Errorf("%s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
	})

	t.Run("md5Base64", func(t *testing.T) {
		for _, tc := range g.MD5Base64 {
			raw, err := base64.StdEncoding.DecodeString(tc.InputBase64)
			if err != nil {
				t.Fatalf("%s: decode base64: %v", tc.Name, err)
			}
			if got := protocol.ChecksumMD5Base64(raw); got != tc.Expected {
				t.Errorf("%s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
	})

	t.Run("pageRangeValidation", func(t *testing.T) {
		for _, tc := range g.PageRangeValidation {
			hdr := fmt.Sprintf("bytes=%d-%d", tc.Offset, tc.Offset+tc.Length-1)
			start, end, ok := parseAzureByteRange(hdr)
			valid := ok && tc.Offset >= 0 && tc.Length > 0 && end >= start && start%512 == 0 && (end+1)%512 == 0
			if tc.ExpectError && valid {
				t.Errorf("%s: expected invalid page range for offset=%d length=%d", tc.Name, tc.Offset, tc.Length)
			}
			if !tc.ExpectError && !valid {
				t.Errorf("%s: expected valid page range for offset=%d length=%d (start=%d end=%d ok=%v)", tc.Name, tc.Offset, tc.Length, start, end, ok)
			}
		}
	})

	t.Run("rangeCrc64Validation", func(t *testing.T) {
		for _, tc := range g.RangeCRC64Validation {
			err := ValidateRangeCRC64Length(tc.Length)
			if (err != nil) != tc.ExpectError {
				t.Errorf("%s: ValidateRangeCRC64Length(%d) err=%v, expectError=%v", tc.Name, tc.Length, err, tc.ExpectError)
			}
		}
	})
}
