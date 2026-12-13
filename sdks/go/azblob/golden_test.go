package azblob

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"cloud.google.com/go/storage"
	"google.golang.org/api/option"
)

type azblobGolden struct {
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

func loadAzblobGolden(t *testing.T) azblobGolden {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	for range 10 {
		cand := filepath.Join(dir, "conformance", "vectors", "tier-a", "azure-blob-storage.golden.json")
		if raw, err := os.ReadFile(cand); err == nil {
			var g azblobGolden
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
	return azblobGolden{}
}

func TestGoldenVectors(t *testing.T) {
	g := loadAzblobGolden(t)
	if g.SchemaVersion != "tier-a.vectors.v1" || g.BridgeID != "azure-blob-storage" {
		t.Fatalf("unexpected header: %+v", g)
	}

	for _, tc := range g.CRC64NvmeAzure {
		raw, err := base64.StdEncoding.DecodeString(tc.InputBase64)
		if err != nil {
			t.Fatalf("%s decode: %v", tc.Name, err)
		}
		if got := CRC64NVMEAzureBase64(raw); got != tc.Expected {
			t.Errorf("crc64NvmeAzure/%s: got %q, want %q", tc.Name, got, tc.Expected)
		}
	}

	for _, tc := range g.MD5Base64 {
		raw, err := base64.StdEncoding.DecodeString(tc.InputBase64)
		if err != nil {
			t.Fatalf("%s decode: %v", tc.Name, err)
		}
		if got := MD5Base64(raw); got != tc.Expected {
			t.Errorf("md5Base64/%s: got %q, want %q", tc.Name, got, tc.Expected)
		}
	}

	native, err := storage.NewClient(context.Background(), option.WithoutAuthentication())
	if err != nil {
		t.Fatal(err)
	}
	defer native.Close()
	client, err := NewClient(native)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range g.PageRangeValidation {
		err := client.ValidatePageRange(tc.Offset, tc.Length)
		if (err != nil) != tc.ExpectError {
			t.Errorf("pageRange/%s: err=%v, expectError=%v", tc.Name, err, tc.ExpectError)
		}
	}
	for _, tc := range g.RangeCRC64Validation {
		err := ValidateRangeCRC64Length(tc.Length)
		if (err != nil) != tc.ExpectError {
			t.Errorf("rangeCrc64/%s: err=%v, expectError=%v", tc.Name, err, tc.ExpectError)
		}
	}
}
