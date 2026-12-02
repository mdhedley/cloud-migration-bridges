package s3adv

import (
	"encoding/base64"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

type s3advGolden struct {
	SchemaVersion string `json:"schemaVersion"`
	BridgeID      string `json:"bridgeId"`
	Checksums     []struct {
		Name              string `json:"name"`
		InputBase64       string `json:"inputBase64"`
		CRC32Base64       string `json:"crc32Base64"`
		CRC32CBase64      string `json:"crc32cBase64"`
		CRC64NvmeS3Base64 string `json:"crc64NvmeS3Base64"`
	} `json:"checksums"`
	StripAwsChunkedEncoding []struct {
		Name     string `json:"name"`
		Input    string `json:"input"`
		Expected string `json:"expected"`
	} `json:"stripAwsChunkedEncoding"`
	DecodeAwsChunked []struct {
		Name             string            `json:"name"`
		Raw              string            `json:"raw"`
		ExpectedBody     string            `json:"expectedBody"`
		ExpectedTrailers map[string]string `json:"expectedTrailers"`
		ExpectError      bool              `json:"expectError"`
	} `json:"decodeAwsChunked"`
}

func loadS3advGolden(t *testing.T) s3advGolden {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	for range 10 {
		cand := filepath.Join(dir, "conformance", "vectors", "tier-a", "aws-s3-advanced.golden.json")
		if raw, err := os.ReadFile(cand); err == nil {
			var g s3advGolden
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
	t.Fatal("aws-s3-advanced.golden.json not found")
	return s3advGolden{}
}

func TestGoldenVectors(t *testing.T) {
	g := loadS3advGolden(t)
	if g.SchemaVersion != "tier-a.vectors.v1" || g.BridgeID != "aws-s3-advanced" {
		t.Fatalf("unexpected header: %+v", g)
	}

	for _, tc := range g.Checksums {
		raw, err := base64.StdEncoding.DecodeString(tc.InputBase64)
		if err != nil {
			t.Fatalf("%s decode: %v", tc.Name, err)
		}
		if got := CRC32Base64(raw); got != tc.CRC32Base64 {
			t.Errorf("%s crc32: got %q, want %q", tc.Name, got, tc.CRC32Base64)
		}
		if got := CRC32CBase64(raw); got != tc.CRC32CBase64 {
			t.Errorf("%s crc32c: got %q, want %q", tc.Name, got, tc.CRC32CBase64)
		}
		if got := CRC64NVMES3Base64(raw); got != tc.CRC64NvmeS3Base64 {
			t.Errorf("%s crc64nvme: got %q, want %q", tc.Name, got, tc.CRC64NvmeS3Base64)
		}
	}

	for _, tc := range g.StripAwsChunkedEncoding {
		if got := StripAWSChunkedEncoding(tc.Input); got != tc.Expected {
			t.Errorf("strip/%s: got %q, want %q", tc.Name, got, tc.Expected)
		}
	}

	for _, tc := range g.DecodeAwsChunked {
		body, trailers, err := DecodeAWSChunked(strings.NewReader(tc.Raw))
		if tc.ExpectError {
			if err == nil {
				t.Errorf("decode/%s: expected error, got body=%q", tc.Name, string(body))
			}
			continue
		}
		if err != nil {
			t.Errorf("decode/%s: unexpected error: %v", tc.Name, err)
			continue
		}
		if string(body) != tc.ExpectedBody {
			t.Errorf("decode/%s body: got %q, want %q", tc.Name, string(body), tc.ExpectedBody)
		}
		if !maps.Equal(trailers, tc.ExpectedTrailers) {
			t.Errorf("decode/%s trailers: got %v, want %v", tc.Name, trailers, tc.ExpectedTrailers)
		}
	}
}
