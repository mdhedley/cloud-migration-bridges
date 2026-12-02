package s3adv

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

type s3advTierAGolden struct {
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

func loadS3advTierAGolden(t *testing.T) s3advTierAGolden {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	for range 10 {
		cand := filepath.Join(dir, "conformance", "vectors", "tier-a", "aws-s3-advanced.golden.json")
		if raw, err := os.ReadFile(cand); err == nil {
			var g s3advTierAGolden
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
	return s3advTierAGolden{}
}

func TestTierAGoldenVectors(t *testing.T) {
	g := loadS3advTierAGolden(t)
	if g.SchemaVersion != "tier-a.vectors.v1" || g.BridgeID != "aws-s3-advanced" {
		t.Fatalf("unexpected header: %+v", g)
	}

	t.Run("checksums", func(t *testing.T) {
		for _, tc := range g.Checksums {
			raw, err := base64.StdEncoding.DecodeString(tc.InputBase64)
			if err != nil {
				t.Fatalf("%s: decode base64: %v", tc.Name, err)
			}
			if got := protocol.ChecksumCRC32Base64(raw); got != tc.CRC32Base64 {
				t.Errorf("%s crc32: got %q, want %q", tc.Name, got, tc.CRC32Base64)
			}
			if got := protocol.ChecksumCRC32CBase64(raw); got != tc.CRC32CBase64 {
				t.Errorf("%s crc32c: got %q, want %q", tc.Name, got, tc.CRC32CBase64)
			}
			if got := protocol.ChecksumCRC64NVMEBase64(raw); got != tc.CRC64NvmeS3Base64 {
				t.Errorf("%s crc64nvme: got %q, want %q", tc.Name, got, tc.CRC64NvmeS3Base64)
			}
		}
	})

	t.Run("stripAwsChunkedEncoding", func(t *testing.T) {
		for _, tc := range g.StripAwsChunkedEncoding {
			if got := protocol.StripAWSChunkedEncoding(tc.Input); got != tc.Expected {
				t.Errorf("%s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
	})

	t.Run("decodeAwsChunked", func(t *testing.T) {
		for _, tc := range g.DecodeAwsChunked {
			dec := protocol.NewAWSChunkedDecoder(strings.NewReader(tc.Raw), protocol.AWSChunkedOptions{
				ExpectedDecodedLength: -1,
				VerifyTrailerChecksum: true,
			})
			body, err := io.ReadAll(dec)
			if tc.ExpectError {
				if err == nil {
					t.Errorf("%s: expected error, got body=%q", tc.Name, string(body))
				}
				continue
			}
			if err != nil {
				t.Errorf("%s: unexpected error: %v", tc.Name, err)
				continue
			}
			if string(body) != tc.ExpectedBody {
				t.Errorf("%s body: got %q, want %q", tc.Name, string(body), tc.ExpectedBody)
			}
			gotTrailers := make(map[string]string)
			for k, vs := range dec.Trailers() {
				if len(vs) > 0 {
					gotTrailers[strings.ToLower(k)] = vs[0]
				}
			}
			if !maps.Equal(gotTrailers, tc.ExpectedTrailers) {
				t.Errorf("%s trailers: got %v, want %v", tc.Name, gotTrailers, tc.ExpectedTrailers)
			}
		}
	})
}
