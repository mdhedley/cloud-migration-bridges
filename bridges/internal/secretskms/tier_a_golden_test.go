package secretskms

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

type secretskmsTierAGolden struct {
	SchemaVersion       string `json:"schemaVersion"`
	BridgeID            string `json:"bridgeId"`
	NormalizeSecretName []struct {
		Name            string `json:"name"`
		Raw             string `json:"raw"`
		ExpectedAwsName string `json:"expectedAwsName"`
		ExpectedGcpId   string `json:"expectedGcpId"`
	} `json:"normalizeSecretName"`
	CanonicalAad []struct {
		Name     string            `json:"name"`
		Context  map[string]string `json:"context"`
		Expected string            `json:"expected"`
	} `json:"canonicalAad"`
	GkmsEnvelope struct {
		Valid []struct {
			Name               string `json:"name"`
			KeyName            string `json:"keyName"`
			CiphertextBase64   string `json:"ciphertextBase64"`
			ExpectedBlobBase64 string `json:"expectedBlobBase64"`
		} `json:"valid"`
		Invalid []struct {
			Name        string `json:"name"`
			BlobBase64  string `json:"blobBase64"`
			ExpectError bool   `json:"expectError"`
		} `json:"invalid"`
	} `json:"gkmsEnvelope"`
	DeleteSecretRecoveryWindow []struct {
		Name                 string `json:"name"`
		ForceDelete          bool   `json:"forceDelete"`
		RecoveryWindowInDays *int   `json:"recoveryWindowInDays"`
		ExpectedDays         int    `json:"expectedDays"`
		ExpectError          bool   `json:"expectError"`
	} `json:"deleteSecretRecoveryWindow"`
	SecretVersionResolution []struct {
		Name            string   `json:"name"`
		VersionID       string   `json:"versionId"`
		VersionStage    string   `json:"versionStage"`
		EnabledVersions []string `json:"enabledVersions"`
		ExpectedVersion string   `json:"expectedVersion"`
		ExpectError     bool     `json:"expectError"`
	} `json:"secretVersionResolution"`
}

func loadSecretskmsTierAGolden(t *testing.T) secretskmsTierAGolden {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	for range 10 {
		cand := filepath.Join(dir, "conformance", "vectors", "tier-a", "secrets-config-kms.golden.json")
		if raw, err := os.ReadFile(cand); err == nil {
			var g secretskmsTierAGolden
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
	t.Fatal("secrets-config-kms.golden.json not found")
	return secretskmsTierAGolden{}
}

func TestTierAGoldenVectors(t *testing.T) {
	g := loadSecretskmsTierAGolden(t)
	if g.SchemaVersion != "tier-a.vectors.v1" || g.BridgeID != "secrets-config-kms" {
		t.Fatalf("unexpected header: %+v", g)
	}

	t.Run("normalizeSecretName", func(t *testing.T) {
		for _, tc := range g.NormalizeSecretName {
			awsName, gcpID := NormalizeSecretName(tc.Raw)
			if awsName != tc.ExpectedAwsName || gcpID != tc.ExpectedGcpId {
				t.Errorf("%s: got (%q, %q), want (%q, %q)", tc.Name, awsName, gcpID, tc.ExpectedAwsName, tc.ExpectedGcpId)
			}
		}
	})

	t.Run("canonicalAad", func(t *testing.T) {
		for _, tc := range g.CanonicalAad {
			aad, err := CanonicalJCS(tc.Context)
			if err != nil {
				t.Fatalf("%s: CanonicalJCS error: %v", tc.Name, err)
			}
			if string(aad) != tc.Expected {
				t.Errorf("%s: got %q, want %q", tc.Name, string(aad), tc.Expected)
			}
		}
	})

	t.Run("gkmsEnvelope", func(t *testing.T) {
		for _, tc := range g.GkmsEnvelope.Valid {
			ct, err := base64.StdEncoding.DecodeString(tc.CiphertextBase64)
			if err != nil {
				t.Fatalf("%s: decode ct: %v", tc.Name, err)
			}
			wrapped := WrapGKMS(tc.KeyName, ct)
			if gotB64 := base64.StdEncoding.EncodeToString(wrapped); gotB64 != tc.ExpectedBlobBase64 {
				t.Errorf("%s wrap: got %q, want %q", tc.Name, gotB64, tc.ExpectedBlobBase64)
			}
			gotKey, gotCT, err := UnwrapGKMS(wrapped)
			if err != nil {
				t.Errorf("%s unwrap: %v", tc.Name, err)
				continue
			}
			if gotKey != tc.KeyName || !bytes.Equal(gotCT, ct) {
				t.Errorf("%s unwrap mismatch: got (%q, %x)", tc.Name, gotKey, gotCT)
			}
		}
		for _, tc := range g.GkmsEnvelope.Invalid {
			blob, err := base64.StdEncoding.DecodeString(tc.BlobBase64)
			if err != nil {
				t.Fatalf("%s: decode blob: %v", tc.Name, err)
			}
			if _, _, err := UnwrapGKMS(blob); (err != nil) != tc.ExpectError {
				t.Errorf("%s: err=%v, expectError=%v", tc.Name, err, tc.ExpectError)
			}
		}
	})

	t.Run("deleteSecretRecoveryWindow", func(t *testing.T) {
		for _, tc := range g.DeleteSecretRecoveryWindow {
			got, err := ValidateDeleteSecretWindow(tc.ForceDelete, tc.RecoveryWindowInDays)
			if tc.ExpectError {
				if err == nil {
					t.Errorf("%s: expected error, got %d", tc.Name, got)
				}
				continue
			}
			if err != nil {
				t.Errorf("%s: unexpected error: %v", tc.Name, err)
				continue
			}
			if got != tc.ExpectedDays {
				t.Errorf("%s: got %d, want %d", tc.Name, got, tc.ExpectedDays)
			}
		}
	})

	t.Run("secretVersionResolution", func(t *testing.T) {
		for _, tc := range g.SecretVersionResolution {
			got, err := ResolveSecretVersionRef(tc.VersionID, tc.VersionStage, tc.EnabledVersions)
			if tc.ExpectError {
				if err == nil {
					t.Errorf("%s: expected error, got %q", tc.Name, got)
				}
				continue
			}
			if err != nil {
				t.Errorf("%s: unexpected error: %v", tc.Name, err)
				continue
			}
			if got != tc.ExpectedVersion {
				t.Errorf("%s: got %q, want %q", tc.Name, got, tc.ExpectedVersion)
			}
		}
	})
}
