package secretskms

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cache"
)

type cacheCoherenceStep struct {
	Op            string `json:"op"`
	SaveAs        string `json:"saveAs"`
	GenRef        string `json:"genRef"`
	Principal     string `json:"principal"`
	Variant       string `json:"variant"`
	Value         string `json:"value"`
	ExpectStored  bool   `json:"expectStored"`
	ExpectHit     bool   `json:"expectHit"`
	ExpectedValue string `json:"expectedValue"`
	Expected      int    `json:"expected"`
}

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
	CacheCoherence []struct {
		Name      string               `json:"name"`
		Namespace string               `json:"namespace"`
		Resource  string               `json:"resource"`
		Steps     []cacheCoherenceStep `json:"steps"`
	} `json:"cacheCoherence"`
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
	JSONObjectPayloadValidation []struct {
		Name        string `json:"name"`
		Raw         string `json:"raw"`
		ExpectError bool   `json:"expectError"`
	} `json:"jsonObjectPayloadValidation"`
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

	t.Run("cacheCoherence", func(t *testing.T) {
		ctx := context.Background()
		for _, tc := range g.CacheCoherence {
			h, err := NewHandler(HandlerOptions{Backend: NewBackend(ctx, "", false)})
			if err != nil {
				t.Fatalf("%s: NewHandler: %v", tc.Name, err)
			}
			gens := make(map[string]uint64)
			for idx, step := range tc.Steps {
				switch step.Op {
				case "snapshotGen":
					gens[step.SaveAs] = h.resourceGeneration(tc.Namespace, tc.Resource)
				case "setIfGen":
					got := h.storeIfGeneration(cache.Key{
						Principal: step.Principal,
						Namespace: tc.Namespace,
						Resource:  tc.Resource,
						Alias:     step.Variant,
					}, []byte(step.Value), gens[step.GenRef])
					if got != step.ExpectStored {
						t.Fatalf("%s step %d setIfGen: got %v, want %v", tc.Name, idx, got, step.ExpectStored)
					}
				case "get":
					val, hit, gerr := h.getCached(ctx, cache.Key{
						Principal: step.Principal,
						Namespace: tc.Namespace,
						Resource:  tc.Resource,
						Alias:     step.Variant,
					})
					if gerr != nil {
						t.Fatalf("%s step %d get err: %v", tc.Name, idx, gerr)
					}
					if hit != step.ExpectHit {
						t.Fatalf("%s step %d get hit=%v, want %v", tc.Name, idx, hit, step.ExpectHit)
					}
					if hit && string(val) != step.ExpectedValue {
						t.Fatalf("%s step %d get val=%q, want %q", tc.Name, idx, string(val), step.ExpectedValue)
					}
				case "invalidate":
					h.invalidateResource(tc.Namespace, tc.Resource)
				case "assertTrackedCount":
					if got := h.trackedKeyCount(tc.Namespace, tc.Resource); got != step.Expected {
						t.Fatalf("%s step %d trackedKeyCount=%d, want %d", tc.Name, idx, got, step.Expected)
					}
				case "assertGen":
					if got := h.resourceGeneration(tc.Namespace, tc.Resource); int(got) != step.Expected {
						t.Fatalf("%s step %d gen=%d, want %d", tc.Name, idx, got, step.Expected)
					}
				default:
					t.Fatalf("%s step %d: unknown op %q", tc.Name, idx, step.Op)
				}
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

	t.Run("jsonObjectPayloadValidation", func(t *testing.T) {
		for _, tc := range g.JSONObjectPayloadValidation {
			_, err := ParseJSONObjectPayload([]byte(tc.Raw))
			if (err != nil) != tc.ExpectError {
				t.Errorf("%s: ParseJSONObjectPayload(%q) err=%v, expectError=%v", tc.Name, tc.Raw, err, tc.ExpectError)
			}
		}
	})
}
