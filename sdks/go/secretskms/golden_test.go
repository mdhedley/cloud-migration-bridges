package secretskms

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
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

type secretskmsGolden struct {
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

func loadSecretskmsGolden(t *testing.T) secretskmsGolden {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	for range 10 {
		cand := filepath.Join(dir, "conformance", "vectors", "tier-a", "secrets-config-kms.golden.json")
		if raw, err := os.ReadFile(cand); err == nil {
			var g secretskmsGolden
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
	return secretskmsGolden{}
}

func TestGoldenVectors(t *testing.T) {
	g := loadSecretskmsGolden(t)
	if g.SchemaVersion != "tier-a.vectors.v1" || g.BridgeID != "secrets-config-kms" {
		t.Fatalf("unexpected header: %+v", g)
	}

	for _, tc := range g.NormalizeSecretName {
		awsName, gcpID := NormalizeSecretName(tc.Raw)
		if awsName != tc.ExpectedAwsName || gcpID != tc.ExpectedGcpId {
			t.Errorf("normalize/%s: got (%q, %q), want (%q, %q)", tc.Name, awsName, gcpID, tc.ExpectedAwsName, tc.ExpectedGcpId)
		}
	}

	for _, tc := range g.CanonicalAad {
		aad, err := CanonicalAAD(tc.Context)
		if err != nil {
			t.Fatalf("canonicalAad/%s: %v", tc.Name, err)
		}
		if string(aad) != tc.Expected {
			t.Errorf("canonicalAad/%s: got %q, want %q", tc.Name, string(aad), tc.Expected)
		}
	}

	for _, tc := range g.GkmsEnvelope.Valid {
		ct, err := base64.StdEncoding.DecodeString(tc.CiphertextBase64)
		if err != nil {
			t.Fatalf("%s decode ct: %v", tc.Name, err)
		}
		wrapped := WrapGKMS(tc.KeyName, ct)
		if gotB64 := base64.StdEncoding.EncodeToString(wrapped); gotB64 != tc.ExpectedBlobBase64 {
			t.Errorf("wrap/%s: got %q, want %q", tc.Name, gotB64, tc.ExpectedBlobBase64)
		}
		gotKey, gotCT, err := UnwrapGKMS(wrapped)
		if err != nil || gotKey != tc.KeyName || !bytes.Equal(gotCT, ct) {
			t.Errorf("unwrap/%s: got (%q, %x, %v)", tc.Name, gotKey, gotCT, err)
		}
	}

	for _, tc := range g.GkmsEnvelope.Invalid {
		blob, err := base64.StdEncoding.DecodeString(tc.BlobBase64)
		if err != nil {
			t.Fatalf("%s decode blob: %v", tc.Name, err)
		}
		if _, _, err := UnwrapGKMS(blob); (err != nil) != tc.ExpectError {
			t.Errorf("invalid/%s: err=%v, expectError=%v", tc.Name, err, tc.ExpectError)
		}
	}

	for _, tc := range g.CacheCoherence {
		c := NewPrincipalCache(make([]byte, 32), time.Minute)
		gens := make(map[string]uint64)
		for idx, step := range tc.Steps {
			switch step.Op {
			case "snapshotGen":
				gens[step.SaveAs] = c.Generation(tc.Namespace, tc.Resource)
			case "setIfGen":
				if got := c.SetIfGeneration(step.Principal, tc.Namespace, tc.Resource, step.Variant, step.Value, gens[step.GenRef]); got != step.ExpectStored {
					t.Fatalf("cacheCoherence/%s step %d setIfGen = %v, want %v", tc.Name, idx, got, step.ExpectStored)
				}
			case "get":
				val, hit := c.Get(step.Principal, tc.Namespace, tc.Resource, step.Variant)
				if hit != step.ExpectHit {
					t.Fatalf("cacheCoherence/%s step %d get hit = %v, want %v", tc.Name, idx, hit, step.ExpectHit)
				}
				if hit && val != step.ExpectedValue {
					t.Fatalf("cacheCoherence/%s step %d get val = %q, want %q", tc.Name, idx, val, step.ExpectedValue)
				}
			case "invalidate":
				c.InvalidateResource(tc.Namespace, tc.Resource)
			case "assertTrackedCount":
				if got := c.TrackedKeyCount(tc.Namespace, tc.Resource); got != step.Expected {
					t.Fatalf("cacheCoherence/%s step %d tracked = %d, want %d", tc.Name, idx, got, step.Expected)
				}
			case "assertGen":
				if got := c.Generation(tc.Namespace, tc.Resource); int(got) != step.Expected {
					t.Fatalf("cacheCoherence/%s step %d gen = %d, want %d", tc.Name, idx, got, step.Expected)
				}
			default:
				t.Fatalf("cacheCoherence/%s step %d: unknown op %q", tc.Name, idx, step.Op)
			}
		}
	}

	for _, tc := range g.DeleteSecretRecoveryWindow {
		got, err := ValidateDeleteSecretWindow(tc.ForceDelete, tc.RecoveryWindowInDays)
		if tc.ExpectError {
			if err == nil {
				t.Errorf("deleteWindow/%s: expected error, got %d", tc.Name, got)
			}
			continue
		}
		if err != nil || got != tc.ExpectedDays {
			t.Errorf("deleteWindow/%s: got (%d, %v), want (%d, nil)", tc.Name, got, err, tc.ExpectedDays)
		}
	}

	for _, tc := range g.SecretVersionResolution {
		got, err := ResolveSecretVersionRef(tc.VersionID, tc.VersionStage, tc.EnabledVersions)
		if tc.ExpectError {
			if err == nil {
				t.Errorf("versionResolve/%s: expected error, got %q", tc.Name, got)
			}
			continue
		}
		if err != nil || got != tc.ExpectedVersion {
			t.Errorf("versionResolve/%s: got (%q, %v), want (%q, nil)", tc.Name, got, err, tc.ExpectedVersion)
		}
	}

	for _, tc := range g.JSONObjectPayloadValidation {
		if _, err := ParseJSONObjectPayload([]byte(tc.Raw)); (err != nil) != tc.ExpectError {
			t.Errorf("jsonPayload/%s: err=%v, expectError=%v", tc.Name, err, tc.ExpectError)
		}
	}
}
