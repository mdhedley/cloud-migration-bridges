package doctor_test

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/doctor"
)

type doctorMockEnv struct {
	bridgeSrv   *httptest.Server
	gcpSrv      *httptest.Server
	metadataSrv *httptest.Server
	jwksSrv     *httptest.Server
	configPath  string
}

type mockBehavior struct {
	readyStatus          int
	kmsFail              bool
	missingIAMPerm       string
	fifoOrderingDisabled bool
	auditUnreachable     bool
	auditProfile         string
}

func setupDoctorEnv(t *testing.T, b mockBehavior) *doctorMockEnv {
	t.Helper()
	if b.readyStatus == 0 {
		b.readyStatus = http.StatusOK
	}
	if b.auditProfile == "" {
		b.auditProfile = "mutations_and_denials"
	}

	bridgeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz/live":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"alive"}`))
		case "/healthz/ready":
			w.WriteHeader(b.readyStatus)
			_, _ = w.Write([]byte(`{"status":"ready"}`))
		case "/metrics":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("gcp_bridge_requests_total{bridge=\"aws-sqs-sns\"} 10\n"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(bridgeSrv.Close)

	jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"keys":[{"kty":"RSA","kid":"k1","use":"sig","n":"abc","e":"AQAB"}]}`))
	}))
	t.Cleanup(jwksSrv.Close)

	metadataSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Metadata-Flavor") != "Google" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		_, _ = w.Write([]byte(`{"access_token":"ya29.test-token","expires_in":3600}`))
	}))
	t.Cleanup(metadataSrv.Close)

	aesKey := make([]byte, 32)
	_, _ = rand.Read(aesKey)

	gcpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/v1/token":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_request","error_description":"subject_token required"}`))
		case strings.HasSuffix(r.URL.Path, ":encrypt"):
			if b.kmsFail {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"error":"PERMISSION_DENIED"}`))
				return
			}
			var req struct {
				Plaintext string `json:"plaintext"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			pt, _ := base64.StdEncoding.DecodeString(req.Plaintext)
			blk, _ := aes.NewCipher(aesKey)
			gcm, _ := cipher.NewGCM(blk)
			nonce := make([]byte, gcm.NonceSize())
			_, _ = io.ReadFull(rand.Reader, nonce)
			sealed := gcm.Seal(nonce, nonce, pt, nil)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ciphertext": base64.StdEncoding.EncodeToString(sealed),
			})
		case strings.HasSuffix(r.URL.Path, ":decrypt"):
			var req struct {
				Ciphertext string `json:"ciphertext"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			ct, _ := base64.StdEncoding.DecodeString(req.Ciphertext)
			blk, _ := aes.NewCipher(aesKey)
			gcm, _ := cipher.NewGCM(blk)
			pt, err := gcm.Open(nil, ct[:gcm.NonceSize()], ct[gcm.NonceSize():], nil)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"plaintext": base64.StdEncoding.EncodeToString(pt),
			})
		case strings.HasSuffix(r.URL.Path, "/iam/testPermissions"):
			if r.Method != http.MethodGet {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			var granted []string
			for _, p := range r.URL.Query()["permissions"] {
				if b.missingIAMPerm != "" && p == b.missingIAMPerm {
					continue
				}
				granted = append(granted, p)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"permissions": granted})
		case strings.HasSuffix(r.URL.Path, ":testIamPermissions"):
			var req struct {
				Permissions []string `json:"permissions"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			var granted []string
			for _, p := range req.Permissions {
				if b.missingIAMPerm != "" && p == b.missingIAMPerm {
					continue
				}
				granted = append(granted, p)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"permissions": granted})
		case strings.Contains(r.URL.Path, "/subscriptions/"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":                  strings.TrimPrefix(r.URL.Path, "/v1/"),
				"enableMessageOrdering": !b.fifoOrderingDisabled,
			})
		case strings.Contains(r.URL.Path, "/storage/v1/b/"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name": "my-bucket",
				"iamConfiguration": map[string]any{
					"uniformBucketLevelAccess": map[string]any{"enabled": true},
				},
			})
		case strings.HasPrefix(r.URL.Path, "/v2/"):
			if b.auditUnreachable {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte(`{"name":"projects/p/sinks/bridge-audit"}`))
		default:
			_, _ = w.Write([]byte(`{"name":"ok"}`))
		}
	}))
	t.Cleanup(gcpSrv.Close)

	auditSink := "projects/p/sinks/bridge-audit"
	if b.auditUnreachable {
		auditSink = ""
	}
	cfgObj := map[string]any{
		"bridge_slug":                "aws-sqs-sns",
		"project_id":                 "p",
		"region":                     "us-central1",
		"backend_profile":            "cloud-pubsub",
		"auth_mode":                  "FEDERATED_PRINCIPAL",
		"audit_profile":              b.auditProfile,
		"audit_log_sink":             auditSink,
		"workforce_identity_pool_id": "locations/global/workforcePools/pool1",
		"oidc_jwks_uri":              jwksSrv.URL,
		"sts_session_kms_key_id":     "projects/p/locations/us-central1/keyRings/r/cryptoKeys/sts-sealer",
		"gcp_resource_ids": map[string]any{
			"pubsub_subscription_fifo": "projects/p/subscriptions/orders-fifo-sub",
			"gcs_bucket":               "my-bucket",
		},
	}
	rawCfg, _ := json.MarshalIndent(cfgObj, "", "  ")
	cfgPath := filepath.Join(t.TempDir(), "stage2_sdk_config.json")
	if err := os.WriteFile(cfgPath, rawCfg, 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	return &doctorMockEnv{
		bridgeSrv:   bridgeSrv,
		gcpSrv:      gcpSrv,
		metadataSrv: metadataSrv,
		jwksSrv:     jwksSrv,
		configPath:  cfgPath,
	}
}

func TestDoctorExit0AllPassJSONAndMarkdown(t *testing.T) {
	env := setupDoctorEnv(t, mockBehavior{})
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	t.Setenv("MOCKGCP_ENDPOINT", env.gcpSrv.URL)
	t.Setenv("GOOGLE_METADATA_ENDPOINT", env.metadataSrv.URL)

	rep, err := doctor.Run(context.Background(), doctor.Options{
		BridgeSlug: "aws-sqs-sns",
		BridgeURL:  env.bridgeSrv.URL,
		ConfigPath: env.configPath,
	})
	if err != nil {
		t.Fatalf("doctor.Run failed: %v", err)
	}
	if rep.ExitCode != 0 || rep.OverallStatus != doctor.StatusPass {
		t.Fatalf("expected exit 0 PASS, got exit=%d status=%s stages=%+v", rep.ExitCode, rep.OverallStatus, rep.Stages)
	}

	js, err := doctor.Render(rep, "json")
	if err != nil || !strings.Contains(string(js), `"overallStatus": "PASS"`) {
		t.Fatalf("unexpected json render: err=%v out=%s", err, string(js))
	}
	md, err := doctor.Render(rep, "markdown")
	if err != nil || !strings.Contains(string(md), "Pre-Cutover Doctor Report") || !strings.Contains(string(md), "KMS AEAD") {
		t.Fatalf("unexpected markdown render: err=%v out=%s", err, string(md))
	}
}

func TestDoctorExit1Failures(t *testing.T) {
	cases := []struct {
		name     string
		behavior mockBehavior
		wantText string
	}{
		{
			name:     "readiness fail",
			behavior: mockBehavior{readyStatus: http.StatusServiceUnavailable},
			wantText: "/healthz/ready",
		},
		{
			name:     "kms fail",
			behavior: mockBehavior{kmsFail: true},
			wantText: "KMS encrypt",
		},
		{
			name:     "missing IAM permission",
			behavior: mockBehavior{missingIAMPerm: "pubsub.subscriptions.consume"},
			wantText: "pubsub.subscriptions.consume",
		},
		{
			name:     "fifo ordering disabled",
			behavior: mockBehavior{fifoOrderingDisabled: true},
			wantText: "enableMessageOrdering=false",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := setupDoctorEnv(t, tc.behavior)
			t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
			rep, err := doctor.Run(context.Background(), doctor.Options{
				BridgeSlug:       "aws-sqs-sns",
				BridgeURL:        env.bridgeSrv.URL,
				ConfigPath:       env.configPath,
				MockGCPEndpoint:  env.gcpSrv.URL,
				MetadataEndpoint: env.metadataSrv.URL,
			})
			if err != nil {
				t.Fatalf("doctor.Run error: %v", err)
			}
			if rep.ExitCode != 1 || rep.OverallStatus != doctor.StatusFail {
				t.Fatalf("expected exit 1 FAIL, got exit=%d status=%s stages=%+v", rep.ExitCode, rep.OverallStatus, rep.Stages)
			}
			md, _ := doctor.Render(rep, "markdown")
			if !strings.Contains(string(md), tc.wantText) {
				t.Fatalf("expected %q in report:\n%s", tc.wantText, string(md))
			}
		})
	}
}

func TestDoctorWarnExit2AndStrictTurnsWarnIntoExit1(t *testing.T) {
	env := setupDoctorEnv(t, mockBehavior{auditUnreachable: true})
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")

	rep, err := doctor.Run(context.Background(), doctor.Options{
		BridgeSlug:       "aws-sqs-sns",
		BridgeURL:        env.bridgeSrv.URL,
		ConfigPath:       env.configPath,
		MockGCPEndpoint:  env.gcpSrv.URL,
		MetadataEndpoint: env.metadataSrv.URL,
		Strict:           false,
	})
	if err != nil {
		t.Fatalf("doctor.Run error: %v", err)
	}
	if rep.ExitCode != 2 || rep.OverallStatus != doctor.StatusWarn {
		t.Fatalf("expected exit 2 WARN, got exit=%d status=%s stages=%+v", rep.ExitCode, rep.OverallStatus, rep.Stages)
	}

	strictRep, err := doctor.Run(context.Background(), doctor.Options{
		BridgeSlug:       "aws-sqs-sns",
		BridgeURL:        env.bridgeSrv.URL,
		ConfigPath:       env.configPath,
		MockGCPEndpoint:  env.gcpSrv.URL,
		MetadataEndpoint: env.metadataSrv.URL,
		Strict:           true,
	})
	if err != nil {
		t.Fatalf("doctor.Run strict error: %v", err)
	}
	if strictRep.ExitCode != 1 || strictRep.OverallStatus != doctor.StatusFail {
		t.Fatalf("expected exit 1 FAIL under --strict, got exit=%d status=%s stages=%+v", strictRep.ExitCode, strictRep.OverallStatus, strictRep.Stages)
	}
}
