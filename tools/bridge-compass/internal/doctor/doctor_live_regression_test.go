package doctor_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/doctor"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

type recordedRequest struct {
	Method       string
	Host         string
	EscapedPath  string
	RawQuery     string
	AuthHeader   string
	QuotaProject string
}

func jsonResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func writeDoctorTestConfig(t *testing.T, cfg map[string]any) string {
	t.Helper()
	raw, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		t.Fatalf("marshal config: %v", err)
	}
	p := filepath.Join(t.TempDir(), "stage2_sdk_config.json")
	if err := os.WriteFile(p, raw, 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return p
}

func TestDoctorLiveGoogleAPIsAuthGCSRoutesAndNormalization(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("CLOUDSDK_CONFIG", "")
	t.Setenv("GOOGLE_CLOUD_QUOTA_PROJECT", "")
	t.Setenv("MOCKGCP_ENDPOINT", "")
	t.Setenv("GCP_IAM_ENDPOINT", "")
	t.Setenv("GCP_RESOURCE_ENDPOINT", "")
	t.Setenv("GCP_KMS_ENDPOINT", "")
	t.Setenv("GCP_LOGGING_ENDPOINT", "")
	t.Setenv("GCP_STS_ENDPOINT", "")

	// Write an authorized_user ADC file with quota_project_id and custom token_uri.
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if err := r.ParseForm(); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.Form.Get("grant_type") != "refresh_token" || r.Form.Get("refresh_token") != "test-refresh" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"ya29.adc-user-token","expires_in":3600,"token_type":"Bearer"}`))
	}))
	t.Cleanup(tokenSrv.Close)

	adcPath := filepath.Join(t.TempDir(), "adc.json")
	adcRaw, _ := json.Marshal(map[string]any{
		"type":             "authorized_user",
		"client_id":        "test-client",
		"client_secret":    "test-secret",
		"refresh_token":    "test-refresh",
		"quota_project_id": "quota-proj-1",
		"token_uri":        tokenSrv.URL,
	})
	if err := os.WriteFile(adcPath, adcRaw, 0o600); err != nil {
		t.Fatalf("write adc: %v", err)
	}
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", adcPath)

	var (
		mu       sync.Mutex
		recorded []recordedRequest
	)
	record := func(r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		recorded = append(recorded, recordedRequest{
			Method:       r.Method,
			Host:         r.URL.Host,
			EscapedPath:  r.URL.EscapedPath(),
			RawQuery:     r.URL.RawQuery,
			AuthHeader:   r.Header.Get("Authorization"),
			QuotaProject: r.Header.Get("X-Goog-User-Project"),
		})
	}

	fakeTransport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		// Pass local token server requests through to real loopback transport.
		if strings.HasPrefix(r.URL.String(), tokenSrv.URL) {
			return http.DefaultTransport.RoundTrip(r)
		}
		record(r)

		host := r.URL.Hostname()
		path := r.URL.EscapedPath()

		// Sidecar endpoints must NOT receive GCP Authorization tokens.
		if host == "127.0.0.1" {
			if r.Header.Get("Authorization") != "" {
				t.Errorf("unexpected Authorization header leaked to sidecar %s", r.URL.String())
			}
			switch path {
			case "/healthz/live", "/healthz/ready":
				return jsonResponse(http.StatusOK, `{"status":"ok"}`), nil
			case "/metrics":
				return jsonResponse(http.StatusOK, "gcp_bridge_requests_total 1\n"), nil
			default:
				return jsonResponse(http.StatusNotFound, `{}`), nil
			}
		}

		// All live *.googleapis.com probes must carry ADC Bearer token and quota project.
		if strings.HasSuffix(host, ".googleapis.com") {
			if r.Header.Get("Authorization") != "Bearer ya29.adc-user-token" {
				return jsonResponse(http.StatusUnauthorized, `{"error":"UNAUTHENTICATED"}`), nil
			}
			if r.Header.Get("X-Goog-User-Project") != "quota-proj-1" {
				return jsonResponse(http.StatusForbidden, `{"error":"MISSING_QUOTA_PROJECT"}`), nil
			}
		}

		switch host {
		case "storage.googleapis.com":
			if strings.HasSuffix(path, "/iam/testPermissions") {
				if r.Method != http.MethodGet {
					return jsonResponse(http.StatusNotFound, `{"error":"GCS iam/testPermissions requires GET"}`), nil
				}
				perms := r.URL.Query()["permissions"]
				if len(perms) == 0 {
					return jsonResponse(http.StatusBadRequest, `{"error":"missing permissions query param"}`), nil
				}
				raw, _ := json.Marshal(map[string]any{"permissions": perms})
				return jsonResponse(http.StatusOK, string(raw)), nil
			}
			if r.Method == http.MethodGet && strings.HasPrefix(path, "/storage/v1/b/") {
				return jsonResponse(http.StatusOK, `{"name":"my-bucket","iamConfiguration":{"uniformBucketLevelAccess":{"enabled":true}}}`), nil
			}
			return jsonResponse(http.StatusNotFound, `{}`), nil

		case "secretmanager.googleapis.com":
			if r.Method == http.MethodPost && path == "/v1/projects/p/secrets/api-key:testIamPermissions" {
				var req struct {
					Permissions []string `json:"permissions"`
				}
				_ = json.NewDecoder(r.Body).Decode(&req)
				raw, _ := json.Marshal(map[string]any{"permissions": req.Permissions})
				return jsonResponse(http.StatusOK, string(raw)), nil
			}
			if r.Method == http.MethodGet && path == "/v1/projects/p/secrets/api-key" {
				return jsonResponse(http.StatusOK, `{"name":"projects/p/secrets/api-key"}`), nil
			}
			return jsonResponse(http.StatusNotFound, `{}`), nil

		case "cloudkms.googleapis.com":
			if r.Method == http.MethodPost && path == "/v1/projects/p/locations/us-central1/keyRings/r/cryptoKeys/k:testIamPermissions" {
				var req struct {
					Permissions []string `json:"permissions"`
				}
				_ = json.NewDecoder(r.Body).Decode(&req)
				raw, _ := json.Marshal(map[string]any{"permissions": req.Permissions})
				return jsonResponse(http.StatusOK, string(raw)), nil
			}
			if r.Method == http.MethodGet && path == "/v1/projects/p/locations/us-central1/keyRings/r/cryptoKeys/k" {
				return jsonResponse(http.StatusOK, `{"name":"projects/p/locations/us-central1/keyRings/r/cryptoKeys/k"}`), nil
			}
			return jsonResponse(http.StatusNotFound, `{}`), nil

		case "spanner.googleapis.com":
			if r.Method == http.MethodPost && (path == "/v1/projects/p/instances/ddb-inst:testIamPermissions" || path == "/v1/projects/p/instances/ddb-inst/databases/ddb_db:testIamPermissions") {
				var req struct {
					Permissions []string `json:"permissions"`
				}
				_ = json.NewDecoder(r.Body).Decode(&req)
				raw, _ := json.Marshal(map[string]any{"permissions": req.Permissions})
				return jsonResponse(http.StatusOK, string(raw)), nil
			}
			if r.Method == http.MethodGet && (path == "/v1/projects/p/instances/ddb-inst" || path == "/v1/projects/p/instances/ddb-inst/databases/ddb_db") {
				return jsonResponse(http.StatusOK, `{"name":"ok"}`), nil
			}
			return jsonResponse(http.StatusNotFound, `{}`), nil

		case "pubsub.googleapis.com":
			if r.Method == http.MethodPost && path == "/v1/projects/p/topics/orders:testIamPermissions" {
				var req struct {
					Permissions []string `json:"permissions"`
				}
				_ = json.NewDecoder(r.Body).Decode(&req)
				raw, _ := json.Marshal(map[string]any{"permissions": req.Permissions})
				return jsonResponse(http.StatusOK, string(raw)), nil
			}
			if r.Method == http.MethodGet && path == "/v1/projects/p/topics/orders" {
				return jsonResponse(http.StatusOK, `{"name":"projects/p/topics/orders"}`), nil
			}
			return jsonResponse(http.StatusNotFound, `{}`), nil

		case "cloudresourcemanager.googleapis.com":
			return jsonResponse(http.StatusNotFound, `{"error":"unexpected CRM fallthrough"}`), nil
		}

		return jsonResponse(http.StatusNotFound, `{"error":"unhandled host"}`), nil
	})

	cfgPath := writeDoctorTestConfig(t, map[string]any{
		"bridge_slug":     "secrets-config-kms",
		"project_id":      "p",
		"region":          "us-central1",
		"backend_profile": "secret-manager-plus-kms",
		"auth_mode":       "WORKLOAD_PASSTHROUGH",
		"audit_profile":   "minimal",
		"gcp_resource_ids": map[string]any{
			"gcs_bucket":       "my-bucket",
			"pubsub_topic":     "projects/p/topics/orders",
			"secret_api_key":   "projects/p/secrets/api-key",
			"kms_key_primary":  "projects/p/locations/us-central1/keyRings/r/cryptoKeys/k",
			"spanner_instance": "p/ddb-inst",
			"spanner_database": "ddb-inst/ddb_db",
		},
	})

	rep, err := doctor.Run(context.Background(), doctor.Options{
		BridgeSlug: "secrets-config-kms",
		BridgeURL:  "http://127.0.0.1:8081",
		ConfigPath: cfgPath,
		HTTPClient: &http.Client{Transport: fakeTransport},
	})
	if err != nil {
		t.Fatalf("doctor.Run error: %v", err)
	}
	if rep.ExitCode != 0 || rep.OverallStatus != doctor.StatusPass {
		t.Fatalf("expected PASS (exit 0), got exit=%d status=%s stages=%+v", rep.ExitCode, rep.OverallStatus, rep.Stages)
	}

	// Confirm GCS iam/testPermissions used GET with query params.
	sawGCSGet := false
	for _, rr := range recorded {
		if rr.Host == "storage.googleapis.com" && rr.EscapedPath == "/storage/v1/b/my-bucket/iam/testPermissions" {
			sawGCSGet = true
			if rr.Method != http.MethodGet {
				t.Fatalf("expected GET for GCS iam/testPermissions, got %s", rr.Method)
			}
			if !strings.Contains(rr.RawQuery, "permissions=storage.objects.get") {
				t.Fatalf("expected permissions query params, got %q", rr.RawQuery)
			}
		}
		if rr.Host == "cloudresourcemanager.googleapis.com" {
			t.Fatalf("unexpected fallthrough to cloudresourcemanager.googleapis.com: %+v", rr)
		}
	}
	if !sawGCSGet {
		t.Fatalf("did not observe GET /storage/v1/b/my-bucket/iam/testPermissions in recorded requests: %+v", recorded)
	}
}

func TestDoctorServiceAccountADCAndEmptyPermissionSetFails(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("CLOUDSDK_CONFIG", "")
	t.Setenv("GOOGLE_CLOUD_QUOTA_PROJECT", "")
	t.Setenv("MOCKGCP_ENDPOINT", "")

	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	pkcs8Bytes, err := x509.MarshalPKCS8PrivateKey(rsaKey)
	if err != nil {
		t.Fatalf("marshal pkcs8: %v", err)
	}
	pemKey := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8Bytes})

	sawJWTExchange := false
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.Form.Get("grant_type") != "urn:ietf:params:oauth:grant-type:jwt-bearer" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		assertion := r.Form.Get("assertion")
		if len(strings.Split(assertion, ".")) != 3 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		sawJWTExchange = true
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"ya29.sa-jwt-token","expires_in":3600,"token_type":"Bearer"}`))
	}))
	t.Cleanup(tokenSrv.Close)

	saPath := filepath.Join(t.TempDir(), "sa.json")
	saRaw, _ := json.Marshal(map[string]any{
		"type":           "service_account",
		"client_email":   "zero-role-sa@p.iam.gserviceaccount.com",
		"private_key":    string(pemKey),
		"private_key_id": "key-1",
		"token_uri":      tokenSrv.URL,
	})
	if err := os.WriteFile(saPath, saRaw, 0o600); err != nil {
		t.Fatalf("write sa json: %v", err)
	}
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", saPath)

	fakeTransport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if strings.HasPrefix(r.URL.String(), tokenSrv.URL) {
			return http.DefaultTransport.RoundTrip(r)
		}
		if r.URL.Hostname() == "127.0.0.1" {
			switch r.URL.Path {
			case "/healthz/live", "/healthz/ready":
				return jsonResponse(http.StatusOK, `{"status":"ok"}`), nil
			case "/metrics":
				return jsonResponse(http.StatusOK, "gcp_bridge_requests_total 1\n"), nil
			}
		}
		if strings.HasSuffix(r.URL.Hostname(), ".googleapis.com") {
			if r.Header.Get("Authorization") != "Bearer ya29.sa-jwt-token" {
				return jsonResponse(http.StatusUnauthorized, `{"error":"UNAUTHENTICATED"}`), nil
			}
			// Simulate zero-role SA: GCP returns HTTP 200 with empty JSON object `{}`.
			if strings.HasSuffix(r.URL.Path, ":testIamPermissions") || strings.HasSuffix(r.URL.Path, "/iam/testPermissions") {
				return jsonResponse(http.StatusOK, `{}`), nil
			}
			return jsonResponse(http.StatusOK, `{"name":"ok"}`), nil
		}
		return jsonResponse(http.StatusNotFound, `{}`), nil
	})

	cfgPath := writeDoctorTestConfig(t, map[string]any{
		"bridge_slug":     "aws-sqs-sns",
		"project_id":      "p",
		"region":          "us-central1",
		"backend_profile": "cloud-pubsub",
		"auth_mode":       "WORKLOAD_PASSTHROUGH",
		"audit_profile":   "minimal",
		"gcp_resource_ids": map[string]any{
			"pubsub_topic": "projects/p/topics/orders",
			"gcs_bucket":   "my-bucket",
		},
	})

	rep, err := doctor.Run(context.Background(), doctor.Options{
		BridgeSlug: "aws-sqs-sns",
		BridgeURL:  "http://127.0.0.1:8081",
		ConfigPath: cfgPath,
		HTTPClient: &http.Client{Transport: fakeTransport},
	})
	if err != nil {
		t.Fatalf("doctor.Run error: %v", err)
	}
	if !sawJWTExchange {
		t.Fatalf("expected service_account JWT bearer token exchange")
	}
	if rep.ExitCode != 1 || rep.OverallStatus != doctor.StatusFail {
		t.Fatalf("expected FAIL (exit 1) when :testIamPermissions returns HTTP 200 {}, got exit=%d status=%s stages=%+v", rep.ExitCode, rep.OverallStatus, rep.Stages)
	}
	stage4 := rep.Stages[3]
	if stage4.Status != doctor.StatusFail {
		t.Fatalf("expected Stage 4 FAIL on empty permission set, got %+v", stage4)
	}
	joined := strings.Join(stage4.Details, "\n")
	if !strings.Contains(joined, "empty granted permissions set") {
		t.Fatalf("expected Stage 4 details to mention empty granted permissions set, got:\n%s", joined)
	}
}

func TestDoctorEscapesPathSegmentsInIAMAndMetadataURLs(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("CLOUDSDK_CONFIG", "")
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	t.Setenv("MOCKGCP_ENDPOINT", "")

	metaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Metadata-Flavor") != "Google" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"ya29.meta-token","expires_in":3600}`))
	}))
	t.Cleanup(metaSrv.Close)

	var (
		mu       sync.Mutex
		rawPaths []string
	)
	fakeTransport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if strings.HasPrefix(r.URL.String(), metaSrv.URL) {
			return http.DefaultTransport.RoundTrip(r)
		}
		if r.URL.Hostname() == "127.0.0.1" {
			switch r.URL.Path {
			case "/healthz/live", "/healthz/ready":
				return jsonResponse(http.StatusOK, `{"status":"ok"}`), nil
			case "/metrics":
				return jsonResponse(http.StatusOK, "gcp_bridge_requests_total 1\n"), nil
			}
		}
		if strings.HasSuffix(r.URL.Hostname(), ".googleapis.com") {
			if r.Header.Get("Authorization") != "Bearer ya29.meta-token" {
				return jsonResponse(http.StatusUnauthorized, `{}`), nil
			}
			mu.Lock()
			rawPaths = append(rawPaths, r.Method+" "+r.URL.Hostname()+r.URL.EscapedPath())
			mu.Unlock()

			// Injected query parameters MUST NOT appear in r.URL.Query().
			if r.URL.Query().Get("injected") != "" {
				t.Errorf("unescaped query injection detected in URL %s", r.URL.String())
			}
			if r.URL.Fragment != "" {
				t.Errorf("unescaped fragment injection detected in URL %s", r.URL.String())
			}

			if strings.HasSuffix(r.URL.EscapedPath(), "/iam/testPermissions") {
				perms := r.URL.Query()["permissions"]
				raw, _ := json.Marshal(map[string]any{"permissions": perms})
				return jsonResponse(http.StatusOK, string(raw)), nil
			}
			if strings.HasSuffix(r.URL.EscapedPath(), ":testIamPermissions") {
				var req struct {
					Permissions []string `json:"permissions"`
				}
				_ = json.NewDecoder(r.Body).Decode(&req)
				raw, _ := json.Marshal(map[string]any{"permissions": req.Permissions})
				return jsonResponse(http.StatusOK, string(raw)), nil
			}
			return jsonResponse(http.StatusOK, `{"name":"ok","iamConfiguration":{"uniformBucketLevelAccess":{"enabled":true}}}`), nil
		}
		return jsonResponse(http.StatusNotFound, `{}`), nil
	})

	cfgPath := writeDoctorTestConfig(t, map[string]any{
		"bridge_slug":     "secrets-config-kms",
		"project_id":      "p",
		"region":          "us-central1",
		"backend_profile": "secret-manager-plus-kms",
		"auth_mode":       "WORKLOAD_PASSTHROUGH",
		"audit_profile":   "minimal",
		"gcp_resource_ids": map[string]any{
			"gcs_bucket":    "my bucket?injected=1#frag",
			"secret_tricky": "projects/p/secrets/my secret?injected=1#frag",
			"pubsub_topic":  "projects/p/topics/../traversal",
		},
	})

	rep, err := doctor.Run(context.Background(), doctor.Options{
		BridgeSlug:       "secrets-config-kms",
		BridgeURL:        "http://127.0.0.1:8081",
		ConfigPath:       cfgPath,
		MetadataEndpoint: metaSrv.URL,
		HTTPClient:       &http.Client{Transport: fakeTransport},
	})
	if err != nil {
		t.Fatalf("doctor.Run error: %v", err)
	}
	if rep.ExitCode != 0 {
		t.Fatalf("expected PASS, got exit=%d stages=%+v", rep.ExitCode, rep.Stages)
	}

	sort.Strings(rawPaths)
	wantSubstrings := []string{
		"GET storage.googleapis.com/storage/v1/b/my%20bucket%3Finjected=1%23frag/iam/testPermissions",
		"GET storage.googleapis.com/storage/v1/b/my%20bucket%3Finjected=1%23frag",
		"POST secretmanager.googleapis.com/v1/projects/p/secrets/my%20secret%3Finjected=1%23frag:testIamPermissions",
		"GET secretmanager.googleapis.com/v1/projects/p/secrets/my%20secret%3Finjected=1%23frag",
		"POST pubsub.googleapis.com/v1/projects/p/topics/%2E%2E/traversal:testIamPermissions",
		"GET pubsub.googleapis.com/v1/projects/p/topics/%2E%2E/traversal",
	}
	gotAll := strings.Join(rawPaths, "\n")
	for _, want := range wantSubstrings {
		if !strings.Contains(gotAll, want) {
			t.Errorf("expected escaped path %q in recorded paths:\n%s", want, gotAll)
		}
	}
}
