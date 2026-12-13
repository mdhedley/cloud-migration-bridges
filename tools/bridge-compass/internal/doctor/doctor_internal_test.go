package doctor

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestShouldAttachGCPAuth(t *testing.T) {
	cases := []struct {
		rawURL string
		want   bool
	}{
		{"https://pubsub.googleapis.com/v1/projects/p/topics/t:testIamPermissions", true},
		{"https://storage.googleapis.com/storage/v1/b/b1/iam/testPermissions?permissions=storage.buckets.get", true},
		{"https://secretmanager.googleapis.com/v1/projects/p/secrets/s", true},
		{"https://cloudkms.googleapis.com/v1/projects/p/locations/us/keyRings/r/cryptoKeys/k", true},
		{"https://spanner.googleapis.com/v1/projects/p/instances/i", true},
		{"https://logging.googleapis.com/v2/projects/p/sinks/s", true},
		{"https://oauth2.googleapis.com/token", false},
		{"https://sts.googleapis.com/v1/token", false},
		{"http://storage.googleapis.com/storage/v1/b/b1", false},
		{"https://googleapis.com.evil.example/v1/projects/p", false},
		{"http://127.0.0.1:8081/healthz/live", false},
		{"https://idp.example.com/.well-known/jwks.json", false},
	}
	for _, tc := range cases {
		u, err := url.Parse(tc.rawURL)
		if err != nil {
			t.Fatalf("parse %q: %v", tc.rawURL, err)
		}
		if got := shouldAttachGCPAuth(u); got != tc.want {
			t.Errorf("shouldAttachGCPAuth(%q) = %v, want %v", tc.rawURL, got, tc.want)
		}
	}
}

func TestNormalizeResourceIDAndRoutes(t *testing.T) {
	normCases := []struct {
		projectID string
		key       string
		id        string
		want      string
	}{
		{"p", "spanner_instance", "p/my-inst", "projects/p/instances/my-inst"},
		{"", "spanner_instance", "other-p/my-inst", "projects/other-p/instances/my-inst"},
		{"p", "spanner_instance", "my-inst", "projects/p/instances/my-inst"},
		{"p", "spanner_instance", "projects/p/instances/my-inst", "projects/p/instances/my-inst"},
		{"p", "spanner_database", "my-inst/my-db", "projects/p/instances/my-inst/databases/my-db"},
		{"p", "spanner_database", "p/my-inst/my-db", "projects/p/instances/my-inst/databases/my-db"},
		{"p", "spanner_database", "projects/p/instances/my-inst/databases/my-db", "projects/p/instances/my-inst/databases/my-db"},
	}
	for _, tc := range normCases {
		if got := normalizeResourceID(tc.projectID, tc.key, tc.id); got != tc.want {
			t.Errorf("normalizeResourceID(%q, %q, %q) = %q, want %q", tc.projectID, tc.key, tc.id, got, tc.want)
		}
	}

	metaCases := []struct {
		key  string
		id   string
		want string
	}{
		{"secret_db", "projects/p/secrets/db-pass", "https://secretmanager.googleapis.com/v1/projects/p/secrets/db-pass"},
		{"app_item", "projects/p/secrets/by-path", "https://secretmanager.googleapis.com/v1/projects/p/secrets/by-path"},
		{"kms_key_ring", "projects/p/locations/us-central1/keyRings/r", "https://cloudkms.googleapis.com/v1/projects/p/locations/us-central1/keyRings/r"},
		{"kms_key_1", "projects/p/locations/us-central1/keyRings/r/cryptoKeys/k", "https://cloudkms.googleapis.com/v1/projects/p/locations/us-central1/keyRings/r/cryptoKeys/k"},
		{"firestore_database", "projects/p/databases/(default)", "https://firestore.googleapis.com/v1/projects/p/databases/%28default%29"},
		{"bigtable_table", "projects/p/instances/bt1/tables/bridge_kv", "https://bigtableadmin.googleapis.com/v2/projects/p/instances/bt1/tables/bridge_kv"},
		{"spanner_instance", "p/inst1", "https://spanner.googleapis.com/v1/projects/p/instances/inst1"},
		{"gcs_bucket", "gs://my-bucket/", "https://storage.googleapis.com/storage/v1/b/my-bucket"},
		{"gcs_bucket", "my-bucket/../escape", "https://storage.googleapis.com/storage/v1/b/my-bucket%2F..%2Fescape"},
	}
	for _, tc := range metaCases {
		if got := resourceMetadataURL("", "p", tc.key, tc.id); got != tc.want {
			t.Errorf("resourceMetadataURL(%q, %q) = %q, want %q", tc.key, tc.id, got, tc.want)
		}
	}

	method, gotURL := testIAMPermissionsRequest("", "p", "gcs_bucket", "projects/_/buckets/my-bucket", []string{"storage.buckets.get", "storage.objects.get"})
	if method != http.MethodGet {
		t.Fatalf("expected GET for GCS testPermissions, got %s", method)
	}
	wantURL := "https://storage.googleapis.com/storage/v1/b/my-bucket/iam/testPermissions?permissions=storage.buckets.get&permissions=storage.objects.get"
	if gotURL != wantURL {
		t.Fatalf("GCS testPermissions URL = %q, want %q", gotURL, wantURL)
	}
}

func TestADCTokenSourceImpersonationCachingAndFailClosed(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("GOOGLE_CLOUD_QUOTA_PROJECT", "")

	var tokenCalls atomic.Int32
	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tokenCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"ya29.source","expires_in":3600}`))
	}))
	t.Cleanup(oauthSrv.Close)

	impSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer ya29.source" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"accessToken":"ya29.impersonated","expireTime":"2099-01-01T00:00:00Z"}`))
	}))
	t.Cleanup(impSrv.Close)

	gcloudDir := t.TempDir()
	adcRaw, _ := json.Marshal(map[string]any{
		"type":                              "impersonated_service_account",
		"service_account_impersonation_url": impSrv.URL,
		"source_credentials": map[string]any{
			"type":          "authorized_user",
			"client_id":     "cid",
			"client_secret": "csec",
			"refresh_token": "rtok",
			"token_uri":     oauthSrv.URL,
		},
	})
	if err := os.WriteFile(filepath.Join(gcloudDir, "application_default_credentials.json"), adcRaw, 0o600); err != nil {
		t.Fatalf("write gcloud adc: %v", err)
	}
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	t.Setenv("CLOUDSDK_CONFIG", gcloudDir)

	ts := newADCTokenSource(&http.Client{}, "http://127.0.0.1:1")
	tok1, _, err := ts.token(context.Background())
	if err != nil || tok1 != "ya29.impersonated" {
		t.Fatalf("token #1 = %q, err=%v", tok1, err)
	}
	tok2, _, err := ts.token(context.Background())
	if err != nil || tok2 != "ya29.impersonated" {
		t.Fatalf("token #2 = %q, err=%v", tok2, err)
	}
	if tokenCalls.Load() != 1 {
		t.Fatalf("expected cached token (1 exchange), got %d calls", tokenCalls.Load())
	}

	// Explicit GOOGLE_APPLICATION_CREDENTIALS pointing to missing file MUST fail closed.
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", filepath.Join(t.TempDir(), "missing.json"))
	tsFail := newADCTokenSource(&http.Client{}, "http://127.0.0.1:1")
	if _, _, err := tsFail.token(context.Background()); err == nil || !strings.Contains(err.Error(), "GOOGLE_APPLICATION_CREDENTIALS") {
		t.Fatalf("expected fail-closed error for missing GOOGLE_APPLICATION_CREDENTIALS, got %v", err)
	}
}
