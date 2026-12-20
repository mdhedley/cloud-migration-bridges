package main

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCLIScanInitAndEvolution(t *testing.T) {
	appDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(appDir, "orders.py"), []byte(
		"import boto3\nddb = boto3.client(\"dynamodb\")\nddb.put_item(TableName=\"Orders\", Item={})\n",
	), 0o644)

	// Flags before AND after positional path
	for _, args := range [][]string{
		{"scan", appDir, "--format", "json"},
		{"scan", "--format", "json", appDir},
	} {
		var out, errBuf bytes.Buffer
		code := run(args, &out, &errBuf)
		if code != 0 {
			t.Fatalf("args %v failed (%d): %s", args, code, errBuf.String())
		}
		var doc map[string]any
		if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
			t.Fatalf("invalid JSON: %v", err)
		}
		if !strings.Contains(out.String(), "aws-dynamodb") {
			t.Fatalf("missing aws-dynamodb in %s", out.String())
		}
	}

	// init-terraform with --output alias before path
	tfDir := filepath.Join(t.TempDir(), "tf")
	var out, errBuf bytes.Buffer
	if code := run([]string{"init-terraform", "--output", tfDir, appDir}, &out, &errBuf); code != 0 {
		t.Fatalf("init-terraform failed: %s", errBuf.String())
	}
	mainTF, err := os.ReadFile(filepath.Join(tfDir, "main.tf"))
	if err != nil || !strings.Contains(string(mainTF), "aws-dynamodb") {
		t.Fatalf("missing generated main.tf: %v", err)
	}

	// plan-evolution without --target-stage
	out.Reset()
	errBuf.Reset()
	if code := run([]string{"plan-evolution", appDir}, &out, &errBuf); code != 0 {
		t.Fatalf("plan-evolution failed: %s", errBuf.String())
	}
	if !strings.Contains(out.String(), "orders.py") || !strings.Contains(out.String(), "resources_only") || strings.Contains(out.String(), "@gcp-bridges/") {
		t.Fatalf("unexpected plan-evolution output:\n%s", out.String())
	}

	// plan-evolution --to-category0
	out.Reset()
	errBuf.Reset()
	if code := run([]string{"plan-evolution", appDir, "--to-category0", "--format", "markdown"}, &out, &errBuf); code != 0 {
		t.Fatalf("plan-evolution --to-category0 failed: %s", errBuf.String())
	}
	if !strings.Contains(out.String(), "Category 0 Native GCP Graduation Checklist") || !strings.Contains(out.String(), "resources_only") {
		t.Fatalf("unexpected plan-evolution --to-category0 output:\n%s", out.String())
	}
}

func TestCLIErrorsExitNonZeroWithoutPanic(t *testing.T) {
	var out, errBuf bytes.Buffer
	code := run([]string{"scan", "/tmp/definitely-missing-bridge-compass-dir", "--format", "json"}, &out, &errBuf)
	if code == 0 || !strings.Contains(strings.ToLower(errBuf.String()), "does not exist") {
		t.Fatalf("expected clean missing-path error, got code=%d stderr=%q", code, errBuf.String())
	}

	out.Reset()
	errBuf.Reset()
	code = run([]string{"scan", t.TempDir(), "--format", "bogus"}, &out, &errBuf)
	if code == 0 || !strings.Contains(strings.ToLower(errBuf.String()), "unsupported format") {
		t.Fatalf("expected clean format error, got code=%d stderr=%q", code, errBuf.String())
	}

	appDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(appDir, "app.py"), []byte("import boto3\nddb = boto3.client('dynamodb')\n"), 0o644)

	out.Reset()
	errBuf.Reset()
	code = run([]string{"init-terraform", appDir, "--out-dir", filepath.Join(t.TempDir(), "tf"), "--topology", "bogus"}, &out, &errBuf)
	if code != 2 || !strings.Contains(strings.ToLower(errBuf.String()), "invalid topology") {
		t.Fatalf("expected exit 2 on invalid topology, got code=%d stderr=%q", code, errBuf.String())
	}

	out.Reset()
	errBuf.Reset()
	code = run([]string{"plan-evolution", appDir, "--target-stage", "9"}, &out, &errBuf)
	if code != 2 || !strings.Contains(strings.ToLower(errBuf.String()), "invalid target-stage") {
		t.Fatalf("expected exit 2 on invalid target-stage, got code=%d stderr=%q", code, errBuf.String())
	}

	out.Reset()
	errBuf.Reset()
	code = run([]string{"plan-evolution", appDir, "--format", "html"}, &out, &errBuf)
	if code != 2 || !strings.Contains(strings.ToLower(errBuf.String()), "unsupported format") {
		t.Fatalf("expected exit 2 on unsupported plan-evolution format, got code=%d stderr=%q", code, errBuf.String())
	}

	tfOut := filepath.Join(t.TempDir(), "tf-valid")
	out.Reset()
	errBuf.Reset()
	code = run([]string{"init-terraform", appDir, "--out-dir", tfOut, "--topology", "cloud_run_internal"}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("expected exit 0 on valid topology, got code=%d stderr=%q", code, errBuf.String())
	}
	varsTF, err := os.ReadFile(filepath.Join(tfOut, "variables.tf"))
	if err != nil || !strings.Contains(string(varsTF), `"cloud_run_internal"`) {
		t.Fatalf("expected cloud_run_internal in variables.tf: %v\n%s", err, varsTF)
	}
}

func TestCLIScanWithRuntimeProfileAndReplay(t *testing.T) {
	appDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(appDir, "orders.py"), []byte(
		"import boto3\nddb = boto3.client(\"dynamodb\")\nddb.put_item(TableName=\"Orders\", Item={})\n",
	), 0o644)

	profilePath := filepath.Join(t.TempDir(), "observe.ndjson")
	_ = os.WriteFile(profilePath, []byte(
		`{"schema":"bridge.observe.summary.v1","timestamp":"2026-11-29T00:00:00Z","bridgeId":"aws-dynamodb","sourceOp":"Query","method":"POST","statusClass":"4xx","count":5,"exprSkeletons":["KeyConditionExpression:#attr = :val"],"payloadBucket":"1B-1KB","semanticGuard":"ddb.gsi_consistent_read"}`+"\n",
	), 0o644)

	var out, errBuf bytes.Buffer
	code := run([]string{"scan", appDir, "--runtime-profile", profilePath, "--format", "json"}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("scan --runtime-profile failed (%d): %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), `"source": "runtime-profile"`) || !strings.Contains(out.String(), "ddb.gsi_consistent_read") {
		t.Fatalf("unexpected scan --runtime-profile output:\n%s", out.String())
	}

	// Replay pass and fail via CLI
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/fail" {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("x-amz-crc32", "111222")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	passCap := filepath.Join(t.TempDir(), "pass.ndjson")
	_ = os.WriteFile(passCap, []byte(
		`{"schema":"bridge.capture.v1","timestamp":"2026-11-29T00:00:00Z","bridgeId":"aws-dynamodb","sourceOp":"PutItem","method":"POST","path":"/","requestHeaders":{},"requestBody":"{}","statusCode":200,"responseHeaders":{"x-amz-crc32":["999"]},"latencyMs":50.0}`+"\n",
	), 0o644)
	reportOut := filepath.Join(t.TempDir(), "replay.md")
	out.Reset()
	errBuf.Reset()
	code = run([]string{"replay", "--capture", passCap, "--target", srv.URL, "--concurrency", "2", "--max-p99-regression-ms", "100", "--report-out", reportOut}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("replay pass expected exit 0, got %d: %s", code, errBuf.String())
	}
	repBytes, err := os.ReadFile(reportOut)
	if err != nil || !strings.Contains(string(repBytes), "PASS") {
		t.Fatalf("expected replay report written to %s: err=%v body=%s", reportOut, err, string(repBytes))
	}

	failCap := filepath.Join(t.TempDir(), "fail.ndjson")
	_ = os.WriteFile(failCap, []byte(
		`{"schema":"bridge.capture.v1","timestamp":"2026-11-29T00:00:00Z","bridgeId":"aws-dynamodb","sourceOp":"PutItem","method":"POST","path":"/fail","requestHeaders":{},"requestBody":"{}","statusCode":200,"responseHeaders":{"x-amz-crc32":["999"]},"latencyMs":50.0}`+"\n",
	), 0o644)
	out.Reset()
	errBuf.Reset()
	code = run([]string{"replay", "--capture", failCap, "--target", srv.URL}, &out, &errBuf)
	if code != 1 || !strings.Contains(out.String(), "FAIL") {
		t.Fatalf("expected replay fail exit 1 with FAIL report, got code=%d out=%s err=%s", code, out.String(), errBuf.String())
	}

	// Boolean --filter-errors followed by --export-repro without --target, and then direct replay of repro JSON.
	mixedCap := filepath.Join(t.TempDir(), "mixed.ndjson")
	_ = os.WriteFile(mixedCap, []byte(strings.Join([]string{
		`{"schema":"bridge.capture.v1","timestamp":"2026-12-01T00:00:00Z","bridgeId":"aws-dynamodb","sourceOp":"GetItem","method":"POST","path":"/fail","requestHeaders":{},"requestBody":"{}","statusCode":200,"responseHeaders":{"x-amz-crc32":["999"]},"latencyMs":5.0}`,
		`{"schema":"bridge.capture.v1","timestamp":"2026-12-01T00:00:01Z","bridgeId":"aws-dynamodb","sourceOp":"PutItem","method":"POST","path":"/","requestHeaders":{},"requestBody":"{}","statusCode":400,"responseHeaders":{"x-amz-crc32":["999"],"x-bridge-error-origin":["bridge-validation"]},"latencyMs":5.0}`,
	}, "\n")+"\n"), 0o644)

	reproPath := filepath.Join(t.TempDir(), "repro.json")
	out.Reset()
	errBuf.Reset()
	code = run([]string{"replay", "--capture", mixedCap, "--filter-errors", "--export-repro", reproPath}, &out, &errBuf)
	if code != 0 || !strings.Contains(out.String(), "exported 1 reproducer record(s)") {
		t.Fatalf("offline replay --filter-errors --export-repro failed: code=%d out=%s err=%s", code, out.String(), errBuf.String())
	}

	// Verify exported repro bundle can be replayed with --filter-errors before --target.
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("x-amz-crc32", "111222")
		w.Header().Set("X-Bridge-Error-Origin", "bridge-validation")
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer errSrv.Close()

	out.Reset()
	errBuf.Reset()
	code = run([]string{"replay", "--capture", reproPath, "--filter-errors", "--target", errSrv.URL}, &out, &errBuf)
	if code != 0 || !strings.Contains(out.String(), "PASS") {
		t.Fatalf("replay of exported repro.json failed: code=%d out=%s err=%s", code, out.String(), errBuf.String())
	}
}

func TestCLIDoctorAndPlanEvolutionMetrics(t *testing.T) {
	bridgeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz/live", "/healthz/ready":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/metrics":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(strings.Join([]string{
				`gcp_bridge_requests_total{bridge="aws-dynamodb"} 42`,
				`gcp_bridge_graduation_ops_total{bridge="aws-dynamodb",source_op="GetItem",complexity_class="trivial_1to1"} 900`,
				`gcp_bridge_graduation_ops_total{bridge="aws-dynamodb",source_op="Query",complexity_class="moderate_query_or_batch"} 100`,
				`gcp_bridge_graduation_ops_total{bridge="aws-s3-advanced",source_op="GetObject",complexity_class="trivial_1to1"} 5000`,
			}, "\n") + "\n"))
		}
	}))
	defer bridgeSrv.Close()

	jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"keys":[{"kty":"RSA","kid":"k1"}]}`))
	}))
	defer jwksSrv.Close()

	metaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"access_token":"ya29.ok"}`))
	}))
	defer metaSrv.Close()

	aesKey := make([]byte, 32)
	_, _ = rand.Read(aesKey)
	gcpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/token":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"access_token":"ok"}`))
		case strings.HasSuffix(r.URL.Path, ":encrypt"):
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
			_ = json.NewEncoder(w).Encode(map[string]any{"ciphertext": base64.StdEncoding.EncodeToString(sealed)})
		case strings.HasSuffix(r.URL.Path, ":decrypt"):
			var req struct {
				Ciphertext string `json:"ciphertext"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			ct, _ := base64.StdEncoding.DecodeString(req.Ciphertext)
			blk, _ := aes.NewCipher(aesKey)
			gcm, _ := cipher.NewGCM(blk)
			pt, _ := gcm.Open(nil, ct[:gcm.NonceSize()], ct[gcm.NonceSize():], nil)
			_ = json.NewEncoder(w).Encode(map[string]any{"plaintext": base64.StdEncoding.EncodeToString(pt)})
		case strings.HasSuffix(r.URL.Path, ":testIamPermissions"):
			var req struct {
				Permissions []string `json:"permissions"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			_ = json.NewEncoder(w).Encode(map[string]any{"permissions": req.Permissions})
		default:
			_, _ = w.Write([]byte(`{"name":"ok"}`))
		}
	}))
	defer gcpSrv.Close()

	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	t.Setenv("MOCKGCP_ENDPOINT", gcpSrv.URL)
	t.Setenv("GOOGLE_METADATA_ENDPOINT", metaSrv.URL)

	// Config with no audit_log_sink -> Stage 6 WARN -> exit 2 (or 1 with --strict)
	cfgWarn := filepath.Join(t.TempDir(), "warn_config.json")
	_ = os.WriteFile(cfgWarn, []byte(`{
		"bridge_slug": "aws-dynamodb",
		"project_id": "p",
		"region": "us-central1",
		"backend_profile": "firestore-native",
		"auth_mode": "FEDERATED_PRINCIPAL",
		"audit_profile": "mutations_and_denials",
		"workforce_identity_pool_id": "pool1",
		"oidc_jwks_uri": "`+jwksSrv.URL+`",
		"sts_session_kms_key_id": "projects/p/locations/us-central1/keyRings/r/cryptoKeys/k",
		"gcp_resource_ids": {"firestore_database": "projects/p/databases/(default)"}
	}`), 0o644)

	// Verify --strict followed by --format works (boolean --strict must NOT swallow --format!)
	var out, errBuf bytes.Buffer
	code := run([]string{"doctor", "--bridge", "aws-dynamodb", "--bridge-url", bridgeSrv.URL, "--config", cfgWarn, "--strict", "--format", "json"}, &out, &errBuf)
	if code != 1 {
		t.Fatalf("expected exit 1 with --strict on WARN, got %d stdout=%s stderr=%s", code, out.String(), errBuf.String())
	}
	if !strings.Contains(out.String(), `"strict": true`) || !strings.Contains(out.String(), `"overallStatus": "FAIL"`) {
		t.Fatalf("unexpected strict doctor JSON:\n%s", out.String())
	}

	out.Reset()
	errBuf.Reset()
	code = run([]string{"doctor", "--bridge", "aws-dynamodb", "--bridge-url", bridgeSrv.URL, "--config", cfgWarn, "--format", "markdown"}, &out, &errBuf)
	if code != 2 || !strings.Contains(out.String(), "WARN") {
		t.Fatalf("expected exit 2 WARN without --strict, got code=%d out=%s err=%s", code, out.String(), errBuf.String())
	}

	cfgPass := filepath.Join(t.TempDir(), "pass_config.json")
	_ = os.WriteFile(cfgPass, []byte(`{
		"bridge_slug": "aws-dynamodb",
		"project_id": "p",
		"region": "us-central1",
		"backend_profile": "firestore-native",
		"auth_mode": "FEDERATED_PRINCIPAL",
		"audit_profile": "minimal",
		"workforce_identity_pool_id": "pool1",
		"oidc_jwks_uri": "`+jwksSrv.URL+`",
		"sts_session_kms_key_id": "projects/p/locations/us-central1/keyRings/r/cryptoKeys/k",
		"gcp_resource_ids": {"firestore_database": "projects/p/databases/(default)"}
	}`), 0o644)
	out.Reset()
	errBuf.Reset()
	code = run([]string{"doctor", "--bridge", "aws-dynamodb", "--bridge-url", bridgeSrv.URL, "--config", cfgPass, "--strict", "--format", "json"}, &out, &errBuf)
	if code != 0 || !strings.Contains(out.String(), `"overallStatus": "PASS"`) {
		t.Fatalf("expected exit 0 PASS, got code=%d out=%s err=%s", code, out.String(), errBuf.String())
	}

	// plan-evolution --metrics-url
	appDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(appDir, "app.py"), []byte("import boto3\n"), 0o644)
	out.Reset()
	errBuf.Reset()
	code = run([]string{"plan-evolution", appDir, "--target-stage", "3", "--metrics-url", bridgeSrv.URL + "/metrics", "--format", "json"}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("plan-evolution --metrics-url failed (%d): %s", code, errBuf.String())
	}
	var planDoc struct {
		GraduationRankings []struct {
			Bridge      string `json:"bridge"`
			EffortScore int    `json:"effortScore"`
		} `json:"graduationRankings"`
	}
	if err := json.Unmarshal(out.Bytes(), &planDoc); err != nil {
		t.Fatalf("unmarshal plan-evolution JSON: %v\n%s", err, out.String())
	}
	if len(planDoc.GraduationRankings) != 2 || planDoc.GraduationRankings[0].Bridge != "aws-s3-advanced" || planDoc.GraduationRankings[0].EffortScore != 1 || planDoc.GraduationRankings[1].EffortScore != 4 {
		t.Fatalf("unexpected graduationRankings: %+v", planDoc.GraduationRankings)
	}

	// plan-evolution --metrics-snapshot
	snapPath := filepath.Join(t.TempDir(), "metrics.prom")
	_ = os.WriteFile(snapPath, []byte(`gcp_bridge_graduation_ops_total{bridge="aws-dynamodb",source_op="PutItem",complexity_class="trivial_1to1"} 50`+"\n"), 0o644)
	out.Reset()
	errBuf.Reset()
	code = run([]string{"plan-evolution", appDir, "--metrics-snapshot", snapPath, "--format", "markdown"}, &out, &errBuf)
	if code != 0 || !strings.Contains(out.String(), "Stage 3 Graduation Burn-Down Ranking") {
		t.Fatalf("plan-evolution --metrics-snapshot failed (%d): %s\n%s", code, errBuf.String(), out.String())
	}
}

func TestRunVersion(t *testing.T) {
	for _, flag := range []string{"version", "--version", "-v", "-version"} {
		var out, errBuf bytes.Buffer
		code := run([]string{flag}, &out, &errBuf)
		if code != 0 {
			t.Fatalf("run(%q) exit=%d stderr=%s", flag, code, errBuf.String())
		}
		if got, want := strings.TrimSpace(out.String()), "bridge-compass v0.5.1"; got != want {
			t.Fatalf("run(%q) = %q, want %q", flag, got, want)
		}
	}

	for _, args := range [][]string{
		{"-help"},
		{"--help"},
		{"-h"},
		{"help"},
		{"version", "--help"},
		{"version", "-h"},
		{"version", "-help"},
	} {
		var out, errBuf bytes.Buffer
		code := run(args, &out, &errBuf)
		if code != 0 || errBuf.Len() != 0 || !strings.Contains(out.String(), "Usage:") {
			t.Fatalf("run(%v) failed: code=%d out=%q err=%q", args, code, out.String(), errBuf.String())
		}
	}
}

func TestSubcommandHelp(t *testing.T) {
	cases := []struct {
		subcmd   string
		expected []string
	}{
		{
			subcmd:   "scan",
			expected: []string{"Usage:", "bridge-compass scan", "-runtime-profile", "-manifests-dir", "-format"},
		},
		{
			subcmd:   "replay",
			expected: []string{"Usage:", "bridge-compass replay", "-capture", "-filter-errors", "-export-repro", "-concurrency"},
		},
		{
			subcmd:   "doctor",
			expected: []string{"Usage:", "bridge-compass doctor", "-bridge-url", "-config", "-strict", "-output"},
		},
		{
			subcmd:   "init-terraform",
			expected: []string{"Usage:", "bridge-compass init-terraform", "-out-dir", "-topology", "-module-ref", "-manifests-dir"},
		},
		{
			subcmd:   "plan-evolution",
			expected: []string{"Usage:", "bridge-compass plan-evolution", "-target-stage", "-to-category0", "-metrics-url", "-metrics-snapshot"},
		},
	}

	for _, tc := range cases {
		for _, helpFlag := range []string{"--help", "-h"} {
			t.Run(tc.subcmd+"_"+helpFlag, func(t *testing.T) {
				var out, errBuf bytes.Buffer
				code := run([]string{tc.subcmd, helpFlag}, &out, &errBuf)
				if code != 0 {
					t.Fatalf("run(%q, %q) exit=%d stderr=%q", tc.subcmd, helpFlag, code, errBuf.String())
				}
				if errBuf.Len() != 0 {
					t.Fatalf("run(%q, %q) unexpected stderr: %q", tc.subcmd, helpFlag, errBuf.String())
				}
				for _, want := range tc.expected {
					if !strings.Contains(out.String(), want) {
						t.Fatalf("run(%q, %q) output missing %q:\n%s", tc.subcmd, helpFlag, want, out.String())
					}
				}
			})
		}
	}

	for _, args := range [][]string{
		{"scan", ".", "--help"},
		{"init-terraform", ".", "-h"},
		{"plan-evolution", ".", "--help"},
	} {
		var out, errBuf bytes.Buffer
		code := run(args, &out, &errBuf)
		if code != 0 || errBuf.Len() != 0 || !strings.Contains(out.String(), "Usage:") {
			t.Fatalf("positional-before-help %v failed: code=%d out=%q err=%q", args, code, out.String(), errBuf.String())
		}
	}

	// Non-help invalid flag must still exit 2 and write to stderr.
	for _, subcmd := range []string{"scan", "replay", "doctor", "init-terraform", "plan-evolution"} {
		var out, errBuf bytes.Buffer
		code := run([]string{subcmd, "--no-such-flag"}, &out, &errBuf)
		if code != 2 {
			t.Fatalf("%s --no-such-flag exit=%d, want 2", subcmd, code)
		}
		if !strings.Contains(errBuf.String(), "invalid flags") {
			t.Fatalf("%s --no-such-flag expected invalid flags on stderr, got %q", subcmd, errBuf.String())
		}
		if out.Len() != 0 {
			t.Fatalf("%s --no-such-flag unexpected stdout: %q", subcmd, out.String())
		}
	}

	for _, args := range [][]string{
		{"replay", "unexpected-positional"},
		{"doctor", "unexpected-positional"},
	} {
		var out, errBuf bytes.Buffer
		code := run(args, &out, &errBuf)
		if code != 2 || out.Len() != 0 || !strings.Contains(errBuf.String(), "unexpected positional argument") {
			t.Fatalf("%v: got code=%d out=%q err=%q, want code=2 unexpected positional argument", args, code, out.String(), errBuf.String())
		}
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) {
	return 0, fmt.Errorf("simulated broken pipe")
}

func TestWriteOutputStdoutError(t *testing.T) {
	var errBuf bytes.Buffer
	code := writeOutput([]byte("hello"), "", failingWriter{}, &errBuf)
	if code != 1 {
		t.Fatalf("writeOutput exit=%d, want 1", code)
	}
	if !strings.Contains(errBuf.String(), "error: write stdout: simulated broken pipe") {
		t.Fatalf("stderr=%q, want simulated broken pipe error", errBuf.String())
	}
}

func TestInitTerraformModuleRefFlagAndVersionDefault(t *testing.T) {
	appDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(appDir, "app.py"), []byte("import boto3\nclient = boto3.client('dynamodb')\n"), 0o644); err != nil {
		t.Fatalf("write app.py: %v", err)
	}

	// 1. Explicit --module-ref flag overrides default Version.
	explicitOut := t.TempDir()
	var out, errBuf bytes.Buffer
	code := run([]string{"init-terraform", appDir, "--out-dir", explicitOut, "--module-ref", "staging"}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("init-terraform --module-ref exit=%d stderr=%s", code, errBuf.String())
	}
	mainBytes, err := os.ReadFile(filepath.Join(explicitOut, "main.tf"))
	if err != nil {
		t.Fatalf("read main.tf: %v", err)
	}
	if !strings.Contains(string(mainBytes), "?ref=staging\"") {
		t.Fatalf("expected ?ref=staging in main.tf:\n%s", mainBytes)
	}

	// 2. Without --module-ref, ref is derived from main.Version.
	origVersion := Version
	Version = "0.6.0"
	t.Cleanup(func() { Version = origVersion })

	versionOut := t.TempDir()
	out.Reset()
	errBuf.Reset()
	code = run([]string{"init-terraform", appDir, "--out-dir", versionOut}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("init-terraform with Version=0.6.0 exit=%d stderr=%s", code, errBuf.String())
	}
	mainBytes, err = os.ReadFile(filepath.Join(versionOut, "main.tf"))
	if err != nil {
		t.Fatalf("read main.tf: %v", err)
	}
	if !strings.Contains(string(mainBytes), "?ref=v0.6.0\"") {
		t.Fatalf("expected ?ref=v0.6.0 in main.tf:\n%s", mainBytes)
	}
}
