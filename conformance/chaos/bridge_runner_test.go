package chaos_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/conformance/chaos/history"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func isCI() bool {
	v := strings.TrimSpace(strings.ToLower(os.Getenv("CI")))
	return v == "true" || v == "1" || v == "yes"
}

func gcpProjectID() string {
	if p := strings.TrimSpace(os.Getenv("GCP_PROJECT_ID")); p != "" {
		return p
	}
	return "demo-project"
}

func normalizeHostPort(raw string) string {
	s := strings.TrimSpace(raw)
	s = strings.TrimPrefix(s, "http://")
	s = strings.TrimPrefix(s, "https://")
	s = strings.TrimRight(s, "/")
	return s
}

// requireEmulators enforces fail-closed emulator presence & reachability in CI=true,
// and clean t.Skip outside CI when emulator environment variables are unset.
func requireEmulators(t *testing.T, envVars ...string) map[string]string {
	t.Helper()
	resolved := make(map[string]string, len(envVars))
	for _, key := range envVars {
		val := strings.TrimSpace(os.Getenv(key))
		if val == "" {
			if isCI() {
				t.Fatalf("CI=true fail-closed: required emulator env var %s is unset (memory fallback is forbidden)", key)
			}
			t.Skipf("emulator env var %s not set; skipping live emulator chaos test (set CI=true to fail closed)", key)
		}
		hp := normalizeHostPort(val)
		conn, err := net.DialTimeout("tcp", hp, 3*time.Second)
		if err != nil {
			t.Fatalf("emulator %s (%s) is unreachable: %v", key, hp, err)
		}
		_ = conn.Close()
		resolved[key] = hp
	}
	return resolved
}

func spannerHTTPEndpoint(spannerGRPCHost string) string {
	if raw := strings.TrimSpace(os.Getenv("SPANNER_EMULATOR_HTTP_HOST")); raw != "" {
		u := strings.TrimRight(raw, "/")
		if !strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://") {
			u = "http://" + u
		}
		return u
	}
	host, portStr, err := net.SplitHostPort(normalizeHostPort(spannerGRPCHost))
	if err == nil {
		if p, perr := strconv.Atoi(portStr); perr == nil {
			return fmt.Sprintf("http://%s:%d", host, p+10)
		}
	}
	return "http://127.0.0.1:9020"
}

// ensureSpannerBootstrap idempotently creates bridge-instance, bridge-db, and the
// bridge_documents table via the Spanner emulator REST gateway.
func ensureSpannerBootstrap(t *testing.T, spannerGRPCHost, projectID string) {
	t.Helper()
	base := spannerHTTPEndpoint(spannerGRPCHost)
	client := &http.Client{Timeout: 10 * time.Second}

	postJSON := func(path string, body any) {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal spanner bootstrap payload: %v", err)
		}
		req, err := http.NewRequest(http.MethodPost, base+path, bytes.NewReader(raw))
		if err != nil {
			t.Fatalf("new request %s: %v", path, err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("spanner bootstrap POST %s failed: %v", path, err)
		}
		defer resp.Body.Close()
		respBytes, _ := io.ReadAll(resp.Body)
		if resp.StatusCode == http.StatusConflict {
			return
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			t.Fatalf("spanner bootstrap POST %s returned %d: %s", path, resp.StatusCode, string(respBytes))
		}
	}

	// Wait for Spanner REST gateway readiness.
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, err := client.Get(fmt.Sprintf("%s/v1/projects/%s/instances", base, projectID))
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 500 {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("spanner REST endpoint %s did not become ready within 10s", base)
		}
		time.Sleep(200 * time.Millisecond)
	}

	postJSON(fmt.Sprintf("/v1/projects/%s/instances", projectID), map[string]any{
		"instanceId": "bridge-instance",
		"instance": map[string]any{
			"config":      fmt.Sprintf("projects/%s/instanceConfigs/emulator-config", projectID),
			"displayName": "bridge-instance",
			"nodeCount":   1,
		},
	})
	postJSON(fmt.Sprintf("/v1/projects/%s/instances/bridge-instance/databases", projectID), map[string]any{
		"createStatement": "CREATE DATABASE `bridge-db`",
		"extraStatements": []string{
			"CREATE TABLE bridge_documents (collection STRING(1024) NOT NULL, doc_id STRING(2048) NOT NULL, fields_json JSON NOT NULL, update_time TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true), expire_at TIMESTAMP, lsn INT64 NOT NULL) PRIMARY KEY (collection, doc_id)",
		},
	})
}

func bridgesDir(t *testing.T) string {
	t.Helper()
	abs, err := filepath.Abs(filepath.Join("..", "..", "bridges"))
	if err != nil {
		t.Fatalf("resolve bridges dir: %v", err)
	}
	return abs
}

func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate loopback port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func buildBridgeBinary(t *testing.T, outDir, cmdName string, multiBackend bool) string {
	t.Helper()
	binName := cmdName
	if multiBackend {
		binName += "-multi"
	}
	outPath := filepath.Join(outDir, binName)

	args := []string{"build"}
	if multiBackend {
		args = append(args, "-tags", "nosql_multi_backend")
	}
	args = append(args, "-o", outPath, "./cmd/"+cmdName)

	cmd := exec.Command("go", args...)
	cmd.Dir = bridgesDir(t)
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOTOOLCHAIN=local")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go build ./cmd/%s (multiBackend=%v) failed: %v\n%s", cmdName, multiBackend, err, string(out))
	}
	return outPath
}

type bridgeLaunchSpec struct {
	BridgeName string
	BinaryPath string
	NeedAMQP   bool
	ExtraEnv   map[string]string
}

type runningBridge struct {
	name       string
	listenAddr string
	amqpAddr   string
	cmd        *exec.Cmd
	logs       *lockedBuffer
	exitCh     chan error
	httpClient *http.Client
}

func startBridgeProcess(t *testing.T, spec bridgeLaunchSpec) *runningBridge {
	t.Helper()
	listenAddr := freeLoopbackAddr(t)
	var amqpAddr string
	if spec.NeedAMQP {
		amqpAddr = freeLoopbackAddr(t)
	}

	envMap := map[string]string{
		"AUTH_MODE":                   "WORKLOAD_PASSTHROUGH",
		"AUTO_PROVISION_DEV":          "true",
		"BRIDGE_SEMANTIC_MODE":        "strict",
		"BRIDGE_NAME":                 spec.BridgeName,
		"BRIDGE_LISTEN_ADDR":          listenAddr,
		"GCP_PROJECT_ID":              gcpProjectID(),
		"LOG_LEVEL":                   "info",
		"BRIDGE_SHUTDOWN_DRAIN_DELAY": "0s",
	}
	if amqpAddr != "" {
		envMap["AMQP_TCP_ADDR"] = amqpAddr
	}
	for k, v := range spec.ExtraEnv {
		envMap[k] = v
	}

	// Build clean environment stripping BRIDGE_STORE_DRIVER / MOCKGCP_ENDPOINT so we never enter memory/mock mode.
	env := make([]string, 0, len(os.Environ())+len(envMap))
	for _, kv := range os.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		switch k {
		case "BRIDGE_STORE_DRIVER", "MOCKGCP_ENDPOINT":
			continue
		}
		if _, overridden := envMap[k]; overridden {
			continue
		}
		env = append(env, kv)
	}
	for k, v := range envMap {
		env = append(env, k+"="+v)
	}

	logs := &lockedBuffer{}
	cmd := exec.Command(spec.BinaryPath)
	cmd.Env = env
	cmd.Stdout = logs
	cmd.Stderr = logs

	if err := cmd.Start(); err != nil {
		t.Fatalf("start bridge %s (%s): %v", spec.BridgeName, spec.BinaryPath, err)
	}

	exitCh := make(chan error, 1)
	go func() {
		exitCh <- cmd.Wait()
	}()

	rb := &runningBridge{
		name:       spec.BridgeName,
		listenAddr: listenAddr,
		amqpAddr:   amqpAddr,
		cmd:        cmd,
		logs:       logs,
		exitCh:     exitCh,
		httpClient: &http.Client{Timeout: 5 * time.Second},
	}

	t.Cleanup(func() {
		rb.Stop(t)
	})

	readyURL := fmt.Sprintf("http://%s/healthz/ready", listenAddr)
	deadline := time.Now().Add(20 * time.Second)
	for {
		select {
		case err := <-exitCh:
			t.Fatalf("bridge %s exited prematurely during startup (%v)\nlogs:\n%s", spec.BridgeName, err, logs.String())
		default:
		}
		resp, err := rb.httpClient.Get(readyURL)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return rb
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("bridge %s did not become ready at %s within 20s\nlogs:\n%s", spec.BridgeName, readyURL, logs.String())
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (rb *runningBridge) BaseURL() string {
	return "http://" + rb.listenAddr
}

func (rb *runningBridge) AMQPAddr() string {
	return rb.amqpAddr
}

func (rb *runningBridge) Logs() string {
	return rb.logs.String()
}

func (rb *runningBridge) Stop(t *testing.T) {
	t.Helper()
	if rb.cmd == nil || rb.cmd.Process == nil {
		return
	}
	select {
	case <-rb.exitCh:
		return
	default:
	}
	_ = rb.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-rb.exitCh:
	case <-time.After(5 * time.Second):
		_ = rb.cmd.Process.Kill()
		<-rb.exitCh
	}
}

func (rb *runningBridge) ScrapeActiveLeases(ctx context.Context) (float64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rb.BaseURL()+"/metrics", nil)
	if err != nil {
		return 0, err
	}
	resp, err := rb.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err
	}
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("GET /metrics returned %d: %s", resp.StatusCode, string(body))
	}
	val, ok := history.ParsePrometheusGauge(string(body), "gcp_bridge_active_leases", rb.name)
	if !ok {
		return 0, fmt.Errorf("metric gcp_bridge_active_leases{bridge=%q} missing in /metrics", rb.name)
	}
	return val, nil
}

func (rb *runningBridge) TriggerModifyAckFault(ctx context.Context, streak int) error {
	url := fmt.Sprintf("%s/_chaos/modify-ack-fault?streak=%d", rb.BaseURL(), streak)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return err
	}
	resp, err := rb.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("POST %s returned %d: %s", url, resp.StatusCode, string(raw))
	}
	return nil
}

type chaosLeaseStats struct {
	ActiveLeases   int64 `json:"active_leases"`
	FaultRemaining int64 `json:"fault_remaining"`
	InjectedErrors int64 `json:"injected_errors"`
	RenewSuccesses int64 `json:"renew_successes"`
	Evictions      int64 `json:"evictions"`
	Expirations    int64 `json:"expirations"`
	Releases       int64 `json:"releases"`
	Tombstoned     int64 `json:"tombstoned"`
}

func (rb *runningBridge) ScrapeChaosLeaseStats(ctx context.Context) (chaosLeaseStats, bool, error) {
	url := rb.BaseURL() + "/_chaos/lease-stats"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return chaosLeaseStats{}, false, err
	}
	resp, err := rb.httpClient.Do(req)
	if err != nil {
		return chaosLeaseStats{}, false, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode == http.StatusNotFound {
		return chaosLeaseStats{}, false, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return chaosLeaseStats{}, false, fmt.Errorf("GET %s returned %d: %s", url, resp.StatusCode, string(raw))
	}
	var st chaosLeaseStats
	if err := json.Unmarshal(raw, &st); err != nil {
		return chaosLeaseStats{}, false, err
	}
	return st, true, nil
}

func isNetOrTransientErr(err error) bool {
	if err == nil {
		return false
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "aborted") ||
		strings.Contains(s, "unavailable") ||
		strings.Contains(s, "transactionconflict") ||
		strings.Contains(s, "provisionedthroughputexceeded") ||
		strings.Contains(s, "internalservererror") ||
		strings.Contains(s, "serviceunavailable") ||
		strings.Contains(s, "connection reset")
}
