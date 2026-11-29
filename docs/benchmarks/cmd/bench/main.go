package main

import (
	"bytes"
	"context"
	"crypto"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"flag"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	fiveGiBBytes int64 = 5 * 1024 * 1024 * 1024
)

type Report struct {
	Provenance        Provenance        `json:"provenance"`
	BudgetThresholds  BudgetThresholds  `json:"budget_thresholds"`
	IdleFootprint     IdleFootprint     `json:"idle_footprint"`
	SidecarLatency    SidecarLatency    `json:"sidecar_latency"`
	StreamingO1       StreamingO1       `json:"streaming_o1"`
	SecretsCache      SecretsCache      `json:"secrets_cache"`
	ChaosBackpressure ChaosBackpressure `json:"chaos_backpressure"`
}

type Provenance struct {
	TimestampUTC string `json:"timestamp_utc"`
	GoVersion    string `json:"go_version"`
	GOOS         string `json:"goos"`
	GOARCH       string `json:"goarch"`
	NumCPU       int    `json:"num_cpu"`
	GitCommit    string `json:"git_commit"`
	CGOEnabled   bool   `json:"cgo_enabled"`
	Methodology  string `json:"methodology"`
}

// BudgetThresholds uses non-colliding budget_* key names so recursive E2E
// numeric key scans never confuse thresholds with measured metrics.
type BudgetThresholds struct {
	MaxP50Ms             float64 `json:"budget_max_p50_ms"`
	MaxP99Ms             float64 `json:"budget_max_p99_ms"`
	MaxIdleRSSMiB        float64 `json:"budget_max_idle_rss_mib"`
	MinStreamSizeGiB     float64 `json:"budget_min_stream_size_gib"`
	MaxHeapGrowthMiB     float64 `json:"budget_max_heap_growth_mib"`
	MinAchievedRPS       float64 `json:"budget_min_achieved_rps"`
	MinRPCReductionPct   float64 `json:"budget_min_rpc_reduction_pct"`
	MinCacheHitRatio     float64 `json:"budget_min_cache_hit_ratio"`
	MaxUnhandled500Count int     `json:"budget_max_unhandled_500_count"`
	MaxPanics            int     `json:"budget_max_panics"`
}

type IdleFootprint struct {
	IdleRSSMiB       float64            `json:"idle_rss_mib"`
	PerBridgeIdleMiB map[string]float64 `json:"per_bridge_idle_mib"`
	BinarySizeMiB    map[string]float64 `json:"binary_size_mib"`
	RSSSource        string             `json:"rss_source"`
}

type SidecarLatency struct {
	Bridge            string  `json:"bridge"`
	Operation         string  `json:"operation"`
	WarmupRequests    int     `json:"warmup_requests"`
	MeasuredRequests  int     `json:"measured_requests"`
	RawP50Ms          float64 `json:"raw_p50_ms"`
	RawP99Ms          float64 `json:"raw_p99_ms"`
	BaselineP50Ms     float64 `json:"baseline_p50_ms"`
	BaselineP99Ms     float64 `json:"baseline_p99_ms"`
	P50Ms             float64 `json:"p50_ms"`
	P99Ms             float64 `json:"p99_ms"`
	AuthSigV4P50Ms    float64 `json:"auth_sigv4_p50_ms"`
	AuthSigV4P99Ms    float64 `json:"auth_sigv4_p99_ms"`
	AuthSigV4Requests int     `json:"auth_sigv4_requests"`
}

type StreamingO1 struct {
	Bridge              string  `json:"bridge"`
	BackendMode         string  `json:"backend_mode"`
	StreamSizeGiB       float64 `json:"stream_size_gib"`
	StreamSizeBytes     int64   `json:"stream_size_bytes"`
	DurationSeconds     float64 `json:"duration_seconds"`
	ThroughputMiBPerSec float64 `json:"throughput_mib_per_sec"`
	ThroughputMbps      float64 `json:"throughput_mbps"`
	BeforeRSSMiB        float64 `json:"before_rss_mib"`
	AfterRSSMiB         float64 `json:"after_rss_mib"`
	StreamingPeakRSSMiB float64 `json:"streaming_peak_rss_mib"`
	BeforeHWMMiB        float64 `json:"before_hwm_mib"`
	AfterHWMMiB         float64 `json:"after_hwm_mib"`
	HeapGrowthMiB       float64 `json:"heap_growth_mib"`
	O1Bounded           bool    `json:"o1_bounded"`
}

type SecretsCache struct {
	Bridge          string  `json:"bridge"`
	SecretID        string  `json:"secret_id"`
	Concurrency     int     `json:"concurrency"`
	DurationSeconds float64 `json:"duration_seconds"`
	WarmupRequests  int     `json:"warmup_requests"`
	TotalRequests   int64   `json:"total_requests"`
	Errors          int64   `json:"errors"`
	AchievedRPS     float64 `json:"achieved_rps"`
	BackendRPCCalls int64   `json:"backend_rpc_calls"`
	RPCReductionPct float64 `json:"rpc_reduction_pct"`
	CacheHitRatio   float64 `json:"cache_hit_ratio"`
}

type ChaosScenarioResult struct {
	Name            string `json:"name"`
	Bridge          string `json:"bridge"`
	Service         string `json:"service"`
	FaultCode       string `json:"fault_code"`
	ExpectedStatus  int    `json:"expected_status"`
	ObservedStatus  int    `json:"observed_status"`
	RetryAfter      string `json:"retry_after,omitempty"`
	BodyToken       string `json:"body_token,omitempty"`
	RecoveredStatus int    `json:"recovered_status"`
	Passed          bool   `json:"passed"`
}

type ChaosBackpressure struct {
	FaultsTested      []string              `json:"faults_tested"`
	Scenarios         []ChaosScenarioResult `json:"scenarios"`
	Unhandled500Count int                   `json:"unhandled_500_count"`
	Panics            int                   `json:"panics"`
	RecoveryVerified  bool                  `json:"recovery_verified"`
}

func main() {
	outPath := flag.String("out", "report.json", "Output JSON report path")
	repoRootFlag := flag.String("repo-root", "", "Repository root path (auto-detected if empty)")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()

	if err := run(ctx, *outPath, *repoRootFlag); err != nil {
		fmt.Fprintf(os.Stderr, "benchmark runner failed: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, outPath, repoRootFlag string) error {
	repoRoot, err := detectRepoRoot(repoRootFlag)
	if err != nil {
		return err
	}

	tmpDir, err := os.MkdirTemp("", "gcp-bridge-bench-*")
	if err != nil {
		return fmt.Errorf("create temp dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	fmt.Printf("==> Building stripped Go binaries (CGO_ENABLED=0) in %s\n", tmpDir)
	bins := map[string]string{
		"aws-dynamodb":       filepath.Join(tmpDir, "aws-dynamodb"),
		"aws-s3-advanced":    filepath.Join(tmpDir, "aws-s3-advanced"),
		"secrets-config-kms": filepath.Join(tmpDir, "secrets-config-kms"),
		"mockgcp":            filepath.Join(tmpDir, "mockgcp"),
	}
	if err := buildBinary(ctx, filepath.Join(repoRoot, "bridges"), "./cmd/aws-dynamodb", bins["aws-dynamodb"]); err != nil {
		return err
	}
	if err := buildBinary(ctx, filepath.Join(repoRoot, "bridges"), "./cmd/aws-s3-advanced", bins["aws-s3-advanced"]); err != nil {
		return err
	}
	if err := buildBinary(ctx, filepath.Join(repoRoot, "bridges"), "./cmd/secrets-config-kms", bins["secrets-config-kms"]); err != nil {
		return err
	}
	if err := buildBinary(ctx, filepath.Join(repoRoot, "conformance", "mockgcp"), "./cmd/mockgcp", bins["mockgcp"]); err != nil {
		return err
	}

	binSizes := make(map[string]float64, len(bins))
	for name, p := range bins {
		st, statErr := os.Stat(p)
		if statErr != nil {
			return fmt.Errorf("stat %s: %w", p, statErr)
		}
		binSizes[name] = round4(float64(st.Size()) / (1024.0 * 1024.0))
	}

	fmt.Println("==> Phase 1: Idle Footprint (VmRSS)")
	idle, err := benchIdleFootprint(ctx, bins, binSizes)
	if err != nil {
		return fmt.Errorf("idle footprint: %w", err)
	}
	fmt.Printf("    max idle_rss_mib=%.2f MiB (%v)\n", idle.IdleRSSMiB, idle.PerBridgeIdleMiB)

	fmt.Println("==> Phase 2: Sidecar Latency Overhead (aws-dynamodb GetItem vs loopback echo)")
	latency, err := benchSidecarLatency(ctx, bins["aws-dynamodb"])
	if err != nil {
		return fmt.Errorf("sidecar latency: %w", err)
	}
	fmt.Printf("    raw=(p50=%.3fms p99=%.3fms) baseline=(p50=%.3fms p99=%.3fms) overhead=(p50=%.3fms p99=%.3fms) sigv4=(p50=%.3fms p99=%.3fms)\n",
		latency.RawP50Ms, latency.RawP99Ms, latency.BaselineP50Ms, latency.BaselineP99Ms,
		latency.P50Ms, latency.P99Ms, latency.AuthSigV4P50Ms, latency.AuthSigV4P99Ms)

	fmt.Println("==> Phase 3: 5 GiB O(1) Streaming (aws-s3-advanced + HTTPEmulatorBackend)")
	streaming, err := benchStreamingO1(ctx, bins["aws-s3-advanced"])
	if err != nil {
		return fmt.Errorf("streaming o1: %w", err)
	}
	fmt.Printf("    size=%.2f GiB duration=%.2fs throughput=%.1f MiB/s heap_growth=%.2f MiB peak_rss=%.2f MiB o1_bounded=%v\n",
		streaming.StreamSizeGiB, streaming.DurationSeconds, streaming.ThroughputMiBPerSec,
		streaming.HeapGrowthMiB, streaming.StreamingPeakRSSMiB, streaming.O1Bounded)

	fmt.Println("==> Phase 4: 5k RPS Secrets Cache (secrets-config-kms + mockgcp)")
	secrets, err := benchSecretsCache(ctx, bins["mockgcp"], bins["secrets-config-kms"])
	if err != nil {
		return fmt.Errorf("secrets cache: %w", err)
	}
	fmt.Printf("    reqs=%d rps=%.1f backend_rpc=%d rpc_reduction=%.4f%% hit_ratio=%.6f\n",
		secrets.TotalRequests, secrets.AchievedRPS, secrets.BackendRPCCalls,
		secrets.RPCReductionPct, secrets.CacheHitRatio)

	fmt.Println("==> Phase 5: Chaos Backpressure (429 RESOURCE_EXHAUSTED / 503 SlowDown / 400 ProvisionedThroughputExceededException)")
	chaos, err := benchChaosBackpressure(ctx, bins["mockgcp"], bins["secrets-config-kms"], bins["aws-s3-advanced"], bins["aws-dynamodb"])
	if err != nil {
		return fmt.Errorf("chaos backpressure: %w", err)
	}
	fmt.Printf("    scenarios=%d unhandled_500=%d panics=%d recovery_verified=%v\n",
		len(chaos.Scenarios), chaos.Unhandled500Count, chaos.Panics, chaos.RecoveryVerified)

	rep := Report{
		Provenance: Provenance{
			TimestampUTC: time.Now().UTC().Format(time.RFC3339),
			GoVersion:    runtime.Version(),
			GOOS:         runtime.GOOS,
			GOARCH:       runtime.GOARCH,
			NumCPU:       runtime.NumCPU(),
			GitCommit:    gitShortHead(repoRoot),
			CGOEnabled:   false,
			Methodology:  "Real compiled CGO_ENABLED=0 stripped Go bridge binaries and mockgcp over 127.0.0.1 loopback HTTP/1.1",
		},
		BudgetThresholds: BudgetThresholds{
			MaxP50Ms:             0.35,
			MaxP99Ms:             1.20,
			MaxIdleRSSMiB:        28.0,
			MinStreamSizeGiB:     5.0,
			MaxHeapGrowthMiB:     32.0,
			MinAchievedRPS:       5000.0,
			MinRPCReductionPct:   99.0,
			MinCacheHitRatio:     0.99,
			MaxUnhandled500Count: 0,
			MaxPanics:            0,
		},
		IdleFootprint:     idle,
		SidecarLatency:    latency,
		StreamingO1:       streaming,
		SecretsCache:      secrets,
		ChaosBackpressure: chaos,
	}

	absOut, err := filepath.Abs(outPath)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(absOut), 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if err := os.WriteFile(absOut, raw, 0o644); err != nil {
		return err
	}
	fmt.Printf("==> Wrote benchmark report to %s\n", absOut)
	return nil
}

func detectRepoRoot(override string) (string, error) {
	if override != "" {
		abs, err := filepath.Abs(override)
		if err != nil {
			return "", err
		}
		if hasRepoMarkers(abs) {
			return abs, nil
		}
		return "", fmt.Errorf("repo root %q missing bridges/go.mod and conformance/mockgcp/go.mod", abs)
	}
	wd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	cur := wd
	for i := 0; i < 6; i++ {
		if hasRepoMarkers(cur) {
			return cur, nil
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return "", fmt.Errorf("could not locate repository root from %q", wd)
}

func hasRepoMarkers(dir string) bool {
	if _, err := os.Stat(filepath.Join(dir, "bridges", "go.mod")); err != nil {
		return false
	}
	if _, err := os.Stat(filepath.Join(dir, "conformance", "mockgcp", "go.mod")); err != nil {
		return false
	}
	return true
}

func gitShortHead(repoRoot string) string {
	cmd := exec.Command("git", "rev-parse", "--short", "HEAD")
	cmd.Dir = repoRoot
	out, err := cmd.Output()
	if err != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(out))
}

func buildBinary(ctx context.Context, modDir, pkg, outPath string) error {
	cmd := exec.CommandContext(ctx, "go", "build", "-trimpath", "-ldflags=-s -w", "-o", outPath, pkg)
	cmd.Dir = modDir
	cmd.Env = withEnv(os.Environ(), map[string]string{
		"CGO_ENABLED": "0",
		"GOWORK":      "off",
		"GOTOOLCHAIN": "local",
	})
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("go build %s in %s failed: %w\n%s", pkg, modDir, err, string(out))
	}
	return nil
}

func withEnv(base []string, overrides map[string]string) []string {
	out := make([]string, 0, len(base)+len(overrides))
	for _, entry := range base {
		k, _, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if _, replaced := overrides[k]; replaced {
			continue
		}
		out = append(out, entry)
	}
	keys := make([]string, 0, len(overrides))
	for k := range overrides {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		out = append(out, k+"="+overrides[k])
	}
	return out
}

func freeAddr() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr, nil
}

type managedProc struct {
	cmd    *exec.Cmd
	logBuf bytes.Buffer
	mu     sync.Mutex
	done   chan struct{}
	waitMu sync.Mutex
	waitEr error
}

func (p *managedProc) Write(b []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.logBuf.Len() < 64*1024 {
		remain := 64*1024 - p.logBuf.Len()
		if len(b) > remain {
			p.logBuf.Write(b[:remain])
		} else {
			p.logBuf.Write(b)
		}
	}
	return len(b), nil
}

func (p *managedProc) logs() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.logBuf.String()
}

func (p *managedProc) exited() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

func (p *managedProc) stop() {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return
	}
	if !p.exited() {
		_ = p.cmd.Process.Signal(os.Interrupt)
		select {
		case <-p.done:
		case <-time.After(2 * time.Second):
			_ = p.cmd.Process.Kill()
			<-p.done
		}
	}
}

func startProc(binPath string, envOverrides map[string]string, args ...string) (*managedProc, error) {
	p := &managedProc{
		done: make(chan struct{}),
	}
	cmd := exec.Command(binPath, args...)
	cmd.Env = withEnv(os.Environ(), envOverrides)
	cmd.Stdout = p
	cmd.Stderr = p
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start %s: %w", binPath, err)
	}
	p.cmd = cmd
	go func() {
		err := cmd.Wait()
		p.waitMu.Lock()
		p.waitEr = err
		p.waitMu.Unlock()
		close(p.done)
	}()
	return p, nil
}

func waitReady(ctx context.Context, proc *managedProc, baseURL string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	client := &http.Client{Timeout: 1 * time.Second}
	for time.Now().Before(deadline) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if proc.exited() {
			return fmt.Errorf("process exited prematurely:\n%s", proc.logs())
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/healthz/ready", nil)
		if err == nil {
			resp, err := client.Do(req)
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					return nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
	return fmt.Errorf("timeout waiting for %s/healthz/ready:\n%s", baseURL, proc.logs())
}

type procMem struct {
	rssMiB float64
	hwmMiB float64
	source string
}

func readProcMem(pid int) (procMem, error) {
	statusPath := fmt.Sprintf("/proc/%d/status", pid)
	if raw, err := os.ReadFile(statusPath); err == nil {
		var rssKB, hwmKB float64
		var foundRSS, foundHWM bool
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.HasPrefix(line, "VmRSS:") {
				rssKB = parseProcKB(line)
				foundRSS = true
			} else if strings.HasPrefix(line, "VmHWM:") {
				hwmKB = parseProcKB(line)
				foundHWM = true
			}
		}
		if foundRSS {
			if !foundHWM {
				hwmKB = rssKB
			}
			return procMem{
				rssMiB: rssKB / 1024.0,
				hwmMiB: hwmKB / 1024.0,
				source: "/proc/<pid>/status VmRSS",
			}, nil
		}
	}
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return procMem{}, fmt.Errorf("ps rss lookup for pid %d: %w", pid, err)
	}
	kb, err := strconv.ParseFloat(strings.TrimSpace(string(out)), 64)
	if err != nil {
		return procMem{}, fmt.Errorf("parse ps rss %q: %w", string(out), err)
	}
	return procMem{
		rssMiB: kb / 1024.0,
		hwmMiB: kb / 1024.0,
		source: "ps -o rss=",
	}, nil
}

func parseProcKB(line string) float64 {
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return 0
	}
	v, _ := strconv.ParseFloat(fields[1], 64)
	return v
}

func benchIdleFootprint(ctx context.Context, bins map[string]string, binSizes map[string]float64) (IdleFootprint, error) {
	perBridge := make(map[string]float64, 3)
	var maxRSS float64
	rssSource := ""

	measureBridge := func(name string) (procMem, error) {
		if err := ctx.Err(); err != nil {
			return procMem{}, err
		}
		addr, err := freeAddr()
		if err != nil {
			return procMem{}, err
		}
		proc, err := startProc(bins[name], map[string]string{
			"BRIDGE_LISTEN_ADDR": addr,
			"AUTH_MODE":          "WORKLOAD_PASSTHROUGH",
			"AUTO_PROVISION_DEV": "true",
			"LOG_LEVEL":          "ERROR",
			"MOCKGCP_ENDPOINT":   "",
		})
		if err != nil {
			return procMem{}, err
		}
		defer proc.stop()

		baseURL := "http://" + addr
		if err := waitReady(ctx, proc, baseURL, 10*time.Second); err != nil {
			return procMem{}, fmt.Errorf("%s readiness: %w", name, err)
		}
		select {
		case <-ctx.Done():
			return procMem{}, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
		return readProcMem(proc.cmd.Process.Pid)
	}

	for _, name := range []string{"aws-dynamodb", "aws-s3-advanced", "secrets-config-kms"} {
		mem, err := measureBridge(name)
		if err != nil {
			return IdleFootprint{}, err
		}
		rssMiB := round2(mem.rssMiB)
		perBridge[name] = rssMiB
		if rssMiB > maxRSS {
			maxRSS = rssMiB
		}
		rssSource = mem.source
	}

	return IdleFootprint{
		IdleRSSMiB:       round2(maxRSS),
		PerBridgeIdleMiB: perBridge,
		BinarySizeMiB:    binSizes,
		RSSSource:        rssSource,
	}, nil
}

func benchSidecarLatency(ctx context.Context, ddbBin string) (SidecarLatency, error) {
	const (
		warmupReqs   = 500
		measuredReqs = 5000
		sigV4Warmup  = 200
		sigV4Reqs    = 1000
	)

	ddbAddr, err := freeAddr()
	if err != nil {
		return SidecarLatency{}, err
	}
	proc, err := startProc(ddbBin, map[string]string{
		"BRIDGE_LISTEN_ADDR": ddbAddr,
		"AUTH_MODE":          "WORKLOAD_PASSTHROUGH",
		"AUTO_PROVISION_DEV": "true",
		"LOG_LEVEL":          "ERROR",
		"MOCKGCP_ENDPOINT":   "",
	})
	if err != nil {
		return SidecarLatency{}, err
	}
	defer proc.stop()

	ddbURL := "http://" + ddbAddr
	if err := waitReady(ctx, proc, ddbURL, 10*time.Second); err != nil {
		return SidecarLatency{}, err
	}

	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        16,
			MaxIdleConnsPerHost: 16,
			IdleConnTimeout:     60 * time.Second,
			DisableKeepAlives:   false,
		},
	}

	// Seed benchmark item into pre-seeded Orders table.
	putBody := []byte(`{"TableName":"Orders","Item":{"PK":{"S":"BENCH#1"},"SK":{"S":"ITEM#1"},"Payload":{"S":"sidecar-bench-payload"}}}`)
	if code, _, err := doAWSJSON(ctx, client, ddbURL+"/", "DynamoDB_20120810.PutItem", "application/x-amz-json-1.0", putBody); err != nil || code != http.StatusOK {
		return SidecarLatency{}, fmt.Errorf("seed PutItem failed: code=%d err=%v", code, err)
	}

	getBody := []byte(`{"TableName":"Orders","Key":{"PK":{"S":"BENCH#1"},"SK":{"S":"ITEM#1"}}}`)

	// Loopback raw HTTP echo baseline server returning an identical DynamoDB GetItem JSON payload.
	echoResp := []byte(`{"Item":{"PK":{"S":"BENCH#1"},"Payload":{"S":"sidecar-bench-payload"},"SK":{"S":"ITEM#1"}}}`)
	echoLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return SidecarLatency{}, err
	}
	echoSrv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
			w.Header().Set("Content-Type", "application/x-amz-json-1.0")
			w.Header().Set("Content-Length", strconv.Itoa(len(echoResp)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(echoResp)
		}),
	}
	go func() { _ = echoSrv.Serve(echoLn) }()
	defer func() { _ = echoSrv.Close() }()
	echoURL := "http://" + echoLn.Addr().String() + "/"

	// Measure raw bridge GetItem latency (passthrough).
	rawNs, err := measurePostLoop(ctx, client, ddbURL+"/", "DynamoDB_20120810.GetItem", "application/x-amz-json-1.0", getBody, warmupReqs, measuredReqs)
	if err != nil {
		return SidecarLatency{}, fmt.Errorf("bridge GetItem loop: %w", err)
	}

	// Measure loopback HTTP echo baseline latency.
	baseNs, err := measurePostLoop(ctx, client, echoURL, "DynamoDB_20120810.GetItem", "application/x-amz-json-1.0", getBody, warmupReqs, measuredReqs)
	if err != nil {
		return SidecarLatency{}, fmt.Errorf("baseline echo loop: %w", err)
	}

	rawP50 := percentileMs(rawNs, 0.50)
	rawP99 := percentileMs(rawNs, 0.99)
	baseP50 := percentileMs(baseNs, 0.50)
	baseP99 := percentileMs(baseNs, 0.99)

	addedP50 := rawP50 - baseP50
	if addedP50 <= 0 {
		addedP50 = 0.001
	}
	addedP99 := rawP99 - baseP99
	if addedP99 <= 0 {
		addedP99 = 0.001
	}

	proc.stop()

	// Measure FEDERATED_PRINCIPAL STS + SigV4 latency using an ephemeral local JWKS + STS endpoint.
	sigP50, sigP99, err := benchFederatedSigV4(ctx, ddbBin, sigV4Warmup, sigV4Reqs)
	if err != nil {
		return SidecarLatency{}, fmt.Errorf("federated sigv4 latency: %w", err)
	}

	return SidecarLatency{
		Bridge:            "aws-dynamodb",
		Operation:         "GetItem",
		WarmupRequests:    warmupReqs,
		MeasuredRequests:  measuredReqs,
		RawP50Ms:          round4(rawP50),
		RawP99Ms:          round4(rawP99),
		BaselineP50Ms:     round4(baseP50),
		BaselineP99Ms:     round4(baseP99),
		P50Ms:             round4(addedP50),
		P99Ms:             round4(addedP99),
		AuthSigV4P50Ms:    round4(sigP50),
		AuthSigV4P99Ms:    round4(sigP99),
		AuthSigV4Requests: sigV4Reqs,
	}, nil
}

func measurePostLoop(ctx context.Context, client *http.Client, targetURL, amzTarget, contentType string, body []byte, warmup, count int) ([]int64, error) {
	for i := 0; i < warmup; i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		code, _, err := doAWSJSON(ctx, client, targetURL, amzTarget, contentType, body)
		if err != nil || code != http.StatusOK {
			return nil, fmt.Errorf("warmup req %d: code=%d err=%v", i, code, err)
		}
	}
	runtime.GC()
	samples := make([]int64, count)
	for i := 0; i < count; i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		t0 := time.Now()
		code, _, err := doAWSJSON(ctx, client, targetURL, amzTarget, contentType, body)
		elapsed := time.Since(t0)
		if err != nil || code != http.StatusOK {
			return nil, fmt.Errorf("measured req %d: code=%d err=%v", i, code, err)
		}
		samples[i] = elapsed.Nanoseconds()
	}
	return samples, nil
}

func doAWSJSON(ctx context.Context, client *http.Client, targetURL, amzTarget, contentType string, body []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", contentType)
	if amzTarget != "" {
		req.Header.Set("X-Amz-Target", amzTarget)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	respBytes, err := io.ReadAll(resp.Body)
	return resp.StatusCode, respBytes, err
}

func benchFederatedSigV4(ctx context.Context, ddbBin string, warmup, count int) (float64, float64, error) {
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return 0, 0, err
	}
	const (
		kid      = "bench-k1"
		issuer   = "https://idp.bench.local"
		audience = "api://gcp-migration-bridge"
	)
	eBytes := big.NewInt(int64(rsaKey.PublicKey.E)).Bytes()
	jwksJSON, _ := json.Marshal(map[string]any{
		"keys": []map[string]any{
			{
				"kty": "RSA",
				"use": "sig",
				"alg": "RS256",
				"kid": kid,
				"n":   base64.RawURLEncoding.EncodeToString(rsaKey.PublicKey.N.Bytes()),
				"e":   base64.RawURLEncoding.EncodeToString(eBytes),
			},
		},
	})

	idpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, 0, err
	}
	idpMux := http.NewServeMux()
	idpMux.HandleFunc("/jwks", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(jwksJSON)
	})
	idpMux.HandleFunc("/v1/token", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"ya29.bench-federated","token_type":"Bearer","expires_in":3600}`))
	})
	idpSrv := &http.Server{Handler: idpMux}
	go func() { _ = idpSrv.Serve(idpLn) }()
	defer func() { _ = idpSrv.Close() }()
	idpBase := "http://" + idpLn.Addr().String()

	ddbAddr, err := freeAddr()
	if err != nil {
		return 0, 0, err
	}
	proc, err := startProc(ddbBin, map[string]string{
		"BRIDGE_LISTEN_ADDR":         ddbAddr,
		"AUTH_MODE":                  "FEDERATED_PRINCIPAL",
		"AUTO_PROVISION_DEV":         "true",
		"LOG_LEVEL":                  "ERROR",
		"MOCKGCP_ENDPOINT":           "",
		"OIDC_JWKS_URI":              idpBase + "/jwks",
		"OIDC_ISSUER":                issuer,
		"OIDC_AUDIENCE":              audience,
		"WORKFORCE_IDENTITY_POOL_ID": "locations/global/workforcePools/bench-pool",
		"STS_ENDPOINT":               idpBase + "/v1/token",
	})
	if err != nil {
		return 0, 0, err
	}
	defer proc.stop()

	ddbURL := "http://" + ddbAddr
	if err := waitReady(ctx, proc, ddbURL, 10*time.Second); err != nil {
		return 0, 0, err
	}

	jwtToken, err := signRS256JWT(rsaKey, kid, issuer, audience, "bench@corp.com")
	if err != nil {
		return 0, 0, err
	}

	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        16,
			MaxIdleConnsPerHost: 16,
			DisableKeepAlives:   false,
		},
	}

	arwiForm := url.Values{
		"Action":           {"AssumeRoleWithWebIdentity"},
		"Version":          {"2011-06-15"},
		"RoleArn":          {"arn:aws:iam::000000000000:role/BenchRW"},
		"RoleSessionName":  {"bench@corp.com"},
		"WebIdentityToken": {jwtToken},
	}.Encode()
	stsReq, err := http.NewRequestWithContext(ctx, http.MethodPost, ddbURL+"/", strings.NewReader(arwiForm))
	if err != nil {
		return 0, 0, err
	}
	stsReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	stsResp, err := client.Do(stsReq)
	if err != nil {
		return 0, 0, err
	}
	stsBody, _ := io.ReadAll(stsResp.Body)
	_ = stsResp.Body.Close()
	if stsResp.StatusCode != http.StatusOK {
		return 0, 0, fmt.Errorf("AssumeRoleWithWebIdentity status=%d body=%s", stsResp.StatusCode, string(stsBody))
	}
	var arwiXML struct {
		Result struct {
			Credentials struct {
				AccessKeyId     string `xml:"AccessKeyId"`
				SecretAccessKey string `xml:"SecretAccessKey"`
				SessionToken    string `xml:"SessionToken"`
			} `xml:"Credentials"`
		} `xml:"AssumeRoleWithWebIdentityResult"`
	}
	if err := xml.Unmarshal(stsBody, &arwiXML); err != nil {
		return 0, 0, fmt.Errorf("unmarshal AssumeRoleWithWebIdentity XML: %w", err)
	}
	creds := arwiXML.Result.Credentials

	putBody := []byte(`{"TableName":"Orders","Item":{"PK":{"S":"BENCH#1"},"SK":{"S":"ITEM#1"},"Payload":{"S":"sigv4-bench"}}}`)
	putReq, err := makeSignedDDBRequest(ctx, ddbURL+"/", ddbAddr, "DynamoDB_20120810.PutItem", putBody, creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, time.Now().UTC())
	if err != nil {
		return 0, 0, err
	}
	putResp, err := client.Do(putReq)
	if err != nil {
		return 0, 0, err
	}
	_, _ = io.Copy(io.Discard, putResp.Body)
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		return 0, 0, fmt.Errorf("signed PutItem status=%d", putResp.StatusCode)
	}

	getBody := []byte(`{"TableName":"Orders","Key":{"PK":{"S":"BENCH#1"},"SK":{"S":"ITEM#1"}}}`)
	for i := 0; i < warmup; i++ {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		req, err := makeSignedDDBRequest(ctx, ddbURL+"/", ddbAddr, "DynamoDB_20120810.GetItem", getBody, creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, time.Now().UTC())
		if err != nil {
			return 0, 0, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return 0, 0, err
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return 0, 0, fmt.Errorf("signed GetItem warmup status=%d", resp.StatusCode)
		}
	}

	samples := make([]int64, count)
	for i := 0; i < count; i++ {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		req, err := makeSignedDDBRequest(ctx, ddbURL+"/", ddbAddr, "DynamoDB_20120810.GetItem", getBody, creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, time.Now().UTC())
		if err != nil {
			return 0, 0, err
		}
		t0 := time.Now()
		resp, err := client.Do(req)
		elapsed := time.Since(t0)
		if err != nil {
			return 0, 0, err
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return 0, 0, fmt.Errorf("signed GetItem status=%d", resp.StatusCode)
		}
		samples[i] = elapsed.Nanoseconds()
	}

	return percentileMs(samples, 0.50), percentileMs(samples, 0.99), nil
}

func signRS256JWT(key *rsa.PrivateKey, kid, iss, aud, sub string) (string, error) {
	now := time.Now().UTC()
	hdrJSON, _ := json.Marshal(map[string]any{
		"alg": "RS256",
		"typ": "JWT",
		"kid": kid,
	})
	payJSON, _ := json.Marshal(map[string]any{
		"iss":   iss,
		"aud":   aud,
		"sub":   sub,
		"email": sub,
		"iat":   now.Unix(),
		"exp":   now.Add(time.Hour).Unix(),
	})
	signingInput := base64.RawURLEncoding.EncodeToString(hdrJSON) + "." + base64.RawURLEncoding.EncodeToString(payJSON)
	sum := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, sum[:])
	if err != nil {
		return "", err
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func makeSignedDDBRequest(ctx context.Context, targetURL, host, amzTarget string, body []byte, akid, secret, sessionToken string, now time.Time) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	amzDate := now.UTC().Format("20060102T150405Z")
	dateStamp := amzDate[:8]
	const (
		region  = "us-east-1"
		service = "dynamodb"
	)

	req.Host = host
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Security-Token", sessionToken)
	req.Header.Set("X-Amz-Target", amzTarget)

	payloadSum := sha256.Sum256(body)
	payloadHex := hex.EncodeToString(payloadSum[:])

	canonHeaders := fmt.Sprintf("content-type:application/x-amz-json-1.0\nhost:%s\nx-amz-date:%s\nx-amz-security-token:%s\nx-amz-target:%s\n",
		host, amzDate, sessionToken, amzTarget)
	signedHeaders := "content-type;host;x-amz-date;x-amz-security-token;x-amz-target"
	canonReq := "POST\n/\n\n" + canonHeaders + "\n" + signedHeaders + "\n" + payloadHex
	canonReqHash := sha256.Sum256([]byte(canonReq))

	scope := dateStamp + "/" + region + "/" + service + "/aws4_request"
	stringToSign := "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + hex.EncodeToString(canonReqHash[:])

	kDate := hmacSHA256Bytes([]byte("AWS4"+secret), []byte(dateStamp))
	kRegion := hmacSHA256Bytes(kDate, []byte(region))
	kService := hmacSHA256Bytes(kRegion, []byte(service))
	kSigning := hmacSHA256Bytes(kService, []byte("aws4_request"))
	sig := hex.EncodeToString(hmacSHA256Bytes(kSigning, []byte(stringToSign)))

	authHdr := fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		akid, scope, signedHeaders, sig)
	req.Header.Set("Authorization", authHdr)
	return req, nil
}

func hmacSHA256Bytes(key, msg []byte) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(msg)
	return mac.Sum(nil)
}

type zeroCopyPatternReader struct {
	remaining int64
	pattern   [64 * 1024]byte
}

func newZeroCopyPatternReader(size int64) *zeroCopyPatternReader {
	r := &zeroCopyPatternReader{remaining: size}
	for i := range r.pattern {
		r.pattern[i] = byte('A' + (i % 26))
	}
	return r
}

func (r *zeroCopyPatternReader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n := copy(p, r.pattern[:])
	r.remaining -= int64(n)
	return n, nil
}

func benchStreamingO1(ctx context.Context, s3Bin string) (StreamingO1, error) {
	var receivedBytes atomic.Int64
	gcsLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return StreamingO1{}, err
	}

	sinkBufPool := sync.Pool{
		New: func() any {
			b := make([]byte, 64*1024)
			return &b
		},
	}

	gcsSrv := &http.Server{
		ReadTimeout:  0,
		WriteTimeout: 0,
		IdleTimeout:  120 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			path := r.URL.Path
			switch {
			case strings.HasPrefix(path, "/upload/storage/v1/b/") && strings.HasSuffix(path, "/o") && r.Method == http.MethodPost:
				bp := sinkBufPool.Get().(*[]byte)
				n, copyErr := io.CopyBuffer(io.Discard, r.Body, *bp)
				sinkBufPool.Put(bp)
				_ = r.Body.Close()
				if copyErr != nil {
					http.Error(w, copyErr.Error(), http.StatusInternalServerError)
					return
				}
				receivedBytes.Add(n)
				objName := r.URL.Query().Get("name")
				bucket := strings.TrimSuffix(strings.TrimPrefix(path, "/upload/storage/v1/b/"), "/o")
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"bucket":         bucket,
					"name":           objName,
					"generation":     "1",
					"metageneration": "1",
					"size":           strconv.FormatInt(n, 10),
					"contentType":    "application/octet-stream",
				})
			case strings.HasPrefix(path, "/storage/v1/b/") && strings.Contains(path, "/o/") && r.Method == http.MethodPatch:
				_, _ = io.Copy(io.Discard, r.Body)
				_ = r.Body.Close()
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{}`))
			case strings.HasPrefix(path, "/storage/v1/b/") && strings.Contains(path, "/o/") && r.Method == http.MethodGet:
				w.WriteHeader(http.StatusNotFound)
			case path == "/storage/v1/b" && r.Method == http.MethodPost:
				var body struct {
					Name string `json:"name"`
				}
				_ = json.NewDecoder(r.Body).Decode(&body)
				_ = r.Body.Close()
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"name":        body.Name,
					"timeCreated": "2026-01-01T00:00:00Z",
				})
			case strings.HasPrefix(path, "/storage/v1/b/") && r.Method == http.MethodGet:
				bucket := strings.TrimPrefix(path, "/storage/v1/b/")
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"name":        bucket,
					"timeCreated": "2026-01-01T00:00:00Z",
				})
			default:
				_, _ = io.Copy(io.Discard, r.Body)
				_ = r.Body.Close()
				w.WriteHeader(http.StatusOK)
			}
		}),
	}
	go func() { _ = gcsSrv.Serve(gcsLn) }()
	defer func() { _ = gcsSrv.Close() }()

	s3Addr, err := freeAddr()
	if err != nil {
		return StreamingO1{}, err
	}
	gcsURL := "http://" + gcsLn.Addr().String()
	proc, err := startProc(s3Bin, map[string]string{
		"BRIDGE_LISTEN_ADDR":    s3Addr,
		"STORAGE_EMULATOR_HOST": gcsURL,
		"AUTH_MODE":             "WORKLOAD_PASSTHROUGH",
		"AUTO_PROVISION_DEV":    "true",
		"LOG_LEVEL":             "ERROR",
		"MOCKGCP_ENDPOINT":      "",
	})
	if err != nil {
		return StreamingO1{}, err
	}
	defer proc.stop()

	s3URL := "http://" + s3Addr
	if err := waitReady(ctx, proc, s3URL, 10*time.Second); err != nil {
		return StreamingO1{}, err
	}

	beforeMem, err := readProcMem(proc.cmd.Process.Pid)
	if err != nil {
		return StreamingO1{}, err
	}

	var peakRSSMu sync.Mutex
	peakRSSMiB := beforeMem.rssMiB
	stopPoll := make(chan struct{})
	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopPoll:
				return
			case <-ticker.C:
				if m, merr := readProcMem(proc.cmd.Process.Pid); merr == nil {
					peakRSSMu.Lock()
					if m.rssMiB > peakRSSMiB {
						peakRSSMiB = m.rssMiB
					}
					peakRSSMu.Unlock()
				}
			}
		}
	}()

	streamClient := &http.Client{
		Timeout: 120 * time.Second,
	}
	reader := newZeroCopyPatternReader(fiveGiBBytes)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, s3URL+"/test-bucket/bench-5gib.bin", reader)
	if err != nil {
		close(stopPoll)
		<-pollDone
		return StreamingO1{}, err
	}
	req.ContentLength = fiveGiBBytes
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("x-amz-content-sha256", "UNSIGNED-PAYLOAD")

	t0 := time.Now()
	resp, err := streamClient.Do(req)
	elapsed := time.Since(t0)
	close(stopPoll)
	<-pollDone
	if err != nil {
		return StreamingO1{}, fmt.Errorf("5 GiB PUT failed: %w", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return StreamingO1{}, fmt.Errorf("5 GiB PUT status=%d body=%s", resp.StatusCode, string(bodyBytes))
	}

	if got := receivedBytes.Load(); got != fiveGiBBytes {
		return StreamingO1{}, fmt.Errorf("GCS sink received %d bytes, want %d", got, fiveGiBBytes)
	}

	afterMem, err := readProcMem(proc.cmd.Process.Pid)
	if err != nil {
		return StreamingO1{}, err
	}
	peakRSSMu.Lock()
	if afterMem.rssMiB > peakRSSMiB {
		peakRSSMiB = afterMem.rssMiB
	}
	peak := peakRSSMiB
	peakRSSMu.Unlock()

	heapGrowth := afterMem.hwmMiB - beforeMem.rssMiB
	if peak-beforeMem.rssMiB > heapGrowth {
		heapGrowth = peak - beforeMem.rssMiB
	}
	if heapGrowth < 0 {
		heapGrowth = 0
	}

	durSec := elapsed.Seconds()
	mib := float64(fiveGiBBytes) / (1024.0 * 1024.0)
	throughputMiBs := mib / durSec
	throughputMbps := (float64(fiveGiBBytes) * 8.0 / 1e6) / durSec

	return StreamingO1{
		Bridge:              "aws-s3-advanced",
		BackendMode:         "HTTPEmulatorBackend (STORAGE_EMULATOR_HOST)",
		StreamSizeGiB:       5.0,
		StreamSizeBytes:     fiveGiBBytes,
		DurationSeconds:     round3(durSec),
		ThroughputMiBPerSec: round2(throughputMiBs),
		ThroughputMbps:      round2(throughputMbps),
		BeforeRSSMiB:        round2(beforeMem.rssMiB),
		AfterRSSMiB:         round2(afterMem.rssMiB),
		StreamingPeakRSSMiB: round2(peak),
		BeforeHWMMiB:        round2(beforeMem.hwmMiB),
		AfterHWMMiB:         round2(afterMem.hwmMiB),
		HeapGrowthMiB:       round2(heapGrowth),
		O1Bounded:           heapGrowth <= 32.0,
	}, nil
}

type mockGCPStats struct {
	SecretAccessCalls int64 `json:"secret_access_calls"`
	TotalRequests     int64 `json:"total_requests"`
}

func fetchMockGCPStats(ctx context.Context, client *http.Client, mockURL string) (mockGCPStats, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, mockURL+"/_debug/stats", nil)
	if err != nil {
		return mockGCPStats{}, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return mockGCPStats{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return mockGCPStats{}, fmt.Errorf("GET /_debug/stats status=%d", resp.StatusCode)
	}
	var st mockGCPStats
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return mockGCPStats{}, err
	}
	return st, nil
}

func benchSecretsCache(ctx context.Context, mockBin, secretsBin string) (SecretsCache, error) {
	mockAddr, err := freeAddr()
	if err != nil {
		return SecretsCache{}, err
	}
	mockProc, err := startProc(mockBin, map[string]string{
		"MOCKGCP_LISTEN_ADDR": mockAddr,
	}, "--listen", mockAddr)
	if err != nil {
		return SecretsCache{}, err
	}
	defer mockProc.stop()

	mockURL := "http://" + mockAddr
	if err := waitReady(ctx, mockProc, mockURL, 10*time.Second); err != nil {
		return SecretsCache{}, err
	}

	secAddr, err := freeAddr()
	if err != nil {
		return SecretsCache{}, err
	}
	secProc, err := startProc(secretsBin, map[string]string{
		"BRIDGE_LISTEN_ADDR": secAddr,
		"MOCKGCP_ENDPOINT":   mockURL,
		"AUTH_MODE":          "WORKLOAD_PASSTHROUGH",
		"AUTO_PROVISION_DEV": "true",
		"LOG_LEVEL":          "ERROR",
	})
	if err != nil {
		return SecretsCache{}, err
	}
	defer secProc.stop()

	secURL := "http://" + secAddr
	if err := waitReady(ctx, secProc, secURL, 10*time.Second); err != nil {
		return SecretsCache{}, err
	}

	const (
		concurrency = 32
		loadDur     = 3 * time.Second
		secretID    = "e2e/db-password"
	)

	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        concurrency * 2,
			MaxIdleConnsPerHost: concurrency * 2,
			IdleConnTimeout:     60 * time.Second,
			DisableKeepAlives:   false,
		},
	}

	beforeStats, err := fetchMockGCPStats(ctx, client, mockURL)
	if err != nil {
		return SecretsCache{}, err
	}

	reqBody := []byte(`{"SecretId":"e2e/db-password"}`)
	// 1 cold warmup request to populate the cache and trigger the single Secret Manager backend RPC.
	code, _, err := doAWSJSON(ctx, client, secURL+"/", "secretsmanager.GetSecretValue", "application/x-amz-json-1.1", reqBody)
	if err != nil || code != http.StatusOK {
		return SecretsCache{}, fmt.Errorf("secrets warmup failed: code=%d err=%v", code, err)
	}

	var okCount, errCount atomic.Int64
	loadCtx, cancel := context.WithTimeout(ctx, loadDur)
	defer cancel()

	var wg sync.WaitGroup
	t0 := time.Now()
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for loadCtx.Err() == nil {
				c, _, reqErr := doAWSJSON(ctx, client, secURL+"/", "secretsmanager.GetSecretValue", "application/x-amz-json-1.1", reqBody)
				if reqErr == nil && c == http.StatusOK {
					okCount.Add(1)
				} else {
					errCount.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(t0)
	if err := ctx.Err(); err != nil {
		return SecretsCache{}, err
	}

	afterStats, err := fetchMockGCPStats(ctx, client, mockURL)
	if err != nil {
		return SecretsCache{}, err
	}

	loadReqs := okCount.Load()
	totalReqs := loadReqs + 1 // include the initial cold request
	backendCalls := afterStats.SecretAccessCalls - beforeStats.SecretAccessCalls
	if backendCalls < 0 {
		backendCalls = 0
	}
	hitRatio := float64(totalReqs-backendCalls) / float64(totalReqs)
	if hitRatio < 0 {
		hitRatio = 0
	}
	rpcReductionPct := hitRatio * 100.0
	achievedRPS := float64(loadReqs) / elapsed.Seconds()

	return SecretsCache{
		Bridge:          "secrets-config-kms",
		SecretID:        secretID,
		Concurrency:     concurrency,
		DurationSeconds: round3(elapsed.Seconds()),
		WarmupRequests:  1,
		TotalRequests:   totalReqs,
		Errors:          errCount.Load(),
		AchievedRPS:     round2(achievedRPS),
		BackendRPCCalls: backendCalls,
		RPCReductionPct: round4(rpcReductionPct),
		CacheHitRatio:   round6(hitRatio),
	}, nil
}

func benchChaosBackpressure(ctx context.Context, mockBin, secretsBin, s3Bin, ddbBin string) (ChaosBackpressure, error) {
	mockAddr, err := freeAddr()
	if err != nil {
		return ChaosBackpressure{}, err
	}
	mockProc, err := startProc(mockBin, map[string]string{
		"MOCKGCP_LISTEN_ADDR": mockAddr,
	}, "--listen", mockAddr)
	if err != nil {
		return ChaosBackpressure{}, err
	}
	defer mockProc.stop()
	mockURL := "http://" + mockAddr
	if err := waitReady(ctx, mockProc, mockURL, 10*time.Second); err != nil {
		return ChaosBackpressure{}, err
	}

	secAddr, err := freeAddr()
	if err != nil {
		return ChaosBackpressure{}, err
	}
	secProc, err := startProc(secretsBin, map[string]string{
		"BRIDGE_LISTEN_ADDR": secAddr,
		"MOCKGCP_ENDPOINT":   mockURL,
		"AUTH_MODE":          "WORKLOAD_PASSTHROUGH",
		"AUTO_PROVISION_DEV": "true",
		"LOG_LEVEL":          "ERROR",
	})
	if err != nil {
		return ChaosBackpressure{}, err
	}
	defer secProc.stop()
	secURL := "http://" + secAddr
	if err := waitReady(ctx, secProc, secURL, 10*time.Second); err != nil {
		return ChaosBackpressure{}, err
	}

	s3Addr, err := freeAddr()
	if err != nil {
		return ChaosBackpressure{}, err
	}
	s3Proc, err := startProc(s3Bin, map[string]string{
		"BRIDGE_LISTEN_ADDR": s3Addr,
		"MOCKGCP_ENDPOINT":   mockURL,
		"AUTH_MODE":          "WORKLOAD_PASSTHROUGH",
		"AUTO_PROVISION_DEV": "true",
		"LOG_LEVEL":          "ERROR",
	})
	if err != nil {
		return ChaosBackpressure{}, err
	}
	defer s3Proc.stop()
	s3URL := "http://" + s3Addr
	if err := waitReady(ctx, s3Proc, s3URL, 10*time.Second); err != nil {
		return ChaosBackpressure{}, err
	}

	ddbAddr, err := freeAddr()
	if err != nil {
		return ChaosBackpressure{}, err
	}
	ddbProc, err := startProc(ddbBin, map[string]string{
		"BRIDGE_LISTEN_ADDR": ddbAddr,
		"MOCKGCP_ENDPOINT":   mockURL,
		"AUTH_MODE":          "WORKLOAD_PASSTHROUGH",
		"AUTO_PROVISION_DEV": "true",
		"LOG_LEVEL":          "ERROR",
	})
	if err != nil {
		return ChaosBackpressure{}, err
	}
	defer ddbProc.stop()
	ddbURL := "http://" + ddbAddr
	if err := waitReady(ctx, ddbProc, ddbURL, 10*time.Second); err != nil {
		return ChaosBackpressure{}, err
	}

	client := &http.Client{Timeout: 5 * time.Second}

	// Ensure test-bucket exists on S3 MemoryBackend and CHAOS#1 item exists on DDB before fault injection.
	if st, _, _, err := doHTTP(ctx, client, http.MethodPut, s3URL+"/test-bucket", nil, nil); err != nil || (st != http.StatusOK && st != http.StatusConflict) {
		return ChaosBackpressure{}, fmt.Errorf("s3 CreateBucket failed: status=%d err=%v", st, err)
	}
	putBody := []byte(`{"TableName":"Orders","Item":{"PK":{"S":"CHAOS#1"},"SK":{"S":"ITEM#1"}}}`)
	if st, _, err := doAWSJSON(ctx, client, ddbURL+"/", "DynamoDB_20120810.PutItem", "application/x-amz-json-1.0", putBody); err != nil || st != http.StatusOK {
		return ChaosBackpressure{}, fmt.Errorf("ddb seed PutItem failed: status=%d err=%v", st, err)
	}

	type scenarioSpec struct {
		name           string
		bridge         string
		service        string
		faultCode      string
		expectedStatus int
		expectedToken  string
		call           func() (int, http.Header, []byte, error)
	}

	specs := []scenarioSpec{
		{
			name:           "secrets_resource_exhausted_429",
			bridge:         "secrets-config-kms",
			service:        "secretmanager",
			faultCode:      "RESOURCE_EXHAUSTED",
			expectedStatus: http.StatusTooManyRequests,
			expectedToken:  "ThrottlingException",
			call: func() (int, http.Header, []byte, error) {
				return doHTTP(ctx, client, http.MethodPost, secURL+"/", map[string]string{
					"Content-Type": "application/x-amz-json-1.1",
					"X-Amz-Target": "secretsmanager.GetSecretValue",
				}, []byte(`{"SecretId":"e2e/db-password"}`))
			},
		},
		{
			name:           "s3_resource_exhausted_503_slowdown",
			bridge:         "aws-s3-advanced",
			service:        "storage",
			faultCode:      "RESOURCE_EXHAUSTED",
			expectedStatus: http.StatusServiceUnavailable,
			expectedToken:  "SlowDown",
			call: func() (int, http.Header, []byte, error) {
				return doHTTP(ctx, client, http.MethodGet, s3URL+"/test-bucket", nil, nil)
			},
		},
		{
			name:           "s3_unavailable_503_slowdown",
			bridge:         "aws-s3-advanced",
			service:        "storage",
			faultCode:      "UNAVAILABLE",
			expectedStatus: http.StatusServiceUnavailable,
			expectedToken:  "SlowDown",
			call: func() (int, http.Header, []byte, error) {
				return doHTTP(ctx, client, http.MethodGet, s3URL+"/test-bucket", nil, nil)
			},
		},
		{
			name:           "secrets_unavailable_503",
			bridge:         "secrets-config-kms",
			service:        "secretmanager",
			faultCode:      "UNAVAILABLE",
			expectedStatus: http.StatusServiceUnavailable,
			expectedToken:  "InternalServiceError",
			call: func() (int, http.Header, []byte, error) {
				return doHTTP(ctx, client, http.MethodPost, secURL+"/", map[string]string{
					"Content-Type": "application/x-amz-json-1.1",
					"X-Amz-Target": "secretsmanager.GetSecretValue",
				}, []byte(`{"SecretId":"e2e/db-password"}`))
			},
		},
		{
			name:           "dynamodb_resource_exhausted_400_throttled",
			bridge:         "aws-dynamodb",
			service:        "firestore",
			faultCode:      "RESOURCE_EXHAUSTED",
			expectedStatus: http.StatusBadRequest,
			expectedToken:  "ProvisionedThroughputExceededException",
			call: func() (int, http.Header, []byte, error) {
				return doHTTP(ctx, client, http.MethodPost, ddbURL+"/", map[string]string{
					"Content-Type": "application/x-amz-json-1.0",
					"X-Amz-Target": "DynamoDB_20120810.GetItem",
				}, []byte(`{"TableName":"Orders","Key":{"PK":{"S":"CHAOS#1"},"SK":{"S":"ITEM#1"}}}`))
			},
		},
	}

	var results []ChaosScenarioResult
	unhandled500 := 0
	panics := 0
	allRecovered := true

	for _, sp := range specs {
		if err := ctx.Err(); err != nil {
			return ChaosBackpressure{}, err
		}
		if err := clearFaults(ctx, client, mockURL); err != nil {
			return ChaosBackpressure{}, err
		}
		if err := injectFault(ctx, client, mockURL, sp.service, sp.faultCode); err != nil {
			return ChaosBackpressure{}, err
		}

		status, hdr, body, callErr := sp.call()
		if callErr != nil {
			panics++
		}
		if status >= 500 && status != sp.expectedStatus {
			unhandled500++
		}

		if err := clearFaults(ctx, client, mockURL); err != nil {
			return ChaosBackpressure{}, err
		}
		recStatus, _, _, recErr := sp.call()
		if recErr != nil {
			panics++
			allRecovered = false
		}
		if recStatus >= 500 {
			unhandled500++
		}
		if recStatus != http.StatusOK {
			allRecovered = false
		}

		passed := callErr == nil &&
			status == sp.expectedStatus &&
			strings.Contains(string(body), sp.expectedToken) &&
			recErr == nil &&
			recStatus == http.StatusOK

		results = append(results, ChaosScenarioResult{
			Name:            sp.name,
			Bridge:          sp.bridge,
			Service:         sp.service,
			FaultCode:       sp.faultCode,
			ExpectedStatus:  sp.expectedStatus,
			ObservedStatus:  status,
			RetryAfter:      hdr.Get("Retry-After"),
			BodyToken:       sp.expectedToken,
			RecoveredStatus: recStatus,
			Passed:          passed,
		})
	}

	for _, p := range []*managedProc{mockProc, secProc, s3Proc, ddbProc} {
		if p.exited() || strings.Contains(p.logs(), "panic:") {
			panics++
		}
	}

	return ChaosBackpressure{
		FaultsTested: []string{
			"429 RESOURCE_EXHAUSTED",
			"503 SlowDown",
			"400 ProvisionedThroughputExceededException",
			"503 UNAVAILABLE",
		},
		Scenarios:         results,
		Unhandled500Count: unhandled500,
		Panics:            panics,
		RecoveryVerified:  allRecovered,
	}, nil
}

func injectFault(ctx context.Context, client *http.Client, mockURL, service, code string) error {
	payload, _ := json.Marshal(map[string]any{
		"service": service,
		"code":    code,
	})
	st, _, body, err := doHTTP(ctx, client, http.MethodPost, mockURL+"/_debug/faults", map[string]string{
		"Content-Type": "application/json",
	}, payload)
	if err != nil {
		return err
	}
	if st != http.StatusCreated && st != http.StatusOK {
		return fmt.Errorf("POST /_debug/faults status=%d body=%s", st, string(body))
	}
	return nil
}

func clearFaults(ctx context.Context, client *http.Client, mockURL string) error {
	st, _, body, err := doHTTP(ctx, client, http.MethodDelete, mockURL+"/_debug/faults", nil, nil)
	if err != nil {
		return err
	}
	if st != http.StatusNoContent && st != http.StatusOK {
		return fmt.Errorf("DELETE /_debug/faults status=%d body=%s", st, string(body))
	}
	return nil
}

func doHTTP(ctx context.Context, client *http.Client, method, rawURL string, headers map[string]string, body []byte) (int, http.Header, []byte, error) {
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, r)
	if err != nil {
		return 0, nil, nil, err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	respBytes, err := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, respBytes, err
}

func percentileMs(samplesNs []int64, q float64) float64 {
	if len(samplesNs) == 0 {
		return 0
	}
	cp := make([]int64, len(samplesNs))
	copy(cp, samplesNs)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	idx := int(float64(len(cp)-1) * q)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return float64(cp[idx]) / 1e6
}

func round2(v float64) float64 {
	return float64(int64(v*100+0.5)) / 100.0
}

func round3(v float64) float64 {
	return float64(int64(v*1000+0.5)) / 1000.0
}

func round4(v float64) float64 {
	return float64(int64(v*10000+0.5)) / 10000.0
}

func round6(v float64) float64 {
	return float64(int64(v*1000000+0.5)) / 1000000.0
}
