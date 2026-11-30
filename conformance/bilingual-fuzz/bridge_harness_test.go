package bilingualfuzz_test

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	database "cloud.google.com/go/spanner/admin/database/apiv1"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	instance "cloud.google.com/go/spanner/admin/instance/apiv1"
	"cloud.google.com/go/spanner/admin/instance/apiv1/instancepb"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	defaultSeedCount  = 100
	stepsPerSeed      = 50
	defaultGCPProject = "demo-project"
	spannerInstanceID = "bridge-instance"
	spannerDatabaseID = "bridge-db"

	envFirestoreEmulator = "FIRESTORE_EMULATOR_HOST"
	envSpannerEmulator   = "SPANNER_EMULATOR_HOST"
	envStorageEmulator   = "STORAGE_EMULATOR_HOST"
	envPubSubEmulator    = "PUBSUB_EMULATOR_HOST"
)

var fuzzSeed = flag.Int64("seed", -1, "deterministic PRNG seed (>= 0 runs a single seed; < 0 runs 100 seeds 0..99)")

func selectedSeeds() []int64 {
	if *fuzzSeed >= 0 {
		return []int64{*fuzzSeed}
	}
	seeds := make([]int64, defaultSeedCount)
	for i := range seeds {
		seeds[i] = int64(i)
	}
	return seeds
}

var (
	binCacheMu  sync.Mutex
	binTempDir  string
	builtBins   = make(map[string]string)
	repoRootDir string
)

func TestMain(m *testing.M) {
	flag.Parse()
	code := m.Run()
	binCacheMu.Lock()
	dir := binTempDir
	binTempDir = ""
	binCacheMu.Unlock()
	if dir != "" {
		_ = os.RemoveAll(dir)
	}
	os.Exit(code)
}

func isCI() bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv("CI")))
	return v == "1" || v == "true" || v == "yes"
}

func projectIDFromEnv() string {
	for _, key := range []string{"GCP_PROJECT_ID", "GOOGLE_CLOUD_PROJECT"} {
		if v := strings.TrimSpace(os.Getenv(key)); v != "" {
			return v
		}
	}
	return defaultGCPProject
}

func stripURLScheme(raw string) string {
	s := strings.TrimSpace(raw)
	s = strings.TrimPrefix(s, "http://")
	s = strings.TrimPrefix(s, "https://")
	return strings.TrimRight(s, "/")
}

func normalizeHTTPURL(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if !strings.HasPrefix(s, "http://") && !strings.HasPrefix(s, "https://") {
		s = "http://" + s
	}
	return strings.TrimRight(s, "/")
}

func checkEmulatorReachable(envName, raw string) error {
	val := strings.TrimSpace(raw)
	if val == "" {
		return fmt.Errorf("%s is unset", envName)
	}
	if envName == envStorageEmulator {
		base := normalizeHTTPURL(val)
		client := &http.Client{Timeout: 2 * time.Second}
		resp, err := client.Get(base + "/storage/v1/b")
		if err != nil {
			return fmt.Errorf("%s (%s) unreachable: %w", envName, base, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("%s (%s) returned HTTP %d", envName, base, resp.StatusCode)
		}
		return nil
	}
	addr := stripURLScheme(val)
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		return fmt.Errorf("%s (%s) unreachable: %w", envName, addr, err)
	}
	_ = conn.Close()
	return nil
}

// requireEmulators enforces fail-closed behavior in CI=true across all 4 emulators,
// and skips cleanly outside CI when the test's required emulator env vars are unset.
func requireEmulators(t *testing.T, needed ...string) {
	t.Helper()
	allRequired := []string{
		envFirestoreEmulator,
		envSpannerEmulator,
		envStorageEmulator,
		envPubSubEmulator,
	}
	if isCI() {
		for _, envName := range allRequired {
			val := strings.TrimSpace(os.Getenv(envName))
			if val == "" {
				t.Fatalf("CI=true fail-closed: required emulator env var %s is unset", envName)
			}
			if err := checkEmulatorReachable(envName, val); err != nil {
				t.Fatalf("CI=true fail-closed: %v", err)
			}
		}
		return
	}
	for _, envName := range needed {
		val := strings.TrimSpace(os.Getenv(envName))
		if val == "" {
			t.Skipf("skipping (CI unset and %s not configured)", envName)
		}
		if err := checkEmulatorReachable(envName, val); err != nil {
			t.Fatalf("emulator %s configured but unreachable: %v", envName, err)
		}
	}
}

func resolveRepoRoot(t *testing.T) string {
	t.Helper()
	binCacheMu.Lock()
	defer binCacheMu.Unlock()
	if repoRootDir != "" {
		return repoRootDir
	}
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd: %v", err)
	}
	root := filepath.Clean(filepath.Join(wd, "..", ".."))
	if _, err := os.Stat(filepath.Join(root, "bridges", "go.mod")); err != nil {
		t.Fatalf("unable to locate repo root from %s: %v", wd, err)
	}
	repoRootDir = root
	return root
}

func buildBridgeBinary(t *testing.T, cmdName string, spannerMultiBackend bool) string {
	t.Helper()
	root := resolveRepoRoot(t)
	cacheKey := cmdName
	if spannerMultiBackend {
		cacheKey += "+spanner"
	}

	binCacheMu.Lock()
	if p, ok := builtBins[cacheKey]; ok {
		binCacheMu.Unlock()
		return p
	}
	if binTempDir == "" {
		dir, err := os.MkdirTemp("", "bilingual-fuzz-bins-*")
		if err != nil {
			binCacheMu.Unlock()
			t.Fatalf("MkdirTemp: %v", err)
		}
		binTempDir = dir
	}
	outPath := filepath.Join(binTempDir, cacheKey)
	binCacheMu.Unlock()

	args := []string{"build"}
	if spannerMultiBackend {
		args = append(args, "-tags", "nosql_multi_backend")
	}
	args = append(args, "-o", outPath, "./cmd/"+cmdName)

	cmd := exec.Command("go", args...)
	cmd.Dir = filepath.Join(root, "bridges")
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOTOOLCHAIN=local")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go build %s (multi=%v) failed: %v\n%s", cmdName, spannerMultiBackend, err, string(out))
	}

	binCacheMu.Lock()
	builtBins[cacheKey] = outPath
	binCacheMu.Unlock()
	return outPath
}

func allocateFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocateFreePort: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

type bridgeSpec struct {
	CmdName             string
	SpannerMultiBackend bool
	BackendProfile      string
	ExtraEnv            map[string]string
	NeedAMQPPort        bool
}

type runningBridge struct {
	Name     string
	Endpoint string
	AMQPAddr string
	cmd      *exec.Cmd
	logs     *lockedBuffer
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.buf.Len() > 256*1024 {
		// Keep bounded tail to avoid unbounded memory growth on long runs.
		tail := append([]byte(nil), b.buf.Bytes()[b.buf.Len()-64*1024:]...)
		b.buf.Reset()
		b.buf.Write(tail)
	}
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func startBridge(t *testing.T, spec bridgeSpec) *runningBridge {
	t.Helper()
	binPath := buildBridgeBinary(t, spec.CmdName, spec.SpannerMultiBackend)
	port := allocateFreePort(t)
	listenAddr := fmt.Sprintf("127.0.0.1:%d", port)
	endpoint := "http://" + listenAddr

	var amqpAddr string
	if spec.NeedAMQPPort {
		amqpPort := allocateFreePort(t)
		amqpAddr = fmt.Sprintf("127.0.0.1:%d", amqpPort)
	}

	envMap := make(map[string]string)
	for _, entry := range os.Environ() {
		if k, v, ok := strings.Cut(entry, "="); ok {
			envMap[k] = v
		}
	}
	delete(envMap, "BRIDGE_STORE_DRIVER")
	delete(envMap, "MOCKGCP_ENDPOINT")

	if fs := strings.TrimSpace(envMap[envFirestoreEmulator]); fs != "" {
		envMap[envFirestoreEmulator] = stripURLScheme(fs)
	}
	if sp := strings.TrimSpace(envMap[envSpannerEmulator]); sp != "" {
		envMap[envSpannerEmulator] = stripURLScheme(sp)
	}
	if ps := strings.TrimSpace(envMap[envPubSubEmulator]); ps != "" {
		envMap[envPubSubEmulator] = stripURLScheme(ps)
	}
	if st := strings.TrimSpace(envMap[envStorageEmulator]); st != "" {
		envMap[envStorageEmulator] = normalizeHTTPURL(st)
	}

	envMap["BRIDGE_LISTEN_ADDR"] = listenAddr
	envMap["BRIDGE_PUBLIC_ENDPOINT"] = endpoint
	envMap["AUTH_MODE"] = "WORKLOAD_PASSTHROUGH"
	envMap["SCHEMA_MODE"] = "BILINGUAL_NATIVE"
	envMap["DATA_MODE"] = "BILINGUAL_NATIVE"
	envMap["MESSAGE_MODE"] = "BILINGUAL_NATIVE"
	envMap["AUTO_PROVISION_DEV"] = "true"
	envMap["BRIDGE_SEMANTIC_MODE"] = "strict"
	envMap["GCP_PROJECT_ID"] = projectIDFromEnv()
	envMap["GOOGLE_CLOUD_PROJECT"] = projectIDFromEnv()
	envMap["GCP_REGION"] = "us-central1"
	envMap["LOG_LEVEL"] = "warn"
	if spec.BackendProfile != "" {
		envMap["BACKEND_PROFILE"] = spec.BackendProfile
	}
	if amqpAddr != "" {
		envMap["AMQP_TCP_ADDR"] = amqpAddr
	}
	for k, v := range spec.ExtraEnv {
		if v == "" {
			delete(envMap, k)
		} else {
			envMap[k] = v
		}
	}

	envList := make([]string, 0, len(envMap))
	for k, v := range envMap {
		envList = append(envList, k+"="+v)
	}

	logs := &lockedBuffer{}
	cmd := exec.Command(binPath)
	cmd.Env = envList
	cmd.Stdout = logs
	cmd.Stderr = logs

	if err := cmd.Start(); err != nil {
		t.Fatalf("start bridge %s: %v", spec.CmdName, err)
	}

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- cmd.Wait()
	}()

	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Signal(syscall.SIGTERM)
			select {
			case <-waitDone:
			case <-time.After(2 * time.Second):
				_ = cmd.Process.Kill()
				select {
				case <-waitDone:
				case <-time.After(2 * time.Second):
				}
			}
		}
	})

	readyURL := endpoint + "/healthz/ready"
	client := &http.Client{Timeout: 500 * time.Millisecond}
	deadline := time.Now().Add(20 * time.Second)
	var lastErr string
	for time.Now().Before(deadline) {
		select {
		case err := <-waitDone:
			t.Fatalf("bridge %s exited prematurely (%v)\nlogs:\n%s", spec.CmdName, err, logs.String())
		default:
		}
		resp, err := client.Get(readyURL)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return &runningBridge{
					Name:     spec.CmdName,
					Endpoint: endpoint,
					AMQPAddr: amqpAddr,
					cmd:      cmd,
					logs:     logs,
				}
			}
			lastErr = fmt.Sprintf("HTTP %d", resp.StatusCode)
		} else {
			lastErr = err.Error()
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("bridge %s failed readiness check at %s (%s)\nlogs:\n%s", spec.CmdName, readyURL, lastErr, logs.String())
	return nil
}

func ensureSpannerSchema(ctx context.Context, t *testing.T, proj, instID, dbID string) {
	t.Helper()
	emuHost := stripURLScheme(os.Getenv(envSpannerEmulator))
	if emuHost == "" {
		t.Fatalf("%s must be set for Spanner bootstrap", envSpannerEmulator)
	}
	clientOpts := []option.ClientOption{
		option.WithEndpoint(emuHost),
		option.WithoutAuthentication(),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
	}

	instAdmin, err := instance.NewInstanceAdminClient(ctx, clientOpts...)
	if err != nil {
		t.Fatalf("NewInstanceAdminClient: %v", err)
	}
	defer instAdmin.Close()

	instOp, err := instAdmin.CreateInstance(ctx, &instancepb.CreateInstanceRequest{
		Parent:     "projects/" + proj,
		InstanceId: instID,
		Instance: &instancepb.Instance{
			Config:      fmt.Sprintf("projects/%s/instanceConfigs/emulator-config", proj),
			DisplayName: instID,
			NodeCount:   1,
		},
	})
	if err != nil {
		if status.Code(err) != codes.AlreadyExists {
			t.Fatalf("CreateInstance(%s): %v", instID, err)
		}
	} else if _, err := instOp.Wait(ctx); err != nil && status.Code(err) != codes.AlreadyExists {
		t.Fatalf("CreateInstance.Wait(%s): %v", instID, err)
	}

	dbAdmin, err := database.NewDatabaseAdminClient(ctx, clientOpts...)
	if err != nil {
		t.Fatalf("NewDatabaseAdminClient: %v", err)
	}
	defer dbAdmin.Close()

	ddl := "CREATE TABLE bridge_documents (" +
		"collection STRING(1024) NOT NULL, " +
		"doc_id STRING(2048) NOT NULL, " +
		"fields_json JSON NOT NULL, " +
		"update_time TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true), " +
		"expire_at TIMESTAMP, " +
		"lsn INT64 NOT NULL" +
		") PRIMARY KEY (collection, doc_id)"

	dbOp, err := dbAdmin.CreateDatabase(ctx, &databasepb.CreateDatabaseRequest{
		Parent:          fmt.Sprintf("projects/%s/instances/%s", proj, instID),
		CreateStatement: fmt.Sprintf("CREATE DATABASE `%s`", dbID),
		ExtraStatements: []string{ddl},
	})
	if err != nil {
		if status.Code(err) != codes.AlreadyExists {
			t.Fatalf("CreateDatabase(%s): %v", dbID, err)
		}
		// Ensure table exists in case DB existed without bridge_documents.
		updOp, uerr := dbAdmin.UpdateDatabaseDdl(ctx, &databasepb.UpdateDatabaseDdlRequest{
			Database:   fmt.Sprintf("projects/%s/instances/%s/databases/%s", proj, instID, dbID),
			Statements: []string{ddl},
		})
		if uerr == nil {
			_ = updOp.Wait(ctx)
		} else if !errors.Is(uerr, context.Canceled) && status.Code(uerr) != codes.FailedPrecondition && status.Code(uerr) != codes.AlreadyExists {
			// Emulator returns FailedPrecondition when table already exists.
			t.Logf("UpdateDatabaseDdl notice: %v", uerr)
		}
		return
	}
	if _, err := dbOp.Wait(ctx); err != nil && status.Code(err) != codes.AlreadyExists {
		t.Fatalf("CreateDatabase.Wait(%s): %v", dbID, err)
	}
}
