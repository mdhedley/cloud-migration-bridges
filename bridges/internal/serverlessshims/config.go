package serverlessshims

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
)

const (
	DefaultListenAddr        = "127.0.0.1:8080"
	DefaultRuntimeListenAddr = "127.0.0.1:9001"

	DefaultTimeoutSeconds    = 300
	DefaultDeadlineMarginMs  = 250
	DefaultMaxConcurrency    = 1
	DefaultMaxSyncBodyBytes  = 6 * 1024 * 1024  // 6 MiB
	DefaultMaxAsyncBodyBytes = 10 * 1024 * 1024 // 10 MiB

	EnvRuntimeListenAddr   = "LAMBDA_RUNTIME_LISTEN_ADDR"
	EnvAWSLambdaRuntimeAPI = "AWS_LAMBDA_RUNTIME_API"
	EnvShimHTTPFormat      = "SHIM_HTTP_FORMAT"
	EnvShimPubSubTarget    = "SHIM_PUBSUB_TARGET"
	EnvShimTimeoutSeconds  = "SHIM_TIMEOUT_SECONDS"
	EnvCloudRunTimeoutSecs = "CLOUD_RUN_TIMEOUT_SECONDS"
	EnvShimDeadlineMargin  = "SHIM_DEADLINE_MARGIN_MS"
	EnvShimMaxConcurrency  = "SHIM_MAX_CONCURRENCY"
	EnvShimMaxSyncBody     = "SHIM_MAX_SYNC_BODY_BYTES"
	EnvShimSourceRuntime   = "SHIM_SOURCE_RUNTIME"
	EnvLambdaFunctionName  = "LAMBDA_FUNCTION_NAME"
	EnvKService            = "K_SERVICE"
	EnvKRevision           = "K_REVISION"
	EnvCloudRunMemoryMB    = "CLOUD_RUN_MEMORY_MB"
	EnvFirestoreEmulator   = "FIRESTORE_EMULATOR_HOST"
	EnvAzureUpstreamURL    = "AZURE_FUNCTIONS_UPSTREAM_URL"
)

type HTTPFormat string

const (
	HTTPFormatAPIGWV2     HTTPFormat = "APIGW_V2"
	HTTPFormatAPIGWV1     HTTPFormat = "APIGW_V1"
	HTTPFormatALB         HTTPFormat = "ALB"
	HTTPFormatFunctionURL HTTPFormat = "FUNCTION_URL"
)

type PubSubTarget string

const (
	PubSubTargetSQS     PubSubTarget = "SQS"
	PubSubTargetSNS     PubSubTarget = "SNS"
	PubSubTargetKinesis PubSubTarget = "KINESIS"
)

type SourceRuntime string

const (
	SourceRuntimeAWSLambda      SourceRuntime = "aws-lambda"
	SourceRuntimeAzureFunctions SourceRuntime = "azure-functions"
)

// Config holds validated runtime configuration for 12-serverless-runtime-shims.
type Config struct {
	Base              bridgecore.Config
	RuntimeListenAddr string
	HTTPFormat        HTTPFormat
	PubSubTarget      PubSubTarget
	TimeoutSeconds    int
	DeadlineMarginMs  int
	MaxConcurrency    int
	MaxSyncBodyBytes  int
	MaxAsyncBodyBytes int
	SourceRuntime     SourceRuntime
	FunctionName      string
	FunctionRevision  string
	AWSRegion         string
	AWSAccountID      string
	MemoryMB          int
	AzureUpstreamURL  string
}

// ConfigFromEnv parses and validates Config from the process environment.
func ConfigFromEnv(base bridgecore.Config, _ *bridgeboot.Runtime) (Config, error) {
	return ConfigFromLookup(base, os.LookupEnv)
}

// ConfigFromLookup parses and validates Config using lookup.
func ConfigFromLookup(base bridgecore.Config, lookup func(string) (string, bool)) (Config, error) {
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}
	if base.ListenAddr == "" {
		base.ListenAddr = DefaultListenAddr
	}

	cfg := Config{
		Base:              base,
		RuntimeListenAddr: DefaultRuntimeListenAddr,
		HTTPFormat:        HTTPFormatAPIGWV2,
		PubSubTarget:      PubSubTargetSQS,
		TimeoutSeconds:    DefaultTimeoutSeconds,
		DeadlineMarginMs:  DefaultDeadlineMarginMs,
		MaxConcurrency:    DefaultMaxConcurrency,
		MaxSyncBodyBytes:  DefaultMaxSyncBodyBytes,
		MaxAsyncBodyBytes: DefaultMaxAsyncBodyBytes,
		SourceRuntime:     SourceRuntimeAWSLambda,
		FunctionName:      "serverless-runtime-shims",
		FunctionRevision:  "$LATEST",
		AWSRegion:         base.STS.AWSRegion,
		AWSAccountID:      base.STS.AWSAccountID,
		MemoryMB:          readCgroupMemoryMB(),
	}
	if cfg.AWSRegion == "" {
		cfg.AWSRegion = "us-east-1"
	}
	if cfg.AWSAccountID == "" {
		cfg.AWSAccountID = "000000000000"
	}

	if raw, ok := lookup(EnvRuntimeListenAddr); ok && strings.TrimSpace(raw) != "" {
		cfg.RuntimeListenAddr = normalizeHostPort(raw)
	} else if raw, ok := lookup(EnvAWSLambdaRuntimeAPI); ok && strings.TrimSpace(raw) != "" {
		cfg.RuntimeListenAddr = normalizeHostPort(raw)
	}

	isLoopback, err := auth.IsLoopbackListenAddr(cfg.RuntimeListenAddr)
	if err != nil {
		return Config{}, fmt.Errorf("serverlessshims: invalid runtime listen addr %q: %w", cfg.RuntimeListenAddr, err)
	}
	if !isLoopback {
		return Config{}, fmt.Errorf("serverlessshims: runtime API listener %q must bind strictly to loopback (127.0.0.1 / ::1 / localhost)", cfg.RuntimeListenAddr)
	}

	// Guard against :8080 collision with Firestore emulator on host loopback.
	firestoreHost := strings.TrimSpace(base.Emulators.Firestore)
	if firestoreHost == "" {
		if raw, ok := lookup(EnvFirestoreEmulator); ok {
			firestoreHost = strings.TrimSpace(raw)
		}
	}
	if firestoreHost != "" {
		if err := checkListenCollision(base.ListenAddr, firestoreHost); err != nil {
			return Config{}, err
		}
	}

	if raw, ok := lookup(EnvShimHTTPFormat); ok && strings.TrimSpace(raw) != "" {
		f, err := ParseHTTPFormat(raw)
		if err != nil {
			return Config{}, err
		}
		cfg.HTTPFormat = f
	}
	if raw, ok := lookup(EnvShimPubSubTarget); ok && strings.TrimSpace(raw) != "" {
		t, err := ParsePubSubTarget(raw)
		if err != nil {
			return Config{}, err
		}
		cfg.PubSubTarget = t
	}
	if raw, ok := lookup(EnvShimTimeoutSeconds); ok && strings.TrimSpace(raw) != "" {
		n, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || n <= 0 {
			return Config{}, fmt.Errorf("serverlessshims: invalid %s=%q", EnvShimTimeoutSeconds, raw)
		}
		cfg.TimeoutSeconds = n
	} else if raw, ok := lookup(EnvCloudRunTimeoutSecs); ok && strings.TrimSpace(raw) != "" {
		n, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || n <= 0 {
			return Config{}, fmt.Errorf("serverlessshims: invalid %s=%q", EnvCloudRunTimeoutSecs, raw)
		}
		cfg.TimeoutSeconds = n
	}
	if raw, ok := lookup(EnvShimDeadlineMargin); ok && strings.TrimSpace(raw) != "" {
		n, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || n < 0 {
			return Config{}, fmt.Errorf("serverlessshims: invalid %s=%q", EnvShimDeadlineMargin, raw)
		}
		cfg.DeadlineMarginMs = n
	}
	if raw, ok := lookup(EnvShimMaxConcurrency); ok && strings.TrimSpace(raw) != "" {
		n, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || n < 1 {
			return Config{}, fmt.Errorf("serverlessshims: invalid %s=%q", EnvShimMaxConcurrency, raw)
		}
		cfg.MaxConcurrency = n
	}
	if raw, ok := lookup(EnvShimMaxSyncBody); ok && strings.TrimSpace(raw) != "" {
		n, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || n < 1024 {
			return Config{}, fmt.Errorf("serverlessshims: invalid %s=%q", EnvShimMaxSyncBody, raw)
		}
		cfg.MaxSyncBodyBytes = n
	}
	if raw, ok := lookup(EnvShimSourceRuntime); ok && strings.TrimSpace(raw) != "" {
		sr := SourceRuntime(strings.ToLower(strings.TrimSpace(raw)))
		if sr != SourceRuntimeAWSLambda && sr != SourceRuntimeAzureFunctions {
			return Config{}, fmt.Errorf("serverlessshims: invalid %s=%q", EnvShimSourceRuntime, raw)
		}
		cfg.SourceRuntime = sr
	}
	if raw, ok := lookup(EnvLambdaFunctionName); ok && strings.TrimSpace(raw) != "" {
		cfg.FunctionName = strings.TrimSpace(raw)
	} else if raw, ok := lookup(EnvKService); ok && strings.TrimSpace(raw) != "" {
		cfg.FunctionName = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvKRevision); ok && strings.TrimSpace(raw) != "" {
		cfg.FunctionRevision = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvCloudRunMemoryMB); ok && strings.TrimSpace(raw) != "" {
		n, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || n <= 0 {
			return Config{}, fmt.Errorf("serverlessshims: invalid %s=%q", EnvCloudRunMemoryMB, raw)
		}
		cfg.MemoryMB = n
	}
	if raw, ok := lookup(EnvAzureUpstreamURL); ok && strings.TrimSpace(raw) != "" {
		cfg.AzureUpstreamURL = strings.TrimRight(strings.TrimSpace(raw), "/")
	}

	return cfg, nil
}

// ParseHTTPFormat parses an inbound or configured HTTP event format.
func ParseHTTPFormat(raw string) (HTTPFormat, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "", "APIGW_V2":
		return HTTPFormatAPIGWV2, nil
	case "APIGW_V1":
		return HTTPFormatAPIGWV1, nil
	case "ALB":
		return HTTPFormatALB, nil
	case "FUNCTION_URL":
		return HTTPFormatFunctionURL, nil
	default:
		return "", fmt.Errorf("serverlessshims: unsupported HTTP format %q", raw)
	}
}

// ParsePubSubTarget parses a Pub/Sub push target envelope type.
func ParsePubSubTarget(raw string) (PubSubTarget, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "", "SQS":
		return PubSubTargetSQS, nil
	case "SNS":
		return PubSubTargetSNS, nil
	case "KINESIS":
		return PubSubTargetKinesis, nil
	default:
		return "", fmt.Errorf("serverlessshims: unsupported Pub/Sub target %q", raw)
	}
}

func (c Config) FunctionARN() string {
	return fmt.Sprintf("arn:aws:lambda:%s:%s:function:%s:%s", c.AWSRegion, c.AWSAccountID, c.FunctionName, c.FunctionRevision)
}

func normalizeHostPort(raw string) string {
	s := strings.TrimSpace(raw)
	s = strings.TrimPrefix(s, "http://")
	s = strings.TrimPrefix(s, "https://")
	if idx := strings.IndexByte(s, '/'); idx >= 0 {
		s = s[:idx]
	}
	return strings.TrimSpace(s)
}

func checkListenCollision(listenAddr, firestoreEmulator string) error {
	lHost, lPort, err1 := net.SplitHostPort(normalizeHostPort(listenAddr))
	fHost, fPort, err2 := net.SplitHostPort(normalizeHostPort(firestoreEmulator))
	if err1 != nil || err2 != nil || lPort == "" || fPort == "" || lPort == "0" {
		return nil
	}
	if lPort != fPort {
		return nil
	}
	if hostsOverlap(lHost, fHost) {
		return fmt.Errorf(
			"serverlessshims: FIRESTORE_EMULATOR_HOST (%q) collides with BRIDGE_LISTEN_ADDR (%q) on port %s; override FIRESTORE_EMULATOR_HOST or BRIDGE_LISTEN_ADDR to a non-colliding port",
			firestoreEmulator, listenAddr, lPort,
		)
	}
	return nil
}

func hostsOverlap(a, b string) bool {
	na := normalizeLocalHost(a)
	nb := normalizeLocalHost(b)
	if na == "" || nb == "" {
		return true
	}
	return na == nb
}

func normalizeLocalHost(h string) string {
	s := strings.ToLower(strings.TrimSpace(strings.Trim(h, "[]")))
	switch s {
	case "", "0.0.0.0", "::":
		return ""
	case "localhost", "127.0.0.1", "::1":
		return "loopback"
	default:
		return s
	}
}

func readCgroupMemoryMB() int {
	raw, err := os.ReadFile("/sys/fs/cgroup/memory.max")
	if err != nil {
		return 512
	}
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "max" {
		return 512
	}
	bytes, err := strconv.ParseInt(s, 10, 64)
	if err != nil || bytes <= 0 {
		return 512
	}
	mb := int(bytes / (1024 * 1024))
	if mb < 128 {
		return 128
	}
	return mb
}
