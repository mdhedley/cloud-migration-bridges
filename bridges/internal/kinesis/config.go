package kinesis

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

const (
	DefaultListenAddr        = "127.0.0.1:8087"
	DefaultVirtualShardCount = 4
	MaxVirtualShardCount     = 1024
	DefaultMaxRecordBytes    = 1048576  // 1 MiB (Data + PartitionKey)
	MaxAllowedRecordBytes    = 10485760 // 10 MiB
	MaxPutRecordsCount       = 500
	MaxPutRecordsBatchBytes  = 5 * 1024 * 1024 // 5 MiB
	DefaultRetentionHours    = 24
	MaxRetentionHours        = 8760
	DefaultE2EStreamName     = "e2e-stream"
	DefaultEFOConsumerName   = "default-efo"
	IteratorTTL              = 300 * time.Second
	EFOKeepaliveInterval     = 5 * time.Second
	EFOMaxWindow             = 295 * time.Second
)

// StreamSeed defines a declaratively seeded Kinesis stream.
type StreamSeed struct {
	Name              string   `json:"name"`
	VirtualShardCount int      `json:"virtualShardCount,omitempty"`
	RetentionHours    int      `json:"retentionHours,omitempty"`
	EFOConsumers      []string `json:"efoConsumers,omitempty"`
}

// Config configures the 07-aws-kinesis Stage 1 bridge.
type Config struct {
	BridgeName         string
	TerraformModule    string
	ListenAddr         string
	GCPProjectID       string
	GCPRegion          string
	AWSRegion          string
	AWSAccountID       string
	SchemaMode         codec.SchemaMode
	KPLDeaggregate     bool
	VirtualShardCount  int
	MaxRecordBytes     int
	SeedE2ETopology    bool
	MockGCPEndpoint    string
	PubSubEmulatorHost string
	IteratorHMACKey    []byte
	FaultChecker       *bridgeboot.FaultChecker
	Metrics            *telemetry.Metrics
	SeedStreams        []StreamSeed
}

// ConfigFromEnv builds Config from bridgecore.Config and Kinesis environment variables.
func ConfigFromEnv(cfg bridgecore.Config, rt *bridgeboot.Runtime) (Config, error) {
	projectID := strings.TrimSpace(cfg.GCPProjectID)
	if projectID == "" {
		projectID = "demo-cloud-migration-bridges"
	}
	region := strings.TrimSpace(cfg.GCPRegion)
	if region == "" {
		region = "us-central1"
	}
	awsRegion := strings.TrimSpace(cfg.STS.AWSRegion)
	if awsRegion == "" {
		awsRegion = "us-east-1"
	}
	awsAcct := strings.TrimSpace(cfg.STS.AWSAccountID)
	if awsAcct == "" {
		awsAcct = "000000000000"
	}

	shardCount := DefaultVirtualShardCount
	if raw := strings.TrimSpace(os.Getenv("VIRTUAL_SHARD_COUNT")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > MaxVirtualShardCount {
			return Config{}, fmt.Errorf("kinesis: invalid VIRTUAL_SHARD_COUNT %q (must be 1..%d)", raw, MaxVirtualShardCount)
		}
		shardCount = n
	}

	maxRecordBytes := DefaultMaxRecordBytes
	if raw := strings.TrimSpace(os.Getenv("MAX_RECORD_BYTES")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1024 || n > MaxAllowedRecordBytes {
			return Config{}, fmt.Errorf("kinesis: invalid MAX_RECORD_BYTES %q (must be 1024..%d)", raw, MaxAllowedRecordBytes)
		}
		maxRecordBytes = n
	}

	kplDeagg := cfg.SchemaMode != codec.SchemaModeStrictEnvelope
	if raw := strings.TrimSpace(os.Getenv("KPL_DEAGGREGATE")); raw != "" {
		b, err := strconv.ParseBool(raw)
		if err != nil {
			return Config{}, fmt.Errorf("kinesis: invalid KPL_DEAGGREGATE %q: %w", raw, err)
		}
		if cfg.SchemaMode == codec.SchemaModeStrictEnvelope {
			kplDeagg = false
		} else {
			kplDeagg = b
		}
	}

	seedE2E := parseEnvBool("BRIDGE_SEED_E2E_TOPOLOGY", true)

	mockURL, _ := cfg.Emulators.HTTPEndpoint(gcpclient.ServiceMockGCP)
	psHost, _ := cfg.Emulators.GRPCTarget(gcpclient.ServicePubSub)
	if isSelfAddress(psHost, cfg.ListenAddr) {
		psHost = ""
	}

	var seeds []StreamSeed
	if seedE2E {
		seeds = DefaultE2ESeedTopology(shardCount)
	}
	if customStream := strings.TrimSpace(os.Getenv("E2E_KINESIS_STREAM")); customStream != "" {
		seeds = mergeStreamSeeds(seeds, []StreamSeed{{
			Name:              customStream,
			VirtualShardCount: shardCount,
			RetentionHours:    DefaultRetentionHours,
			EFOConsumers:      []string{DefaultEFOConsumerName},
		}})
	}
	if rawStreams := strings.TrimSpace(os.Getenv("KINESIS_STREAMS_JSON")); rawStreams != "" {
		var parsed []StreamSeed
		if err := json.Unmarshal([]byte(rawStreams), &parsed); err != nil {
			return Config{}, fmt.Errorf("kinesis: invalid KINESIS_STREAMS_JSON: %w", err)
		}
		seeds = mergeStreamSeeds(seeds, parsed)
	}

	hmacKey := loadHMACKey(os.Getenv("KINESIS_ITERATOR_HMAC_KEY"))

	var (
		fc      *bridgeboot.FaultChecker
		metrics *telemetry.Metrics
	)
	if rt != nil {
		fc = rt.FaultChecker
		if rt.Telemetry != nil {
			metrics = rt.Telemetry.Metrics
		}
	}

	return Config{
		BridgeName:         cfg.BridgeName,
		TerraformModule:    "//terraform/modules/aws-kinesis",
		ListenAddr:         cfg.ListenAddr,
		GCPProjectID:       projectID,
		GCPRegion:          region,
		AWSRegion:          awsRegion,
		AWSAccountID:       awsAcct,
		SchemaMode:         cfg.SchemaMode,
		KPLDeaggregate:     kplDeagg,
		VirtualShardCount:  shardCount,
		MaxRecordBytes:     maxRecordBytes,
		SeedE2ETopology:    seedE2E,
		MockGCPEndpoint:    mockURL,
		PubSubEmulatorHost: psHost,
		IteratorHMACKey:    hmacKey,
		FaultChecker:       fc,
		Metrics:            metrics,
		SeedStreams:        seeds,
	}, nil
}

// DefaultE2ESeedTopology returns the pre-seeded stream and default EFO consumer
// so AUTO_PROVISION_DEV=false works immediately for E2E and KCL/EFO consumers.
func DefaultE2ESeedTopology(shardCount int) []StreamSeed {
	if shardCount <= 0 {
		shardCount = DefaultVirtualShardCount
	}
	return []StreamSeed{
		{
			Name:              DefaultE2EStreamName,
			VirtualShardCount: shardCount,
			RetentionHours:    DefaultRetentionHours,
			EFOConsumers:      []string{DefaultEFOConsumerName},
		},
	}
}

func mergeStreamSeeds(base, extra []StreamSeed) []StreamSeed {
	out := make([]StreamSeed, 0, len(base)+len(extra))
	seen := make(map[string]int, len(base))
	for _, s := range base {
		seen[s.Name] = len(out)
		out = append(out, s)
	}
	for _, s := range extra {
		if s.Name == "" {
			continue
		}
		if s.VirtualShardCount <= 0 {
			s.VirtualShardCount = DefaultVirtualShardCount
		}
		if s.RetentionHours <= 0 {
			s.RetentionHours = DefaultRetentionHours
		}
		if idx, ok := seen[s.Name]; ok {
			out[idx] = s
		} else {
			seen[s.Name] = len(out)
			out = append(out, s)
		}
	}
	return out
}

func loadHMACKey(raw string) []byte {
	trimmed := strings.TrimSpace(raw)
	if trimmed != "" {
		if b, err := hex.DecodeString(trimmed); err == nil && len(b) >= 16 {
			return b
		}
		sum := sha256.Sum256([]byte(trimmed))
		return sum[:]
	}
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		sum := sha256.Sum256([]byte("kinesis-ephemeral-iterator-fallback"))
		return sum[:]
	}
	return b
}

func isSelfAddress(targetHostPort, listenAddr string) bool {
	target := strings.TrimSpace(targetHostPort)
	if target == "" {
		return false
	}
	target = strings.TrimPrefix(strings.TrimPrefix(target, "http://"), "https://")
	listen := strings.TrimSpace(listenAddr)
	if listen == "" {
		listen = DefaultListenAddr
	}
	tHost, tPort, errT := net.SplitHostPort(target)
	lHost, lPort, errL := net.SplitHostPort(listen)
	if errT != nil || errL != nil {
		return strings.EqualFold(target, listen)
	}
	if tPort != lPort {
		return false
	}
	tLoop := tHost == "" || tHost == "127.0.0.1" || strings.EqualFold(tHost, "localhost") || tHost == "::1" || tHost == "0.0.0.0"
	lLoop := lHost == "" || lHost == "127.0.0.1" || strings.EqualFold(lHost, "localhost") || lHost == "::1" || lHost == "0.0.0.0"
	return strings.EqualFold(tHost, lHost) || (tLoop && lLoop)
}

func parseEnvBool(name string, def bool) bool {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}

// HealthCheck verifies optional external Pub/Sub emulator reachability.
func (c Config) HealthCheck(ctx context.Context) error {
	if c.PubSubEmulatorHost == "" {
		return nil
	}
	d := net.Dialer{Timeout: 250 * time.Millisecond}
	conn, err := d.DialContext(ctx, "tcp", c.PubSubEmulatorHost)
	if err != nil {
		return fmt.Errorf("dial pubsub emulator %s: %w", c.PubSubEmulatorHost, err)
	}
	_ = conn.Close()
	return nil
}
