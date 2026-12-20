package sqssns

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/semantics"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

const (
	DefaultMaxMessageBytes   = 262144 // 256 KiB (E2E-T2-F15-01 / E2E-T2-F15-02)
	MinMessageBytes          = 1024
	MaxAllowedMessageBytes   = 10485760
	MaxBatchEntries          = 10
	MaxVisibilityTimeoutSecs = 43200
	MaxWaitTimeSeconds       = 20
	MaxDelaySeconds          = 900
	DefaultVisibilitySecs    = 30
	MinRetentionSecs         = 60
	DefaultRetentionSecs     = 345600
	MaxRetentionSecs         = 1209600
	PurgeCooldown            = 60 * time.Second
	FIFODedupTTL             = 5 * time.Minute
)

// RedrivePolicy configures SQS dead-letter queue routing.
type RedrivePolicy struct {
	MaxReceiveCount  int    `json:"maxReceiveCount"`
	DeadLetterTarget string `json:"deadLetterTarget"`
}

// QueueSeed defines a declaratively provisioned SQS queue.
type QueueSeed struct {
	Name                      string         `json:"name"`
	Fifo                      bool           `json:"fifo,omitempty"`
	ContentBasedDeduplication bool           `json:"contentBasedDeduplication,omitempty"`
	VisibilityTimeoutSeconds  int            `json:"visibilityTimeoutSeconds,omitempty"`
	MessageRetentionSeconds   int            `json:"messageRetentionSeconds,omitempty"`
	DelaySeconds              int            `json:"delaySeconds,omitempty"`
	ReceiveWaitTimeSeconds    int            `json:"receiveWaitTimeSeconds,omitempty"`
	RedrivePolicy             *RedrivePolicy `json:"redrivePolicy,omitempty"`
}

// SubscriptionSeed defines a declaratively provisioned SNS -> SQS subscription.
type SubscriptionSeed struct {
	QueueName          string `json:"queueName"`
	RawMessageDelivery bool   `json:"rawMessageDelivery"`
	FilterPolicyJSON   string `json:"filterPolicyJson,omitempty"`
	FilterPolicyScope  string `json:"filterPolicyScope,omitempty"`
}

// TopicSeed defines a declaratively provisioned SNS topic and its subscriptions.
type TopicSeed struct {
	Name          string             `json:"name"`
	Fifo          bool               `json:"fifo,omitempty"`
	Subscriptions []SubscriptionSeed `json:"subscriptions,omitempty"`
}

// ChaosConfig holds opt-in compressed timing and Nemesis-4 fault-hook settings
// strictly gated behind BRIDGE_CHAOS_ENABLE=true.
type ChaosConfig struct {
	Enabled            bool
	RenewInterval      time.Duration
	ExtendDuration     time.Duration
	VisibilityOverride time.Duration
	TombstoneTTL       time.Duration
}

// ChaosConfigFromEnv parses BRIDGE_CHAOS_* settings when BRIDGE_CHAOS_ENABLE=true.
func ChaosConfigFromEnv() ChaosConfig {
	if !parseEnvBool("BRIDGE_CHAOS_ENABLE", false) {
		return ChaosConfig{}
	}
	cfg := ChaosConfig{Enabled: true}
	if raw := strings.TrimSpace(os.Getenv("BRIDGE_CHAOS_RENEW_INTERVAL")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			cfg.RenewInterval = d
		}
	}
	if raw := strings.TrimSpace(os.Getenv("BRIDGE_CHAOS_EXTEND_DURATION")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			cfg.ExtendDuration = d
		}
	}
	if raw := strings.TrimSpace(os.Getenv("BRIDGE_CHAOS_VISIBILITY_MS")); raw != "" {
		if ms, err := strconv.Atoi(raw); err == nil && ms > 0 {
			cfg.VisibilityOverride = time.Duration(ms) * time.Millisecond
		}
	}
	if raw := strings.TrimSpace(os.Getenv("BRIDGE_CHAOS_TOMBSTONE_TTL")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			cfg.TombstoneTTL = d
		}
	}
	return cfg
}

// Config configures the 03-aws-sqs-sns Stage 1 bridge.
type Config struct {
	BridgeName            string
	TerraformModule       string
	GCPProjectID          string
	GCPRegion             string
	AWSRegion             string
	AWSAccountID          string
	AdvertisedEndpoint    string
	PublicEndpointSet     bool
	TrustForwardedHost    bool
	SchemaMode            codec.SchemaMode
	MaxMessageBytes       int
	PullMode              string // "synchronous" | "streaming"
	LeaseStoreMode        string // "memory" | "firestore"
	FIFODedupStoreMode    string // "memory" | "firestore"
	DisablePurgeCooldown  bool
	EnableCloudTasks      bool
	SeedE2ETopology       bool
	PubSubEmulatorHost    string
	FirestoreEmulatorHost string
	FirestoreDatabaseID   string
	MockGCPEndpoint       string
	ReceiptHMACKey        []byte
	ConfirmTokenSecret    []byte
	ConfirmTokenTTL       time.Duration
	FaultChecker          *bridgeboot.FaultChecker
	Metrics               *telemetry.Metrics
	Semantics             *semantics.Evaluator
	MaxLeaseDuration      time.Duration
	CPUIdle               bool
	Chaos                 ChaosConfig
	SeedQueues            []QueueSeed
	SeedTopics            []TopicSeed
}

// ConfigFromEnv builds Config from bridgecore.Config and SQS/SNS environment variables.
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

	maxBytes := DefaultMaxMessageBytes
	if raw := strings.TrimSpace(os.Getenv("MAX_MESSAGE_BYTES")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= MaxAllowedMessageBytes {
			maxBytes = n
		}
	}

	pullMode := strings.ToLower(strings.TrimSpace(os.Getenv("PULL_MODE")))
	if pullMode == "" {
		pullMode = "synchronous"
	}
	leaseMode := strings.ToLower(strings.TrimSpace(os.Getenv("LEASE_STORE")))
	if leaseMode == "" {
		leaseMode = "memory"
	}
	dedupMode := strings.ToLower(strings.TrimSpace(os.Getenv("FIFO_DEDUP_STORE")))
	if dedupMode == "" {
		dedupMode = "memory"
	}

	disablePurgeCooldown := parseEnvBool("DISABLE_PURGE_COOLDOWN", false)
	enableCloudTasks := parseEnvBool("ENABLE_CLOUD_TASKS", false) || strings.TrimSpace(cfg.Emulators.MockGCP) != ""

	seedE2E := parseEnvBool("BRIDGE_SEED_E2E_TOPOLOGY", true)

	publicEndpoint := strings.TrimSpace(os.Getenv("BRIDGE_PUBLIC_ENDPOINT"))
	adv := publicEndpoint
	if adv == "" {
		addr := strings.TrimSpace(cfg.ListenAddr)
		if addr == "" {
			addr = "127.0.0.1:8083"
		}
		if !strings.HasPrefix(addr, "http://") && !strings.HasPrefix(addr, "https://") {
			addr = "http://" + addr
		}
		adv = addr
	}
	adv = strings.TrimRight(adv, "/")

	trustForwardedHost := false
	if raw := strings.TrimSpace(os.Getenv(auth.EnvTrustForwardedHost)); raw != "" {
		v, perr := strconv.ParseBool(raw)
		if perr != nil {
			return Config{}, fmt.Errorf("sqssns: invalid boolean for %s=%q: %w", auth.EnvTrustForwardedHost, raw, perr)
		}
		trustForwardedHost = v
	}

	hmacKey := loadHMACKey(os.Getenv("SQS_RECEIPT_HMAC_KEY"))
	confirmSecret := loadHMACKey(os.Getenv("SNS_CONFIRM_TOKEN_SECRET"))
	confirmTTL := 72 * time.Hour
	if raw := strings.TrimSpace(os.Getenv("SNS_CONFIRM_TOKEN_TTL")); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return Config{}, fmt.Errorf("sqssns: invalid SNS_CONFIRM_TOKEN_TTL=%q", raw)
		}
		confirmTTL = d
	}

	psHost, _ := cfg.Emulators.GRPCTarget(gcpclient.ServicePubSub)
	fsHost, _ := cfg.Emulators.GRPCTarget(gcpclient.ServiceFirestore)
	mockURL, _ := cfg.Emulators.HTTPEndpoint(gcpclient.ServiceMockGCP)

	fsDB := strings.TrimSpace(os.Getenv("FIRESTORE_DATABASE_ID"))
	if fsDB == "" {
		fsDB = "(default)"
	}

	var queues []QueueSeed
	var topics []TopicSeed
	if seedE2E {
		queues, topics = DefaultE2ESeedTopology()
	}
	if rawQ := strings.TrimSpace(os.Getenv("SQS_QUEUES_JSON")); rawQ != "" {
		var parsed []QueueSeed
		if err := json.Unmarshal([]byte(rawQ), &parsed); err == nil {
			queues = mergeQueueSeeds(queues, parsed)
		}
	}
	if rawT := strings.TrimSpace(os.Getenv("SNS_TOPICS_JSON")); rawT != "" {
		var parsed []TopicSeed
		if err := json.Unmarshal([]byte(rawT), &parsed); err == nil {
			topics = mergeTopicSeeds(topics, parsed)
		}
	}

	var (
		fc      *bridgeboot.FaultChecker
		metrics *telemetry.Metrics
		logger  *slog.Logger
	)
	if rt != nil {
		fc = rt.FaultChecker
		logger = rt.Logger
		if rt.Telemetry != nil {
			metrics = rt.Telemetry.Metrics
		}
	}

	semEval, err := semantics.NewEvaluator(cfg.Semantics, cfg.BridgeName, metrics, logger)
	if err != nil {
		return Config{}, err
	}

	return Config{
		BridgeName:            cfg.BridgeName,
		TerraformModule:       cfg.CPGuard.TerraformModule,
		GCPProjectID:          projectID,
		GCPRegion:             region,
		AWSRegion:             awsRegion,
		AWSAccountID:          awsAcct,
		AdvertisedEndpoint:    adv,
		PublicEndpointSet:     publicEndpoint != "",
		TrustForwardedHost:    trustForwardedHost,
		SchemaMode:            cfg.SchemaMode,
		MaxMessageBytes:       maxBytes,
		PullMode:              pullMode,
		LeaseStoreMode:        leaseMode,
		FIFODedupStoreMode:    dedupMode,
		DisablePurgeCooldown:  disablePurgeCooldown,
		EnableCloudTasks:      enableCloudTasks,
		SeedE2ETopology:       seedE2E,
		PubSubEmulatorHost:    psHost,
		FirestoreEmulatorHost: fsHost,
		FirestoreDatabaseID:   fsDB,
		MockGCPEndpoint:       mockURL,
		ReceiptHMACKey:        hmacKey,
		ConfirmTokenSecret:    confirmSecret,
		ConfirmTokenTTL:       confirmTTL,
		FaultChecker:          fc,
		Metrics:               metrics,
		Semantics:             semEval,
		MaxLeaseDuration:      semEval.MaxLeaseDuration(),
		CPUIdle:               semEval.CPUIdle(),
		Chaos:                 ChaosConfigFromEnv(),
		SeedQueues:            queues,
		SeedTopics:            topics,
	}, nil
}

// DefaultE2ESeedTopology returns the canonical E2E queues and SNS fanout topology.
func DefaultE2ESeedTopology() ([]QueueSeed, []TopicSeed) {
	queues := []QueueSeed{
		{
			Name:                     "orders",
			VisibilityTimeoutSeconds: DefaultVisibilitySecs,
			MessageRetentionSeconds:  DefaultRetentionSecs,
		},
		{
			Name:                     "e2e-orders",
			VisibilityTimeoutSeconds: DefaultVisibilitySecs,
			MessageRetentionSeconds:  DefaultRetentionSecs,
		},
		{
			Name:                      "orders.fifo",
			Fifo:                      true,
			ContentBasedDeduplication: true,
			VisibilityTimeoutSeconds:  DefaultVisibilitySecs,
			MessageRetentionSeconds:   DefaultRetentionSecs,
		},
		{
			Name:                      "e2e-orders.fifo",
			Fifo:                      true,
			ContentBasedDeduplication: true,
			VisibilityTimeoutSeconds:  DefaultVisibilitySecs,
			MessageRetentionSeconds:   DefaultRetentionSecs,
		},
		{
			Name:                     "purge-test",
			VisibilityTimeoutSeconds: DefaultVisibilitySecs,
			MessageRetentionSeconds:  DefaultRetentionSecs,
		},
		{
			Name:                     "dlq-target",
			VisibilityTimeoutSeconds: DefaultVisibilitySecs,
			MessageRetentionSeconds:  DefaultRetentionSecs,
		},
		{
			Name:                     "dlq-src",
			VisibilityTimeoutSeconds: DefaultVisibilitySecs,
			MessageRetentionSeconds:  DefaultRetentionSecs,
			RedrivePolicy: &RedrivePolicy{
				MaxReceiveCount:  2,
				DeadLetterTarget: "dlq-target",
			},
		},
	}

	topics := []TopicSeed{
		{
			Name: "order-events",
			Subscriptions: []SubscriptionSeed{
				{
					QueueName:          "orders",
					RawMessageDelivery: true,
					FilterPolicyJSON:   `{"event_type":["order.created"]}`,
				},
				{
					QueueName:          "e2e-orders",
					RawMessageDelivery: true,
					FilterPolicyJSON:   `{"event_type":["order.created"]}`,
				},
			},
		},
		{
			Name: "e2e-topic",
			Subscriptions: []SubscriptionSeed{
				{
					QueueName:          "e2e-orders",
					RawMessageDelivery: true,
				},
			},
		},
	}
	return queues, topics
}

func mergeQueueSeeds(base, extra []QueueSeed) []QueueSeed {
	byName := make(map[string]int, len(base))
	out := make([]QueueSeed, 0, len(base)+len(extra))
	for _, q := range base {
		byName[q.Name] = len(out)
		out = append(out, q)
	}
	for _, q := range extra {
		if idx, ok := byName[q.Name]; ok {
			out[idx] = q
		} else {
			byName[q.Name] = len(out)
			out = append(out, q)
		}
	}
	return out
}

func mergeTopicSeeds(base, extra []TopicSeed) []TopicSeed {
	byName := make(map[string]int, len(base))
	out := make([]TopicSeed, 0, len(base)+len(extra))
	for _, t := range base {
		byName[t.Name] = len(out)
		out = append(out, t)
	}
	for _, t := range extra {
		if idx, ok := byName[t.Name]; ok {
			out[idx] = t
		} else {
			byName[t.Name] = len(out)
			out = append(out, t)
		}
	}
	return out
}

func parseEnvBool(key string, def bool) bool {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	b, err := strconv.ParseBool(raw)
	if err != nil {
		return def
	}
	return b
}

func loadHMACKey(raw string) []byte {
	trimmed := strings.TrimSpace(raw)
	if trimmed != "" {
		if decoded, err := hex.DecodeString(trimmed); err == nil && len(decoded) >= 32 {
			return decoded[:32]
		}
		sum := sha256.Sum256([]byte(trimmed))
		return sum[:]
	}
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	return key
}
