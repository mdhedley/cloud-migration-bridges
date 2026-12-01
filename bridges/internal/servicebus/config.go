package servicebus

import (
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

const (
	DefaultListenAddr          = "127.0.0.1:8084"
	DefaultAMQPTCPAddr         = "127.0.0.1:5672"
	DefaultStorageAccountName  = "devstoreaccount1"
	DefaultMaxSBMessageBytes   = 1 << 20 // 1 MiB
	DefaultMaxQueueMsgBytes    = 65536   // 64 KiB
	DefaultMaxSessionStateSize = 256 << 10
	DefaultLockDuration        = 60 * time.Second
	MaxLockDuration            = 300 * time.Second
	DefaultMessageTTL          = 14 * 24 * time.Hour
	DefaultStorageQueueTTL     = 7 * 24 * time.Hour
	MaxScheduleHorizon         = 30 * 24 * time.Hour
)

// QueueSeed defines a declaratively provisioned Service Bus queue.
type QueueSeed struct {
	Name                       string `json:"name"`
	RequiresSession            bool   `json:"requires_session,omitempty"`
	LockDurationSeconds        int    `json:"lock_duration_seconds,omitempty"`
	MaxDeliveryCount           int    `json:"max_delivery_count,omitempty"`
	DefaultTTLSeconds          int    `json:"default_ttl_seconds,omitempty"`
	RequiresDuplicateDetection bool   `json:"requires_duplicate_detection,omitempty"`
	DuplicateWindowSeconds     int    `json:"duplicate_detection_window_seconds,omitempty"`
}

// SubscriptionSeed defines a Service Bus topic subscription.
type SubscriptionSeed struct {
	Name             string `json:"name"`
	RequiresSession  bool   `json:"requires_session,omitempty"`
	MaxDeliveryCount int    `json:"max_delivery_count,omitempty"`
	FilterExpression string `json:"filter_expression,omitempty"`
	EnableDLQ        bool   `json:"enable_dlq,omitempty"`
}

// TopicSeed defines a declaratively provisioned Service Bus topic.
type TopicSeed struct {
	Name          string             `json:"name"`
	Subscriptions []SubscriptionSeed `json:"subscriptions,omitempty"`
}

// StorageQueueSeed defines a declaratively provisioned Azure Storage Queue.
type StorageQueueSeed struct {
	Name                     string `json:"name"`
	MessageTTLSeconds        int    `json:"message_ttl_seconds,omitempty"`
	VisibilityTimeoutSeconds int    `json:"visibility_timeout_seconds,omitempty"`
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

// Config configures the 04-azure-servicebus-queues Stage 1 bridge.
type Config struct {
	BridgeName                  string
	TerraformModule             string
	ListenAddr                  string
	AMQPTCPAddr                 string
	AuthMode                    auth.AuthMode
	AllowNonLoopbackPassthrough bool
	SuppressDiagnosticHeaders   bool
	GCPProjectID                string
	GCPRegion                   string
	StorageAccountName          string
	AdvertisedEndpoint          string
	SchemaMode                  codec.SchemaMode
	MaxSBMessageBytes           int
	MaxQueueMessageBytes        int
	LeaseStoreMode              string // "memory" | "firestore"
	EnableCloudTasks            bool
	EnableFirestoreState        bool
	SeedE2ETopology             bool
	PubSubEmulatorHost          string
	FirestoreEmulatorHost       string
	FirestoreDatabaseID         string
	MockGCPEndpoint             string
	CloudTasksQueueName         string
	FaultChecker                *bridgeboot.FaultChecker
	JWKSVerifier                *auth.JWKSVerifier
	SecretProvider              auth.SecretVerifierProvider
	CPGuard                     *cpguard.Guard
	AuditEmitter                *audit.Emitter
	Metrics                     *telemetry.Metrics
	Chaos                       ChaosConfig
	SeedQueues                  []QueueSeed
	SeedTopics                  []TopicSeed
	SeedStorageQueues           []StorageQueueSeed
}

// ConfigFromEnv builds Config from bridgecore.Config and Service Bus environment variables.
func ConfigFromEnv(cfg bridgecore.Config, rt *bridgeboot.Runtime) (Config, error) {
	projectID := strings.TrimSpace(cfg.GCPProjectID)
	if projectID == "" {
		projectID = "demo-cloud-migration-bridges"
	}
	region := strings.TrimSpace(cfg.GCPRegion)
	if region == "" {
		region = "us-central1"
	}

	acct := strings.TrimSpace(os.Getenv("AZURE_STORAGE_ACCOUNT"))
	if acct == "" {
		acct = DefaultStorageAccountName
	}

	// AMQP TCP address:
	// - Explicit AMQP_TCP_ADDR wins.
	// - When BRIDGE_LISTEN_ADDR is overridden (non-default :8084) and AMQP_TCP_ADDR is unset,
	//   bind ephemeral 127.0.0.1:0 so parallel test/E2E runs never collide on :5672.
	amqpAddr := strings.TrimSpace(os.Getenv("AMQP_TCP_ADDR"))
	if amqpAddr == "" {
		rawListen := strings.TrimSpace(os.Getenv("BRIDGE_LISTEN_ADDR"))
		if rawListen != "" && rawListen != DefaultListenAddr && rawListen != ":8084" {
			amqpAddr = "127.0.0.1:0"
		} else {
			amqpAddr = DefaultAMQPTCPAddr
		}
	}

	if err := auth.ValidateListenAddr(cfg.AuthMode, amqpAddr, cfg.AllowNonLoopbackPassthrough); err != nil {
		return Config{}, err
	}

	maxSBBytes := DefaultMaxSBMessageBytes
	if raw := strings.TrimSpace(os.Getenv("MAX_SB_MESSAGE_BYTES")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 10<<20 {
			maxSBBytes = n
		}
	} else if raw := strings.TrimSpace(os.Getenv("MAX_MESSAGE_BYTES")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 10<<20 {
			maxSBBytes = n
		}
	}

	maxQueueBytes := DefaultMaxQueueMsgBytes
	if raw := strings.TrimSpace(os.Getenv("MAX_QUEUE_MESSAGE_BYTES")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 1<<20 {
			maxQueueBytes = n
		}
	}

	leaseMode := strings.ToLower(strings.TrimSpace(os.Getenv("LEASE_STORE")))
	if leaseMode == "" {
		leaseMode = "memory"
	}

	enableCloudTasks := parseEnvBool("ENABLE_CLOUD_TASKS", false) ||
		parseEnvBool("ENABLE_SCHEDULED_MESSAGES", false) ||
		strings.TrimSpace(cfg.Emulators.MockGCP) != ""

	fsHost, _ := cfg.Emulators.GRPCTarget(gcpclient.ServiceFirestore)
	psHost, _ := cfg.Emulators.GRPCTarget(gcpclient.ServicePubSub)
	mockURL, _ := cfg.Emulators.HTTPEndpoint(gcpclient.ServiceMockGCP)

	enableFS := strings.EqualFold(leaseMode, "firestore") ||
		parseEnvBool("ENABLE_FIRESTORE_STATE", false) ||
		fsHost != ""

	fsDB := strings.TrimSpace(os.Getenv("FIRESTORE_DATABASE_ID"))
	if fsDB == "" {
		fsDB = "(default)"
	}

	tasksQueue := strings.TrimSpace(os.Getenv("CLOUD_TASKS_QUEUE_NAME"))
	if tasksQueue == "" {
		tasksQueue = "sb-scheduled"
	}

	seedE2E := parseEnvBool("BRIDGE_SEED_E2E_TOPOLOGY", true)

	adv := strings.TrimSpace(os.Getenv("BRIDGE_PUBLIC_ENDPOINT"))
	if adv == "" {
		addr := strings.TrimSpace(cfg.ListenAddr)
		if addr == "" {
			addr = DefaultListenAddr
		}
		if !strings.HasPrefix(addr, "http://") && !strings.HasPrefix(addr, "https://") {
			addr = "http://" + addr
		}
		adv = addr
	}
	adv = strings.TrimRight(adv, "/")

	var queues []QueueSeed
	var topics []TopicSeed
	var storageQueues []StorageQueueSeed
	if seedE2E {
		queues, topics, storageQueues = DefaultE2ESeedTopology()
	}

	if raw := strings.TrimSpace(os.Getenv("SB_QUEUES_JSON")); raw != "" {
		var parsed []QueueSeed
		if err := json.Unmarshal([]byte(raw), &parsed); err == nil {
			queues = mergeQueueSeeds(queues, parsed)
		} else {
			var asMap map[string]QueueSeed
			if err := json.Unmarshal([]byte(raw), &asMap); err == nil {
				var list []QueueSeed
				for k, v := range asMap {
					if v.Name == "" {
						v.Name = k
					}
					list = append(list, v)
				}
				queues = mergeQueueSeeds(queues, list)
			}
		}
	}
	if raw := strings.TrimSpace(os.Getenv("SB_TOPICS_JSON")); raw != "" {
		var parsed []TopicSeed
		if err := json.Unmarshal([]byte(raw), &parsed); err == nil {
			topics = mergeTopicSeeds(topics, parsed)
		} else {
			var asMap map[string]TopicSeed
			if err := json.Unmarshal([]byte(raw), &asMap); err == nil {
				var list []TopicSeed
				for k, v := range asMap {
					if v.Name == "" {
						v.Name = k
					}
					list = append(list, v)
				}
				topics = mergeTopicSeeds(topics, list)
			}
		}
	}
	if raw := strings.TrimSpace(os.Getenv("STORAGE_QUEUES_JSON")); raw != "" {
		var parsed []StorageQueueSeed
		if err := json.Unmarshal([]byte(raw), &parsed); err == nil {
			storageQueues = mergeStorageQueueSeeds(storageQueues, parsed)
		} else {
			var asMap map[string]StorageQueueSeed
			if err := json.Unmarshal([]byte(raw), &asMap); err == nil {
				var list []StorageQueueSeed
				for k, v := range asMap {
					if v.Name == "" {
						v.Name = k
					}
					list = append(list, v)
				}
				storageQueues = mergeStorageQueueSeeds(storageQueues, list)
			}
		}
	}

	var (
		fc      *bridgeboot.FaultChecker
		jwks    *auth.JWKSVerifier
		metrics *telemetry.Metrics
		guard   *cpguard.Guard
		emitter *audit.Emitter
	)
	if rt != nil {
		fc = rt.FaultChecker
		jwks = rt.JWKSVerifier
		if rt.Telemetry != nil {
			metrics = rt.Telemetry.Metrics
		}
		if rt.Pipeline != nil {
			guard = rt.Pipeline.CPGuard
			emitter = rt.Pipeline.AuditEmitter
		}
	}
	if guard == nil {
		guard = cpguard.New(cfg.CPGuard)
	}
	secretProv, err := secretProviderFromEnv(acct)
	if err != nil {
		return Config{}, err
	}

	return Config{
		BridgeName:                  cfg.BridgeName,
		TerraformModule:             cfg.CPGuard.TerraformModule,
		ListenAddr:                  cfg.ListenAddr,
		AMQPTCPAddr:                 amqpAddr,
		AuthMode:                    cfg.AuthMode,
		AllowNonLoopbackPassthrough: cfg.AllowNonLoopbackPassthrough,
		SuppressDiagnosticHeaders:   cfg.SuppressDiagnosticHeaders,
		GCPProjectID:                projectID,
		GCPRegion:                   region,
		StorageAccountName:          acct,
		AdvertisedEndpoint:          adv,
		SchemaMode:                  cfg.SchemaMode,
		MaxSBMessageBytes:           maxSBBytes,
		MaxQueueMessageBytes:        maxQueueBytes,
		LeaseStoreMode:              leaseMode,
		EnableCloudTasks:            enableCloudTasks,
		EnableFirestoreState:        enableFS,
		SeedE2ETopology:             seedE2E,
		PubSubEmulatorHost:          psHost,
		FirestoreEmulatorHost:       fsHost,
		FirestoreDatabaseID:         fsDB,
		MockGCPEndpoint:             mockURL,
		CloudTasksQueueName:         tasksQueue,
		FaultChecker:                fc,
		JWKSVerifier:                jwks,
		SecretProvider:              secretProv,
		CPGuard:                     guard,
		AuditEmitter:                emitter,
		Metrics:                     metrics,
		Chaos:                       ChaosConfigFromEnv(),
		SeedQueues:                  queues,
		SeedTopics:                  topics,
		SeedStorageQueues:           storageQueues,
	}, nil
}

// DefaultE2ESeedTopology returns the canonical E2E Service Bus & Queue Storage topology.
func DefaultE2ESeedTopology() ([]QueueSeed, []TopicSeed, []StorageQueueSeed) {
	queues := []QueueSeed{
		{
			Name:                "orders",
			LockDurationSeconds: 60,
			MaxDeliveryCount:    10,
			DefaultTTLSeconds:   1209600,
		},
		{
			Name:                "e2e-orders",
			LockDurationSeconds: 60,
			MaxDeliveryCount:    10,
			DefaultTTLSeconds:   1209600,
		},
		{
			Name:                "orders-sessions",
			RequiresSession:     true,
			LockDurationSeconds: 60,
			MaxDeliveryCount:    10,
			DefaultTTLSeconds:   1209600,
		},
		{
			Name:                "dlq-src",
			LockDurationSeconds: 60,
			MaxDeliveryCount:    2,
			DefaultTTLSeconds:   1209600,
		},
	}
	topics := []TopicSeed{
		{
			Name: "order-events",
			Subscriptions: []SubscriptionSeed{
				{
					Name:             "all",
					MaxDeliveryCount: 10,
					FilterExpression: "1=1",
					EnableDLQ:        true,
				},
			},
		},
	}
	storageQueues := []StorageQueueSeed{
		{
			Name:                     "workitems",
			MessageTTLSeconds:        604800,
			VisibilityTimeoutSeconds: 30,
		},
	}
	return queues, topics, storageQueues
}

func mergeQueueSeeds(base, extra []QueueSeed) []QueueSeed {
	byName := make(map[string]int, len(base))
	out := make([]QueueSeed, 0, len(base)+len(extra))
	for _, q := range base {
		byName[strings.ToLower(q.Name)] = len(out)
		out = append(out, q)
	}
	for _, q := range extra {
		k := strings.ToLower(q.Name)
		if idx, ok := byName[k]; ok {
			out[idx] = q
		} else {
			byName[k] = len(out)
			out = append(out, q)
		}
	}
	return out
}

func mergeTopicSeeds(base, extra []TopicSeed) []TopicSeed {
	byName := make(map[string]int, len(base))
	out := make([]TopicSeed, 0, len(base)+len(extra))
	for _, t := range base {
		byName[strings.ToLower(t.Name)] = len(out)
		out = append(out, t)
	}
	for _, t := range extra {
		k := strings.ToLower(t.Name)
		if idx, ok := byName[k]; ok {
			out[idx] = t
		} else {
			byName[k] = len(out)
			out = append(out, t)
		}
	}
	return out
}

func mergeStorageQueueSeeds(base, extra []StorageQueueSeed) []StorageQueueSeed {
	byName := make(map[string]int, len(base))
	out := make([]StorageQueueSeed, 0, len(base)+len(extra))
	for _, q := range base {
		byName[strings.ToLower(q.Name)] = len(out)
		out = append(out, q)
	}
	for _, q := range extra {
		k := strings.ToLower(q.Name)
		if idx, ok := byName[k]; ok {
			out[idx] = q
		} else {
			byName[k] = len(out)
			out = append(out, q)
		}
	}
	return out
}

func parseEnvBool(key string, def bool) bool {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	b, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return def
	}
	return b
}

type hmacKeyEnvEntry struct {
	KeyID                string `json:"keyId"`
	Secret               string `json:"secret"`
	TargetServiceAccount string `json:"targetServiceAccount,omitempty"`
	PrincipalLabel       string `json:"principalLabel,omitempty"`
}

func secretProviderFromEnv(storageAccount string) (auth.SecretVerifierProvider, error) {
	var records []*auth.HMACKeyRecord

	for _, envName := range []string{"BRIDGE_HMAC_KEYS_JSON", "SB_SAS_KEYS_JSON"} {
		raw := strings.TrimSpace(os.Getenv(envName))
		if raw == "" {
			continue
		}
		var list []hmacKeyEnvEntry
		if err := json.Unmarshal([]byte(raw), &list); err == nil {
			for _, item := range list {
				if item.KeyID != "" && item.Secret != "" {
					records = append(records, &auth.HMACKeyRecord{
						KeyID:                item.KeyID,
						Secret:               []byte(item.Secret),
						TargetServiceAccount: item.TargetServiceAccount,
						PrincipalLabel:       item.PrincipalLabel,
						Cloud:                auth.CloudAzure,
					})
				}
			}
			continue
		}
		var byID map[string]hmacKeyEnvEntry
		if err := json.Unmarshal([]byte(raw), &byID); err == nil {
			for k, item := range byID {
				kid := item.KeyID
				if kid == "" {
					kid = k
				}
				if kid != "" && item.Secret != "" {
					records = append(records, &auth.HMACKeyRecord{
						KeyID:                kid,
						Secret:               []byte(item.Secret),
						TargetServiceAccount: item.TargetServiceAccount,
						PrincipalLabel:       item.PrincipalLabel,
						Cloud:                auth.CloudAzure,
					})
				}
			}
			continue
		}
		var strMap map[string]string
		if err := json.Unmarshal([]byte(raw), &strMap); err == nil {
			for k, sec := range strMap {
				if k != "" && sec != "" {
					records = append(records, &auth.HMACKeyRecord{
						KeyID:  k,
						Secret: []byte(sec),
						Cloud:  auth.CloudAzure,
					})
				}
			}
		}
	}

	if sbKey := strings.TrimSpace(os.Getenv("SERVICEBUS_SHARED_ACCESS_KEY")); sbKey != "" {
		sbKeyName := strings.TrimSpace(os.Getenv("SERVICEBUS_SHARED_ACCESS_KEY_NAME"))
		if sbKeyName == "" {
			sbKeyName = "RootManageSharedAccessKey"
		}
		records = append(records, &auth.HMACKeyRecord{
			KeyID:  sbKeyName,
			Secret: []byte(sbKey),
			Cloud:  auth.CloudAzure,
		})
	}

	for _, envName := range []string{"AZURE_STORAGE_KEY", "AZURE_STORAGE_SHARED_KEY"} {
		if stKey := strings.TrimSpace(os.Getenv(envName)); stKey != "" && storageAccount != "" {
			records = append(records, &auth.HMACKeyRecord{
				KeyID:  storageAccount,
				Secret: []byte(stKey),
				Cloud:  auth.CloudAzure,
			})
		}
	}

	if len(records) == 0 {
		return nil, nil
	}
	static := auth.NewStaticSecretProvider(records...)
	cached, err := auth.NewCachedSecretProvider(static, 60*time.Second, nil)
	if err != nil {
		_ = static.Close()
		return nil, err
	}
	return cached, nil
}
