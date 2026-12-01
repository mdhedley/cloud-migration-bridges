package eventhubs

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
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
	DefaultListenAddr      = "127.0.0.1:8088"
	DefaultAMQPTCPAddr     = "127.0.0.1:5673"
	DefaultPartitionCount  = 4
	MaxPartitionCount      = 1024
	DefaultMaxMessageBytes = 1 << 20  // 1 MiB
	MaxAllowedMessageBytes = 10 << 20 // 10 MiB
	DefaultRetentionDays   = 7
	MaxRetentionDays       = 31
	DefaultE2EEventHubName = "e2e-eh"
	DefaultConsumerGroup   = "$Default"
	SecondaryConsumerGroup = "analytics"
	EpochTimestampOffsetMs = int64(1577836800000) // 2020-01-01T00:00:00Z
)

// EventHubSeed defines a declaratively provisioned Event Hub topology.
type EventHubSeed struct {
	Name           string   `json:"name"`
	PartitionCount int      `json:"partition_count,omitempty"`
	RetentionDays  int      `json:"retention_days,omitempty"`
	ConsumerGroups []string `json:"consumer_groups,omitempty"`
}

type eventHubSeedWire struct {
	Name                string   `json:"name"`
	PartitionCount      int      `json:"partition_count,omitempty"`
	PartitionCountCamel int      `json:"partitionCount,omitempty"`
	RetentionDays       int      `json:"retention_days,omitempty"`
	RetentionDaysCamel  int      `json:"retentionDays,omitempty"`
	RetentionHours      int      `json:"retentionHours,omitempty"`
	RetentionHoursSnake int      `json:"retention_hours,omitempty"`
	ConsumerGroups      []string `json:"consumer_groups,omitempty"`
	ConsumerGroupsCamel []string `json:"consumerGroups,omitempty"`
}

func (w eventHubSeedWire) toSeed() EventHubSeed {
	pc := w.PartitionCount
	if pc <= 0 {
		pc = w.PartitionCountCamel
	}
	rd := w.RetentionDays
	if rd <= 0 {
		rd = w.RetentionDaysCamel
	}
	if rd <= 0 {
		rh := w.RetentionHours
		if rh <= 0 {
			rh = w.RetentionHoursSnake
		}
		if rh > 0 {
			rd = (rh + 23) / 24
		}
	}
	cgs := w.ConsumerGroups
	if len(cgs) == 0 {
		cgs = w.ConsumerGroupsCamel
	}
	return EventHubSeed{
		Name:           w.Name,
		PartitionCount: pc,
		RetentionDays:  rd,
		ConsumerGroups: cgs,
	}
}

// Config configures the 08-azure-eventhubs Stage 1 bridge.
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
	SchemaMode                  codec.SchemaMode
	MaxMessageBytes             int
	StrictPartitionOrder        bool
	SeedE2ETopology             bool
	PubSubEmulatorHost          string
	MockGCPEndpoint             string
	FaultChecker                *bridgeboot.FaultChecker
	JWKSVerifier                *auth.JWKSVerifier
	SecretProvider              auth.SecretVerifierProvider
	CPGuard                     *cpguard.Guard
	AuditEmitter                *audit.Emitter
	Metrics                     *telemetry.Metrics
	SeedHubs                    []EventHubSeed
}

// ConfigFromEnv builds Config from bridgecore.Config and Event Hubs environment variables.
func ConfigFromEnv(cfg bridgecore.Config, rt *bridgeboot.Runtime, secretProv auth.SecretVerifierProvider) (Config, error) {
	projectID := strings.TrimSpace(cfg.GCPProjectID)
	if projectID == "" {
		projectID = "demo-cloud-migration-bridges"
	}
	region := strings.TrimSpace(cfg.GCPRegion)
	if region == "" {
		region = "us-central1"
	}

	// AMQP TCP address:
	// - Explicit AMQP_TCP_ADDR wins.
	// - When BRIDGE_LISTEN_ADDR is overridden (non-default :8088) and AMQP_TCP_ADDR is unset,
	//   bind ephemeral 127.0.0.1:0 so parallel test/E2E runs never collide on :5673.
	amqpAddr := strings.TrimSpace(os.Getenv("AMQP_TCP_ADDR"))
	if amqpAddr == "" {
		rawListen := strings.TrimSpace(os.Getenv("BRIDGE_LISTEN_ADDR"))
		if rawListen != "" && rawListen != DefaultListenAddr && rawListen != ":8088" {
			amqpAddr = "127.0.0.1:0"
		} else {
			amqpAddr = DefaultAMQPTCPAddr
		}
	}

	if err := auth.ValidateListenAddr(cfg.AuthMode, amqpAddr, cfg.AllowNonLoopbackPassthrough); err != nil {
		return Config{}, err
	}

	maxBytes := DefaultMaxMessageBytes
	if raw := strings.TrimSpace(os.Getenv("MAX_MESSAGE_BYTES")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1024 || n > MaxAllowedMessageBytes {
			return Config{}, fmt.Errorf("eventhubs: invalid MAX_MESSAGE_BYTES %q (must be 1024..%d)", raw, MaxAllowedMessageBytes)
		}
		maxBytes = n
	}

	partCount := DefaultPartitionCount
	if raw := strings.TrimSpace(os.Getenv("EH_PARTITION_COUNT")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > MaxPartitionCount {
			return Config{}, fmt.Errorf("eventhubs: invalid EH_PARTITION_COUNT %q (must be 1..%d)", raw, MaxPartitionCount)
		}
		partCount = n
	}

	strictOrder := parseEnvBool("STRICT_PARTITION_ORDER", false)
	seedE2E := parseEnvBool("BRIDGE_SEED_E2E_TOPOLOGY", true)

	psHost, _ := cfg.Emulators.GRPCTarget(gcpclient.ServicePubSub)
	if isSelfAddress(psHost, cfg.ListenAddr) {
		psHost = ""
	}
	mockURL, _ := cfg.Emulators.HTTPEndpoint(gcpclient.ServiceMockGCP)

	var hubs []EventHubSeed
	if seedE2E {
		hubs = DefaultE2ESeedTopology(partCount)
	}
	if customHub := strings.TrimSpace(os.Getenv("E2E_EVENTHUB_NAME")); customHub != "" {
		hubs = mergeHubSeeds(hubs, []EventHubSeed{{
			Name:           customHub,
			PartitionCount: partCount,
			RetentionDays:  DefaultRetentionDays,
			ConsumerGroups: defaultConsumerGroupsFromEnv(),
		}})
	}
	if customCG := strings.TrimSpace(os.Getenv("E2E_EH_CONSUMER_GROUP")); customCG != "" {
		for i := range hubs {
			hubs[i].ConsumerGroups = appendUniqueString(hubs[i].ConsumerGroups, customCG)
		}
	}
	for _, envKey := range []string{"EH_HUBS_JSON", "EVENTHUBS_JSON", "EVENT_HUBS_JSON"} {
		if raw := strings.TrimSpace(os.Getenv(envKey)); raw != "" {
			var parsed []eventHubSeedWire
			if err := json.Unmarshal([]byte(raw), &parsed); err == nil {
				list := make([]EventHubSeed, 0, len(parsed))
				for _, item := range parsed {
					list = append(list, item.toSeed())
				}
				hubs = mergeHubSeeds(hubs, list)
			} else {
				var asMap map[string]eventHubSeedWire
				if err := json.Unmarshal([]byte(raw), &asMap); err == nil {
					list := make([]EventHubSeed, 0, len(asMap))
					for k, v := range asMap {
						if v.Name == "" {
							v.Name = k
						}
						list = append(list, v.toSeed())
					}
					hubs = mergeHubSeeds(hubs, list)
				} else {
					return Config{}, fmt.Errorf("eventhubs: invalid %s JSON: %w", envKey, err)
				}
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
	if secretProv == nil {
		var err error
		secretProv, err = SecretProviderFromEnv()
		if err != nil {
			return Config{}, err
		}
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
		SchemaMode:                  cfg.SchemaMode,
		MaxMessageBytes:             maxBytes,
		StrictPartitionOrder:        strictOrder,
		SeedE2ETopology:             seedE2E,
		PubSubEmulatorHost:          psHost,
		MockGCPEndpoint:             mockURL,
		FaultChecker:                fc,
		JWKSVerifier:                jwks,
		SecretProvider:              secretProv,
		CPGuard:                     guard,
		AuditEmitter:                emitter,
		Metrics:                     metrics,
		SeedHubs:                    hubs,
	}, nil
}

// DefaultE2ESeedTopology returns the canonical Event Hubs E2E topology.
func DefaultE2ESeedTopology(partitionCount int) []EventHubSeed {
	if partitionCount <= 0 {
		partitionCount = DefaultPartitionCount
	}
	cgs := defaultConsumerGroupsFromEnv()
	return []EventHubSeed{
		{
			Name:           DefaultE2EEventHubName,
			PartitionCount: partitionCount,
			RetentionDays:  DefaultRetentionDays,
			ConsumerGroups: append([]string(nil), cgs...),
		},
		{
			Name:           "telemetry",
			PartitionCount: partitionCount,
			RetentionDays:  DefaultRetentionDays,
			ConsumerGroups: append([]string(nil), cgs...),
		},
	}
}

func defaultConsumerGroupsFromEnv() []string {
	cgs := []string{DefaultConsumerGroup, SecondaryConsumerGroup}
	if extra := strings.TrimSpace(os.Getenv("E2E_EH_CONSUMER_GROUP")); extra != "" {
		cgs = appendUniqueString(cgs, extra)
	}
	return cgs
}

func appendUniqueString(list []string, v string) []string {
	v = strings.TrimSpace(v)
	if v == "" {
		return list
	}
	for _, item := range list {
		if strings.EqualFold(item, v) {
			return list
		}
	}
	return append(list, v)
}

func mergeHubSeeds(base, extra []EventHubSeed) []EventHubSeed {
	byName := make(map[string]int, len(base))
	out := make([]EventHubSeed, 0, len(base)+len(extra))
	for _, h := range base {
		byName[strings.ToLower(h.Name)] = len(out)
		out = append(out, h)
	}
	for _, h := range extra {
		if strings.TrimSpace(h.Name) == "" {
			continue
		}
		if h.PartitionCount <= 0 {
			h.PartitionCount = DefaultPartitionCount
		}
		if h.RetentionDays <= 0 {
			h.RetentionDays = DefaultRetentionDays
		}
		if len(h.ConsumerGroups) == 0 {
			h.ConsumerGroups = []string{DefaultConsumerGroup}
		} else {
			h.ConsumerGroups = appendUniqueString(h.ConsumerGroups, DefaultConsumerGroup)
		}
		k := strings.ToLower(h.Name)
		if idx, ok := byName[k]; ok {
			out[idx] = h
		} else {
			byName[k] = len(out)
			out = append(out, h)
		}
	}
	return out
}

type hmacKeyEnvEntry struct {
	KeyID                string `json:"keyId"`
	Secret               string `json:"secret"`
	TargetServiceAccount string `json:"targetServiceAccount,omitempty"`
	PrincipalLabel       string `json:"principalLabel,omitempty"`
}

// SecretProviderFromEnv loads Azure SAS HMAC verification secrets from environment variables.
func SecretProviderFromEnv() (auth.SecretVerifierProvider, error) {
	var records []*auth.HMACKeyRecord

	for _, envName := range []string{"BRIDGE_HMAC_KEYS_JSON", "EVENTHUB_SAS_KEYS_JSON"} {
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

	if ehKey := strings.TrimSpace(os.Getenv("EVENTHUB_SHARED_ACCESS_KEY")); ehKey != "" {
		ehKeyName := strings.TrimSpace(os.Getenv("EVENTHUB_SHARED_ACCESS_KEY_NAME"))
		if ehKeyName == "" {
			ehKeyName = "RootManageSharedAccessKey"
		}
		records = append(records, &auth.HMACKeyRecord{
			KeyID:  ehKeyName,
			Secret: []byte(ehKey),
			Cloud:  auth.CloudAzure,
		})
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
