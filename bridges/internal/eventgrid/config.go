package eventgrid

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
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
	DefaultListenAddr         = "127.0.0.1:8086"
	DefaultMaxEventBytes      = 1 << 20 // 1 MiB
	MaxLockTokensPerOp        = 100
	DefaultTopicName          = "orders-topic"
	DefaultServiceBusEndpoint = "http://127.0.0.1:8084"
	DefaultLockDurationSecs   = 60
)

// SubscriptionSeed defines a declaratively seeded Event Grid subscription.
type SubscriptionSeed struct {
	Name                string              `json:"name"`
	LockDurationSeconds int                 `json:"lockDurationSeconds,omitempty"`
	MaxDeliveryCount    int                 `json:"maxDeliveryCount,omitempty"`
	Filter              *SubscriptionFilter `json:"filter,omitempty"`
	DLQTopic            string              `json:"dlqTopic,omitempty"`
}

// TopicSeed defines a declaratively seeded Event Grid custom topic or namespace topic.
type TopicSeed struct {
	Name                 string              `json:"name"`
	Kind                 string              `json:"kind,omitempty"` // "custom" | "namespace"
	MessageBus           string              `json:"messageBus,omitempty"`
	PubSubTopic          string              `json:"pubsubTopic,omitempty"`
	FanoutSBQueue        string              `json:"fanoutServiceBusQueue,omitempty"`
	FanoutPubSubTopic    string              `json:"fanoutPubSubTopic,omitempty"`
	FanoutFilter         *SubscriptionFilter `json:"fanoutFilter,omitempty"`
	Subscriptions        []SubscriptionSeed  `json:"subscriptions,omitempty"`
	DomainName           string              `json:"domainName,omitempty"`
	ExpectedDomainTenant string              `json:"expectedDomainTenant,omitempty"`
}

// DomainSeed defines a declaratively seeded Event Grid Event Domain.
type DomainSeed struct {
	Name          string             `json:"name"`
	MessageBus    string             `json:"messageBus,omitempty"`
	PubSubTopic   string             `json:"pubsubTopic,omitempty"`
	DomainTopics  []string           `json:"domainTopics,omitempty"`
	Subscriptions []SubscriptionSeed `json:"subscriptions,omitempty"`
}

// Config configures the 06-azure-eventgrid Stage 1 bridge.
type Config struct {
	BridgeName         string
	TerraformModule    string
	ListenAddr         string
	AuthMode           auth.AuthMode
	GCPProjectID       string
	GCPRegion          string
	SchemaMode         codec.SchemaMode
	MaxEventBytes      int
	DefaultTopicName   string
	SeedE2ETopology    bool
	MockGCPEndpoint    string
	PubSubEmulatorHost string
	ServiceBusEndpoint string
	FaultChecker       *bridgeboot.FaultChecker
	JWKSVerifier       *auth.JWKSVerifier
	SecretProvider     auth.SecretVerifierProvider
	CPGuard            *cpguard.Guard
	AuditEmitter       *audit.Emitter
	Metrics            *telemetry.Metrics
	Logger             *slog.Logger
	SeedTopics         []TopicSeed
	SeedDomains        []DomainSeed
}

// ConfigFromEnv builds Config from bridgecore.Config and Event Grid env vars.
func ConfigFromEnv(cfg bridgecore.Config, rt *bridgeboot.Runtime, preloadedSecrets ...auth.SecretVerifierProvider) (Config, error) {
	projectID := strings.TrimSpace(cfg.GCPProjectID)
	if projectID == "" {
		projectID = "demo-cloud-migration-bridges"
	}
	region := strings.TrimSpace(cfg.GCPRegion)
	if region == "" {
		region = "us-central1"
	}

	maxBytes := DefaultMaxEventBytes
	if raw := strings.TrimSpace(os.Getenv("MAX_EVENT_BYTES")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1024 || n > 10<<20 {
			return Config{}, fmt.Errorf("eventgrid: invalid MAX_EVENT_BYTES %q (must be 1024..10485760)", raw)
		}
		maxBytes = n
	}

	defTopic := strings.TrimSpace(os.Getenv("DEFAULT_TOPIC_NAME"))
	if defTopic == "" {
		defTopic = DefaultTopicName
	}

	seedE2E := parseEnvBool("BRIDGE_SEED_E2E_TOPOLOGY", true)

	mockURL, _ := cfg.Emulators.HTTPEndpoint(gcpclient.ServiceMockGCP)
	psHost, _ := cfg.Emulators.GRPCTarget(gcpclient.ServicePubSub)
	if isSelfAddress(psHost, cfg.ListenAddr) {
		psHost = ""
	}

	sbEndpoint := strings.TrimSpace(os.Getenv("AZURE_SERVICEBUS_ENDPOINT"))
	if sbEndpoint == "" {
		sbEndpoint = strings.TrimSpace(os.Getenv("SERVICEBUS_ENDPOINT"))
	}
	if sbEndpoint == "" {
		sbEndpoint = DefaultServiceBusEndpoint
	}
	if !strings.HasPrefix(sbEndpoint, "http://") && !strings.HasPrefix(sbEndpoint, "https://") {
		sbEndpoint = "http://" + sbEndpoint
	}
	sbEndpoint = strings.TrimRight(sbEndpoint, "/")

	var (
		topics  []TopicSeed
		domains []DomainSeed
	)
	if seedE2E {
		topics, domains = DefaultE2ESeedTopology()
	}

	if customTopic := strings.TrimSpace(os.Getenv("E2E_EG_TOPIC")); customTopic != "" {
		topics = mergeTopicSeeds(topics, []TopicSeed{{
			Name:              customTopic,
			Kind:              "custom",
			MessageBus:        "eg-" + sanitizeID(customTopic),
			FanoutSBQueue:     firstNonEmpty(os.Getenv("E2E_SB_QUEUE"), "e2e-orders"),
			FanoutPubSubTopic: "sb-" + sanitizeID(firstNonEmpty(os.Getenv("E2E_SB_QUEUE"), "e2e-orders")),
		}})
	}
	if customNSTopic := strings.TrimSpace(os.Getenv("E2E_EG_NS_TOPIC")); customNSTopic != "" {
		nsSub := firstNonEmpty(os.Getenv("E2E_EG_NS_SUB"), "orders-pull-sub")
		fltSub := firstNonEmpty(os.Getenv("E2E_EG_FILTERED_SUB"), "orders-us-high")
		topics = mergeTopicSeeds(topics, []TopicSeed{{
			Name:        customNSTopic,
			Kind:        "namespace",
			MessageBus:  "eg-" + sanitizeID(customNSTopic),
			PubSubTopic: "eg-" + sanitizeID(customNSTopic),
			Subscriptions: []SubscriptionSeed{
				{Name: nsSub, LockDurationSeconds: DefaultLockDurationSecs, MaxDeliveryCount: 10},
				{Name: fltSub, LockDurationSeconds: DefaultLockDurationSecs, MaxDeliveryCount: 10, Filter: defaultHighValueUSFilter()},
			},
		}})
	}
	if customDomain := strings.TrimSpace(os.Getenv("E2E_EG_DOMAIN")); customDomain != "" {
		nsSub := firstNonEmpty(os.Getenv("E2E_EG_NS_SUB"), "orders-pull-sub")
		domains = mergeDomainSeeds(domains, []DomainSeed{{
			Name:         customDomain,
			MessageBus:   "eg-" + sanitizeID(customDomain),
			PubSubTopic:  "eg-" + sanitizeID(customDomain),
			DomainTopics: []string{"tenant-alpha", "tenant-beta"},
			Subscriptions: []SubscriptionSeed{
				{Name: nsSub, LockDurationSeconds: DefaultLockDurationSecs, MaxDeliveryCount: 10},
			},
		}})
	}

	if raw := strings.TrimSpace(os.Getenv("EG_TOPICS_JSON")); raw != "" {
		var parsed []TopicSeed
		if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
			return Config{}, fmt.Errorf("eventgrid: invalid EG_TOPICS_JSON: %w", err)
		}
		topics = mergeTopicSeeds(topics, parsed)
	}
	if raw := strings.TrimSpace(os.Getenv("EG_DOMAINS_JSON")); raw != "" {
		var parsed []DomainSeed
		if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
			return Config{}, fmt.Errorf("eventgrid: invalid EG_DOMAINS_JSON: %w", err)
		}
		domains = mergeDomainSeeds(domains, parsed)
	}

	var (
		fc      *bridgeboot.FaultChecker
		jwks    *auth.JWKSVerifier
		metrics *telemetry.Metrics
		guard   *cpguard.Guard
		emitter *audit.Emitter
		logger  *slog.Logger
	)
	if rt != nil {
		fc = rt.FaultChecker
		jwks = rt.JWKSVerifier
		logger = rt.Logger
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

	var secretProv auth.SecretVerifierProvider
	if len(preloadedSecrets) > 0 {
		secretProv = preloadedSecrets[0]
	} else {
		var err error
		secretProv, err = SecretProviderFromEnv()
		if err != nil {
			return Config{}, err
		}
	}

	return Config{
		BridgeName:         cfg.BridgeName,
		TerraformModule:    "//terraform/modules/azure-eventgrid",
		ListenAddr:         cfg.ListenAddr,
		AuthMode:           cfg.AuthMode,
		GCPProjectID:       projectID,
		GCPRegion:          region,
		SchemaMode:         cfg.SchemaMode,
		MaxEventBytes:      maxBytes,
		DefaultTopicName:   defTopic,
		SeedE2ETopology:    seedE2E,
		MockGCPEndpoint:    mockURL,
		PubSubEmulatorHost: psHost,
		ServiceBusEndpoint: sbEndpoint,
		FaultChecker:       fc,
		JWKSVerifier:       jwks,
		SecretProvider:     secretProv,
		CPGuard:            guard,
		AuditEmitter:       emitter,
		Metrics:            metrics,
		Logger:             logger,
		SeedTopics:         topics,
		SeedDomains:        domains,
	}, nil
}

func defaultHighValueUSFilter() *SubscriptionFilter {
	return &SubscriptionFilter{
		SubjectBeginsWith:      "/orders/us/",
		IsSubjectCaseSensitive: false,
		AdvancedFilters: []AdvancedFilter{
			{
				OperatorType: "NumberGreaterThanOrEquals",
				Key:          "data.amount",
				Value:        float64(100),
			},
		},
	}
}

// DefaultE2ESeedTopology returns the canonical Event Grid topics, namespaces,
// and domains required under AUTO_PROVISION_DEV=false and E2E tests.
func DefaultE2ESeedTopology() ([]TopicSeed, []DomainSeed) {
	sbQueue := firstNonEmpty(os.Getenv("E2E_SB_QUEUE"), "e2e-orders")
	topics := []TopicSeed{
		{
			Name:              "orders-topic",
			Kind:              "custom",
			MessageBus:        "eg-orders-topic",
			FanoutSBQueue:     sbQueue,
			FanoutPubSubTopic: "sb-" + sanitizeID(sbQueue),
			FanoutFilter: &SubscriptionFilter{
				IncludedEventTypes: []string{"Acme.ToServiceBus", "Microsoft.AppConfiguration.KeyValueModified"},
			},
		},
		{
			Name:        "orders-ns",
			Kind:        "namespace",
			MessageBus:  "eg-orders-ns",
			PubSubTopic: "eg-orders-ns",
			Subscriptions: []SubscriptionSeed{
				{
					Name:                "orders-pull-sub",
					LockDurationSeconds: DefaultLockDurationSecs,
					MaxDeliveryCount:    10,
				},
				{
					Name:                "orders-us-high",
					LockDurationSeconds: DefaultLockDurationSecs,
					MaxDeliveryCount:    10,
					Filter:              defaultHighValueUSFilter(),
				},
			},
		},
	}
	domains := []DomainSeed{
		{
			Name:         "orders-domain",
			MessageBus:   "eg-orders-domain",
			PubSubTopic:  "eg-orders-domain",
			DomainTopics: []string{"tenant-alpha", "tenant-beta"},
			Subscriptions: []SubscriptionSeed{
				{
					Name:                "orders-pull-sub",
					LockDurationSeconds: DefaultLockDurationSecs,
					MaxDeliveryCount:    10,
				},
			},
		},
	}
	return topics, domains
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

func sanitizeID(name string) string {
	r := strings.NewReplacer(".", "-", "_", "-", "/", "-", "$", "-", ":", "-")
	out := r.Replace(strings.ToLower(strings.TrimSpace(name)))
	out = strings.Trim(out, "-")
	if out == "" {
		return "default"
	}
	return out
}

func firstNonEmpty(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return strings.TrimSpace(a)
	}
	return b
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

func mergeTopicSeeds(base, extra []TopicSeed) []TopicSeed {
	out := make([]TopicSeed, 0, len(base)+len(extra))
	idx := make(map[string]int, len(base))
	for _, t := range base {
		k := strings.ToLower(t.Name)
		idx[k] = len(out)
		out = append(out, t)
	}
	for _, t := range extra {
		k := strings.ToLower(t.Name)
		if pos, ok := idx[k]; ok {
			out[pos] = t
		} else {
			idx[k] = len(out)
			out = append(out, t)
		}
	}
	return out
}

func mergeDomainSeeds(base, extra []DomainSeed) []DomainSeed {
	out := make([]DomainSeed, 0, len(base)+len(extra))
	idx := make(map[string]int, len(base))
	for _, d := range base {
		k := strings.ToLower(d.Name)
		idx[k] = len(out)
		out = append(out, d)
	}
	for _, d := range extra {
		k := strings.ToLower(d.Name)
		if pos, ok := idx[k]; ok {
			out[pos] = d
		} else {
			idx[k] = len(out)
			out = append(out, d)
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

// SecretProviderFromEnv builds an optional HMAC/SAS SecretVerifierProvider from environment variables.
func SecretProviderFromEnv() (auth.SecretVerifierProvider, error) {
	var records []*auth.HMACKeyRecord
	for _, envName := range []string{"BRIDGE_HMAC_KEYS_JSON", "AEG_SAS_KEYS_JSON"} {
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
	if key := strings.TrimSpace(os.Getenv("AZURE_EVENTGRID_ACCESS_KEY")); key != "" && key != "unused-workload-identity-placeholder" {
		records = append(records, &auth.HMACKeyRecord{
			KeyID:  "aeg-sas-key",
			Secret: []byte(key),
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
