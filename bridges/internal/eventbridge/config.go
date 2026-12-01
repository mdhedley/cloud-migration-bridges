package eventbridge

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
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

const (
	DefaultListenAddr        = "127.0.0.1:8085"
	DefaultMaxPutEventsBytes = 262144 // 256 KiB exact AWS EventBridge batch limit
	MaxPutEventsEntries      = 10
	MaxAllowedPutEventsBytes = 1048576 // 1 MiB Eventarc max
	DefaultSQSEndpoint       = "http://127.0.0.1:8083"
)

// RuleSeed defines a declaratively seeded EventBridge rule and targets.
type RuleSeed struct {
	Name             string       `json:"name"`
	EventBusName     string       `json:"eventBusName,omitempty"`
	EventPatternJSON string       `json:"eventPatternJson,omitempty"`
	State            string       `json:"state,omitempty"`
	Description      string       `json:"description,omitempty"`
	Targets          []TargetSeed `json:"targets,omitempty"`
}

// TargetSeed defines a declaratively seeded EventBridge target.
type TargetSeed struct {
	ID  string `json:"id"`
	Arn string `json:"arn"`
}

// BusSeed defines a declaratively seeded EventBridge event bus.
type BusSeed struct {
	Name       string `json:"name"`
	MessageBus string `json:"messageBus,omitempty"`
}

// Config configures the 05-aws-eventbridge Stage 1 bridge.
type Config struct {
	BridgeName                 string
	TerraformModule            string
	ListenAddr                 string
	GCPProjectID               string
	GCPRegion                  string
	AWSRegion                  string
	AWSAccountID               string
	SchemaMode                 codec.SchemaMode
	MaxPutEventsBytes          int
	BackendMode                string // "eventarc_advanced" | "pubsub_hybrid"
	DefaultMessageBus          string
	EventarcBusName            string
	EventarcPublishingEndpoint string
	LiveGCP                    bool
	SeedE2ETopology            bool
	MockGCPEndpoint            string
	PubSubEmulatorHost         string
	SQSEndpoint                string
	TokenProvider              func(context.Context) (string, error)
	FaultChecker               *bridgeboot.FaultChecker
	Metrics                    *telemetry.Metrics
	SeedBuses                  []BusSeed
	SeedRules                  []RuleSeed
}

// ConfigFromEnv builds Config from bridgecore.Config and EventBridge env vars.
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

	maxBytes := DefaultMaxPutEventsBytes
	if raw := strings.TrimSpace(os.Getenv("MAX_PUT_EVENTS_BYTES")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 || n > MaxAllowedPutEventsBytes {
			return Config{}, fmt.Errorf("eventbridge: invalid MAX_PUT_EVENTS_BYTES %q (must be 1..%d)", raw, MaxAllowedPutEventsBytes)
		}
		maxBytes = n
	}

	backendMode := strings.ToLower(strings.TrimSpace(os.Getenv("EVENTBRIDGE_BACKEND_MODE")))
	if backendMode == "" {
		backendMode = strings.ToLower(strings.TrimSpace(os.Getenv("BACKEND_PROFILE")))
	}
	if backendMode == "" || backendMode == "eventarc" {
		backendMode = "eventarc_advanced"
	}

	eventarcBus := strings.TrimSpace(os.Getenv("EVENTARC_BUS_NAME"))
	defaultBus := strings.TrimSpace(os.Getenv("DEFAULT_MESSAGE_BUS"))
	if defaultBus == "" && eventarcBus != "" {
		defaultBus = eventarcBus
	}
	if defaultBus == "" {
		defaultBus = "eb-default"
	}

	seedE2E := parseEnvBool("BRIDGE_SEED_E2E_TOPOLOGY", true)

	mockURL, _ := cfg.Emulators.HTTPEndpoint(gcpclient.ServiceMockGCP)
	driver := strings.ToLower(strings.TrimSpace(os.Getenv("BRIDGE_STORE_DRIVER")))
	liveGCP := strings.TrimSpace(cfg.GCPProjectID) != "" && mockURL == "" && driver != "memory"
	eventarcEP := strings.TrimRight(strings.TrimSpace(os.Getenv("EVENTARC_PUBLISHING_ENDPOINT")), "/")
	if eventarcEP == "" {
		eventarcEP = "https://eventarcpublishing.googleapis.com"
	}
	psHost, _ := cfg.Emulators.GRPCTarget(gcpclient.ServicePubSub)
	// Guard against :8085 port collision: Pub/Sub emulator defaults to :8085,
	// which is also aws-eventbridge's canonical listen port. Never self-dial!
	if isSelfAddress(psHost, cfg.ListenAddr) {
		psHost = ""
	}

	sqsEndpoint := strings.TrimSpace(os.Getenv("AWS_ENDPOINT_URL_SQS"))
	if sqsEndpoint == "" {
		sqsEndpoint = DefaultSQSEndpoint
	}
	if !strings.HasPrefix(sqsEndpoint, "http://") && !strings.HasPrefix(sqsEndpoint, "https://") {
		sqsEndpoint = "http://" + sqsEndpoint
	}
	sqsEndpoint = strings.TrimRight(sqsEndpoint, "/")

	var buses []BusSeed
	var rules []RuleSeed
	if seedE2E {
		buses, rules = DefaultE2ESeedTopology()
	}
	if customBus := strings.TrimSpace(os.Getenv("E2E_EB_BUS")); customBus != "" && customBus != "default" {
		buses = mergeBusSeeds(buses, []BusSeed{{Name: customBus}})
	}
	if rawB := strings.TrimSpace(os.Getenv("EB_BUSES_JSON")); rawB != "" {
		var parsed []BusSeed
		if err := json.Unmarshal([]byte(rawB), &parsed); err != nil {
			return Config{}, fmt.Errorf("eventbridge: invalid EB_BUSES_JSON: %w", err)
		}
		buses = mergeBusSeeds(buses, parsed)
	}
	if rawR := strings.TrimSpace(os.Getenv("EB_RULES_JSON")); rawR != "" {
		var parsed []RuleSeed
		if err := json.Unmarshal([]byte(rawR), &parsed); err != nil {
			return Config{}, fmt.Errorf("eventbridge: invalid EB_RULES_JSON: %w", err)
		}
		rules = mergeRuleSeeds(rules, parsed)
	}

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
		BridgeName:                 cfg.BridgeName,
		TerraformModule:            "//terraform/modules/aws-eventbridge",
		ListenAddr:                 cfg.ListenAddr,
		GCPProjectID:               projectID,
		GCPRegion:                  region,
		AWSRegion:                  awsRegion,
		AWSAccountID:               awsAcct,
		SchemaMode:                 cfg.SchemaMode,
		MaxPutEventsBytes:          maxBytes,
		BackendMode:                backendMode,
		DefaultMessageBus:          defaultBus,
		EventarcBusName:            eventarcBus,
		EventarcPublishingEndpoint: eventarcEP,
		LiveGCP:                    liveGCP,
		SeedE2ETopology:            seedE2E,
		MockGCPEndpoint:            mockURL,
		PubSubEmulatorHost:         psHost,
		SQSEndpoint:                sqsEndpoint,
		FaultChecker:               fc,
		Metrics:                    metrics,
		SeedBuses:                  buses,
		SeedRules:                  rules,
	}, nil
}

// DefaultE2ESeedTopology returns the pre-seeded EventBridge bus, rule, and SQS target
// required for production-mode AUTO_PROVISION_DEV=false and cross-bridge E2E-T3-18.
func DefaultE2ESeedTopology() ([]BusSeed, []RuleSeed) {
	buses := []BusSeed{
		{Name: "default"},
	}
	rules := []RuleSeed{
		{
			Name:             "orders-rule",
			EventBusName:     "default",
			EventPatternJSON: `{"source":["e2e.orders","com.acme.orders"],"detail-type":["OrderPlaced","Order Created"]}`,
			State:            "ENABLED",
			Description:      "Default seeded EventBridge rule routing order events to SQS e2e-orders",
			Targets: []TargetSeed{
				{
					ID:  "t1",
					Arn: "arn:aws:sqs:us-east-1:000000000000:e2e-orders",
				},
			},
		},
	}
	return buses, rules
}

// isSelfAddress reports whether targetHostPort refers to the same port on loopback/any
// as listenAddr, preventing aws-eventbridge (:8085) from dialing itself when
// PUBSUB_EMULATOR_HOST defaults to 127.0.0.1:8085.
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

func mergeBusSeeds(base, extra []BusSeed) []BusSeed {
	out := make([]BusSeed, 0, len(base)+len(extra))
	seen := make(map[string]int, len(base))
	for _, b := range base {
		seen[b.Name] = len(out)
		out = append(out, b)
	}
	for _, b := range extra {
		if idx, ok := seen[b.Name]; ok {
			out[idx] = b
		} else {
			seen[b.Name] = len(out)
			out = append(out, b)
		}
	}
	return out
}

func mergeRuleSeeds(base, extra []RuleSeed) []RuleSeed {
	out := make([]RuleSeed, 0, len(base)+len(extra))
	seen := make(map[string]int, len(base))
	for _, r := range base {
		key := r.EventBusName + "\x00" + r.Name
		seen[key] = len(out)
		out = append(out, r)
	}
	for _, r := range extra {
		key := r.EventBusName + "\x00" + r.Name
		if idx, ok := seen[key]; ok {
			out[idx] = r
		} else {
			seen[key] = len(out)
			out = append(out, r)
		}
	}
	return out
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

// HealthCheck verifies optional external Pub/Sub emulator reachability (with self-dial already guarded).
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
