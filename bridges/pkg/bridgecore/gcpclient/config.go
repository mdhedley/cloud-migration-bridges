package gcpclient

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/stats"
)

// TargetService identifies a backing GCP service or local mock server.
type TargetService string

const (
	ServiceFirestore TargetService = "firestore"
	ServiceSpanner   TargetService = "spanner"
	ServiceBigtable  TargetService = "bigtable"
	ServicePubSub    TargetService = "pubsub"
	ServiceStorage   TargetService = "storage"
	ServiceMockGCP   TargetService = "mockgcp"
)

// Environment variable names for DirectPath and all 6 local emulator overrides.
const (
	EnvDirectPathXDS     = "GOOGLE_CLOUD_ENABLE_DIRECT_PATH_XDS"
	EnvFirestoreEmulator = "FIRESTORE_EMULATOR_HOST"
	EnvSpannerEmulator   = "SPANNER_EMULATOR_HOST"
	EnvBigtableEmulator  = "BIGTABLE_EMULATOR_HOST"
	EnvPubSubEmulator    = "PUBSUB_EMULATOR_HOST"
	EnvStorageEmulator   = "STORAGE_EMULATOR_HOST"
	EnvMockGCPEndpoint   = "MOCKGCP_ENDPOINT"
)

// DefaultPoolSize returns the recommended gRPC connection pool size for the
// current runtime: max(4, 2*runtime.GOMAXPROCS(0)).
func DefaultPoolSize() int {
	return PoolSizeFor(runtime.GOMAXPROCS(0))
}

// PoolSizeFor computes max(4, 2*gomaxprocs), returning 4 whenever gomaxprocs <= 0.
func PoolSizeFor(gomaxprocs int) int {
	if gomaxprocs <= 0 {
		return 4
	}
	if n := 2 * gomaxprocs; n > 4 {
		return n
	}
	return 4
}

// DirectPathEnabled reports whether GOOGLE_CLOUD_ENABLE_DIRECT_PATH_XDS is truthy.
func DirectPathEnabled() bool {
	return DirectPathEnabledFromLookup(os.LookupEnv)
}

// DirectPathEnabledFromLookup reports whether GOOGLE_CLOUD_ENABLE_DIRECT_PATH_XDS
// resolves to true via lookup. Unset or unparseable values return false.
func DirectPathEnabledFromLookup(lookup func(string) (string, bool)) bool {
	if lookup == nil {
		return false
	}
	raw, ok := lookup(EnvDirectPathXDS)
	if !ok {
		return false
	}
	v, err := strconv.ParseBool(strings.TrimSpace(raw))
	return err == nil && v
}

// SupportsDirectPath reports whether svc supports GCP DirectPath-xDS.
func SupportsDirectPath(svc TargetService) bool {
	switch svc {
	case ServiceSpanner, ServiceBigtable, ServiceStorage, ServiceFirestore:
		return true
	default:
		return false
	}
}

// EffectiveDirectPath returns true ONLY when DirectPath is enabled via env,
// svc supports DirectPath, AND no emulator override is active for svc.
func EffectiveDirectPath(svc TargetService, lookup func(string) (string, bool)) bool {
	if !SupportsDirectPath(svc) {
		return false
	}
	if !DirectPathEnabledFromLookup(lookup) {
		return false
	}
	emulators := EmulatorEndpointsFromLookup(lookup)
	if _, active := emulators.Resolve(svc); active {
		return false
	}
	return true
}

// EmulatorEndpoints holds all 6 configured local emulator/mock overrides.
type EmulatorEndpoints struct {
	Firestore string
	Spanner   string
	Bigtable  string
	PubSub    string
	Storage   string
	MockGCP   string
}

// EmulatorEndpointsFromEnv reads all 6 emulator environment variables from os.LookupEnv.
func EmulatorEndpointsFromEnv() EmulatorEndpoints {
	return EmulatorEndpointsFromLookup(os.LookupEnv)
}

// EmulatorEndpointsFromLookup reads all 6 emulator environment variables via lookup.
func EmulatorEndpointsFromLookup(lookup func(string) (string, bool)) EmulatorEndpoints {
	if lookup == nil {
		return EmulatorEndpoints{}
	}
	get := func(k string) string {
		if v, ok := lookup(k); ok {
			return strings.TrimSpace(v)
		}
		return ""
	}
	return EmulatorEndpoints{
		Firestore: get(EnvFirestoreEmulator),
		Spanner:   get(EnvSpannerEmulator),
		Bigtable:  get(EnvBigtableEmulator),
		PubSub:    get(EnvPubSubEmulator),
		Storage:   get(EnvStorageEmulator),
		MockGCP:   get(EnvMockGCPEndpoint),
	}
}

// Resolve returns the raw configured emulator endpoint for svc, if any.
func (e EmulatorEndpoints) Resolve(svc TargetService) (string, bool) {
	var raw string
	switch svc {
	case ServiceFirestore:
		raw = e.Firestore
	case ServiceSpanner:
		raw = e.Spanner
	case ServiceBigtable:
		raw = e.Bigtable
	case ServicePubSub:
		raw = e.PubSub
	case ServiceStorage:
		raw = e.Storage
	case ServiceMockGCP:
		raw = e.MockGCP
	default:
		return "", false
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", false
	}
	return raw, true
}

// GRPCTarget normalizes the emulator endpoint for svc into a bare gRPC dial
// target ("host:port"), stripping any leading http:// or https:// scheme and trailing slash.
func (e EmulatorEndpoints) GRPCTarget(svc TargetService) (string, bool) {
	raw, ok := e.Resolve(svc)
	if !ok {
		return "", false
	}
	target := strings.TrimPrefix(raw, "http://")
	target = strings.TrimPrefix(target, "https://")
	target = strings.TrimRight(target, "/")
	if target == "" {
		return "", false
	}
	return target, true
}

// HTTPEndpoint normalizes the emulator endpoint for svc into an HTTP base URL,
// prepending "http://" when no scheme is present and removing trailing slashes.
func (e EmulatorEndpoints) HTTPEndpoint(svc TargetService) (string, bool) {
	raw, ok := e.Resolve(svc)
	if !ok {
		return "", false
	}
	u := strings.TrimRight(raw, "/")
	if !strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://") {
		u = "http://" + u
	}
	return u, true
}

// DefaultProductionEndpoint returns the canonical production GCP API endpoint for svc.
func DefaultProductionEndpoint(svc TargetService) string {
	switch svc {
	case ServiceFirestore:
		return "firestore.googleapis.com:443"
	case ServiceSpanner:
		return "spanner.googleapis.com:443"
	case ServiceBigtable:
		return "bigtable.googleapis.com:443"
	case ServicePubSub:
		return "pubsub.googleapis.com:443"
	case ServiceStorage:
		return "storage.googleapis.com:443"
	default:
		return ""
	}
}

// DialConfig holds the resolved endpoint, pool sizing, DirectPath decision, and
// ready-to-use gRPC DialOptions for connecting to a GCP backend or emulator.
type DialConfig struct {
	Service         TargetService
	PoolSize        int
	Endpoint        string
	IsEmulator      bool
	DirectPath      bool
	GRPCDialOptions []grpc.DialOption
}

type dialBuilderConfig struct {
	lookup           func(string) (string, bool)
	poolSize         int
	endpointOverride string
	perRPCCreds      credentials.PerRPCCredentials
	statsHandler     stats.Handler
	extraDialOpts    []grpc.DialOption
}

// Option customizes BuildDialConfig.
type Option func(*dialBuilderConfig)

// WithEnvLookup overrides environment variable resolution (useful in tests).
func WithEnvLookup(lookup func(string) (string, bool)) Option {
	return func(c *dialBuilderConfig) { c.lookup = lookup }
}

// WithPoolSize overrides the default connection pool size.
func WithPoolSize(n int) Option {
	return func(c *dialBuilderConfig) { c.poolSize = n }
}

// WithEndpoint explicitly overrides the target endpoint (bypassing default prod endpoint).
func WithEndpoint(endpoint string) Option {
	return func(c *dialBuilderConfig) { c.endpointOverride = strings.TrimSpace(endpoint) }
}

// WithPerRPCCredentials attaches a credentials.PerRPCCredentials implementation
// (such as BearerTokenCredentials) to GRPCDialOptions.
func WithPerRPCCredentials(creds credentials.PerRPCCredentials) Option {
	return func(c *dialBuilderConfig) { c.perRPCCreds = creds }
}

// WithStatsHandler attaches a gRPC stats.Handler (such as telemetry.Provider.GRPCClientStatsHandler()).
func WithStatsHandler(h stats.Handler) Option {
	return func(c *dialBuilderConfig) { c.statsHandler = h }
}

// WithExtraGRPCDialOptions appends additional grpc.DialOptions.
func WithExtraGRPCDialOptions(opts ...grpc.DialOption) Option {
	return func(c *dialBuilderConfig) { c.extraDialOpts = append(c.extraDialOpts, opts...) }
}

// BuildDialConfig resolves the endpoint, emulator status, DirectPath eligibility,
// pool size, and gRPC dial options for svc.
func BuildDialConfig(svc TargetService, opts ...Option) (DialConfig, error) {
	cfg := dialBuilderConfig{
		lookup:   os.LookupEnv,
		poolSize: DefaultPoolSize(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.poolSize <= 0 {
		cfg.poolSize = DefaultPoolSize()
	}

	emulators := EmulatorEndpointsFromLookup(cfg.lookup)
	var endpoint string
	var isEmulator bool

	if target, ok := emulators.GRPCTarget(svc); ok {
		endpoint = target
		isEmulator = true
	} else if cfg.endpointOverride != "" {
		endpoint = cfg.endpointOverride
	} else {
		endpoint = DefaultProductionEndpoint(svc)
	}

	if endpoint == "" {
		return DialConfig{}, fmt.Errorf("gcpclient: no endpoint resolved for service %q", svc)
	}

	directPath := !isEmulator && EffectiveDirectPath(svc, cfg.lookup)

	var dialOpts []grpc.DialOption
	if isEmulator {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(nil)))
	}
	if cfg.perRPCCreds != nil {
		dialOpts = append(dialOpts, grpc.WithPerRPCCredentials(cfg.perRPCCreds))
	}
	if cfg.statsHandler != nil {
		dialOpts = append(dialOpts, grpc.WithStatsHandler(cfg.statsHandler))
	}
	dialOpts = append(dialOpts, cfg.extraDialOpts...)

	return DialConfig{
		Service:         svc,
		PoolSize:        cfg.poolSize,
		Endpoint:        endpoint,
		IsEmulator:      isEmulator,
		DirectPath:      directPath,
		GRPCDialOptions: dialOpts,
	}, nil
}
