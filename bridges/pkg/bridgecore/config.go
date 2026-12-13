package bridgecore

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/observe"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/semantics"
)

// ErrNonLoopbackPassthrough is shared with auth.ErrNonLoopbackPassthrough so
// errors.Is matches identically against either package sentinel.
var ErrNonLoopbackPassthrough = auth.ErrNonLoopbackPassthrough

// ErrNonLoopbackAutoTLS is returned when BRIDGE_TLS_AUTO_SELF_SIGNED=true is
// configured without explicit cert/key files on a non-loopback BRIDGE_LISTEN_ADDR.
var ErrNonLoopbackAutoTLS = errors.New("bridgecore: BRIDGE_TLS_AUTO_SELF_SIGNED refused on non-loopback BRIDGE_LISTEN_ADDR")

const (
	EnvBridgeName                = "BRIDGE_NAME"
	EnvGCPProjectID              = "GCP_PROJECT_ID"
	EnvGCPRegion                 = "GCP_REGION"
	EnvLogLevel                  = "LOG_LEVEL"
	EnvSTSEndpoint               = "STS_ENDPOINT"
	EnvSTSRegion                 = "STS_REGION"
	EnvSTSAccountID              = "STS_ACCOUNT_ID"
	EnvSTSDefaultDurationSecs    = "STS_DEFAULT_DURATION_SECONDS"
	EnvShutdownDrainDelay        = "BRIDGE_SHUTDOWN_DRAIN_DELAY"
	EnvShutdownTimeout           = "BRIDGE_SHUTDOWN_TIMEOUT"
	EnvSuppressDiagnosticHeaders = "BRIDGE_SUPPRESS_DIAGNOSTIC_HEADERS"
	EnvMaxResidualScanDocs       = "BRIDGE_MAX_RESIDUAL_SCAN_DOCS"
	EnvTLSCertFile               = "BRIDGE_TLS_CERT_FILE"
	EnvTLSKeyFile                = "BRIDGE_TLS_KEY_FILE"
	EnvTLSAutoSelfSigned         = "BRIDGE_TLS_AUTO_SELF_SIGNED"
	EnvMetricsListenAddr         = "BRIDGE_METRICS_LISTEN_ADDR"
	EnvMetricsBearerToken        = "BRIDGE_METRICS_BEARER_TOKEN"
	EnvMetricsAllowDataPlane     = "BRIDGE_METRICS_ALLOW_UNAUTHENTICATED_DATA_PLANE"

	DefaultMaxResidualScanDocs = 10000
)

// OIDCConfig holds external IdP / Workforce & Workload Identity Federation settings.
type OIDCConfig struct {
	WorkforceIdentityPoolID string
	WorkloadIdentityPoolID  string
	JWKSURI                 string
	Issuer                  string
	Audiences               []string
}

// STSConfig holds built-in AWS STS Broker and GCP RFC 8693 STS settings.
type STSConfig struct {
	SessionKMSKeyID string
	GCPEndpoint     string
	AWSRegion       string
	AWSAccountID    string
	DefaultDuration time.Duration
}

// TLSConfig configures optional native HTTPS/TLS termination on bridgecore.Server.
type TLSConfig struct {
	CertFile       string
	KeyFile        string
	AutoSelfSigned bool
}

// Enabled reports whether TLS termination is configured.
func (c TLSConfig) Enabled() bool {
	return strings.TrimSpace(c.CertFile) != "" || strings.TrimSpace(c.KeyFile) != "" || c.AutoSelfSigned
}

// Config aggregates all canonical bridge runtime environment settings from PROJECT.md.
type Config struct {
	BridgeName                  string
	ServiceVersion              string
	ListenAddr                  string
	TLS                         TLSConfig
	AuthMode                    auth.AuthMode
	AllowNonLoopbackPassthrough bool
	SchemaMode                  codec.SchemaMode
	CPGuard                     cpguard.Config
	Audit                       audit.Config
	GCPProjectID                string
	GCPRegion                   string
	LogLevel                    slog.Level
	DirectPathEnabled           bool
	OIDC                        OIDCConfig
	STS                         STSConfig
	Emulators                   gcpclient.EmulatorEndpoints
	Semantics                   semantics.Config
	Observe                     observe.Config
	ShutdownDrainDelay          time.Duration
	ShutdownTimeout             time.Duration
	SuppressDiagnosticHeaders            bool
	MaxResidualScanDocs                  int
	UnlimitedResidualScan                bool
	MetricsListenAddr                    string
	MetricsBearerToken                   string
	MetricsAllowUnauthenticatedDataPlane bool
}

type configDefaults struct {
	bridgeName      string
	serviceVersion  string
	listenAddr      string
	terraformModule string
}

// ConfigOption customizes per-bridge defaults used by ConfigFromEnv / ConfigFromLookup.
type ConfigOption func(*configDefaults)

// WithBridgeName overrides the default BridgeName when BRIDGE_NAME is unset.
func WithBridgeName(name string) ConfigOption {
	return func(d *configDefaults) { d.bridgeName = name }
}

// WithDefaultListenAddr overrides the default ListenAddr when BRIDGE_LISTEN_ADDR is unset.
func WithDefaultListenAddr(addr string) ConfigOption {
	return func(d *configDefaults) { d.listenAddr = addr }
}

// WithTerraformModule sets the default CPGuard.TerraformModule remediation reference.
func WithTerraformModule(mod string) ConfigOption {
	return func(d *configDefaults) { d.terraformModule = mod }
}

// WithServiceVersion sets Config.ServiceVersion for OpenTelemetry resource attributes.
func WithServiceVersion(v string) ConfigOption {
	return func(d *configDefaults) { d.serviceVersion = v }
}

// ConfigFromEnv parses canonical runtime configuration from the process environment.
func ConfigFromEnv(opts ...ConfigOption) (Config, error) {
	return ConfigFromLookup(os.LookupEnv, opts...)
}

// ConfigFromLookup parses canonical runtime configuration via lookup, failing
// closed on malformed values or unsafe WORKLOAD_PASSTHROUGH non-loopback binds.
func ConfigFromLookup(lookup func(string) (string, bool), opts ...ConfigOption) (Config, error) {
	defs := configDefaults{
		bridgeName: "gcp-migration-bridge",
		listenAddr: "127.0.0.1:8080",
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&defs)
		}
	}
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}

	cfg := Config{
		BridgeName:     defs.bridgeName,
		ServiceVersion: defs.serviceVersion,
		ListenAddr:     defs.listenAddr,
		AuthMode:       auth.AuthModeFederatedPrincipal,
		GCPRegion:      "us-central1",
		LogLevel:       slog.LevelInfo,
		STS: STSConfig{
			GCPEndpoint:     auth.DefaultGCPSTSEndpoint,
			AWSRegion:       "us-east-1",
			AWSAccountID:    "000000000000",
			DefaultDuration: time.Hour,
		},
		Semantics:           semantics.DefaultConfig(),
		Observe:             observe.DefaultConfig(),
		ShutdownTimeout:     defaultShutdownTimeout,
		MaxResidualScanDocs: DefaultMaxResidualScanDocs,
	}

	if raw, ok := lookup(EnvBridgeName); ok && strings.TrimSpace(raw) != "" {
		cfg.BridgeName = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(auth.EnvListenAddr); ok && strings.TrimSpace(raw) != "" {
		cfg.ListenAddr = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(auth.EnvAuthMode); ok && strings.TrimSpace(raw) != "" {
		mode, err := auth.ParseAuthMode(raw)
		if err != nil {
			return Config{}, err
		}
		cfg.AuthMode = mode
	}
	if raw, ok := lookup(auth.EnvAllowNonLoopbackPassthrough); ok && strings.TrimSpace(raw) != "" {
		v, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return Config{}, fmt.Errorf("bridgecore: invalid boolean for %s=%q: %w", auth.EnvAllowNonLoopbackPassthrough, raw, err)
		}
		cfg.AllowNonLoopbackPassthrough = v
	}

	schemaMode, err := codec.SchemaModeFromLookup(lookup)
	if err != nil {
		return Config{}, err
	}
	cfg.SchemaMode = schemaMode

	cpCfg, err := cpguard.ConfigFromLookup(lookup)
	if err != nil {
		return Config{}, err
	}
	cpCfg.BridgeName = cfg.BridgeName
	cpCfg.TerraformModule = defs.terraformModule
	cfg.CPGuard = cpCfg

	auditCfg, err := audit.ConfigFromLookup(lookup)
	if err != nil {
		return Config{}, err
	}
	cfg.Audit = auditCfg

	if raw, ok := lookup(EnvGCPProjectID); ok {
		cfg.GCPProjectID = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvGCPRegion); ok && strings.TrimSpace(raw) != "" {
		cfg.GCPRegion = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvLogLevel); ok && strings.TrimSpace(raw) != "" {
		lvl, err := parseLogLevel(raw)
		if err != nil {
			return Config{}, err
		}
		cfg.LogLevel = lvl
	}

	cfg.DirectPathEnabled = gcpclient.DirectPathEnabledFromLookup(lookup)
	cfg.Emulators = gcpclient.EmulatorEndpointsFromLookup(lookup)

	// OIDC / Workforce & Workload Identity settings.
	if raw, ok := lookup(auth.EnvWorkforceIdentityPoolID); ok {
		cfg.OIDC.WorkforceIdentityPoolID = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(auth.EnvWorkloadIdentityPoolID); ok {
		cfg.OIDC.WorkloadIdentityPoolID = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(auth.EnvOIDCJWKSURI); ok {
		cfg.OIDC.JWKSURI = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(auth.EnvOIDCIssuer); ok {
		cfg.OIDC.Issuer = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(auth.EnvOIDCAudience); ok && strings.TrimSpace(raw) != "" {
		for _, part := range strings.Split(raw, ",") {
			if p := strings.TrimSpace(part); p != "" {
				cfg.OIDC.Audiences = append(cfg.OIDC.Audiences, p)
			}
		}
	}

	// STS settings.
	if raw, ok := lookup(auth.EnvSTSSessionKMSKeyID); ok {
		cfg.STS.SessionKMSKeyID = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvSTSEndpoint); ok && strings.TrimSpace(raw) != "" {
		cfg.STS.GCPEndpoint = strings.TrimSpace(raw)
	} else if raw, ok := lookup(auth.EnvGCPSTSEndpoint); ok && strings.TrimSpace(raw) != "" {
		cfg.STS.GCPEndpoint = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvSTSRegion); ok && strings.TrimSpace(raw) != "" {
		cfg.STS.AWSRegion = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvSTSAccountID); ok && strings.TrimSpace(raw) != "" {
		cfg.STS.AWSAccountID = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvSTSDefaultDurationSecs); ok && strings.TrimSpace(raw) != "" {
		secs, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || secs < 900 || secs > 43200 {
			return Config{}, fmt.Errorf("bridgecore: %s must be an integer in [900, 43200], got %q", EnvSTSDefaultDurationSecs, raw)
		}
		cfg.STS.DefaultDuration = time.Duration(secs) * time.Second
	}

	semCfg, err := semantics.ConfigFromLookup(lookup)
	if err != nil {
		return Config{}, err
	}
	cfg.Semantics = semCfg

	obsCfg, err := observe.ConfigFromLookup(lookup)
	if err != nil {
		return Config{}, err
	}
	cfg.Observe = obsCfg

	if raw, ok := lookup(EnvShutdownDrainDelay); ok && strings.TrimSpace(raw) != "" {
		d, err := time.ParseDuration(strings.TrimSpace(raw))
		if err != nil || d < 0 {
			return Config{}, fmt.Errorf("bridgecore: invalid %s=%q: %w", EnvShutdownDrainDelay, raw, err)
		}
		cfg.ShutdownDrainDelay = d
	}
	if raw, ok := lookup(EnvShutdownTimeout); ok && strings.TrimSpace(raw) != "" {
		d, err := time.ParseDuration(strings.TrimSpace(raw))
		if err != nil || d <= 0 {
			return Config{}, fmt.Errorf("bridgecore: invalid %s=%q: %w", EnvShutdownTimeout, raw, err)
		}
		cfg.ShutdownTimeout = d
	}
	if raw, ok := lookup(EnvSuppressDiagnosticHeaders); ok && strings.TrimSpace(raw) != "" {
		v, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return Config{}, fmt.Errorf("bridgecore: invalid boolean for %s=%q: %w", EnvSuppressDiagnosticHeaders, raw, err)
		}
		cfg.SuppressDiagnosticHeaders = v
	}
	if raw, ok := lookup(EnvMaxResidualScanDocs); ok && strings.TrimSpace(raw) != "" {
		n, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil {
			return Config{}, fmt.Errorf("bridgecore: invalid integer for %s=%q: %w", EnvMaxResidualScanDocs, raw, err)
		}
		if n < 0 {
			return Config{}, fmt.Errorf("bridgecore: %s must be non-negative, got %d", EnvMaxResidualScanDocs, n)
		}
		if n == 0 {
			cfg.MaxResidualScanDocs = 0
			cfg.UnlimitedResidualScan = true
		} else {
			cfg.MaxResidualScanDocs = n
			cfg.UnlimitedResidualScan = false
		}
	}
	if raw, ok := lookup(EnvTLSCertFile); ok {
		cfg.TLS.CertFile = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvTLSKeyFile); ok {
		cfg.TLS.KeyFile = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvTLSAutoSelfSigned); ok && strings.TrimSpace(raw) != "" {
		v, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return Config{}, fmt.Errorf("bridgecore: invalid boolean for %s=%q: %w", EnvTLSAutoSelfSigned, raw, err)
		}
		cfg.TLS.AutoSelfSigned = v
	}
	if raw, ok := lookup(EnvMetricsListenAddr); ok {
		cfg.MetricsListenAddr = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvMetricsBearerToken); ok {
		cfg.MetricsBearerToken = strings.TrimSpace(raw)
	}
	if raw, ok := lookup(EnvMetricsAllowDataPlane); ok && strings.TrimSpace(raw) != "" {
		v, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return Config{}, fmt.Errorf("bridgecore: invalid boolean for %s=%q: %w", EnvMetricsAllowDataPlane, raw, err)
		}
		cfg.MetricsAllowUnauthenticatedDataPlane = v
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// IsLoopbackListenAddr reports whether listenAddr binds strictly to a loopback
// address (delegating to auth.IsLoopbackListenAddr).
func IsLoopbackListenAddr(listenAddr string) (bool, error) {
	return auth.IsLoopbackListenAddr(listenAddr)
}

// Validate enforces all runtime invariants, including the fatal
// WORKLOAD_PASSTHROUGH non-loopback startup guard.
func (c Config) Validate() error {
	mode := c.AuthMode
	if mode == "" {
		mode = auth.AuthModeFederatedPrincipal
	}
	if !mode.Valid() {
		return fmt.Errorf("%w: %q", auth.ErrInvalidAuthMode, mode)
	}
	if err := auth.ValidateListenAddr(mode, c.ListenAddr, c.AllowNonLoopbackPassthrough); err != nil {
		return err
	}
	if err := c.Audit.Validate(); err != nil {
		return err
	}
	if c.STS.DefaultDuration != 0 && (c.STS.DefaultDuration < 900*time.Second || c.STS.DefaultDuration > 43200*time.Second) {
		return fmt.Errorf("bridgecore: STS.DefaultDuration must be in [900s, 43200s], got %v", c.STS.DefaultDuration)
	}
	if err := c.Semantics.Validate(); err != nil {
		return err
	}
	if err := c.Observe.Validate(); err != nil {
		return err
	}
	if c.ShutdownDrainDelay < 0 {
		return fmt.Errorf("bridgecore: ShutdownDrainDelay must be non-negative, got %v", c.ShutdownDrainDelay)
	}
	if c.ShutdownTimeout < 0 {
		return fmt.Errorf("bridgecore: ShutdownTimeout must be non-negative, got %v", c.ShutdownTimeout)
	}
	if c.ShutdownTimeout > 0 && c.ShutdownDrainDelay >= c.ShutdownTimeout {
		return fmt.Errorf("bridgecore: ShutdownTimeout (%v) must exceed ShutdownDrainDelay (%v)", c.ShutdownTimeout, c.ShutdownDrainDelay)
	}
	if c.MaxResidualScanDocs < 0 {
		return fmt.Errorf("bridgecore: MaxResidualScanDocs must be non-negative, got %d", c.MaxResidualScanDocs)
	}
	if c.UnlimitedResidualScan && c.MaxResidualScanDocs != 0 {
		return fmt.Errorf("bridgecore: UnlimitedResidualScan=true requires MaxResidualScanDocs=0, got %d", c.MaxResidualScanDocs)
	}
	certSet := strings.TrimSpace(c.TLS.CertFile) != ""
	keySet := strings.TrimSpace(c.TLS.KeyFile) != ""
	if certSet != keySet {
		return fmt.Errorf("bridgecore: %s and %s must both be set when configuring explicit TLS certificates", EnvTLSCertFile, EnvTLSKeyFile)
	}
	if c.TLS.AutoSelfSigned && !certSet {
		isLoopback, err := auth.IsLoopbackListenAddr(c.ListenAddr)
		if err != nil {
			return err
		}
		if !isLoopback {
			return fmt.Errorf(
				"%w: listen_addr=%q; bind to 127.0.0.1:<port>, [::1]:<port>, or localhost:<port>, or supply %s and %s",
				ErrNonLoopbackAutoTLS, c.ListenAddr, EnvTLSCertFile, EnvTLSKeyFile,
			)
		}
	}
	if c.MetricsListenAddr != "" {
		if _, _, err := net.SplitHostPort(c.MetricsListenAddr); err != nil {
			return fmt.Errorf("bridgecore: invalid %s=%q: %w", EnvMetricsListenAddr, c.MetricsListenAddr, err)
		}
	}
	return nil
}

func parseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "DEBUG":
		return slog.LevelDebug, nil
	case "INFO":
		return slog.LevelInfo, nil
	case "WARN", "WARNING":
		return slog.LevelWarn, nil
	case "ERROR":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("bridgecore: invalid LOG_LEVEL %q (expected DEBUG, INFO, WARN, or ERROR)", raw)
	}
}
