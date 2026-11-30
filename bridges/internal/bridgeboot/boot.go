package bridgeboot

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"

	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/observe"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

const (
	// E2ETestHMACSecret and E2ETestHMACKeyID match conformance/e2e/wire.py's make_test_jwt.
	// They are strictly gated to MOCKGCP_ENDPOINT != "" && (OIDC_JWKS_URI == "" || BRIDGE_E2E_TEST_JWT_SECRET != "").
	E2ETestHMACSecret = "e2e-test-hmac-secret"
	E2ETestHMACKeyID  = "e2e-test-key"
)

// Options configures a Stage 1 bridge runtime bootstrapped via bridgeboot.
type Options struct {
	BridgeName           string
	DefaultListenAddr    string
	TerraformModule      string
	GCPBackendName       string
	PrimaryEmulator      gcpclient.TargetService
	EnableSTSBroker      bool
	AllowActorTokenOnly  bool
	DefaultProtocol      protocol.Protocol
	DefaultService       string
	DefaultAzureSurface  string
	UDKDeriver           auth.UDKKeyDeriver
	SecretProvider       auth.SecretVerifierProvider
	OperationClassifier  bridgecore.OperationClassifier
	AuditTargetExtractor bridgecore.AuditTargetExtractor
	SkipAuthFunc         bridgecore.SkipAuthFunc
	ExtraReadinessPaths  []string
	BackendReadiness     telemetry.ReadinessCheckFunc
	Handler              http.Handler
	ErrorHandler         bridgecore.ErrorHandler
}

// Runtime bundles the initialized bridgecore Pipeline, Server, Telemetry, and helpers.
type Runtime struct {
	Config        bridgecore.Config
	Logger        *slog.Logger
	Telemetry     *telemetry.Provider
	JWKSVerifier  *auth.JWKSVerifier
	STSBroker     *auth.STSBroker
	Authenticator *auth.Authenticator
	Sealer        auth.Sealer
	UDKDeriver    auth.UDKKeyDeriver
	FaultChecker  *FaultChecker
	Observer      *observe.Recorder
	Pipeline      *bridgecore.Pipeline
	Server        *bridgecore.Server
}

// LoadConfig parses and validates bridgecore.Config from env.
func LoadConfig(opts Options) (bridgecore.Config, error) {
	var cfgOpts []bridgecore.ConfigOption
	if opts.BridgeName != "" {
		cfgOpts = append(cfgOpts, bridgecore.WithBridgeName(opts.BridgeName))
	}
	if opts.DefaultListenAddr != "" {
		cfgOpts = append(cfgOpts, bridgecore.WithDefaultListenAddr(opts.DefaultListenAddr))
	}
	if opts.TerraformModule != "" {
		cfgOpts = append(cfgOpts, bridgecore.WithTerraformModule(opts.TerraformModule))
	}
	return bridgecore.ConfigFromEnv(cfgOpts...)
}

// NewRuntime initializes telemetry, 4-layer audit (including MockGCPSink when
// MOCKGCP_ENDPOINT is set), JWKS/opt-in TestHMAC verifier, STS broker,
// FaultChecker, Pipeline, and Server.
func NewRuntime(ctx context.Context, cfg bridgecore.Config, opts Options) (*Runtime, error) {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: cfg.LogLevel,
	}))
	slog.SetDefault(logger)

	tel, err := telemetry.Init(ctx, telemetry.Config{
		ServiceName:    cfg.BridgeName,
		ServiceVersion: cfg.ServiceVersion,
		BridgeName:     cfg.BridgeName,
		LogLevel:       cfg.LogLevel,
	})
	if err != nil {
		return nil, fmt.Errorf("bridgeboot: init telemetry: %w", err)
	}
	// Ensure all 5 mandatory gcp_bridge_* metrics are exported in /metrics from startup (E2E-T1-F06-02).
	backendName := opts.GCPBackendName
	if backendName == "" {
		backendName = "gcp"
	}
	tel.Metrics.InitBridgeMetrics(cfg.BridgeName, backendName)
	tel.Metrics.SetActiveLeases(cfg.BridgeName, 0)

	RegisterReadinessChecks(tel.Readiness, cfg, opts.PrimaryEmulator, opts.BackendReadiness)

	var shutdownHooks []bridgecore.ShutdownHook

	// Layer 4 audit sink: stdout NDJSON + synchronous mockgcp HTTPPostSink when MOCKGCP_ENDPOINT is set.
	auditCfg := cfg.Audit
	if mockURL, ok := cfg.Emulators.HTTPEndpoint(gcpclient.ServiceMockGCP); ok {
		httpSink, err := audit.NewHTTPPostSink(mockURL)
		if err != nil {
			_ = tel.Shutdown(context.Background())
			return nil, fmt.Errorf("bridgeboot: init mockgcp audit sink: %w", err)
		}
		auditCfg.Sink = audit.NewMultiSink(audit.NewJSONWriterSink(os.Stdout), httpSink)
	} else if auditCfg.Sink == nil {
		auditCfg.Sink = audit.NewJSONWriterSink(os.Stdout)
	}
	emitter, err := audit.NewEmitter(auditCfg)
	if err != nil {
		_ = tel.Shutdown(context.Background())
		return nil, fmt.Errorf("bridgeboot: init audit emitter: %w", err)
	}

	// OIDC / JWKS verifier (+ strictly mock-gated E2E TestHMACSecret when MOCKGCP_ENDPOINT != ""
	// and either OIDC_JWKS_URI == "" or BRIDGE_E2E_TEST_JWT_SECRET is explicitly set).
	var jwksVerifier *auth.JWKSVerifier
	if cfg.OIDC.JWKSURI != "" || cfg.Emulators.MockGCP != "" {
		jwksCfg := auth.JWKSVerifierConfig{
			JWKSURI:          cfg.OIDC.JWKSURI,
			AllowedAudiences: cfg.OIDC.Audiences,
		}
		if cfg.OIDC.Issuer != "" {
			jwksCfg.AllowedIssuers = []string{cfg.OIDC.Issuer}
		}
		explicitTestSecret := strings.TrimSpace(os.Getenv("BRIDGE_E2E_TEST_JWT_SECRET"))
		hasJWKSURI := strings.TrimSpace(cfg.OIDC.JWKSURI) != ""
		if cfg.Emulators.MockGCP != "" && (!hasJWKSURI || explicitTestSecret != "") {
			sec := explicitTestSecret
			if sec == "" {
				sec = E2ETestHMACSecret
			}
			jwksCfg.TestHMACSecret = []byte(sec)
			jwksCfg.TestHMACKeyID = E2ETestHMACKeyID
			if len(jwksCfg.AllowedAudiences) == 0 && !hasJWKSURI {
				jwksCfg.AllowedAudiences = []string{"gcp-migration-bridges"}
			}
		}
		jwksVerifier, err = auth.NewJWKSVerifier(jwksCfg)
		if err != nil {
			_ = tel.Shutdown(context.Background())
			return nil, fmt.Errorf("bridgeboot: init jwks verifier: %w", err)
		}
		shutdownHooks = append(shutdownHooks, func(context.Context) error {
			return jwksVerifier.Close()
		})
	}

	// Shared AEAD sealer for STS SessionToken sealing and SigV4 verification.
	sealer, err := auth.NewSoftwareAEADSealer("sts-ephemeral-v1", nil)
	if err != nil {
		_ = runHooks(shutdownHooks)
		_ = tel.Shutdown(context.Background())
		return nil, fmt.Errorf("bridgeboot: init sealer: %w", err)
	}
	shutdownHooks = append(shutdownHooks, func(context.Context) error {
		sealer.Close()
		return nil
	})

	// TokenExchanger (RFC 8693 STS) pointing to MOCKGCP_ENDPOINT/v1/token fallback when configured.
	var tokenExchanger auth.TokenExchanger
	stsEndpoint := cfg.STS.GCPEndpoint
	if (stsEndpoint == "" || stsEndpoint == auth.DefaultGCPSTSEndpoint) && cfg.Emulators.MockGCP != "" {
		if mockURL, ok := cfg.Emulators.HTTPEndpoint(gcpclient.ServiceMockGCP); ok {
			stsEndpoint = mockURL + "/v1/token"
		}
	}
	audience := resolveSTSAudience(cfg)
	if stsEndpoint != "" && audience != "" {
		gcpSTS, err := auth.NewGCPSTSClient(auth.GCPSTSClientConfig{
			Endpoint: stsEndpoint,
			Audience: audience,
		})
		if err != nil {
			_ = runHooks(shutdownHooks)
			_ = tel.Shutdown(context.Background())
			return nil, fmt.Errorf("bridgeboot: init gcp sts client: %w", err)
		}
		tokenExchanger = gcpSTS
		shutdownHooks = append(shutdownHooks, func(context.Context) error {
			return gcpSTS.Close()
		})
	}

	workforcePoolID := cfg.OIDC.WorkforceIdentityPoolID
	if workforcePoolID == "" && cfg.OIDC.WorkloadIdentityPoolID == "" && cfg.Emulators.MockGCP != "" {
		workforcePoolID = "locations/global/workforcePools/e2e-pool"
	}

	udkDeriver := opts.UDKDeriver
	if udkDeriver == nil {
		d, err := auth.NewHMACUDKDeriver(nil)
		if err != nil {
			_ = runHooks(shutdownHooks)
			_ = tel.Shutdown(context.Background())
			return nil, fmt.Errorf("bridgeboot: init udk deriver: %w", err)
		}
		udkDeriver = d
	}

	authenticator, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:                cfg.AuthMode,
		AccountID:           cfg.STS.AWSAccountID,
		WorkforcePoolID:     workforcePoolID,
		WorkloadPoolID:      cfg.OIDC.WorkloadIdentityPoolID,
		AllowActorTokenOnly: opts.AllowActorTokenOnly,
		JWKSVerifier:        jwksVerifier,
		TokenExchanger:      tokenExchanger,
		Sealer:              sealer,
		UDKDeriver:          udkDeriver,
		SecretProvider:      opts.SecretProvider,
	})
	if err != nil {
		_ = runHooks(shutdownHooks)
		_ = tel.Shutdown(context.Background())
		return nil, fmt.Errorf("bridgeboot: init authenticator: %w", err)
	}

	var stsBroker *auth.STSBroker
	if opts.EnableSTSBroker {
		stsBroker, err = auth.NewSTSBroker(auth.STSBrokerConfig{
			Mode:            cfg.AuthMode,
			AccountID:       cfg.STS.AWSAccountID,
			DefaultDuration: cfg.STS.DefaultDuration,
			WorkforcePoolID: workforcePoolID,
			WorkloadPoolID:  cfg.OIDC.WorkloadIdentityPoolID,
			Sealer:          sealer,
			JWKSVerifier:    jwksVerifier,
			TokenExchanger:  tokenExchanger,
			Authenticator:   authenticator,
		})
		if err != nil {
			_ = runHooks(shutdownHooks)
			_ = tel.Shutdown(context.Background())
			return nil, fmt.Errorf("bridgeboot: init sts broker: %w", err)
		}
	}

	var obsRec *observe.Recorder
	if obsMode := strings.ToLower(strings.TrimSpace(cfg.Observe.Mode)); obsMode != "" && obsMode != observe.ModeOff {
		obsRec, err = observe.NewRecorder(cfg.Observe, cfg.BridgeName)
		if err != nil {
			_ = runHooks(shutdownHooks)
			_ = tel.Shutdown(context.Background())
			return nil, fmt.Errorf("bridgeboot: init observe recorder: %w", err)
		}
		if obsRec != nil {
			shutdownHooks = append(shutdownHooks, obsRec.Close)
		}
	}

	pipeline, err := bridgecore.NewPipeline(ctx, bridgecore.PipelineOptions{
		Config:               cfg,
		Telemetry:            tel,
		Authenticator:        authenticator,
		STSBroker:            stsBroker,
		AuditEmitter:         emitter,
		OperationClassifier:  opts.OperationClassifier,
		AuditTargetExtractor: opts.AuditTargetExtractor,
		SkipAuthFunc:         opts.SkipAuthFunc,
		GCPBackendName:       backendName,
		DefaultProtocol:      opts.DefaultProtocol,
		DefaultService:       opts.DefaultService,
		DefaultAzureSurface:  opts.DefaultAzureSurface,
		ExtraReadinessPaths:  opts.ExtraReadinessPaths,
		Observer:             obsRec,
		Handler:              opts.Handler,
		ErrorHandler:         opts.ErrorHandler,
	})
	if err != nil {
		_ = runHooks(shutdownHooks)
		_ = tel.Shutdown(context.Background())
		return nil, fmt.Errorf("bridgeboot: init pipeline: %w", err)
	}

	srv, err := bridgecore.NewServer(bridgecore.ServerOptions{
		Pipeline:        pipeline,
		DrainDelay:      cfg.ShutdownDrainDelay,
		ShutdownTimeout: cfg.ShutdownTimeout,
		ShutdownHooks:   shutdownHooks,
	})
	if err != nil {
		_ = runHooks(shutdownHooks)
		_ = tel.Shutdown(context.Background())
		return nil, fmt.Errorf("bridgeboot: init server: %w", err)
	}

	return &Runtime{
		Config:        cfg,
		Logger:        logger,
		Telemetry:     tel,
		JWKSVerifier:  jwksVerifier,
		STSBroker:     stsBroker,
		Authenticator: authenticator,
		Sealer:        sealer,
		UDKDeriver:    udkDeriver,
		FaultChecker:  NewFaultChecker(cfg.Emulators.MockGCP),
		Observer:      obsRec,
		Pipeline:      pipeline,
		Server:        srv,
	}, nil
}

func resolveSTSAudience(cfg bridgecore.Config) string {
	if pool := strings.TrimSpace(cfg.OIDC.WorkforceIdentityPoolID); pool != "" {
		if strings.HasPrefix(pool, "//iam.googleapis.com/") {
			return pool
		}
		return "//iam.googleapis.com/" + strings.TrimPrefix(pool, "/")
	}
	if pool := strings.TrimSpace(cfg.OIDC.WorkloadIdentityPoolID); pool != "" {
		if strings.HasPrefix(pool, "//iam.googleapis.com/") {
			return pool
		}
		return "//iam.googleapis.com/" + strings.TrimPrefix(pool, "/")
	}
	if cfg.Emulators.MockGCP != "" {
		return "//iam.googleapis.com/locations/global/workforcePools/e2e-pool/providers/e2e-oidc"
	}
	return ""
}

func runHooks(hooks []bridgecore.ShutdownHook) error {
	for i := len(hooks) - 1; i >= 0; i-- {
		_ = hooks[i](context.Background())
	}
	return nil
}

// FatalConfigError logs a clean structured error (never panic) and exits 1.
func FatalConfigError(err error) {
	slog.Error("bridge startup configuration validation failed", "error", err.Error())
	os.Exit(1)
}
