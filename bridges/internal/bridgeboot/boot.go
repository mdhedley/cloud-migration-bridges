package bridgeboot

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/netip"
	"os"
	"strconv"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/observe"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

const (
	// E2ETestHMACSecret and E2ETestHMACKeyID match conformance/e2e/wire.py's make_test_jwt.
	// They are strictly gated to loopback listen addresses and local mockgcp/e2etest modes.
	E2ETestHMACSecret = "e2e-test-hmac-secret-0123456789abcdef"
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
	AzureAccountName     string
	UDKDeriver           auth.UDKKeyDeriver
	RequirePersistentUDK bool
	SecretProvider       auth.SecretVerifierProvider
	OperationClassifier  bridgecore.OperationClassifier
	AuditTargetExtractor bridgecore.AuditTargetExtractor
	SkipAuthFunc         bridgecore.SkipAuthFunc
	ExtraReadinessPaths  []string
	BackendReadiness     telemetry.ReadinessCheckFunc
	Handler              http.Handler
	ErrorHandler         bridgecore.ErrorHandler
	// PassThroughChildArgs stops CLI flag scanning at "--" or the first non-flag
	// positional argument (used by serverless-runtime-shims so wrapped child
	// entrypoints retain their own --help/--version flags).
	PassThroughChildArgs bool
}

// Runtime bundles the initialized bridgecore Pipeline, Server, Telemetry, and helpers.
type Runtime struct {
	Config        bridgecore.Config
	Logger        *slog.Logger
	Telemetry     *telemetry.Provider
	JWKSVerifier  *auth.JWKSVerifier
	STSBroker     *auth.STSBroker
	Authenticator *auth.Authenticator
	Sealer            auth.Sealer
	UDKDeriver                 auth.UDKKeyDeriver
	TrustedProxyCIDRs          []netip.Prefix
	HasDelegatedTokenExchanger bool
	FaultChecker               *FaultChecker
	Observer      *observe.Recorder
	Pipeline      *bridgecore.Pipeline
	Server        *bridgecore.Server
}

// Version is the default Stage 1 bridge release version stamped onto OpenTelemetry resources
// (overridable at build time via -ldflags "-X github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot.Version=...").
var Version = "0.5.1"

// LoadConfig parses and validates bridgecore.Config from env.
func LoadConfig(opts Options) (bridgecore.Config, error) {
	cfgOpts := []bridgecore.ConfigOption{
		bridgecore.WithServiceVersion(Version),
	}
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

	// OIDC / JWKS verifier: initialized from OIDC_JWKS_URI, inline OIDC_JWKS_JSON,
	// explicit loopback-only BRIDGE_E2E_TEST_JWT_SECRET (>= 32 bytes),
	// or mock-gated E2ETestHMACSecret on loopback when MOCKGCP_ENDPOINT != "" without JWKS.
	var jwksVerifier *auth.JWKSVerifier
	jwksURI := strings.TrimSpace(cfg.OIDC.JWKSURI)
	jwksJSON := strings.TrimSpace(os.Getenv("OIDC_JWKS_JSON"))
	explicitTestSecret := strings.TrimSpace(os.Getenv("BRIDGE_E2E_TEST_JWT_SECRET"))
	hasJWKS := jwksURI != "" || jwksJSON != ""
	isLoopback, loopErr := auth.IsLoopbackListenAddr(cfg.ListenAddr)
	if loopErr != nil {
		isLoopback = false
	}
	if explicitTestSecret != "" {
		if !isLoopback {
			_ = tel.Shutdown(context.Background())
			return nil, fmt.Errorf("bridgeboot: BRIDGE_E2E_TEST_JWT_SECRET is only permitted on loopback listen addresses (got %q)", cfg.ListenAddr)
		}
		if len(explicitTestSecret) < 32 {
			_ = tel.Shutdown(context.Background())
			return nil, fmt.Errorf("bridgeboot: BRIDGE_E2E_TEST_JWT_SECRET must be at least 32 bytes")
		}
		if hasJWKS && !(allowE2ETestHMACWithJWKS && cfg.Emulators.MockGCP != "") {
			_ = tel.Shutdown(context.Background())
			return nil, fmt.Errorf("bridgeboot: BRIDGE_E2E_TEST_JWT_SECRET cannot be combined with OIDC_JWKS_URI or OIDC_JWKS_JSON")
		}
	}
	enableMockHMAC := explicitTestSecret == "" && cfg.Emulators.MockGCP != "" && !hasJWKS && isLoopback
	if hasJWKS || explicitTestSecret != "" || enableMockHMAC {
		jwksCfg := auth.JWKSVerifierConfig{
			JWKSURI:          jwksURI,
			AllowedAudiences: cfg.OIDC.Audiences,
		}
		if jwksJSON != "" {
			jwksCfg.StaticJWKS = []byte(jwksJSON)
		}
		if cfg.OIDC.Issuer != "" {
			jwksCfg.AllowedIssuers = []string{cfg.OIDC.Issuer}
		}
		if explicitTestSecret != "" {
			jwksCfg.TestHMACSecret = []byte(explicitTestSecret)
			jwksCfg.TestHMACKeyID = E2ETestHMACKeyID
			if hasJWKS {
				jwksCfg.AllowTestHMACWithJWKS = true
			}
			if len(jwksCfg.AllowedAudiences) == 0 && !hasJWKS {
				jwksCfg.AllowedAudiences = []string{"cloud-migration-bridges"}
			}
		} else if enableMockHMAC {
			jwksCfg.TestHMACSecret = []byte(E2ETestHMACSecret)
			jwksCfg.TestHMACKeyID = E2ETestHMACKeyID
			if len(jwksCfg.AllowedAudiences) == 0 {
				jwksCfg.AllowedAudiences = []string{"cloud-migration-bridges"}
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
	// Use Cloud KMS-backed KMSEnvelopeSealer when STS_SESSION_KMS_KEY_ID is set
	// and MOCKGCP_ENDPOINT == "" so any bridge replica can decrypt STS tokens.
	var sealer auth.Sealer
	kmsKeyID := strings.TrimPrefix(strings.TrimSpace(cfg.STS.SessionKMSKeyID), "/")
	if kmsKeyID == "" {
		kmsKeyID = strings.TrimPrefix(strings.TrimSpace(os.Getenv(auth.EnvSTSSessionKMSKeyID)), "/")
	}
	if kmsKeyID != "" && cfg.Emulators.MockGCP == "" {
		kmsClient := auth.NewCloudKMSClient(auth.CloudKMSClientConfig{
			Endpoint: strings.TrimSpace(os.Getenv("CLOUD_KMS_ENDPOINT")),
		})
		kmsSealer, serr := auth.NewKMSEnvelopeSealer(auth.KMSEnvelopeConfig{
			Client:  kmsClient,
			KeyName: kmsKeyID,
		})
		if serr != nil {
			_ = runHooks(shutdownHooks)
			_ = tel.Shutdown(context.Background())
			return nil, fmt.Errorf("bridgeboot: init kms sealer: %w", serr)
		}
		sealer = kmsSealer
		shutdownHooks = append(shutdownHooks, func(context.Context) error {
			return kmsSealer.Close()
		})
	} else {
		swSealer, serr := auth.NewSoftwareAEADSealer("sts-ephemeral-v1", nil)
		if serr != nil {
			_ = runHooks(shutdownHooks)
			_ = tel.Shutdown(context.Background())
			return nil, fmt.Errorf("bridgeboot: init sealer: %w", serr)
		}
		sealer = swSealer
		shutdownHooks = append(shutdownHooks, func(context.Context) error {
			return swSealer.Close()
		})
	}

	// TokenExchanger (RFC 8693 STS) pointing to MOCKGCP_ENDPOINT/v1/token fallback when configured.
	// Skip live sts.googleapis.com when WORKLOAD_IDENTITY_POOL_ID is pool-only (lacks /providers/)
	// unless MOCKGCP_ENDPOINT or an explicit non-default GCP_STS_ENDPOINT is configured.
	var tokenExchanger auth.TokenExchanger
	stsEndpoint := strings.TrimSpace(cfg.STS.GCPEndpoint)
	if (stsEndpoint == "" || stsEndpoint == auth.DefaultGCPSTSEndpoint) && cfg.Emulators.MockGCP != "" {
		if mockURL, ok := cfg.Emulators.HTTPEndpoint(gcpclient.ServiceMockGCP); ok {
			stsEndpoint = mockURL + "/v1/token"
		}
	}
	audience := resolveSTSAudience(cfg)
	poolOnlyWorkload := strings.TrimSpace(cfg.OIDC.WorkforceIdentityPoolID) == "" &&
		strings.TrimSpace(cfg.OIDC.WorkloadIdentityPoolID) != "" &&
		!strings.Contains(cfg.OIDC.WorkloadIdentityPoolID, "/providers/")
	explicitNonDefaultSTS := stsEndpoint != "" && stsEndpoint != auth.DefaultGCPSTSEndpoint
	if stsEndpoint != "" && audience != "" && (!poolOnlyWorkload || cfg.Emulators.MockGCP != "" || explicitNonDefaultSTS) {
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
	requirePersistentUDK := opts.RequirePersistentUDK || strings.EqualFold(strings.TrimSpace(opts.DefaultAzureSurface), "blob")
	if udkDeriver == nil && (requirePersistentUDK || auth.HasPersistentUDKEnv(os.Getenv)) {
		d, closer, err := auth.NewUDKDeriverFromEnv(ctx, auth.UDKEnvConfig{
			ListenAddr:                     cfg.ListenAddr,
			RequirePersistentOnNonLoopback: requirePersistentUDK,
			STSSessionKMSKeyID:             kmsKeyID,
		})
		if err != nil {
			_ = runHooks(shutdownHooks)
			_ = tel.Shutdown(context.Background())
			return nil, fmt.Errorf("bridgeboot: init udk deriver: %w", err)
		}
		udkDeriver = d
		if closer != nil {
			shutdownHooks = append(shutdownHooks, closer)
		}
	}

	trustForwardedHost := false
	if raw := strings.TrimSpace(os.Getenv(auth.EnvTrustForwardedHost)); raw != "" {
		v, perr := strconv.ParseBool(raw)
		if perr != nil {
			_ = runHooks(shutdownHooks)
			_ = tel.Shutdown(context.Background())
			return nil, fmt.Errorf("bridgeboot: invalid boolean for %s=%q: %w", auth.EnvTrustForwardedHost, raw, perr)
		}
		trustForwardedHost = v
	}

	trustedProxyCIDRs, perr := auth.ParseTrustedProxyCIDRs(os.Getenv(auth.EnvTrustedProxyCIDRs))
	if perr != nil {
		_ = runHooks(shutdownHooks)
		_ = tel.Shutdown(context.Background())
		return nil, fmt.Errorf("bridgeboot: parse %s: %w", auth.EnvTrustedProxyCIDRs, perr)
	}

	azureAccountName := strings.TrimSpace(opts.AzureAccountName)
	if azureAccountName == "" {
		azureAccountName = strings.TrimSpace(os.Getenv("AZURE_STORAGE_ACCOUNT"))
	}

	authenticator, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:                cfg.AuthMode,
		AccountID:           cfg.STS.AWSAccountID,
		AzureAccountName:    azureAccountName,
		WorkforcePoolID:     workforcePoolID,
		WorkloadPoolID:      cfg.OIDC.WorkloadIdentityPoolID,
		AllowActorTokenOnly: opts.AllowActorTokenOnly,
		TrustForwardedHost:  trustForwardedHost,
		TrustedProxyCIDRs:   trustedProxyCIDRs,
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
		Sealer:            sealer,
		UDKDeriver:                 udkDeriver,
		TrustedProxyCIDRs:          trustedProxyCIDRs,
		HasDelegatedTokenExchanger: tokenExchanger != nil,
		FaultChecker:               NewFaultChecker(cfg.Emulators.MockGCP),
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

// HandleCLIFlags inspects os.Args[1:] for --help/-h and --version/-v (and
// exits via os.Exit when handled). Must be called before LoadConfig.
func HandleCLIFlags(opts Options) {
	if handled, code := HandleCLIFlagsWithArgs(opts, os.Args[1:], os.Stdout, os.Stderr); handled {
		os.Exit(code)
	}
}

// HandleCLIFlagsWithArgs processes CLI flags without calling os.Exit,
// returning (true, exitCode) when the invocation should terminate immediately.
func HandleCLIFlagsWithArgs(opts Options, args []string, stdout, stderr io.Writer) (bool, int) {
	if stdout == nil {
		stdout = os.Stdout
	}
	if stderr == nil {
		stderr = os.Stderr
	}
	for i, a := range args {
		if a == "--" {
			if opts.PassThroughChildArgs {
				break
			}
			if i+1 < len(args) {
				fmt.Fprintf(stderr, "error: unexpected argument %q (run with --help for usage)\n", args[i+1])
				return true, 2
			}
			break
		}
		if !strings.HasPrefix(a, "-") || a == "-" {
			if opts.PassThroughChildArgs {
				break
			}
			fmt.Fprintf(stderr, "error: unexpected argument %q (run with --help for usage)\n", a)
			return true, 2
		}
		switch a {
		case "-h", "--help", "-help":
			PrintUsage(stdout, opts)
			return true, 0
		case "-v", "--version", "-version":
			PrintVersion(stdout, opts)
			return true, 0
		default:
			fmt.Fprintf(stderr, "error: unknown flag %q (run with --help for usage)\n", a)
			return true, 2
		}
	}
	return false, 0
}

// PrintVersion writes "<bridge-name> v<version>\n" to w.
func PrintVersion(w io.Writer, opts Options) {
	name := strings.TrimSpace(opts.BridgeName)
	if name == "" {
		name = "gcp-migration-bridge"
	}
	ver := strings.TrimPrefix(strings.TrimSpace(Version), "v")
	if ver == "" {
		ver = "0.0.0-dev"
	}
	fmt.Fprintf(w, "%s v%s\n", name, ver)
}

// PrintUsage writes bridge CLI usage, defaults, and canonical env vars to w.
func PrintUsage(w io.Writer, opts Options) {
	name := strings.TrimSpace(opts.BridgeName)
	if name == "" {
		name = "gcp-migration-bridge"
	}
	listen := strings.TrimSpace(opts.DefaultListenAddr)
	if listen == "" {
		listen = "127.0.0.1:8080"
	}
	if opts.PassThroughChildArgs {
		fmt.Fprintf(w, "Usage:\n  %s [--help | -h] [--version | -v] [--] [<child-command> [args...]]\n\n", name)
		fmt.Fprintln(w, "  Arguments after \"--\" or a <child-command> are passed verbatim to the child entrypoint.")
		fmt.Fprintln(w)
	} else {
		fmt.Fprintf(w, "Usage:\n  %s [--help | -h] [--version | -v]\n\n", name)
	}
	fmt.Fprintln(w, "Flags:")
	fmt.Fprintln(w, "  -h, --help      Show this help message and exit")
	fmt.Fprintln(w, "  -v, --version   Print version information and exit")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Configuration (environment variables):")
	fmt.Fprintf(w, "  BRIDGE_LISTEN_ADDR   HTTP listen address (default %s)\n", listen)
	fmt.Fprintln(w, "  AUTH_MODE            FEDERATED_PRINCIPAL | VERIFIED_HMAC_MAPPING | WORKLOAD_PASSTHROUGH")
	fmt.Fprintln(w, "  GCP_PROJECT_ID       Target Google Cloud project ID")
	fmt.Fprintln(w, "  GCP_REGION           Target Google Cloud region (default us-central1)")
	fmt.Fprintln(w, "  SCHEMA_MODE          BILINGUAL_NATIVE | STRICT_ENVELOPE")
	fmt.Fprintln(w, "  LOG_LEVEL            debug | info | warn | error (default info)")
	if opts.PassThroughChildArgs {
		fmt.Fprintln(w, "  LAMBDA_RUNTIME_LISTEN_ADDR  Lambda Runtime API bind address (default 127.0.0.1:9001)")
		fmt.Fprintln(w, "  SHIM_HTTP_FORMAT     APIGW_V2 | APIGW_V1 | ALB | FUNCTION_URL")
	}
	if opts.GCPBackendName != "" || opts.TerraformModule != "" {
		fmt.Fprintln(w)
		fmt.Fprintln(w, "Metadata:")
		if opts.GCPBackendName != "" {
			fmt.Fprintf(w, "  GCP Backend:         %s\n", opts.GCPBackendName)
		}
		if opts.TerraformModule != "" {
			fmt.Fprintf(w, "  Terraform Module:    %s\n", opts.TerraformModule)
		}
	}
}
