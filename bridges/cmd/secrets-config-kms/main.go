package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/secretskms"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func main() {
	var h *secretskms.Handler
	opts := bridgeboot.Options{
		BridgeName:          "secrets-config-kms",
		DefaultListenAddr:   "127.0.0.1:8091",
		TerraformModule:     "//terraform/modules/secrets-config-kms",
		GCPBackendName:      "secretmanager",
		PrimaryEmulator:     gcpclient.ServiceMockGCP,
		EnableSTSBroker:     true,
		AllowActorTokenOnly: true,
		OperationClassifier: func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
			return h.OperationClassifier(r, cls)
		},
		AuditTargetExtractor: secretskms.ExtractAuditTarget,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.ServeHTTP(w, r)
		}),
	}
	bridgeboot.HandleCLIFlags(opts)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := bridgeboot.LoadConfig(opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	rt, err := bridgeboot.NewRuntime(ctx, cfg, opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	driver := strings.ToLower(strings.TrimSpace(os.Getenv("BRIDGE_STORE_DRIVER")))
	liveGCP := cfg.Emulators.MockGCP == "" && cfg.GCPProjectID != "" && driver != "memory"
	kmsKeyRes := strings.TrimSpace(os.Getenv("COHORT_TEST_KMS_KEY_ID"))
	if kmsKeyRes == "" {
		kmsKeyRes = strings.TrimSpace(os.Getenv("KMS_KEY_ID"))
	}
	backend := secretskms.NewBackendWithConfig(ctx, secretskms.BackendConfig{
		MockGCPEndpoint:       cfg.Emulators.MockGCP,
		ProjectID:             cfg.GCPProjectID,
		Region:                cfg.GCPRegion,
		DefaultKMSKeyResource:  kmsKeyRes,
		LiveGCP:                liveGCP,
		RequireDelegatedBearer: cfg.AuthMode != auth.AuthModeWorkloadPassthrough && cfg.Emulators.MockGCP == "" && (rt.HasDelegatedTokenExchanger || !cfg.CPGuard.AutoProvisionDev),
		SeedFixtures:           cfg.Emulators.MockGCP != "",
	})
	h, err = secretskms.NewHandler(secretskms.HandlerOptions{
		Backend:      backend,
		JWKSVerifier: rt.JWKSVerifier,
		OIDCIssuer:   cfg.OIDC.Issuer,
		FaultChecker: rt.FaultChecker,
		AuthMode:     cfg.AuthMode,
	})
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	if err := rt.Server.Start(ctx); err != nil {
		bridgeboot.FatalConfigError(err)
	}
}
