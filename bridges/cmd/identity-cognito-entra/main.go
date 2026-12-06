package main

import (
	"context"
	"io"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/identity"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func main() {
	var (
		h       *identity.Handler
		backend *identity.IdentityToolkitBackend
	)

	opts := bridgeboot.Options{
		BridgeName:          "identity-cognito-entra",
		DefaultListenAddr:   identity.DefaultListenAddr,
		TerraformModule:     "//terraform/modules/identity-cognito-entra",
		GCPBackendName:      "identitytoolkit",
		PrimaryEmulator:     gcpclient.ServiceMockGCP,
		EnableSTSBroker:     true,
		AllowActorTokenOnly: true,
		DefaultProtocol:     protocol.ProtocolAWSJSON11,
		DefaultService:      "cognito-idp",
		BackendReadiness: func(checkCtx context.Context) error {
			if backend == nil {
				return nil
			}
			return backend.ReadinessCheck(checkCtx)
		},
		SkipAuthFunc: func(r *http.Request, cls protocol.Classification) bool {
			return h != nil && h.SkipAuth(r, cls)
		},
		OperationClassifier: func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
			return h.OperationClassifier(r, cls)
		},
		AuditTargetExtractor: identity.ExtractAuditTarget,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request) error {
			return h.HandleError(w, r)
		},
	}
	bridgeboot.HandleCLIFlags(opts)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := bridgeboot.LoadConfig(opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	idCfg, err := identity.LoadConfig(cfg)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	secretProv, err := identity.SecretProviderFromEnv()
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}
	opts.SecretProvider = secretProv

	rt, err := bridgeboot.NewRuntime(ctx, cfg, opts)
	if err != nil {
		if closer, ok := secretProv.(io.Closer); ok && closer != nil {
			_ = closer.Close()
		}
		bridgeboot.FatalConfigError(err)
	}
	if closer, ok := secretProv.(io.Closer); ok && closer != nil {
		rt.Server.RegisterShutdownHook(func(context.Context) error {
			return closer.Close()
		})
	}

	signer, err := identity.NewTokenSigner(idCfg.RSAPrivateKeyPEM, rt.JWKSVerifier)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}
	rt.Server.RegisterShutdownHook(func(context.Context) error {
		return signer.Close()
	})

	backend = identity.NewIdentityToolkitBackend(ctx, idCfg, rt.FaultChecker)
	rt.Server.RegisterShutdownHook(func(context.Context) error {
		return backend.Close()
	})

	if len(idCfg.BootstrapUsers) > 0 {
		seedCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		if err := backend.SeedUsers(seedCtx, idCfg.BootstrapUsers); err != nil {
			rt.Logger.Warn("bootstrap user seeding skipped or failed", "error", err.Error())
		}
		cancel()
	}

	h = identity.NewHandler(idCfg, backend, backend, signer, rt.Telemetry.Metrics)

	if err := rt.Server.Start(ctx); err != nil {
		bridgeboot.FatalConfigError(err)
	}
}
