package main

import (
	"context"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/eventgrid"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func main() {
	opts := bridgeboot.Options{
		BridgeName:          "azure-eventgrid",
		DefaultListenAddr:   eventgrid.DefaultListenAddr,
		TerraformModule:     "//terraform/modules/azure-eventgrid",
		GCPBackendName:      "eventarc-pubsub",
		PrimaryEmulator:     gcpclient.ServicePubSub,
		EnableSTSBroker:     false,
		AllowActorTokenOnly: true,
		DefaultProtocol:     protocol.ProtocolAzureREST,
		DefaultService:      "azure-eventgrid",
		DefaultAzureSurface: "eventgrid",
	}
	bridgeboot.HandleCLIFlags(opts)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := bridgeboot.LoadConfig(opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	var (
		handler *eventgrid.Handler
		egCfg   eventgrid.Config
	)

	opts.OperationClassifier = func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
		return handler.OperationClassifier(r, cls)
	}
	opts.AuditTargetExtractor = func(r *http.Request, cls protocol.Classification) audit.TargetInfo {
		return handler.AuditTargetExtractor(r, cls)
	}
	opts.SkipAuthFunc = func(r *http.Request, cls protocol.Classification) bool {
		if handler == nil {
			return false
		}
		return handler.SkipAuth(r, cls)
	}
	opts.ErrorHandler = func(w http.ResponseWriter, r *http.Request) error {
		return handler.HandleError(w, r)
	}
	opts.BackendReadiness = func(checkCtx context.Context) error {
		return egCfg.HealthCheck(checkCtx)
	}

	secretProv, err := eventgrid.SecretProviderFromEnv()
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

	egCfg, err = eventgrid.ConfigFromEnv(cfg, rt, secretProv)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	var driver eventgrid.PullDriver
	usePubSub := egCfg.PubSubEmulatorHost != "" ||
		(cfg.GCPProjectID != "" && !strings.EqualFold(strings.TrimSpace(os.Getenv("BRIDGE_STORE_DRIVER")), "memory") && cfg.Emulators.MockGCP == "")
	if usePubSub {
		driver, err = eventgrid.NewPubSubDriver(ctx, egCfg)
		if err != nil {
			bridgeboot.FatalConfigError(err)
		}
	} else {
		driver = eventgrid.NewMemoryDriver()
	}

	backend, err := eventgrid.NewBackend(ctx, egCfg, driver)
	if err != nil {
		if driver != nil {
			_ = driver.Close()
		}
		bridgeboot.FatalConfigError(err)
	}
	rt.Server.RegisterShutdownHook(func(sctx context.Context) error {
		return backend.Close(sctx)
	})

	handler = eventgrid.NewHandler(egCfg, backend)
	rt.Telemetry.Metrics.SetActiveLeases(cfg.BridgeName, 0)

	if err := rt.Server.Start(ctx); err != nil {
		bridgeboot.FatalConfigError(err)
	}
}
