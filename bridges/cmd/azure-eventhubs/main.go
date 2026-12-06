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
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/eventhubs"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/eventhubs/amqp"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func main() {
	opts := bridgeboot.Options{
		BridgeName:          "azure-eventhubs",
		DefaultListenAddr:   eventhubs.DefaultListenAddr,
		TerraformModule:     "//terraform/modules/azure-eventhubs",
		GCPBackendName:      "pubsub",
		PrimaryEmulator:     gcpclient.ServicePubSub,
		EnableSTSBroker:     false,
		DefaultProtocol:     protocol.ProtocolAzureREST,
		DefaultService:      "azure-eventhubs",
		DefaultAzureSurface: "eventhubs",
	}
	bridgeboot.HandleCLIFlags(opts)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := bridgeboot.LoadConfig(opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	secretProv, err := eventhubs.SecretProviderFromEnv()
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}
	opts.SecretProvider = secretProv

	var (
		router  *eventhubs.Router
		backend eventhubs.EventHubsBackend
	)

	opts.OperationClassifier = func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
		return router.OperationClassifier(r, cls)
	}
	opts.AuditTargetExtractor = func(r *http.Request, cls protocol.Classification) audit.TargetInfo {
		return router.AuditTargetExtractor(r, cls)
	}
	opts.ErrorHandler = func(w http.ResponseWriter, r *http.Request) error {
		return router.HandleError(w, r)
	}
	opts.BackendReadiness = func(checkCtx context.Context) error {
		if backend == nil {
			return nil
		}
		return backend.HealthCheck(checkCtx)
	}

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

	ehCfg, err := eventhubs.ConfigFromEnv(cfg, rt, secretProv)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	metrics := eventhubs.RegisterEventHubsMetrics(rt.Telemetry.Metrics.Registry())
	usePubSub := ehCfg.PubSubEmulatorHost != "" ||
		(cfg.GCPProjectID != "" && !strings.EqualFold(strings.TrimSpace(os.Getenv("BRIDGE_STORE_DRIVER")), "memory") && cfg.Emulators.MockGCP == "")
	if usePubSub {
		backend, err = eventhubs.NewPubSubDriver(ctx, ehCfg, metrics)
	} else {
		backend = eventhubs.NewMemoryDriver(ehCfg, metrics)
	}
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}
	rt.Server.RegisterShutdownHook(func(context.Context) error {
		return backend.Close()
	})

	svc, err := eventhubs.NewService(ehCfg, backend, metrics)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}
	rt.Telemetry.Metrics.SetActiveLeases(cfg.BridgeName, 0)
	rt.Server.RegisterShutdownHook(func(context.Context) error {
		return svc.Close()
	})

	amqpSrv := amqp.NewServer(eventhubs.NewAMQPAdapter(svc), ehCfg.MaxMessageBytes)
	amqpTCP := eventhubs.NewAMQPTCPListener(ehCfg.AMQPTCPAddr, amqpSrv)
	boundAMQP, err := amqpTCP.Start(ctx)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}
	rt.Logger.Info("azure-eventhubs AMQP 1.0 TCP listener started", "addr", boundAMQP)
	rt.Server.RegisterShutdownHook(func(context.Context) error {
		return amqpTCP.Close()
	})

	router = eventhubs.NewRouter(svc, amqpSrv)

	if err := rt.Server.Start(ctx); err != nil {
		bridgeboot.FatalConfigError(err)
	}
}
