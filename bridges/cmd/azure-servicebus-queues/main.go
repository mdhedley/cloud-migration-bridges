package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/servicebus"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/servicebus/amqp"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func main() {
	opts := bridgeboot.Options{
		BridgeName:        "azure-servicebus-queues",
		DefaultListenAddr: servicebus.DefaultListenAddr,
		TerraformModule:   "//terraform/modules/azure-servicebus-queues",
		GCPBackendName:    "pubsub",
		PrimaryEmulator:   gcpclient.ServicePubSub,
		EnableSTSBroker:   false,
	}
	bridgeboot.HandleCLIFlags(opts)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := bridgeboot.LoadConfig(opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	var (
		router  *servicebus.Router
		backend servicebus.ServiceBusBackend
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
		bridgeboot.FatalConfigError(err)
	}

	sbCfg, err := servicebus.ConfigFromEnv(cfg, rt)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	usePubSub := sbCfg.PubSubEmulatorHost != "" ||
		(cfg.GCPProjectID != "" && !strings.EqualFold(strings.TrimSpace(os.Getenv("BRIDGE_STORE_DRIVER")), "memory") && cfg.Emulators.MockGCP == "")
	if usePubSub {
		backend, err = servicebus.NewPubSubDriver(ctx, sbCfg)
	} else {
		backend, err = servicebus.NewMemoryDriver(sbCfg)
	}
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}
	rt.Server.RegisterShutdownHook(func(context.Context) error {
		return backend.Close()
	})

	svc, err := servicebus.NewService(sbCfg, backend, nil)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}
	rt.Telemetry.Metrics.SetActiveLeases(cfg.BridgeName, 0)
	rt.Server.RegisterShutdownHook(func(sctx context.Context) error {
		err1 := svc.LeaseManager().Shutdown(sctx)
		err2 := svc.Close()
		if err1 != nil {
			return err1
		}
		return err2
	})

	amqpSrv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), sbCfg.MaxSBMessageBytes)
	amqpTCP := servicebus.NewAMQPTCPListener(sbCfg.AMQPTCPAddr, amqpSrv)
	boundAMQP, err := amqpTCP.Start(ctx)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}
	rt.Logger.Info("azure-servicebus-queues AMQP 1.0 TCP listener started", "addr", boundAMQP)
	rt.Server.RegisterShutdownHook(func(context.Context) error {
		return amqpTCP.Close()
	})

	router = servicebus.NewRouter(svc, amqpSrv)

	if err := rt.Server.Start(ctx); err != nil {
		bridgeboot.FatalConfigError(err)
	}
}
