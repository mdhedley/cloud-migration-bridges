package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/sqssns"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func main() {
	opts := bridgeboot.Options{
		BridgeName:        "aws-sqs-sns",
		DefaultListenAddr: "127.0.0.1:8083",
		TerraformModule:   "//terraform/modules/aws-sqs-sns",
		GCPBackendName:    "pubsub",
		PrimaryEmulator:   gcpclient.ServicePubSub,
		EnableSTSBroker:   true,
	}
	bridgeboot.HandleCLIFlags(opts)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := bridgeboot.LoadConfig(opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	var (
		router *sqssns.Router
		broker sqssns.QueueBroker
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
		if broker == nil {
			return nil
		}
		return broker.HealthCheck(checkCtx)
	}

	rt, err := bridgeboot.NewRuntime(ctx, cfg, opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	sqsCfg, err := sqssns.ConfigFromEnv(cfg, rt)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	usePubSub := sqsCfg.PubSubEmulatorHost != "" ||
		(cfg.GCPProjectID != "" && !strings.EqualFold(strings.TrimSpace(os.Getenv("BRIDGE_STORE_DRIVER")), "memory") && cfg.Emulators.MockGCP == "")
	if usePubSub {
		broker, err = sqssns.NewPubSubDriver(ctx, sqsCfg)
	} else {
		broker, err = sqssns.NewMemoryDriver(sqsCfg)
	}
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}
	rt.Server.RegisterShutdownHook(func(context.Context) error {
		return broker.Close()
	})

	dedupStore, err := sqssns.NewFIFODedupStore(ctx, sqsCfg)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}
	rt.Server.RegisterShutdownHook(func(context.Context) error {
		return dedupStore.Close()
	})

	svc, err := sqssns.NewService(sqsCfg, broker, dedupStore, nil)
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

	router = sqssns.NewRouter(svc)

	if err := rt.Server.Start(ctx); err != nil {
		bridgeboot.FatalConfigError(err)
	}
}
