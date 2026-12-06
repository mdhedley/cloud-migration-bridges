package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/kinesis"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func main() {
	opts := bridgeboot.Options{
		BridgeName:        "aws-kinesis",
		DefaultListenAddr: kinesis.DefaultListenAddr,
		TerraformModule:   "//terraform/modules/aws-kinesis",
		GCPBackendName:    "pubsub",
		PrimaryEmulator:   gcpclient.ServicePubSub,
		EnableSTSBroker:   true,
		DefaultProtocol:   protocol.ProtocolAWSJSON11,
		DefaultService:    "kinesis",
	}
	bridgeboot.HandleCLIFlags(opts)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := bridgeboot.LoadConfig(opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	var (
		handler *kinesis.Handler
		backend kinesis.StreamBackend
	)

	opts.OperationClassifier = func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
		return handler.OperationClassifier(r, cls)
	}
	opts.AuditTargetExtractor = func(r *http.Request, cls protocol.Classification) audit.TargetInfo {
		return handler.AuditTargetExtractor(r, cls)
	}
	opts.ErrorHandler = func(w http.ResponseWriter, r *http.Request) error {
		return handler.HandleError(w, r)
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

	kinCfg, err := kinesis.ConfigFromEnv(cfg, rt)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	metrics := kinesis.RegisterKinesisMetrics(rt.Telemetry.Metrics.Registry())
	usePubSub := kinCfg.PubSubEmulatorHost != "" ||
		(cfg.GCPProjectID != "" && !strings.EqualFold(strings.TrimSpace(os.Getenv("BRIDGE_STORE_DRIVER")), "memory") && cfg.Emulators.MockGCP == "")
	if usePubSub {
		backend, err = kinesis.NewPubSubBackend(ctx, kinCfg, metrics)
	} else {
		backend = kinesis.NewMemoryBackend(kinCfg, metrics)
	}
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}
	rt.Server.RegisterShutdownHook(func(context.Context) error {
		return backend.Close()
	})

	handler = kinesis.NewHandler(kinCfg, backend, metrics)
	rt.Telemetry.Metrics.SetActiveLeases(cfg.BridgeName, 0)

	if err := rt.Server.Start(ctx); err != nil {
		bridgeboot.FatalConfigError(err)
	}
}
