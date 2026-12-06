package main

import (
	"context"
	"net/http"
	"os/signal"
	"syscall"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/eventbridge"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func main() {
	opts := bridgeboot.Options{
		BridgeName:        "aws-eventbridge",
		DefaultListenAddr: eventbridge.DefaultListenAddr,
		TerraformModule:   "//terraform/modules/aws-eventbridge",
		GCPBackendName:    "eventarc",
		EnableSTSBroker:   true,
		DefaultProtocol:   protocol.ProtocolAWSJSON11,
		DefaultService:    "events",
	}
	bridgeboot.HandleCLIFlags(opts)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := bridgeboot.LoadConfig(opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	var (
		handler *eventbridge.Handler
		ebCfg   eventbridge.Config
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
		return ebCfg.HealthCheck(checkCtx)
	}

	rt, err := bridgeboot.NewRuntime(ctx, cfg, opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	ebCfg, err = eventbridge.ConfigFromEnv(cfg, rt)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	backend, err := eventbridge.NewBackend(ebCfg)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}
	handler = eventbridge.NewHandler(backend)

	rt.Telemetry.Metrics.SetActiveLeases(cfg.BridgeName, 0)

	if err := rt.Server.Start(ctx); err != nil {
		bridgeboot.FatalConfigError(err)
	}
}
