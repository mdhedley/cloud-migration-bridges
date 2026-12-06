package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/serverlessshims"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func main() {
	var (
		handler    *serverlessshims.Handler
		dispatcher *serverlessshims.Dispatcher
	)

	opts := bridgeboot.Options{
		BridgeName:           "serverless-runtime-shims",
		DefaultListenAddr:    serverlessshims.DefaultListenAddr,
		TerraformModule:      "//terraform/modules/serverless-runtime-shims",
		GCPBackendName:       "cloudrun",
		EnableSTSBroker:      true,
		DefaultProtocol:      protocol.ProtocolUnknown,
		ExtraReadinessPaths:  []string{"/_shim/readyz"},
		PassThroughChildArgs: true,
		SkipAuthFunc: func(r *http.Request, cls protocol.Classification) bool {
			return handler != nil && handler.SkipAuth(r, cls)
		},
		OperationClassifier: func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
			return handler.OperationClassifier(r, cls)
		},
		AuditTargetExtractor: func(r *http.Request, cls protocol.Classification) audit.TargetInfo {
			return handler.AuditTargetExtractor(r, cls)
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request) error {
			return handler.HandleError(w, r)
		},
		BackendReadiness: func(checkCtx context.Context) error {
			if dispatcher == nil {
				return nil
			}
			return dispatcher.ReadinessCheck(checkCtx)
		},
	}
	bridgeboot.HandleCLIFlags(opts)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	childCmd, childArgs := serverlessshims.ParseEntrypointArgs(os.Args[1:])

	cfg, err := bridgeboot.LoadConfig(opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	rt, err := bridgeboot.NewRuntime(ctx, cfg, opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	shimCfg, err := serverlessshims.ConfigFromEnv(cfg, rt)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	readyImmediately := childCmd == ""
	dispatcher = serverlessshims.NewDispatcher(shimCfg, readyImmediately)
	handler = serverlessshims.NewHandler(shimCfg, dispatcher, rt.FaultChecker)

	runtimeSrv := serverlessshims.NewRuntimeServer(shimCfg, dispatcher)
	boundRuntimeAddr, err := runtimeSrv.Start(ctx)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}
	rt.Logger.Info("serverless-runtime-shims Lambda Runtime API listener started", "addr", boundRuntimeAddr)
	rt.Server.RegisterShutdownHook(func(sctx context.Context) error {
		return runtimeSrv.Close(sctx)
	})

	if childCmd != "" {
		sup := serverlessshims.NewChildSupervisor(childCmd, childArgs, shimCfg, boundRuntimeAddr, dispatcher)
		if err := sup.Start(ctx); err != nil {
			bridgeboot.FatalConfigError(err)
		}
		rt.Server.RegisterShutdownHook(func(sctx context.Context) error {
			return sup.Stop(sctx)
		})
	}

	rt.Telemetry.Metrics.SetActiveLeases(cfg.BridgeName, 0)

	if err := rt.Server.Start(ctx); err != nil {
		bridgeboot.FatalConfigError(err)
	}
}
