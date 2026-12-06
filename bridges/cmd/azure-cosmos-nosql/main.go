package main

import (
	"context"
	"net/http"
	"os/signal"
	"syscall"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/cosmos"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/semantics"
)

func main() {
	opts := bridgeboot.Options{
		BridgeName:        "azure-cosmos-nosql",
		DefaultListenAddr: "127.0.0.1:8082",
		TerraformModule:   "//terraform/modules/azure-cosmos-nosql",
		GCPBackendName:    "firestore",
		PrimaryEmulator:   gcpclient.ServiceFirestore,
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
		handler *cosmos.Handler
		store   nosqlstore.Store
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
		if store == nil {
			return nil
		}
		return store.HealthCheck(checkCtx)
	}

	rt, err := bridgeboot.NewRuntime(ctx, cfg, opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	storeCfg, err := nosqlstore.ConfigFromEnv(cfg, rt.FaultChecker)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}
	store, err = nosqlstore.NewStore(ctx, storeCfg)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}
	rt.Server.RegisterShutdownHook(func(context.Context) error {
		return store.Close()
	})

	semEval, err := semantics.NewEvaluator(cfg.Semantics, cfg.BridgeName, rt.Telemetry.Metrics, rt.Logger)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	handler = cosmos.NewHandler(store, cosmos.NewDefaultCatalog(), cosmos.Config{
		BridgeName:            cfg.BridgeName,
		TerraformModule:       cfg.CPGuard.TerraformModule,
		SchemaMode:            cfg.SchemaMode,
		OverflowMode:          cosmos.OverflowModeFromEnv(),
		StrictLimit:           cosmos.StrictCosmosLimitFromEnv(),
		MaxResidualScanDocs:   cfg.MaxResidualScanDocs,
		UnlimitedResidualScan: cfg.UnlimitedResidualScan,
		AdvertisedEndpoint:    cfg.ListenAddr,
		Metrics:               rt.Telemetry.Metrics,
		JWKSVerifier:          rt.JWKSVerifier,
		Semantics:             semEval,
	})

	if err := rt.Server.Start(ctx); err != nil {
		bridgeboot.FatalConfigError(err)
	}
}
