package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/azblob"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/gcsstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/semantics"
)

func main() {
	var h *azblob.Handler
	opts := bridgeboot.Options{
		BridgeName:          "azure-blob-storage",
		DefaultListenAddr:   "127.0.0.1:8089",
		TerraformModule:     "//terraform/modules/azure-blob-storage",
		GCPBackendName:      "gcs",
		PrimaryEmulator:     gcpclient.ServiceStorage,
		AllowActorTokenOnly: true,
		DefaultProtocol:     protocol.ProtocolAzureREST,
		DefaultAzureSurface: "blob",
		OperationClassifier: func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
			return h.OperationClassifier(r, cls)
		},
		AuditTargetExtractor: azblob.ExtractAuditTarget,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.ServeHTTP(w, r)
		}),
	}
	bridgeboot.HandleCLIFlags(opts)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	udkDeriver, err := auth.NewHMACUDKDeriver(nil)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	azureAcct := strings.TrimSpace(os.Getenv("AZURE_STORAGE_ACCOUNT"))
	opts.UDKDeriver = udkDeriver
	opts.AzureAccountName = azureAcct

	cfg, err := bridgeboot.LoadConfig(opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	storageEmu := strings.TrimSpace(os.Getenv("STORAGE_EMULATOR_HOST"))
	driver := strings.ToLower(strings.TrimSpace(os.Getenv("BRIDGE_STORE_DRIVER")))
	isLiveGCS := (storageEmu == "" && cfg.GCPProjectID != "" && driver != "memory" && cfg.Emulators.MockGCP == "") ||
		strings.HasPrefix(strings.ToLower(strings.TrimRight(storageEmu, "/")), "https://storage.googleapis.com")

	var seedContainers []string
	seenContainers := make(map[string]struct{})
	addSeedContainer := func(name string) {
		n := strings.TrimSpace(name)
		if n == "" {
			return
		}
		if _, ok := seenContainers[n]; ok {
			return
		}
		seenContainers[n] = struct{}{}
		seedContainers = append(seedContainers, n)
	}

	if !isLiveGCS && (cfg.Emulators.MockGCP != "" || storageEmu != "") {
		addSeedContainer("testcontainer")
	}
	if isLiveGCS || cfg.Emulators.MockGCP != "" || storageEmu != "" {
		addSeedContainer(os.Getenv("E2E_AZURE_BLOB_CONTAINER"))
		addSeedContainer(os.Getenv("E2E_BLOB_CONTAINER"))
		addSeedContainer(os.Getenv("GCS_BUCKET_NAME"))
	}

	store, err := gcsstore.NewBackend(ctx, gcsstore.Config{
		ProjectID:        cfg.GCPProjectID,
		DriverOverride:   driver,
		MockGCPEndpoint:  cfg.Emulators.MockGCP,
		SeedBuckets:      seedContainers,
		AutoProvisionDev: cfg.CPGuard.AutoProvisionDev,
		Logger:           slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel})),
	})
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	var allowedCopyHosts []string
	if ep := strings.TrimSpace(os.Getenv("BRIDGE_LISTEN_ADDR")); ep != "" {
		allowedCopyHosts = append(allowedCopyHosts, ep)
	}

	rt, err := bridgeboot.NewRuntime(ctx, cfg, opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	semEval, err := semantics.NewEvaluator(cfg.Semantics, cfg.BridgeName, rt.Telemetry.Metrics, rt.Logger)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	h = azblob.NewHandler(azblob.HandlerOptions{
		Store:            store,
		AccountName:      azureAcct,
		UDKDeriver:       rt.UDKDeriver,
		JWKSVerifier:     rt.JWKSVerifier,
		FaultChecker:     rt.FaultChecker,
		Metrics:          rt.Telemetry.Metrics,
		Semantics:        semEval,
		PageBlobMode:     azblob.PageBlobModeFromEnv(),
		AllowedCopyHosts: allowedCopyHosts,
	})
	_ = audit.TargetInfo{}

	if err := rt.Server.Start(ctx); err != nil {
		bridgeboot.FatalConfigError(err)
	}
}
