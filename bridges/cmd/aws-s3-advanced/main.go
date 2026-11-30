package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/mdhedley/gcp-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/gcp-migration-bridges/bridges/internal/gcsstore"
	"github.com/mdhedley/gcp-migration-bridges/bridges/internal/s3adv"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/semantics"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var h *s3adv.Handler
	opts := bridgeboot.Options{
		BridgeName:          "aws-s3-advanced",
		DefaultListenAddr:   "127.0.0.1:8090",
		TerraformModule:     "//terraform/modules/aws-s3-advanced",
		GCPBackendName:      "gcs",
		PrimaryEmulator:     gcpclient.ServiceStorage,
		EnableSTSBroker:     true,
		AllowActorTokenOnly: true,
		DefaultProtocol:     protocol.ProtocolAWSS3RESTXML,
		DefaultService:      "s3",
		OperationClassifier: func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
			return h.OperationClassifier(r, cls)
		},
		AuditTargetExtractor: s3adv.ExtractAuditTarget,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.ServeHTTP(w, r)
		}),
	}

	cfg, err := bridgeboot.LoadConfig(opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	var seedLockBuckets []string
	if cfg.Emulators.MockGCP != "" || strings.TrimSpace(os.Getenv("STORAGE_EMULATOR_HOST")) != "" {
		seedLockBuckets = append(seedLockBuckets, "test-bucket")
		if v := strings.TrimSpace(os.Getenv("E2E_S3_BUCKET")); v != "" && v != "test-bucket" {
			seedLockBuckets = append(seedLockBuckets, v)
		}
		if v := strings.TrimSpace(os.Getenv("E2E_S3_LOCK_BUCKET")); v != "" && v != "test-bucket" {
			seedLockBuckets = append(seedLockBuckets, v)
		}
	}

	store, err := gcsstore.NewBackend(ctx, gcsstore.Config{
		SeedLockBuckets: seedLockBuckets,
	})
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	rt, err := bridgeboot.NewRuntime(ctx, cfg, opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	var sigv4Verifier *auth.SigV4Verifier
	if rt.Sealer != nil && cfg.AuthMode != auth.AuthModeWorkloadPassthrough {
		sigv4Verifier, err = auth.NewSigV4Verifier(auth.SigV4Config{
			Resolver: &auth.CompositeSigV4Resolver{
				Sealer: rt.Sealer,
			},
		})
		if err != nil {
			bridgeboot.FatalConfigError(err)
		}
	}

	semEval, err := semantics.NewEvaluator(cfg.Semantics, cfg.BridgeName, rt.Telemetry.Metrics, rt.Logger)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	h = s3adv.NewHandler(s3adv.HandlerOptions{
		Store:         store,
		FaultChecker:  rt.FaultChecker,
		SigV4Verifier: sigv4Verifier,
		Metrics:       rt.Telemetry.Metrics,
		Semantics:     semEval,
		UBLAEnabled:   s3adv.UBLAEnabledFromEnv(),
	})

	if err := rt.Server.Start(ctx); err != nil {
		bridgeboot.FatalConfigError(err)
	}
}
