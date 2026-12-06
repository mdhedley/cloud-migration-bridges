package main

import (
	"context"
	"io"
	"net/http"
	"os/signal"
	"syscall"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/genai"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func main() {
	var (
		h       *genai.Handler
		backend *genai.VertexBackend
	)

	opts := bridgeboot.Options{
		BridgeName:          "genai-bedrock-aoai",
		DefaultListenAddr:   "127.0.0.1:8092",
		TerraformModule:     "//terraform/modules/genai-bedrock-aoai",
		GCPBackendName:      "aiplatform",
		PrimaryEmulator:     gcpclient.ServiceMockGCP,
		EnableSTSBroker:     true,
		AllowActorTokenOnly: true,
		BackendReadiness: func(checkCtx context.Context) error {
			if backend == nil {
				return nil
			}
			return backend.ReadinessCheck(checkCtx)
		},
		OperationClassifier: func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
			return h.OperationClassifier(r, cls)
		},
		AuditTargetExtractor: genai.ExtractAuditTarget,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request) error {
			return h.HandleError(w, r)
		},
	}
	bridgeboot.HandleCLIFlags(opts)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := bridgeboot.LoadConfig(opts)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	genaiCfg, err := genai.LoadConfig(cfg)
	if err != nil {
		bridgeboot.FatalConfigError(err)
	}

	secretProv, err := genai.SecretProviderFromEnv()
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

	genaiCfg.JWKSVerifier = rt.JWKSVerifier
	if rt.Telemetry != nil {
		genaiCfg.Metrics = rt.Telemetry.Metrics
	}
	backend = genai.NewVertexBackend(genaiCfg, rt.FaultChecker)
	h = genai.NewHandler(genaiCfg, backend)

	if err := rt.Server.Start(ctx); err != nil {
		bridgeboot.FatalConfigError(err)
	}
}
