package server

import (
	"context"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/conformance/mockgcp/internal/handlers"
	"github.com/mdhedley/cloud-migration-bridges/conformance/mockgcp/internal/state"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
)

// Config configures a mockgcp Server instance.
type Config struct {
	ListenAddr string
	ProjectID  string
	Region     string
	AuditFile  string
}

// Server wraps the HTTP/1.1 + h2c + gRPC multiplexed mockgcp listener.
type Server struct {
	cfg        Config
	Audit      *state.AuditStore
	Faults     *state.FaultStore
	Stats      *state.Stats
	Eventarc   *handlers.EventarcStore
	httpServer *http.Server
	grpcServer *grpc.Server
}

// New constructs a Server with all GCP mock handlers and gRPC health registered.
func New(cfg Config) *Server {
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:8099"
	}
	if cfg.ProjectID == "" {
		cfg.ProjectID = "demo-project"
	}
	if cfg.Region == "" {
		cfg.Region = "us-central1"
	}

	auditStore := state.NewAuditStore(0, cfg.AuditFile)
	faultStore := state.NewFaultStore()
	stats := &state.Stats{}
	eventarcStore := handlers.NewEventarcStore()

	debugH := &handlers.DebugHandler{
		Audit:    auditStore,
		Faults:   faultStore,
		Stats:    stats,
		Eventarc: eventarcStore,
	}
	stsH := &handlers.STSHandler{Stats: stats}
	kmsH := handlers.NewKMSHandler(stats)
	smH := handlers.NewSecretManagerHandler(stats)
	pmH := handlers.NewParameterManagerHandler(stats)
	tasksH := handlers.NewTasksHandler(stats)
	eaH := &handlers.EventarcHandler{Stats: stats, Eventarc: eventarcStore, Audit: auditStore}
	vmH := &handlers.VertexModelArmorHandler{Stats: stats}
	wfH := handlers.NewWorkflowsHandler(stats)
	idH := handlers.NewIdentityHandler(stats)

	mux := http.NewServeMux()

	// Health & Debug routes
	mux.HandleFunc("/healthz/live", debugH.HandleHealthLive)
	mux.HandleFunc("/healthz/ready", debugH.HandleHealthReady)
	mux.HandleFunc("/healthz", debugH.HandleHealthReady)

	for _, p := range []string{"/_debug/audit-logs", "/_debug/audit", "/_mockgcp/audit", "/audit/records"} {
		mux.HandleFunc(p, debugH.HandleAuditLogs)
	}
	for _, p := range []string{"/_debug/faults", "/_mockgcp/faults"} {
		mux.HandleFunc(p, debugH.HandleFaults)
	}
	for _, p := range []string{"/_debug/stats", "/_mockgcp/stats"} {
		mux.HandleFunc(p, debugH.HandleStats)
	}
	for _, p := range []string{"/_debug/eventarc", "/_debug/events"} {
		mux.HandleFunc(p, debugH.HandleEventarcDebug)
	}

	// STS token exchange
	mux.HandleFunc("/v1/token", stsH.HandleToken)

	// Workflows callback wake route
	mux.HandleFunc("/_mockgcp/workflows/callbacks/", wfH.Handle)

	// Unified dispatcher for Google REST API resource paths (/v1/..., /v2/...)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		svc := ClassifyService(r.URL.Path)
		switch svc {
		case "iamcredentials":
			stsH.HandleGenerateAccessToken(w, r)
		case "kms":
			kmsH.Handle(w, r)
		case "secretmanager":
			smH.Handle(w, r)
		case "parametermanager":
			pmH.Handle(w, r)
		case "tasks":
			tasksH.Handle(w, r)
		case "eventarc":
			eaH.Handle(w, r)
		case "aiplatform":
			vmH.HandleVertex(w, r)
		case "modelarmor":
			vmH.HandleModelArmor(w, r)
		case "workflows":
			wfH.Handle(w, r)
		case "identitytoolkit":
			idH.Handle(w, r)
		default:
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"code":404,"message":"mockgcp: route not found","status":"NOT_FOUND"}}`))
		}
	})

	grpcSrv := grpc.NewServer(
		grpc.UnaryInterceptor(grpcUnaryInterceptor(auditStore, faultStore, stats)),
		grpc.StreamInterceptor(grpcStreamInterceptor(auditStore, faultStore, stats)),
	)
	healthSrv := health.NewServer()
	healthSrv.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	healthSrv.SetServingStatus("mockgcp", grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(grpcSrv, healthSrv)

	wrappedHTTP := withMiddleware(auditStore, faultStore, stats, mux)

	demux := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 2 && strings.HasPrefix(strings.ToLower(r.Header.Get("Content-Type")), "application/grpc") {
			grpcSrv.ServeHTTP(w, r)
			return
		}
		wrappedHTTP.ServeHTTP(w, r)
	})

	protos := new(http.Protocols)
	protos.SetHTTP1(true)
	protos.SetHTTP2(true)
	protos.SetUnencryptedHTTP2(true)

	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           demux,
		Protocols:         protos,
		ReadHeaderTimeout: 10 * time.Second,
	}

	return &Server{
		cfg:        cfg,
		Audit:      auditStore,
		Faults:     faultStore,
		Stats:      stats,
		Eventarc:   eventarcStore,
		httpServer: httpSrv,
		grpcServer: grpcSrv,
	}
}

// GRPCServer returns the underlying gRPC server with audit and fault interceptors installed.
func (s *Server) GRPCServer() *grpc.Server {
	return s.grpcServer
}

// Serve accepts connections on ln until Shutdown or Close.
func (s *Server) Serve(ln net.Listener) error {
	return s.httpServer.Serve(ln)
}

// ListenAndServe binds cfg.ListenAddr and serves HTTP/1.1 + h2c + gRPC.
func (s *Server) ListenAndServe() error {
	ln, err := net.Listen("tcp", s.cfg.ListenAddr)
	if err != nil {
		return err
	}
	return s.Serve(ln)
}

// Shutdown gracefully stops both the HTTP and gRPC servers.
func (s *Server) Shutdown(ctx context.Context) error {
	s.grpcServer.GracefulStop()
	return s.httpServer.Shutdown(ctx)
}
