package bridgecore_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func TestPostConditionAuditDecisionOnFailedConditionalPutItem(t *testing.T) {
	sink := audit.NewMemorySink()
	emitter, err := audit.NewEmitter(audit.Config{
		Profile: audit.ProfileMutationsAndDenials,
		Sink:    sink,
	})
	if err != nil {
		t.Fatalf("NewEmitter: %v", err)
	}

	failNext := false
	p, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName: "aws-dynamodb",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeWorkloadPassthrough,
		},
		AuditEmitter:   emitter,
		GCPBackendName: "firestore",
		ErrorHandler: func(w http.ResponseWriter, r *http.Request) error {
			if failNext {
				return &errmap.DomainError{
					Kind:       errmap.KindConditionalCheckFailed,
					Code:       "ConditionalCheckFailedException",
					HTTPStatus: http.StatusBadRequest,
					Message:    "The conditional request failed",
				}
			}
			return protocol.WriteAWSJSONResponse(w, http.StatusOK, map[string]any{}, protocol.AWSJSONResponseOptions{
				Version:      "1.0",
				IncludeCRC32: true,
			})
		},
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	t.Cleanup(func() { _ = p.Telemetry.Shutdown(context.Background()) })

	// 1. Successful PutItem -> 200 OK + Decision=ALLOW, Category=DATA_WRITE.
	reqOK := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/", strings.NewReader(`{"TableName":"Orders","Item":{"pk":{"S":"1"}}}`))
	reqOK.Header.Set("Content-Type", protocol.ContentTypeAWSJSON10)
	reqOK.Header.Set("X-Amz-Target", "DynamoDB_20120810.PutItem")
	recOK := httptest.NewRecorder()
	p.ServeHTTP(recOK, reqOK)
	if recOK.Code != http.StatusOK {
		t.Fatalf("first PutItem status = %d, want 200", recOK.Code)
	}

	// 2. Failed conditional PutItem -> 400 + Decision=ERROR (NEVER ALLOW), Category=DATA_WRITE, ErrorCode=ConditionalCheckFailedException.
	failNext = true
	reqFail := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/", strings.NewReader(`{"TableName":"Orders","Item":{"pk":{"S":"1"}}}`))
	reqFail.Header.Set("Content-Type", protocol.ContentTypeAWSJSON10)
	reqFail.Header.Set("X-Amz-Target", "DynamoDB_20120810.PutItem")
	recFail := httptest.NewRecorder()
	p.ServeHTTP(recFail, reqFail)
	if recFail.Code != http.StatusBadRequest {
		t.Fatalf("failed conditional PutItem status = %d, want 400", recFail.Code)
	}

	recs := sink.Records()
	if len(recs) != 2 {
		t.Fatalf("audit records = %d, want 2 (%+v)", len(recs), recs)
	}
	if recs[0].Decision != audit.DecisionAllow || recs[0].Category != audit.CategoryDataWrite {
		t.Fatalf("record[0] = %+v, want Decision=ALLOW Category=DATA_WRITE", recs[0])
	}
	if recs[1].Decision != audit.DecisionError || recs[1].Category != audit.CategoryDataWrite || recs[1].ErrorCode != "ConditionalCheckFailedException" {
		t.Fatalf("record[1] = %+v, want Decision=ERROR Category=DATA_WRITE ErrorCode=ConditionalCheckFailedException", recs[1])
	}
}

func TestMetricsIsolationAndAuthenticationOffDataPlane(t *testing.T) {
	t.Run("non_loopback_data_plane_fails_closed_by_default", func(t *testing.T) {
		p, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
			Config: bridgecore.Config{
				BridgeName: "prod-bridge",
				ListenAddr: "0.0.0.0:8080",
				AuthMode:   auth.AuthModeFederatedPrincipal,
			},
			Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			}),
		})
		if err != nil {
			t.Fatalf("NewPipeline: %v", err)
		}
		t.Cleanup(func() { _ = p.Telemetry.Shutdown(context.Background()) })

		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://0.0.0.0:8080/metrics", nil))
		if rec.Code == http.StatusOK || strings.Contains(rec.Body.String(), "go_goroutines") {
			t.Fatalf("non-loopback unauthenticated GET /metrics exposed metrics! status=%d body=%s", rec.Code, rec.Body.String())
		}
		// Health probes still work on non-loopback data-plane for Cloud Run / GKE healthchecks.
		recHealth := httptest.NewRecorder()
		p.ServeHTTP(recHealth, httptest.NewRequest(http.MethodGet, "http://0.0.0.0:8080/healthz/live", nil))
		if recHealth.Code != http.StatusOK {
			t.Fatalf("GET /healthz/live = %d, want 200", recHealth.Code)
		}
	})

	t.Run("dedicated_metrics_listener_isolates_metrics_off_data_plane", func(t *testing.T) {
		p, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
			Config: bridgecore.Config{
				BridgeName:        "isolated-metrics-bridge",
				ListenAddr:        "127.0.0.1:0",
				MetricsListenAddr: "127.0.0.1:0",
				AuthMode:          auth.AuthModeFederatedPrincipal,
			},
			Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			}),
		})
		if err != nil {
			t.Fatalf("NewPipeline: %v", err)
		}
		p.Telemetry.Metrics.InitBridgeMetrics("isolated-metrics-bridge", "firestore")

		srv, err := bridgecore.NewServer(bridgecore.ServerOptions{Pipeline: p})
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		dataLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		metricsLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			_ = dataLn.Close()
			t.Fatal(err)
		}
		dataDone := make(chan error, 1)
		metricsDone := make(chan error, 1)
		go func() { dataDone <- srv.Serve(dataLn) }()
		go func() { metricsDone <- srv.ServeMetrics(metricsLn) }()

		client := &http.Client{Timeout: 5 * time.Second}

		// Data-plane port MUST NOT serve /metrics.
		dpResp, err := client.Get("http://" + dataLn.Addr().String() + "/metrics")
		if err != nil {
			t.Fatalf("data-plane GET /metrics: %v", err)
		}
		dpBody, _ := io.ReadAll(dpResp.Body)
		_ = dpResp.Body.Close()
		if dpResp.StatusCode == http.StatusOK || strings.Contains(string(dpBody), "gcp_bridge_requests_total") {
			t.Fatalf("data-plane /metrics leaked while MetricsListenAddr configured! status=%d body=%s", dpResp.StatusCode, string(dpBody))
		}

		// Dedicated metrics listener MUST serve /metrics.
		mResp, err := client.Get("http://" + metricsLn.Addr().String() + "/metrics")
		if err != nil {
			t.Fatalf("metrics listener GET /metrics: %v", err)
		}
		mBody, _ := io.ReadAll(mResp.Body)
		_ = mResp.Body.Close()
		if mResp.StatusCode != http.StatusOK || !strings.Contains(string(mBody), "gcp_bridge_requests_total") {
			t.Fatalf("metrics listener GET /metrics status=%d body=%s", mResp.StatusCode, string(mBody))
		}

		if err := srv.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		if err := <-dataDone; err != nil {
			t.Fatalf("Serve: %v", err)
		}
		if err := <-metricsDone; err != nil {
			t.Fatalf("ServeMetrics: %v", err)
		}
	})

	t.Run("metrics_bearer_token_authenticates_data_plane_metrics", func(t *testing.T) {
		p, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
			Config: bridgecore.Config{
				BridgeName:         "bearer-metrics-bridge",
				ListenAddr:         "0.0.0.0:8080",
				MetricsBearerToken: "super-secret-scrape-token",
				AuthMode:           auth.AuthModeFederatedPrincipal,
			},
			Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			}),
		})
		if err != nil {
			t.Fatalf("NewPipeline: %v", err)
		}
		t.Cleanup(func() { _ = p.Telemetry.Shutdown(context.Background()) })
		p.Telemetry.Metrics.InitBridgeMetrics("bearer-metrics-bridge", "firestore")

		// Missing token -> 401.
		recNoTok := httptest.NewRecorder()
		p.ServeHTTP(recNoTok, httptest.NewRequest(http.MethodGet, "http://0.0.0.0:8080/metrics", nil))
		if recNoTok.Code != http.StatusUnauthorized || recNoTok.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeAuth) {
			t.Fatalf("missing token status=%d origin=%q, want 401/bridge-auth", recNoTok.Code, recNoTok.Header().Get(errmap.HeaderBridgeErrorOrigin))
		}

		// Wrong token -> 401/403 (never 200).
		wrongReq := httptest.NewRequest(http.MethodGet, "http://0.0.0.0:8080/metrics", nil)
		wrongReq.Header.Set("Authorization", "Bearer wrong-token")
		recWrong := httptest.NewRecorder()
		p.ServeHTTP(recWrong, wrongReq)
		if recWrong.Code == http.StatusOK || strings.Contains(recWrong.Body.String(), "gcp_bridge_requests_total") {
			t.Fatalf("wrong bearer token exposed metrics! status=%d", recWrong.Code)
		}

		// Valid token -> 200 OK with Prometheus metrics.
		okReq := httptest.NewRequest(http.MethodGet, "http://0.0.0.0:8080/metrics", nil)
		okReq.Header.Set("Authorization", "Bearer super-secret-scrape-token")
		recOK := httptest.NewRecorder()
		p.ServeHTTP(recOK, okReq)
		if recOK.Code != http.StatusOK || !strings.Contains(recOK.Body.String(), "gcp_bridge_requests_total") {
			t.Fatalf("valid bearer token status=%d body=%s", recOK.Code, recOK.Body.String())
		}
	})

	t.Run("config_env_parsing", func(t *testing.T) {
		env := map[string]string{
			bridgecore.EnvMetricsListenAddr:     "127.0.0.1:9090",
			bridgecore.EnvMetricsBearerToken:    "tok-123",
			bridgecore.EnvMetricsAllowDataPlane: "true",
		}
		cfg, err := bridgecore.ConfigFromLookup(func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		})
		if err != nil {
			t.Fatalf("ConfigFromLookup: %v", err)
		}
		if cfg.MetricsListenAddr != "127.0.0.1:9090" || cfg.MetricsBearerToken != "tok-123" || !cfg.MetricsAllowUnauthenticatedDataPlane {
			t.Fatalf("unexpected metrics config: %+v", cfg)
		}
	})
}
