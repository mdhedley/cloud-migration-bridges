package bridgecore_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

func newBenchPipeline(b *testing.B) *bridgecore.Pipeline {
	b.Helper()
	ctx := context.Background()
	tel, err := telemetry.Init(ctx, telemetry.Config{
		ServiceName: "bench-bridge",
		BridgeName:  "aws-dynamodb",
		LogLevel:    slog.LevelError,
		LogWriter:   io.Discard,
		SampleNone:  true,
	})
	if err != nil {
		b.Fatalf("telemetry.Init: %v", err)
	}
	b.Cleanup(func() {
		_ = tel.Shutdown(context.Background())
	})

	emitter, err := audit.NewEmitter(audit.Config{
		Profile: audit.ProfileMutationsAndDenials,
		Sink:    audit.NewJSONWriterSink(io.Discard),
	})
	if err != nil {
		b.Fatalf("audit.NewEmitter: %v", err)
	}

	p, err := bridgecore.NewPipeline(ctx, bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName: "aws-dynamodb",
			ListenAddr: "127.0.0.1:8081",
			AuthMode:   auth.AuthModeWorkloadPassthrough,
			LogLevel:   slog.LevelError,
		},
		Telemetry:       tel,
		AuditEmitter:    emitter,
		GCPBackendName:  "firestore",
		DefaultProtocol: protocol.ProtocolAWSJSON10,
		DefaultService:  "dynamodb",
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/x-amz-json-1.0")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"Item":{"PK":{"S":"ORD#1"},"SK":{"S":"META"}}}`))
		}),
	})
	if err != nil {
		b.Fatalf("NewPipeline: %v", err)
	}
	return p
}

func BenchmarkPipelineWorkloadPassthroughGetItem(b *testing.B) {
	p := newBenchPipeline(b)
	body := []byte(`{"TableName":"Orders","Key":{"PK":{"S":"ORD#1"},"SK":{"S":"META"}}}`)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/x-amz-json-1.0")
		req.Header.Set("X-Amz-Target", "DynamoDB_20120810.GetItem")
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("unexpected status %d", rec.Code)
		}
	}
}

func BenchmarkPipelineHealthBypass(b *testing.B) {
	p := newBenchPipeline(b)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8081/healthz/ready", nil)
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("unexpected status %d", rec.Code)
		}
	}
}
