package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func TestTraceContextBidirectionalRoundTrips(t *testing.T) {
	const (
		traceIDHex = "4bf92f3577b34da6a3ce929d0e0e4736"
		spanIDHex  = "00f067aa0ba902b7"
		w3cSampled = "00-" + traceIDHex + "-" + spanIDHex + "-01"
		xraySample = "Root=1-4bf92f35-77b34da6a3ce929d0e0e4736;Parent=00f067aa0ba902b7;Sampled=1"
		legacyAz   = "|" + traceIDHex + "." + spanIDHex + "."
	)

	// W3C -> X-Ray -> Azure W3C -> Azure Legacy -> GCP Cloud Trace -> W3C
	sc, err := ParseW3CTraceparent(w3cSampled)
	if err != nil {
		t.Fatalf("ParseW3CTraceparent err: %v", err)
	}
	if sc.TraceID().String() != traceIDHex || sc.SpanID().String() != spanIDHex || !sc.IsSampled() {
		t.Fatalf("unexpected SpanContext: %+v", sc)
	}

	xr, err := FormatXRayTraceID(sc)
	if err != nil || xr != xraySample {
		t.Fatalf("FormatXRayTraceID = (%q, %v), want %q", xr, err, xraySample)
	}
	scFromXR, err := ParseXRayTraceID(xr + ";Self=1-67891233-abcdef012345678912345678")
	if err != nil || scFromXR.TraceID() != sc.TraceID() || scFromXR.SpanID() != sc.SpanID() || !scFromXR.IsSampled() {
		t.Fatalf("ParseXRayTraceID roundtrip mismatch: %+v, err=%v", scFromXR, err)
	}

	// Root-only X-Ray without Parent derives deterministic non-zero SpanID
	scRootOnly, err := ParseXRayTraceID("Root=1-4bf92f35-77b34da6a3ce929d0e0e4736;Sampled=0")
	if err != nil || !scRootOnly.IsValid() || scRootOnly.IsSampled() {
		t.Fatalf("root-only X-Ray failed: %+v, err=%v", scRootOnly, err)
	}

	// Azure W3C & Legacy Request-Id round-trips
	azDiag, err := FormatAzureDiagnosticID(sc)
	if err != nil || azDiag != w3cSampled {
		t.Fatalf("FormatAzureDiagnosticID = (%q, %v)", azDiag, err)
	}
	azLegacy, err := FormatAzureLegacyRequestID(sc)
	if err != nil || azLegacy != legacyAz {
		t.Fatalf("FormatAzureLegacyRequestID = (%q, %v), want %q", azLegacy, err, legacyAz)
	}
	scFromAzLegacy, err := ParseAzureDiagnosticID(azLegacy)
	if err != nil || scFromAzLegacy.TraceID() != sc.TraceID() || scFromAzLegacy.SpanID() != sc.SpanID() {
		t.Fatalf("ParseAzureDiagnosticID(legacy) mismatch: %+v, err=%v", scFromAzLegacy, err)
	}

	// Non-hex hierarchical Application Insights Request-Id -> deterministic valid SpanContext
	scAppInsights1, err := ParseAzureDiagnosticID("|abc123.def456.789_")
	scAppInsights2, err2 := ParseAzureDiagnosticID("|abc123.def456.789_")
	if err != nil || err2 != nil || !scAppInsights1.IsValid() || scAppInsights1.TraceID() != scAppInsights2.TraceID() || scAppInsights1.SpanID() != scAppInsights2.SpanID() {
		t.Fatalf("hierarchical AppInsights ID failed determinism: %+v vs %+v (%v, %v)", scAppInsights1, scAppInsights2, err, err2)
	}

	// GCP X-Cloud-Trace-Context round-trip
	gcpHeader, err := FormatCloudTraceContext(sc)
	if err != nil {
		t.Fatalf("FormatCloudTraceContext err: %v", err)
	}
	scFromGCP, err := ParseCloudTraceContext(gcpHeader)
	if err != nil || scFromGCP.TraceID() != sc.TraceID() || scFromGCP.SpanID() != sc.SpanID() || scFromGCP.IsSampled() != sc.IsSampled() {
		t.Fatalf("ParseCloudTraceContext roundtrip mismatch: %q -> %+v (err=%v)", gcpHeader, scFromGCP, err)
	}
	// Cloud Run root span 0 fallback
	scGCPZeroSpan, err := ParseCloudTraceContext(traceIDHex + "/0;o=1")
	if err != nil || !scGCPZeroSpan.IsValid() || scGCPZeroSpan.TraceID() != sc.TraceID() || !scGCPZeroSpan.IsSampled() {
		t.Fatalf("ParseCloudTraceContext span 0 failed: %+v, err=%v", scGCPZeroSpan, err)
	}

	// Negative / malformed inputs
	badW3C := []string{
		"",
		"ff-" + traceIDHex + "-" + spanIDHex + "-01",
		"00-00000000000000000000000000000000-" + spanIDHex + "-01",
		"00-" + traceIDHex + "-0000000000000000-01",
		"00-" + strings.ToUpper(traceIDHex) + "-" + spanIDHex + "-01",
		"00-abc-def",
	}
	for _, s := range badW3C {
		if _, err := ParseW3CTraceparent(s); err == nil {
			t.Errorf("ParseW3CTraceparent(%q) expected error", s)
		}
	}

	badXRay := []string{
		"",
		"Root=2-4bf92f35-77b34da6a3ce929d0e0e4736",
		"Root=1-00000000-000000000000000000000000",
		"Root=1-4bf92f35-77b34da6a3ce929d0e0e4736;Sampled=2",
		"Root=1-4bf92f35-77b34da6a3ce929d0e0e4736;Parent=short",
	}
	for _, s := range badXRay {
		if _, err := ParseXRayTraceID(s); err == nil {
			t.Errorf("ParseXRayTraceID(%q) expected error", s)
		}
	}
}

func TestBridgePropagatorPrecedenceAndInjection(t *testing.T) {
	prop := BridgePropagator{
		InjectXRay:            true,
		InjectAzureDiagnostic: true,
		InjectCloudTrace:      true,
	}

	// traceparent wins over X-Amzn-Trace-Id, which wins over Diagnostic-Id.
	c1 := propagation.MapCarrier{
		HeaderW3CTraceparent:    "00-11111111111111111111111111111111-1111111111111111-01",
		HeaderAWSXRayTraceID:    "Root=1-22222222-222222222222222222222222;Parent=2222222222222222;Sampled=1",
		HeaderAzureDiagnosticID: "00-33333333333333333333333333333333-3333333333333333-01",
	}
	ctx1 := prop.Extract(context.Background(), c1)
	if got := trace.SpanContextFromContext(ctx1).TraceID().String(); got != "11111111111111111111111111111111" {
		t.Fatalf("traceparent precedence failed: got %s", got)
	}

	c2 := propagation.MapCarrier{
		HeaderAWSXRayTraceID:    "Root=1-22222222-222222222222222222222222;Parent=2222222222222222;Sampled=1",
		HeaderAzureDiagnosticID: "00-33333333333333333333333333333333-3333333333333333-01",
	}
	ctx2 := prop.Extract(context.Background(), c2)
	if got := trace.SpanContextFromContext(ctx2).TraceID().String(); got != "22222222222222222222222222222222" {
		t.Fatalf("X-Ray precedence failed: got %s", got)
	}

	// Inject writes all configured headers.
	out := propagation.MapCarrier{}
	prop.Inject(ctx1, out)
	for _, k := range []string{HeaderW3CTraceparent, HeaderAWSXRayTraceID, HeaderAzureDiagnosticID, HeaderGCPCloudTraceCtx} {
		if out.Get(k) == "" {
			t.Errorf("Inject missing header %q", k)
		}
	}
}

func TestOTelHTTPAndGRPCInstrumentation(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	var logBuf bytes.Buffer
	prov, err := Init(context.Background(), Config{
		ServiceName:  "test-bridge",
		LogLevel:     slog.LevelDebug,
		LogWriter:    &logBuf,
		SpanExporter: exp,
	})
	if err != nil {
		t.Fatalf("Init err: %v", err)
	}
	defer func() { _ = prov.Shutdown(context.Background()) }()

	// HTTP propagation from AWS X-Ray header
	var handlerTraceID string
	srv := httptest.NewServer(prov.WrapHTTPHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sc := trace.SpanContextFromContext(r.Context())
		handlerTraceID = sc.TraceID().String()
		LoggerWithContext(r.Context(), prov.Logger).Warn("test warning")
		w.WriteHeader(http.StatusOK)
	}), "bridge.http"))
	defer srv.Close()

	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/test", nil)
	req.Header.Set(HeaderAWSXRayTraceID, "Root=1-4bf92f35-77b34da6a3ce929d0e0e4736;Parent=00f067aa0ba902b7;Sampled=1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("HTTP request err: %v", err)
	}
	_ = resp.Body.Close()

	if handlerTraceID != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("HTTP server span TraceID = %q, want 4bf92f3577b34da6a3ce929d0e0e4736", handlerTraceID)
	}

	// Verify Cloud Logging JSON keys in logger output
	var logEntry map[string]any
	if err := json.Unmarshal(logBuf.Bytes(), &logEntry); err != nil {
		t.Fatalf("unmarshal log json: %v (raw=%s)", err, logBuf.String())
	}
	if logEntry["severity"] != "WARNING" || logEntry["message"] != "test warning" || logEntry["trace_id"] != handlerTraceID || logEntry["timestamp"] == "" || logEntry["span_id"] == "" {
		t.Fatalf("unexpected Cloud Logging JSON entry: %+v", logEntry)
	}

	// gRPC trace propagation over bufconn
	lis := bufconn.Listen(1 << 20)
	var serverSeenTraceID string
	grpcSrv := grpc.NewServer(
		grpc.StatsHandler(prov.GRPCServerStatsHandler()),
		grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
			serverSeenTraceID = trace.SpanContextFromContext(stream.Context()).TraceID().String()
			return nil
		}),
	)
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.Stop()

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(prov.GRPCClientStatsHandler()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient err: %v", err)
	}
	defer conn.Close()

	parentSC, _ := ParseW3CTraceparent("00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01")
	callCtx := trace.ContextWithRemoteSpanContext(context.Background(), parentSC)
	stream, err := conn.NewStream(callCtx, &grpc.StreamDesc{}, "/test.Svc/Ping")
	if err != nil {
		t.Fatalf("NewStream err: %v", err)
	}
	_ = stream.CloseSend()
	var dummy []byte
	_ = stream.RecvMsg(&dummy)

	if serverSeenTraceID != "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" {
		t.Fatalf("gRPC server TraceID = %q, want aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", serverSeenTraceID)
	}

	if len(exp.GetSpans()) < 2 {
		t.Fatalf("expected >= 2 exported spans, got %d", len(exp.GetSpans()))
	}
}

func TestHealthAndPrometheusMetricsAndConcurrency(t *testing.T) {
	// Liveness
	liveRec := httptest.NewRecorder()
	LivenessHandler().ServeHTTP(liveRec, httptest.NewRequest(http.MethodGet, "/healthz/live", nil))
	if liveRec.Code != http.StatusOK || liveRec.Body.String() != `{"status":"alive"}` {
		t.Fatalf("live = (%d, %q)", liveRec.Code, liveRec.Body.String())
	}

	// Readiness: healthy -> failing -> panic recovery -> draining
	rr := NewReadinessRegistry()
	rr.Register("backend", func(context.Context) error { return nil })
	rec := httptest.NewRecorder()
	rr.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz/ready", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("healthy ready status = %d", rec.Code)
	}

	rr.Register("failing", func(context.Context) error { return errors.New("down") })
	rec = httptest.NewRecorder()
	rr.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz/ready", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("failing ready status = %d, want 503", rec.Code)
	}

	rr.Unregister("failing")
	rr.Register("panicker", func(context.Context) error { panic("boom") })
	rec = httptest.NewRecorder()
	rr.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz/ready", nil))
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "panic: boom") {
		t.Fatalf("panicker ready = (%d, %s)", rec.Code, rec.Body.String())
	}
	rr.Unregister("panicker")

	rr.SetDraining(true)
	rec = httptest.NewRecorder()
	rr.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz/ready", nil))
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "draining") {
		t.Fatalf("draining ready = (%d, %s)", rec.Code, rec.Body.String())
	}

	// Prometheus /metrics with all 5 mandatory exact metric names + concurrency stress
	m := NewMetrics()
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.RecordRequest("aws-dynamodb", "GetItem", 200, "firestore")
			m.ObserveTranslationDuration("aws-dynamodb", "GetItem", 250*time.Microsecond)
			m.ObserveBackendDuration("aws-dynamodb", "GetItem", "firestore", 5*time.Millisecond)
			m.ReportUnmappedFeature(context.Background(), "aws-dynamodb", "GlobalTables", "detail")
			m.IncActiveLeases("aws-sqs-sns")
			m.DecActiveLeases("aws-sqs-sns")
			m.SetActiveLeases("aws-sqs-sns", 3)
			m.RecordSemanticRejection("aws-dynamodb", "Query", "ddb.gsi_consistent_read", "strict_rejected")
			m.RecordErrorOrigin("aws-dynamodb", "Query", "bridge-semantic-strict", 400)
			m.RecordGraduationOp("aws-dynamodb", "Query", ClassifyOpComplexity("aws-dynamodb", "Query"))
			m.RecordNoSQLScanDocs("aws-dynamodb", "firestore", "pushdown", 5)
			m.RecordNoSQLPushdownFallback("aws-dynamodb", "missing_composite_index")

			sRec := httptest.NewRecorder()
			m.Handler().ServeHTTP(sRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
			if sRec.Code != http.StatusOK {
				t.Errorf("/metrics status = %d", sRec.Code)
			}
		}()
	}
	wg.Wait()

	finalRec := httptest.NewRecorder()
	m.Handler().ServeHTTP(finalRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := finalRec.Body.String()
	for _, wantMetric := range []string{
		MetricRequestsTotal,
		MetricTranslationDurationSeconds,
		MetricBackendDurationSeconds,
		MetricUnmappedFeatureWarningsTotal,
		MetricActiveLeases,
		MetricSemanticRejectionsTotal,
		MetricErrorOriginsTotal,
		MetricGraduationOpsTotal,
		MetricNoSQLScanDocsTotal,
		MetricNoSQLPushdownFallbacksTotal,
	} {
		if !strings.Contains(body, wantMetric) {
			t.Errorf("/metrics scrape missing mandatory metric %q", wantMetric)
		}
	}

	// Verify InitBridgeMetrics exposes all 10 metric families immediately.
	mInit := NewMetrics()
	mInit.InitBridgeMetrics("aws-dynamodb", "firestore")
	initRec := httptest.NewRecorder()
	mInit.Handler().ServeHTTP(initRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	initBody := initRec.Body.String()
	for _, wantMetric := range []string{
		MetricRequestsTotal,
		MetricTranslationDurationSeconds,
		MetricBackendDurationSeconds,
		MetricUnmappedFeatureWarningsTotal,
		MetricActiveLeases,
		MetricSemanticRejectionsTotal,
		MetricErrorOriginsTotal,
		MetricGraduationOpsTotal,
		MetricNoSQLScanDocsTotal,
		MetricNoSQLPushdownFallbacksTotal,
	} {
		if !strings.Contains(initBody, wantMetric) {
			t.Errorf("InitBridgeMetrics /metrics missing %q", wantMetric)
		}
	}

	// Verify ClassifyOpComplexity deterministic classification.
	complexityCases := []struct {
		bridge string
		op     string
		want   string
	}{
		{"aws-dynamodb", "dynamodb.GetItem", ComplexityTrivial1To1},
		{"aws-s3-advanced", "PutObject", ComplexityTrivial1To1},
		{"aws-dynamodb", "dynamodb.Query", ComplexityModerateQueryOrBatch},
		{"aws-sqs-sns", "sqs.SendMessageBatch", ComplexityModerateQueryOrBatch},
		{"aws-dynamodb", "dynamodb.TransactWriteItems", ComplexityStatefulOrComplex},
		{"aws-sqs-sns", "sqs.ReceiveMessage", ComplexityStatefulOrComplex},
		{"azure-servicebus-queues", "amqp.RenewMessageLock", ComplexityStatefulOrComplex},
	}
	for _, tc := range complexityCases {
		if got := ClassifyOpComplexity(tc.bridge, tc.op); got != tc.want {
			t.Errorf("ClassifyOpComplexity(%q, %q) = %q, want %q", tc.bridge, tc.op, got, tc.want)
		}
	}
}

func TestReadinessContextCancellationAndHungCheck(t *testing.T) {
	// 1. Hung check ignoring ctx.Done() must NOT block /healthz/ready past request timeout.
	unblock := make(chan struct{})
	defer close(unblock)

	rr := NewReadinessRegistry()
	rr.Register("hung", func(context.Context) error {
		<-unblock
		return nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	req := httptest.NewRequest(http.MethodGet, "/healthz/ready", nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	start := time.Now()
	rr.Handler().ServeHTTP(rec, req)
	elapsed := time.Since(start)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("hung check status = %d, want 503 (body=%s)", rec.Code, rec.Body.String())
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("hung check blocked for %v past 50ms timeout", elapsed)
	}

	// 2. Pre-canceled context with fast check ignoring ctx must return 503 (not 200).
	rr2 := NewReadinessRegistry()
	rr2.Register("fast_ignoring_ctx", func(context.Context) error {
		return nil
	})
	canceledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()

	rec2 := httptest.NewRecorder()
	rr2.Handler().ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/healthz/ready", nil).WithContext(canceledCtx))
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("pre-canceled ctx status = %d, want 503 (body=%s)", rec2.Code, rec2.Body.String())
	}
}

func TestBridgePropagatorNilCarrierAndNestedLogGroup(t *testing.T) {
	sc, err := ParseW3CTraceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	if err != nil {
		t.Fatalf("ParseW3CTraceparent err: %v", err)
	}
	ctx := trace.ContextWithRemoteSpanContext(context.Background(), sc)

	prop := BridgePropagator{
		InjectXRay:            true,
		InjectAzureDiagnostic: true,
		InjectCloudTrace:      true,
	}
	// Must not panic on nil carrier.
	prop.Inject(ctx, nil)

	// Nested slog.Group attributes named time/level/msg must NOT be renamed.
	var buf bytes.Buffer
	logger := NewLogger(&buf, slog.LevelInfo, "test-svc")
	logger.Info("outer", slog.Group("nested",
		slog.String("time", "inner-time"),
		slog.String("level", "inner-level"),
		slog.String("msg", "inner-msg"),
	))
	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("unmarshal log json: %v", err)
	}
	if entry["message"] != "outer" || entry["severity"] != "INFO" || entry["timestamp"] == "" {
		t.Fatalf("top-level Cloud Logging fields wrong: %+v", entry)
	}
	nested, ok := entry["nested"].(map[string]any)
	if !ok {
		t.Fatalf("missing nested group in %+v", entry)
	}
	if nested["time"] != "inner-time" || nested["level"] != "inner-level" || nested["msg"] != "inner-msg" {
		t.Fatalf("nested group attributes were unexpectedly modified: %+v", nested)
	}
}
