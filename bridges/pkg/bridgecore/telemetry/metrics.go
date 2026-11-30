package telemetry

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Exact mandatory Prometheus metric names required by PROJECT.md & Architecture Spec.
const (
	MetricRequestsTotal                = "gcp_bridge_requests_total"
	MetricTranslationDurationSeconds   = "gcp_bridge_translation_duration_seconds"
	MetricBackendDurationSeconds       = "gcp_bridge_backend_duration_seconds"
	MetricUnmappedFeatureWarningsTotal = "gcp_bridge_unmapped_feature_warnings_total"
	MetricActiveLeases                 = "gcp_bridge_active_leases"
	MetricSemanticRejectionsTotal      = "gcp_bridge_semantic_rejections_total"
	MetricErrorOriginsTotal            = "gcp_bridge_error_origins_total"
	MetricGraduationOpsTotal           = "gcp_bridge_graduation_ops_total"
	MetricNoSQLScanDocsTotal           = "gcp_bridge_nosql_scan_docs_total"
	MetricNoSQLPushdownFallbacksTotal  = "gcp_bridge_nosql_pushdown_fallbacks_total"
)

// Canonical Stage 3 graduation complexity classes for gcp_bridge_graduation_ops_total.
const (
	ComplexityTrivial1To1          = "trivial_1to1"
	ComplexityModerateQueryOrBatch = "moderate_query_or_batch"
	ComplexityStatefulOrComplex    = "stateful_or_complex"
)

var (
	translationDurationBuckets = []float64{
		0.00005, 0.0001, 0.00025, 0.0005, 0.001,
		0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.5,
	}
	backendDurationBuckets = []float64{
		0.001, 0.0025, 0.005, 0.01, 0.025, 0.05,
		0.1, 0.25, 0.5, 1, 2.5, 5, 10,
	}
)

// Metrics owns an isolated *prometheus.Registry exporting the mandatory
// gcp_bridge_* metrics without polluting the global Prometheus default registry.
type Metrics struct {
	registry                    *prometheus.Registry
	requestsTotal               *prometheus.CounterVec
	translationDuration         *prometheus.HistogramVec
	backendDuration             *prometheus.HistogramVec
	unmappedWarnings            *prometheus.CounterVec
	activeLeases                *prometheus.GaugeVec
	semanticRejections          *prometheus.CounterVec
	errorOriginsTotal           *prometheus.CounterVec
	graduationOpsTotal          *prometheus.CounterVec
	nosqlScanDocsTotal          *prometheus.CounterVec
	nosqlPushdownFallbacksTotal *prometheus.CounterVec
}

// NewMetrics creates a new isolated Metrics collector and registers all
// mandatory and M7B gcp_bridge_* metrics.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()

	requestsTotal := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: MetricRequestsTotal,
		Help: "Total translated cloud API requests handled by the bridge.",
	}, []string{"bridge", "source_op", "status_code", "gcp_backend"})

	translationDuration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    MetricTranslationDurationSeconds,
		Help:    "Duration in seconds spent translating request/response wire payloads inside the bridge.",
		Buckets: translationDurationBuckets,
	}, []string{"bridge", "source_op"})

	backendDuration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    MetricBackendDurationSeconds,
		Help:    "Duration in seconds spent calling the backing GCP service.",
		Buckets: backendDurationBuckets,
	}, []string{"bridge", "source_op", "gcp_backend"})

	unmappedWarnings := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: MetricUnmappedFeatureWarningsTotal,
		Help: "Total number of degraded or unmapped source-cloud features encountered.",
	}, []string{"bridge", "feature"})

	activeLeases := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: MetricActiveLeases,
		Help: "Current number of active SQS/Service Bus visibility or peek-lock leases managed by the bridge.",
	}, []string{"bridge"})

	semanticRejections := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: MetricSemanticRejectionsTotal,
		Help: "Total number of strict semantic fidelity guard evaluations (strict_rejected vs relaxed_allowed).",
	}, []string{"bridge", "source_op", "semantic_guard", "mode"})

	errorOriginsTotal := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: MetricErrorOriginsTotal,
		Help: "Total number of bridge error responses (>=400) partitioned by X-Bridge-Error-Origin.",
	}, []string{"bridge", "source_op", "origin", "status_code"})

	graduationOpsTotal := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: MetricGraduationOpsTotal,
		Help: "Total bridge operations classified by Stage 3 native GCP graduation complexity class.",
	}, []string{"bridge", "source_op", "complexity_class"})

	nosqlScanDocsTotal := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: MetricNoSQLScanDocsTotal,
		Help: "Total NoSQL documents scanned partitioned by bridge, backend, and execution mode.",
	}, []string{"bridge", "backend", "mode"})

	nosqlPushdownFallbacksTotal := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: MetricNoSQLPushdownFallbacksTotal,
		Help: "Total NoSQL query pushdown fallbacks partitioned by bridge and fallback reason.",
	}, []string{"bridge", "reason"})

	reg.MustRegister(
		requestsTotal,
		translationDuration,
		backendDuration,
		unmappedWarnings,
		activeLeases,
		semanticRejections,
		errorOriginsTotal,
		graduationOpsTotal,
		nosqlScanDocsTotal,
		nosqlPushdownFallbacksTotal,
	)

	return &Metrics{
		registry:                    reg,
		requestsTotal:               requestsTotal,
		translationDuration:         translationDuration,
		backendDuration:             backendDuration,
		unmappedWarnings:            unmappedWarnings,
		activeLeases:                activeLeases,
		semanticRejections:          semanticRejections,
		errorOriginsTotal:           errorOriginsTotal,
		graduationOpsTotal:          graduationOpsTotal,
		nosqlScanDocsTotal:          nosqlScanDocsTotal,
		nosqlPushdownFallbacksTotal: nosqlPushdownFallbacksTotal,
	}
}

// Registry returns the isolated *prometheus.Registry backing m.
func (m *Metrics) Registry() *prometheus.Registry {
	return m.registry
}

// Handler returns the HTTP /metrics exposition handler backed by m's isolated registry.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// RecordRequest increments gcp_bridge_requests_total.
func (m *Metrics) RecordRequest(bridge, sourceOp string, statusCode int, gcpBackend string) {
	if m == nil {
		return
	}
	m.requestsTotal.WithLabelValues(bridge, sourceOp, strconv.Itoa(statusCode), gcpBackend).Inc()
}

// ObserveTranslationDuration observes a bridge translation latency sample in seconds.
func (m *Metrics) ObserveTranslationDuration(bridge, sourceOp string, d time.Duration) {
	if m == nil {
		return
	}
	m.translationDuration.WithLabelValues(bridge, sourceOp).Observe(d.Seconds())
}

// ObserveBackendDuration observes a GCP backend RPC latency sample in seconds.
func (m *Metrics) ObserveBackendDuration(bridge, sourceOp, gcpBackend string, d time.Duration) {
	if m == nil {
		return
	}
	m.backendDuration.WithLabelValues(bridge, sourceOp, gcpBackend).Observe(d.Seconds())
}

// RecordUnmappedFeature increments gcp_bridge_unmapped_feature_warnings_total.
func (m *Metrics) RecordUnmappedFeature(bridge, feature string) {
	if m == nil {
		return
	}
	m.unmappedWarnings.WithLabelValues(bridge, feature).Inc()
}

// ReportUnmappedFeature structurally satisfies codec.UnmappedFeatureReporter
// without creating a package import cycle.
func (m *Metrics) ReportUnmappedFeature(_ context.Context, bridge, feature, _ string) {
	m.RecordUnmappedFeature(bridge, feature)
}

// SetActiveLeases sets the gcp_bridge_active_leases gauge for bridge.
func (m *Metrics) SetActiveLeases(bridge string, count float64) {
	if m == nil {
		return
	}
	m.activeLeases.WithLabelValues(bridge).Set(count)
}

// IncActiveLeases increments gcp_bridge_active_leases for bridge by 1.
func (m *Metrics) IncActiveLeases(bridge string) {
	if m == nil {
		return
	}
	m.activeLeases.WithLabelValues(bridge).Inc()
}

// DecActiveLeases decrements gcp_bridge_active_leases for bridge by 1.
func (m *Metrics) DecActiveLeases(bridge string) {
	if m == nil {
		return
	}
	m.activeLeases.WithLabelValues(bridge).Dec()
}

// RecordSemanticRejection increments gcp_bridge_semantic_rejections_total.
func (m *Metrics) RecordSemanticRejection(bridge, sourceOp, guardID, mode string) {
	if m == nil {
		return
	}
	m.semanticRejections.WithLabelValues(bridge, sourceOp, guardID, mode).Inc()
}

// RecordErrorOrigin increments gcp_bridge_error_origins_total.
func (m *Metrics) RecordErrorOrigin(bridge, sourceOp, origin string, statusCode int) {
	if m == nil {
		return
	}
	m.errorOriginsTotal.WithLabelValues(bridge, sourceOp, origin, strconv.Itoa(statusCode)).Inc()
}

// RecordGraduationOp increments gcp_bridge_graduation_ops_total.
func (m *Metrics) RecordGraduationOp(bridge, sourceOp, complexityClass string) {
	if m == nil {
		return
	}
	if complexityClass == "" {
		complexityClass = ClassifyOpComplexity(bridge, sourceOp)
	}
	m.graduationOpsTotal.WithLabelValues(bridge, sourceOp, complexityClass).Inc()
}

// RecordNoSQLScanDocs increments gcp_bridge_nosql_scan_docs_total by count.
func (m *Metrics) RecordNoSQLScanDocs(bridge, backend, mode string, count int) {
	if m == nil || count < 0 {
		return
	}
	m.nosqlScanDocsTotal.WithLabelValues(bridge, backend, mode).Add(float64(count))
}

// RecordNoSQLPushdownFallback increments gcp_bridge_nosql_pushdown_fallbacks_total.
func (m *Metrics) RecordNoSQLPushdownFallback(bridge, reason string) {
	if m == nil {
		return
	}
	m.nosqlPushdownFallbacksTotal.WithLabelValues(bridge, reason).Inc()
}

// ClassifyOpComplexity deterministically classifies (bridge, sourceOp) into one of
// "trivial_1to1", "moderate_query_or_batch", or "stateful_or_complex" per 08-*.md §7.4.
func ClassifyOpComplexity(bridge, sourceOp string) string {
	_ = bridge
	raw := strings.TrimSpace(sourceOp)
	if raw == "" {
		return ComplexityTrivial1To1
	}
	op := raw
	if idx := strings.LastIndex(raw, "."); idx >= 0 && idx+1 < len(raw) {
		op = raw[idx+1:]
	}
	opLower := strings.ToLower(op)
	fullLower := strings.ToLower(raw)

	switch opLower {
	case "transactwriteitems", "transactgetitems", "executetransaction", "executestatement",
		"transactionalbatch", "submittransactionbatch",
		"receivemessage", "changemessagevisibility", "changemessagevisibilitybatch",
		"receivemessages", "completemessage", "abandonmessage", "deadlettermessage",
		"renewmessagelock", "acceptnextsession", "dequeuemessages",
		"createmultipartupload", "uploadpart", "completemultipartupload", "abortmultipartupload",
		"uploadpartcopy", "stageblockandcommitblocklist", "putpage",
		"subscribetoshard", "readchangefeed",
		"conversestream", "invokemodelwithresponsestream",
		"startexecution", "startsyncexecution", "sendtasksuccess", "sendtaskfailure", "sendtaskheartbeat":
		return ComplexityStatefulOrComplex
	case "query", "scan", "queryitems", "queryentities",
		"batchgetitem", "batchwriteitem", "sendmessagebatch", "deletemessagebatch",
		"publishbatch", "putrecords", "getrecords", "deleteobjects",
		"listobjectsv2", "listblobshierarchysegment", "listexecutions", "getexecutionhistory",
		"getparametersbypath", "updateitem", "patchitem", "updateormergeentity",
		"copyobject", "schedulemessages", "sendeventbatch",
		"receivecloudevents", "acknowledgecloudevents", "releasecloudevents",
		"rejectcloudevents", "renewcloudeventlocks", "readevents",
		"applyguardrail", "testeventpattern",
		"respondtoauthchallenge", "admincreateuser", "adminaddusertogroup":
		return ComplexityModerateQueryOrBatch
	}

	switch {
	case strings.Contains(fullLower, "transact"),
		strings.Contains(fullLower, "multipart"),
		strings.Contains(fullLower, "session"),
		strings.Contains(fullLower, "stream"),
		strings.Contains(fullLower, "amqp"),
		strings.Contains(fullLower, "lease"),
		strings.Contains(fullLower, "heartbeat"),
		strings.Contains(fullLower, "putpage"),
		strings.Contains(fullLower, "execution"),
		strings.Contains(fullLower, "lock"):
		return ComplexityStatefulOrComplex
	case strings.Contains(fullLower, "query"),
		strings.Contains(fullLower, "scan"),
		strings.Contains(fullLower, "batch"),
		strings.Contains(fullLower, "list"),
		strings.Contains(fullLower, "search"),
		strings.Contains(fullLower, "patch"),
		strings.Contains(fullLower, "update"),
		strings.Contains(fullLower, "copy"),
		strings.Contains(fullLower, "filter"):
		return ComplexityModerateQueryOrBatch
	default:
		return ComplexityTrivial1To1
	}
}

// InitBridgeMetrics pre-initializes zero-valued Prometheus metric series so all
// mandatory gcp_bridge_* metric families appear in /metrics before traffic arrives.
func (m *Metrics) InitBridgeMetrics(bridge, gcpBackend string) {
	if m == nil {
		return
	}
	_, _ = m.unmappedWarnings.GetMetricWithLabelValues(bridge, "none")
	_, _ = m.backendDuration.GetMetricWithLabelValues(bridge, "healthz", gcpBackend)
	_, _ = m.translationDuration.GetMetricWithLabelValues(bridge, "healthz")
	_, _ = m.requestsTotal.GetMetricWithLabelValues(bridge, "healthz", "200", gcpBackend)
	m.activeLeases.WithLabelValues(bridge).Set(0)
	_, _ = m.semanticRejections.GetMetricWithLabelValues(bridge, "none", "none", "strict_rejected")
	_, _ = m.errorOriginsTotal.GetMetricWithLabelValues(bridge, "none", "none", "500")
	_, _ = m.graduationOpsTotal.GetMetricWithLabelValues(bridge, "healthz", ComplexityTrivial1To1)
	_, _ = m.nosqlScanDocsTotal.GetMetricWithLabelValues(bridge, gcpBackend, "pushdown")
	_, _ = m.nosqlPushdownFallbacksTotal.GetMetricWithLabelValues(bridge, "none")
}
