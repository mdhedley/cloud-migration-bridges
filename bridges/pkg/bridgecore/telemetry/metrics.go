package telemetry

import (
	"context"
	"net/http"
	"strconv"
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

// Metrics owns an isolated *prometheus.Registry exporting the 5 mandatory
// gcp_bridge_* metrics without polluting the global Prometheus default registry.
type Metrics struct {
	registry            *prometheus.Registry
	requestsTotal       *prometheus.CounterVec
	translationDuration *prometheus.HistogramVec
	backendDuration     *prometheus.HistogramVec
	unmappedWarnings    *prometheus.CounterVec
	activeLeases        *prometheus.GaugeVec
}

// NewMetrics creates a new isolated Metrics collector and registers all 5
// mandatory gcp_bridge_* metrics.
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

	reg.MustRegister(
		requestsTotal,
		translationDuration,
		backendDuration,
		unmappedWarnings,
		activeLeases,
	)

	return &Metrics{
		registry:            reg,
		requestsTotal:       requestsTotal,
		translationDuration: translationDuration,
		backendDuration:     backendDuration,
		unmappedWarnings:    unmappedWarnings,
		activeLeases:        activeLeases,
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
}
