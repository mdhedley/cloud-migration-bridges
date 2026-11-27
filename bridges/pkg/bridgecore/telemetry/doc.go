// Package telemetry provides OpenTelemetry HTTP/gRPC instrumentation,
// bidirectional lossless trace context propagation (W3C traceparent <->
// AWS X-Ray X-Amzn-Trace-Id <-> Azure Diagnostic-Id/Request-Id <-> GCP
// X-Cloud-Trace-Context), Cloud Logging structured JSON slogging,
// /healthz/live and /healthz/ready endpoints, and isolated Prometheus /metrics
// exporting the 5 mandatory gcp_bridge_* metrics.
package telemetry
