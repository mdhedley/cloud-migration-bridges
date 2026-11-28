// Package core provides the pure-Go, zero-dependency foundation shared by all
// Stage 2 source-compatible GCP Migration Bridge SDKs in sdks/go/.
//
// It implements byte-for-byte parity with Stage 1 bridges/pkg/bridgecore for:
//   - SchemaMode (BILINGUAL_NATIVE default, STRICT_ENVELOPE opt-in) & metadata keys
//   - 4-layer audit attribution (Workforce/Workload principals, X-Goog-Request-Reason,
//     GCS custom audit headers, Spanner RequestTag, Pub/Sub attributes, salted
//     HMAC-SHA256 keyHash, and bridge.audit.v1 structured audit records)
//   - Bidirectional trace context normalization (W3C traceparent, AWS X-Ray,
//     Azure Diagnostic-Id / Request-Id, and GCP X-Cloud-Trace-Context)
//   - BridgeClient[TNative] with typed .Native() escape hatch and context.Context
//     audit actor propagation.
package core
