// Package audit implements simultaneous 4-layer Cloud Audit attribution for
// all GCP migration bridges:
//
//   - Layer 1 (GCP IAM Principal): Workforce/Workload Identity Federation
//     principal subjects, service account delegation hops, and per-RPC OAuth2
//     bearer token attachment via gcpclient.WithBearerToken.
//   - Layer 2 (Universal X-Goog-Request-Reason): strictly ASCII-sanitized,
//     delimiter-scrubbed, length-bounded (256B default, 512B hard cap)
//     "actor=...;src=...;trace=..." headers and gRPC metadata.
//   - Layer 3 (Service-Native Metadata): Cloud Storage 4-header
//     x-goog-custom-audit-{actor,oid,src-op,tenant}, Cloud Spanner RequestTag,
//     and Pub/Sub / Eventarc ce-actorsubject + x-bridge-audit-actor attributes
//     (automatically excluded from SQS MD5OfMessageAttributes).
//   - Layer 4 (Structured Cloud Logging JSON): bridge.audit.v1 records with
//     salted HMAC-SHA256 keyHash (stripping rawKey unless AUDIT_LOG_RAW_KEYS=true),
//     configurable AUDIT_PROFILE filtering, and an unconditional guarantee that
//     DENY records are ALWAYS emitted under every profile.
package audit
