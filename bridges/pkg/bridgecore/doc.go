// Package bridgecore provides the shared Go 1.24 runtime foundation for all
// Stage 1 AWS and Azure wire-protocol migration bridges to Google Cloud Platform.
//
// Top-level runtime orchestration:
//   - Config / ConfigFromEnv / ConfigFromLookup / Config.Validate: canonical
//     environment parsing and strict WORKLOAD_PASSTHROUGH loopback enforcement.
//   - Pipeline / NewPipeline / WriteWireError: deterministic HTTP middleware
//     pipeline (Telemetry -> Protocol Demux -> Auth + STS Broker -> 4-Layer
//     Audit -> CPGuard -> Handler/Codec -> ErrorMapper -> Wire Framing) with
//     unauthenticated /healthz/live, /healthz/ready, and /metrics bypass.
//   - Server / NewServer / Start / Serve / Shutdown: Go 1.24 native HTTP/1.1 +
//     h2c server with immediate readiness drain (503) and graceful shutdown hooks.
//
// Sub-packages:
//   - protocol: deterministic multi-protocol HTTP/AMQP classification, streaming
//     checksums, aws-chunked decoding, AWS EventStream, Smithy/AWS CBOR, AWS &
//     Azure wire helpers, and AMQP 1.0 / AMQPWSB10 framing.
//   - auth: 3-mode identity (FEDERATED_PRINCIPAL default, VERIFIED_HMAC_MAPPING,
//     WORKLOAD_PASSTHROUGH loopback-only), stdlib JWKS verifier, 64-shard
//     encrypted token cache, RFC 8693 GCP STS, built-in AWS STS Broker, full &
//     streaming AWS SigV4, X-Bridge-Actor-Token, Azure User-Delegation SAS, and
//     IAM Credentials impersonation.
//   - audit: simultaneous 4-layer Cloud Audit attribution (L1 IAM principal,
//     L2 X-Goog-Request-Reason, L3 GCS/Spanner/PubSub tags, L4 bridge.audit.v1
//     JSON with salted SHA-256 keyHash and unconditional DENY emission).
//   - cpguard: control-plane operation guard enforcing Terraform DDL ownership.
//   - errmap: canonical GCP gRPC/domain error to AWS JSON/XML/S3 and Azure
//     REST/AMQP mapper.
//   - telemetry: OpenTelemetry instrumentation, bidirectional trace context
//     propagation, Cloud Logging JSON slogger, health endpoints, and Prometheus
//     metrics.
//   - gcpclient: gRPC pool sizing, DirectPath & emulator discovery,
//     PerRPCCredentials bearer token adapter, and 64 KiB / 256 KiB sync.Pool buffers.
//   - codec: BILINGUAL_NATIVE / STRICT_ENVELOPE schema mode contract, companion
//     metadata helpers, and unmapped feature reporting.
//   - lease: min-heap background heartbeat manager for >600s Pub/Sub visibility
//     and peek-lock extensions with multi-replica tombstones.
//   - cache: principal-partitioned, zero-wiping bounded LRU cache with ±15%
//     TTL jitter, generic panic-safe FlightGroup singleflight, and OnHit hook.
package bridgecore
