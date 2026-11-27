// Package bridgecore provides the shared Go runtime foundation for all Stage 1
// AWS and Azure wire-protocol migration bridges to Google Cloud Platform.
//
// Core packages:
//   - protocol: deterministic multi-protocol HTTP/AMQP classification, streaming
//     checksums, aws-chunked decoding, AWS EventStream, Smithy/AWS CBOR, AWS &
//     Azure wire helpers, and AMQP 1.0 / AMQPWSB10 framing.
//   - cpguard: control-plane operation guard enforcing Terraform DDL/lifecycle ownership.
//   - errmap: canonical GCP gRPC/domain error to AWS JSON/XML/S3 and Azure REST/AMQP mapper.
//   - telemetry: OpenTelemetry instrumentation, bidirectional trace context propagation,
//     Cloud Logging JSON slogger, health endpoints, and Prometheus metrics.
//   - gcpclient: gRPC pool sizing, DirectPath & emulator discovery, PerRPCCredentials
//     bearer token adapter, and zero-leak 64 KiB / 256 KiB sync.Pool buffers.
//   - codec: BILINGUAL_NATIVE / STRICT_ENVELOPE schema mode contract, companion metadata
//     helpers, and unmapped feature reporting.
package bridgecore
