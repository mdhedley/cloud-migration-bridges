// Package gcpclient provides shared GCP gRPC client construction primitives for
// Stage 1 migration bridges: connection pool sizing (max(4, 2*GOMAXPROCS)),
// DirectPath and local emulator discovery across all 6 emulator environment
// variables, per-RPC bearer token + request-reason credentials, and zero-leak
// 64 KiB / 256 KiB sync.Pool streaming I/O buffers.
package gcpclient
