# Scale & Chaos Benchmarks (`F25`)

This directory contains the reproducible Stage 1 scale, memory, streaming, caching, and chaos-backpressure benchmark suite, baseline measurements, and automated GA budget gate for `cloud-migration-bridges`.

For design targets and sizing methodology, see the [Scaling and Performance Guide](../architecture/04-scaling-and-performance-guide.md), [AWS S3 Advanced Spec](../specs/tier-1/10-aws-s3-advanced.md), [Secrets, Config & KMS Spec](../specs/tier-1/11-secrets-config-kms.md), and [Execution & OSS Launch Plan](../plan/execution-and-oss-launch-plan.md).

## GA Performance & Chaos Budgets

| Benchmark Domain | Target Metric | GA Budget | Baseline Measured |
| --- | --- | --- | --- |
| Idle Footprint | Max idle RSS (`VmRSS`) | `< 28` MiB (`< 28.0` MiB) | `17.42` MiB (`aws-dynamodb: 17.42`, `secrets-config-kms: 14.39`, `aws-s3-advanced: 14.09`) |
| Sidecar Latency Overhead | Added p50 latency (`GetItem` vs loopback echo) | `< 0.35` ms | `0.1082` ms (`raw=0.1351` ms, `baseline=0.0269` ms) |
| Sidecar Latency Overhead | Added p99 latency (`GetItem` vs loopback echo) | `< 1.2` ms (`< 1.20` ms) | `0.2975` ms (`raw=0.3648` ms, `baseline=0.0673` ms; `FEDERATED_PRINCIPAL` STS+SigV4 `p99=0.6391` ms) |
| O(1) Streaming (`aws-s3-advanced`) | `>= 5` GiB single PUT heap/HWM growth | `<= 32.0` MiB, `o1_bounded: true` | `2.04` MiB delta over `5.0` GiB (`5,368,709,120` bytes, `216.31` MiB/s) |
| Secrets Cache Scale | Throughput & backend RPC reduction | `>= 5,000` RPS, `>= 99%` (`>= 0.99`) | `9,114.01` RPS, `99.9963%` RPC reduction (`1` backend RPC across `27,386` calls) |
| Chaos Backpressure | `429` / `RESOURCE_EXHAUSTED` / `503 SlowDown` / `400` throttling | `0` unhandled 500s, `0` panics, clean recovery | `0` unhandled 500s, `0` panics, `5/5` scenarios recovered `200 OK` |

## Methodology

The benchmark runner ([cmd/bench/main.go](./cmd/bench/main.go)) is written in pure Go `1.24.0` standard library with zero external dependencies (`$0` cloud cost, zero Docker requirement). It compiles stripped (`CGO_ENABLED=0 -ldflags="-s -w"`) binaries into a temporary directory for `aws-dynamodb`, `aws-s3-advanced`, `secrets-config-kms`, and `mockgcp`, then drives five live `127.0.0.1` loopback HTTP/1.1 workloads:

1. **Idle Footprint**: Starts each bridge binary (`AUTH_MODE=WORKLOAD_PASSTHROUGH`, `LOG_LEVEL=ERROR`), waits for `GET /healthz/ready` `200 OK`, and reads `/proc/<pid>/status` `VmRSS` (with `ps -o rss=` fallback on non-Linux hosts).
2. **Sidecar Latency Overhead**: Measures `5,000` keep-alive `DynamoDB_20120810.GetItem` requests (after `500` warmup requests) against `aws-dynamodb` with `MOCKGCP_ENDPOINT=""` (isolating sidecar translation from test fault-polling) and subtracts an identical loopback HTTP echo baseline. Also records `FEDERATED_PRINCIPAL` STS (`AssumeRoleWithWebIdentity`) + SigV4 latency (`auth_sigv4_p50_ms`, `auth_sigv4_p99_ms`).
3. **5 GiB O(1) Streaming**: Starts `aws-s3-advanced` with `STORAGE_EMULATOR_HOST` pointing to an embedded Go HTTP GCS discard-sink implementing the `HTTPEmulatorBackend` routes (`GET /storage/v1/b/{bucket}`, `POST /upload/storage/v1/b/{bucket}/o`, `PATCH /storage/v1/b/{bucket}/o/{object}`), streams `5 GiB` (`5,368,709,120` bytes) via a zero-copy `io.Reader`, and polls `/proc/<pid>/status` `VmRSS`/`VmHWM` every `200ms`.
4. **5k RPS Secrets Cache**: Starts `mockgcp` and `secrets-config-kms`, warms `e2e/db-password`, snapshots `GET /_debug/stats` (`secret_access_calls`), executes `32` concurrent keep-alive goroutines for `3s`, snapshots `/_debug/stats` again, and computes exact `achieved_rps`, `rpc_reduction_pct`, and `cache_hit_ratio`.
5. **Chaos Backpressure**: Injects `RESOURCE_EXHAUSTED` and `UNAVAILABLE` faults via `POST /_debug/faults` on `mockgcp` and verifies deterministic backpressure responses without unhandled `500` errors or panics, followed by `DELETE /_debug/faults` recovery verification:
   - `secrets-config-kms` (`secretmanager` `RESOURCE_EXHAUSTED`) -> `429 Too Many Requests` (`Retry-After: 2`, `ThrottlingException`)
   - `aws-s3-advanced` (`storage` `RESOURCE_EXHAUSTED` / `UNAVAILABLE`) -> `503 Service Unavailable` (`Retry-After: 2`, `<Code>SlowDown</Code>`)
   - `secrets-config-kms` (`secretmanager` `UNAVAILABLE`) -> `503 Service Unavailable` (`InternalServiceError`)
   - `aws-dynamodb` (`firestore` `RESOURCE_EXHAUSTED`) -> `400 Bad Request` (`ProvisionedThroughputExceededException`)

## Hardware & Environment Provenance

Baseline [report.json](./report.json) was captured on:

- **Architecture / OS**: `linux/arm64`, 2 vCPUs
- **Toolchain**: `go1.27.4` with `GOTOOLCHAIN=local` targeting `go 1.24.0` modules (`CGO_ENABLED=0`, `-ldflags="-s -w"`)
- **Transport**: `127.0.0.1` loopback HTTP/1.1 keep-alive

## Reproduction

Run the full live scale and chaos benchmark suite and validate against the GA budget gate via [run_benchmarks.sh](./run_benchmarks.sh):

```bash
GOTOOLCHAIN=local bash docs/benchmarks/run_benchmarks.sh
```

Run Go microbenchmarks (`bridges`, `bridges/pkg/bridgecore`, `conformance/mockgcp`, `tools/bridge-compass`) and validate the committed baseline [report.json](./report.json) via the root `Makefile`:

```bash
make bench
```

Run the standalone automated budget gate ([check_budget.py](./check_budget.py)) directly against the baseline or a custom report path:

```bash
PYTHONDONTWRITEBYTECODE=1 python3 docs/benchmarks/check_budget.py
PYTHONDONTWRITEBYTECODE=1 python3 docs/benchmarks/check_budget.py docs/benchmarks/report.json
```
