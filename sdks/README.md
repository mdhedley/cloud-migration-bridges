# Stage 2 Source-Compatible Wrapper SDKs (`sdks/`)

This directory houses the **Stage 2 Source-Compatible Wrapper Libraries** across all **5 Day-1 supported languages**, allowing teams to drop the Stage 1 sidecar proxy with a 1-line import swap and incrementally adopt Stage 3 Native GCP APIs via typed native escape hatches.

## Supported Languages & Workspaces

| Language | Workspace | Core Package | Bridge Naming Convention | Native Escape Hatch |
|---|---|---|---|---|
| **Python** (3.11+) | [`sdks/python/`](python/README.md) | `cloud-migration-bridges-core` (`cloud_migration_bridges.core`) | `cloud-migration-bridges-<bridge>` | `client.native` |
| **TypeScript / Node.js** (20+) | [`sdks/typescript/`](typescript/README.md) | `@cloud-migration-bridges/core` | `@cloud-migration-bridges/<bridge>` | `client.native` |
| **Java** (21+) | [`sdks/java/`](java/README.md) | `io.github.mdhedley:core` (`io.github.mdhedley.cloudmigrationbridges.core`) | `io.github.mdhedley:<bridge>` | `client.nativeClient()` |
| **C# / .NET** (8.0+) | [`sdks/dotnet/`](dotnet/README.md) | `CloudMigrationBridges.Core` | `CloudMigrationBridges.<Cloud>.<Service>` | `client.NativeClient` |
| **Go** (1.24+) | [`sdks/go/`](go/README.md) | `github.com/mdhedley/cloud-migration-bridges/sdks/go/core` | `.../sdks/go/<bridge>` | `client.Native()` |

## Shared Core Capabilities, Wasm Kernel & 40-Package Scope (`M10` / `F47`)

1. **Zero Data Re-Migration from Stage 1:** Every Stage 2 `core` package implements byte-for-byte parity with Stage 1 `bridges/pkg/bridgecore` for `SchemaMode` (`BILINGUAL_NATIVE` default, `STRICT_ENVELOPE` opt-in), `Stage2SDKConfig` + `Stage2Envelope` (supporting Tier-B Stage 1 → Stage 3 graduation), 4-layer audit attribution, salted HMAC-SHA256 `keyHash`, `bridge.audit.v1` JSON records, and bidirectional trace normalization, all verified against [`conformance/vectors/stage2-core.golden.json`](../conformance/vectors/stage2-core.golden.json).
2. **Native GCP gRPC Transport + Embedded Go `1.24` Sans-I/O Wasm Kernel:** Each SDK speaks directly to official first-party Google Cloud gRPC SDKs. For the 4 query/filter Tier-A bridges (`aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, `azure-servicebus-queues`), all expression, PartiQL, Cosmos SQL, OData, JSON Patch, SNS Filter, and Service Bus SQL compilers/evaluators run from one canonical Go `1.24` engine (`bridges/pkg/querycore/`)—imported directly in Go (`0 µs` overhead) and embedded as `sdks/wasm/bridge-kernel.wasm` in `sdks/{python,typescript,java,dotnet}/core` (`wasmtime`, built-in `node:wasi` + `WebAssembly`, `wasmtime-java` + Chicory AOT fallback, and .NET `Wasmtime`; note `wasmtime` hosts require `glibc` Linux, not `musl`).
3. **Scoped Audit Actor Propagation & Secret Redaction:** Each language provides idiomatic scoped ambient propagation (`contextvars`, `AsyncLocalStorage`, `ThreadLocal`, immutable-frame `AsyncLocal`, `context.Context`) plus immutable bound views, and strictly redacts caller OIDC bearer tokens from string representations, JSON, and synthesized GCP audit headers.
4. **40-Package Tier-A Focus & Micro-Package Isolation:** Published Stage 2 packages total **40** (`5` `core` + `35` Tier-A stateful packages across `01`–`04` and `09`–`11`). Each micro-package depends only on its language's `core` package and the specific first-party Google Cloud client library it targets. Tier-B services (`05`–`08`, `12`, Tier-2) graduate directly from Stage 1 Go Gateways to Stage 3 native GCP with optional `sdks/*/core` helpers.

## Quick Verification Commands

```bash
# Python (uv)
cd sdks/python && uv sync && uv run pytest

# TypeScript (pnpm)
cd sdks/typescript && pnpm install --frozen-lockfile && pnpm run build && pnpm run typecheck && pnpm test

# Java 21 (Maven)
cd sdks/java && mvn -B test

# C# / .NET 8
cd sdks/dotnet && dotnet test CloudMigrationBridges.sln --configuration Release

# Go 1.24 (workspace + standalone pure-Go)
cd sdks/go && GOTOOLCHAIN=local go vet ./core/... && GOTOOLCHAIN=local go test -race -count=1 ./core/...
cd sdks/go/core && GOWORK=off GOTOOLCHAIN=local CGO_ENABLED=0 go test -count=1 ./...
```

See [`docs/architecture/02-three-stage-evolution-model.md`](../docs/architecture/02-three-stage-evolution-model.md) and [`docs/architecture/06-identity-and-audit-architecture.md`](../docs/architecture/06-identity-and-audit-architecture.md).
