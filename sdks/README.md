# Stage 2 Source-Compatible Wrapper SDKs (`sdks/`)

This directory houses the **Stage 2 Source-Compatible Wrapper Libraries** across **5 supported languages** (`Python`, `TypeScript / Node.js`, `Java`, `C# / .NET`, and `Go`). They provide drop-in client interfaces (Python, TypeScript, .NET Cosmos) and idiomatic `BridgeClient` wrappers (Java, Go, .NET AWS/Blob/Secrets) that eliminate the Stage 1 sidecar proxy and offer typed Stage 3 escape hatches directly into first-party Google Cloud SDKs.

> **Release Status:** `v0.5.1` is publicly tagged for bridges, CLIs, Terraform modules, and `tools/bridge-compass/v0.5.1`. Public registry publication of Stage 2 SDK packages to PyPI, npm, Maven Central, NuGet.org, and `sdks/go/*` tags is scheduled for **`v0.6.0`** (see [Consumer Installation (Pre-Registry `0.5.x`)](#consumer-installation-pre-registry-05x) below and [`docs/playbooks/registry-publishing.md`](../docs/playbooks/registry-publishing.md)).

## Supported Languages & Workspaces

| Language | Workspace | Core Package | Bridge Naming Convention | Native Escape Hatch |
|---|---|---|---|---|
| **Python** (3.11+) | [`sdks/python/`](python/README.md) | `cloud-migration-bridges-core` (`cloud_migration_bridges.core` / `cloud_migration_bridges_core` alias) | `cloud-migration-bridges-<bridge>` | `client.native` |
| **TypeScript / Node.js** (20+) | [`sdks/typescript/`](typescript/README.md) | `@cloud-migration-bridges/core` | `@cloud-migration-bridges/<bridge>` | `client.native` |
| **Java** (21+) | [`sdks/java/`](java/README.md) | `io.github.mdhedley:core` (`io.github.mdhedley.cloudmigrationbridges.core`) | `io.github.mdhedley:<bridge>` | `client.nativeClient()` |
| **C# / .NET** (8.0+) | [`sdks/dotnet/`](dotnet/README.md) | `CloudMigrationBridges.Core` | `CloudMigrationBridges.<Cloud>.<Service>`, `CloudMigrationBridges.SecretsConfigKms` | `client.NativeClient` |
| **Go** (1.24+) | [`sdks/go/`](go/README.md) | `github.com/mdhedley/cloud-migration-bridges/sdks/go/core` | `.../sdks/go/<bridge>` | `client.Native()` (plus `.NativeFirestore()` / `.NativeKMS()`) |

## Shared Core Capabilities, Wasm Kernel & 40-Package Scope

1. **Zero Data Re-Migration from Stage 1:** Every Stage 2 `core` package implements byte-for-byte parity with Stage 1 `bridges/pkg/bridgecore` for `SchemaMode` (`BILINGUAL_NATIVE` default, `STRICT_ENVELOPE` opt-in), `Stage2SdkConfig` (`Stage2SDKConfig` in Go; Python also exports `Stage2SDKConfig` as an alias) + `Stage2Envelope`, 4-layer audit attribution, salted HMAC-SHA256 `keyHash`, `bridge.audit.v1` JSON records, and bidirectional trace normalization, all verified against [`conformance/vectors/stage2-core.golden.json`](../conformance/vectors/stage2-core.golden.json).
2. **Native GCP gRPC Transport + Embedded Go `1.24` Sans-I/O Wasm Kernel:** Each SDK speaks directly to official first-party Google Cloud gRPC SDKs. For the **4 Wasm-kernel-backed Tier-A query/filter bridges** (`aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, `azure-servicebus-queues`), all expression, PartiQL, Cosmos SQL, OData, JSON Patch, SNS Filter, and Service Bus SQL compilers/evaluators run from one canonical Go `1.24` engine (`bridges/pkg/querycore/`)—imported natively in Go (`0 µs` overhead) and embedded as `sdks/wasm/bridge-kernel.wasm` in `sdks/{python,typescript,java,dotnet}/core`:
   - **Python (`wasmtime`) & .NET (`Wasmtime`):** Require `glibc` Linux (`linux-musl` / Alpine is unsupported and raises `PlatformNotSupportedException` in .NET).
   - **TypeScript (`node:wasi` + `WebAssembly`) & Java (`wasmtime-java` + pure-JVM `ChicoryAotKernelEngine` fallback):** Run on both `glibc` Linux and Alpine `linux-musl`.
3. **Scoped Audit Actor Propagation & Secret Redaction:** Each language provides idiomatic scoped ambient propagation (`contextvars`, `AsyncLocalStorage`, `ThreadLocal`, immutable-frame `AsyncLocal`, `context.Context`) plus immutable bound views, and strictly redacts caller OIDC bearer tokens from string representations, JSON, and synthesized GCP audit headers.
4. **Tier-A Bridges (40 Packages) vs. Tier-B / Tier-2 Graduation via `core`:** Stage 2 totals **40 packages** (`5` `core` + `35` Tier-A bridge packages) covering the **7 stateful Tier-A bridges** across all 5 languages—the 4 Wasm-kernel-backed query/filter bridges (`aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, `azure-servicebus-queues`) plus 3 native-parity streaming/crypto bridges (`azure-blob-storage`, `aws-s3-advanced`, `secrets-config-kms`). Each micro-package depends only on its language's `core` package and the specific Google Cloud client library it wraps. **Tier-B / stateless services** (EventBridge, Event Grid, Kinesis, Event Hubs, Serverless Runtime Shims) and **Tier-2 services** (GenAI Bedrock/Azure OpenAI, Step Functions/Workflows, Cognito/Entra identity) graduate directly from Stage 1 Go Gateways to Stage 3 native GCP SDKs using the language `core` package (`Stage2SdkConfig`/`Stage2SDKConfig`, `Stage2Envelope`, scoped audit actor propagation, `.native` / `.nativeClient()` / `.NativeClient` / `.Native()`) or native GCP SDKs directly.

## Per-Language Stage 2 Maturity & Implemented Operation Coverage

> **Important Distinction (`Tier-A` Parity vs. Per-Language Client Surface):** **Tier-A** means all 5 languages share the canonical Go `1.24` Wasm query/filter kernel or 6-way golden-vector codec/checksum/crypto parity and audit/escape-hatch infrastructure. It does **not** mean every language wrapper currently exposes identical high-level client methods. Machine-readable per-language `stage2Maturity`, `stage2ImplementedOperations`, and `stage2MissingOperations` are recorded in [`manifests/*.manifest.json`](../manifests/schema.json) (and surfaced in [`docs/portal/data.json`](../docs/portal/data.json)). Partial packages are marked **Preview** (and packed with `-preview.1` prerelease versions in `.NET`); use the typed `.native` escape hatch or the Stage 1 Go sidecar for uncovered operations.

| Tier-A Bridge | Python | TypeScript | Java | C# / .NET | Go |
|---|---|---|---|---|---|
| **`aws-dynamodb`** | **GA** — `PutItem`, `GetItem`, `DeleteItem`, `UpdateItem`, `Query`, `Scan`, `ExecuteStatement`, `TransactWriteItems` | **GA** — `PutItem`, `GetItem`, `DeleteItem`, `UpdateItem`, `Query`, `Scan`, `ExecuteStatement`, `TransactWriteItems` | **Preview** — `PutItem`, `GetItem`, `DeleteItem`, `QueryItems`, `ExecutePartiQL`, `TransactWritePuts` *(missing `UpdateItem`, `Scan`)* | **Preview** (`-preview.1`) — `PutItemAsync`, `GetItemAsync`, `DeleteItemAsync`, `ScanAsync`, `ExecutePartiQLAsync`, `TransactWritePutsAsync` *(missing `Query`, `UpdateItem`)* | **Preview** — `PutItem`, `GetItem`, `DeleteItem`, `TransactWritePuts` *(missing `Query`, `Scan`, `UpdateItem`, `ExecuteStatement`)* |
| **`azure-cosmos-nosql`** | **GA** — Full Cosmos CRUD, SQL, JSON Patch, Batch + Table API | **GA** — Full Cosmos CRUD, SQL, JSON Patch, Batch + Table API | **GA** — Full Cosmos CRUD, SQL, JSON Patch, Batch + Table API | **GA** — Drop-in `GcpCosmosClient : CosmosClient`, CRUD, SQL, Patch, Batch + Table API | **GA** — Full Cosmos CRUD, SQL, Patch, Batch + Table CRUD *(missing Table `QueryEntities`)* |
| **`aws-sqs-sns`** | **GA** — Full SQS + SNS (`CreateTopic`, `Subscribe`, `Publish`, `PublishBatch`, `ListTopics`) | **GA** — Core SQS + SNS `Publish` & filter compiler | **GA** — Core SQS + SNS `Publish` & filter compiler | **GA** — Core SQS + SNS `PublishAsync` & filter compiler | **GA** — Core SQS + SNS `Publish` & filter compiler |
| **`azure-servicebus-queues`** | **GA** — Full Service Bus + Storage Queue + rule evaluation | **GA** — Full Service Bus + Storage Queue + rule evaluation | **GA** — Full Service Bus + Storage Queue + rule evaluation | **GA** — Full Service Bus + Storage Queue + rule evaluation | **GA** — Full Service Bus + Storage Queue + rule evaluation |
| **`azure-blob-storage`** | **GA** — Full Blob/Container/Block/Page/Lease operations | **GA** — Full Blob/Container/Block/Page/Tier/Lease operations (incl. `DeleteBlob`, `SetAccessTier`) | **GA** — `ListContainers`, `ListBlobs`, `UploadBlockBlob`, `DownloadBlob`, `DeleteBlob`, `StageBlock`, `CommitBlockList`, `UploadPages`, `SetStandardBlobTier`, `AcquireLease` | **GA** — `ListContainers`, `ListBlobs`, `UploadBlockBlob`, `DownloadBlob`, `DeleteBlob`, `StageBlock`, `CommitBlockList`, `UploadPages`, `SetStandardBlobTier`, `AcquireLease` | **GA** — `ListContainers`, `ListBlobs`, `UploadBlockBlob`, `DownloadBlob`, `DeleteBlob`, `StageBlock`, `CommitBlockList`, `UploadPages`, `SetStandardBlobTier`, `ComposeTree`, `LeaseHandle` |
| **`aws-s3-advanced`** | **GA** — `PutObject`, `GetObject`, `DeleteObject(s)`, `ListObjectsV2`, `GetBucketTagging`, MPU + codecs | **GA** — `PutObject`, `GetObject`, `DeleteObject(s)`, `ListObjectsV2`, `GetBucketTagging`, MPU + codecs | **GA** — `PutObject`, `GetObject`, `DeleteObject(s)`, `ListObjectsV2`, `GetBucketTagging`, MPU, `ValidateMultipartParts` + codecs | **GA** — `PutObject`, `GetObject`, `DeleteObject(s)`, `ListObjectsV2`, `GetBucketTagging`, MPU, `ValidateMultipartParts` + `S3BridgeChecksums` | **GA** — `PutObject`, `GetObject`, `DeleteObject(s)`, `ListObjectsV2`, `GetBucketTagging`, MPU, `ValidateMultipartParts` + checksum/`aws-chunked` codecs |
| **`secrets-config-kms`** | **GA** — AWS Secrets Manager, SSM, KMS + Azure Key Vault & App Configuration | **Preview** — SecretsManager `Get`/`Put`, SSM `GetParameter`, KMS `Encrypt`/`Decrypt`/`GenerateDataKey`, App Configuration *(missing Key Vault)* | **Preview** — `GetSecretValue`, `PutSecretValue`, `KmsEncrypt`, `KmsDecrypt` + crypto/cache | **Preview** (`-preview.1`) — `GetSecretValue` + `SecretsKmsCrypto` & `PrincipalCache` only *(missing writes, KMS `Encrypt`/`Decrypt`, SSM, Key Vault, App Config)* | **Preview** — `GetSecretValue`, `KMSEncrypt`, `KMSDecrypt` + crypto/cache *(missing `PutSecretValue`, SSM, Key Vault, App Config)* |

## Consumer Installation (Pre-Registry `0.5.x`)

Before **`v0.6.0`** registry publication, use the local checkout or Git installation flow for your language (or see [Package & Module Registry Publishing](../docs/playbooks/registry-publishing.md) for maintainer `v0.6.0` publishing):

- **Python** — See [`python/README.md#consumer-installation`](python/README.md#consumer-installation). Because `cloud-migration-bridges-core` is not yet on PyPI, co-install `core` alongside any bridge via editable local checkout (`pip install -e ./sdks/python/packages/core -e ./sdks/python/packages/<bridge>` or `uv add --editable ...`) or Git URL (`@main#subdirectory=...`, swapping `@main` for `@v0.5.0` once tagged).
- **TypeScript / Node.js** — See [`typescript/README.md#consumer-installation`](typescript/README.md#consumer-installation). Bare `npm install` on an unbuilt checkout fails because `dist/` is gitignored and bridges reference `"@cloud-migration-bridges/core": "workspace:*"`. Build `sdks/typescript/` first (`pnpm install --frozen-lockfile && pnpm run build`), then consume via a `pnpm` workspace, `pnpm pack` local `.tgz` tarballs (`pnpm.overrides` for `pnpm add`, or `npm install` directly), or local `file:` paths with `overrides`.
- **Java** — See [`java/README.md#installing-in-consumer-applications`](java/README.md#installing-in-consumer-applications). Install modules to `~/.m2` via `cd sdks/java && mvn -B -DskipTests install` and depend on `io.github.mdhedley:<module>:0.5.0`, or use JitPack (`com.github.mdhedley.cloud-migration-bridges:<module>:main-SNAPSHOT`; note there is no repository-root `jitpack.yml` yet because `pom.xml` lives under `sdks/java/`).
- **C# / .NET** — See [`dotnet/README.md#installing-in-consumer-applications`](dotnet/README.md#installing-in-consumer-applications). Add a `<ProjectReference>` to a local checkout (`dotnet add ... reference ...`) or pack a local NuGet feed (`dotnet pack CloudMigrationBridges.sln --configuration Release --output ./nupkgs` and install with `--source ./sdks/dotnet/nupkgs`).
- **Go** — See [`go/README.md#consumer-installation--gowork--tag-release-plan`](go/README.md#consumer-installation--gowork--tag-release-plan). Downstream `go get` ignores relative `replace` directives inside dependency `go.mod` files, so pre-tag consumers use either **Option A (`go.work`)** (`go work init . .../sdks/go/core [.../bridges/pkg/querycore] .../sdks/go/<bridge>`, running `go build`/`go test` without `go mod tidy`) or **Option B (consumer `go.mod` `replace` + `require v0.0.0`)**.
  - **Module-prefixed `v0.5.0` tag release plan:** (1) tag leaf modules `bridges/pkg/querycore/v0.5.0` and `sdks/go/core/v0.5.0` first; (2) update the 7 bridge `go.mod` files to `require v0.5.0` and drop relative `replace` directives; (3) publish `sdks/go/<pkg>/v0.5.0` tags so consumers can run `go get` directly.

## Quick Verification Commands

```bash
# Python (uv)
cd sdks/python && uv sync --frozen && uv run --frozen pytest -q

# TypeScript (pnpm)
cd sdks/typescript && pnpm install --frozen-lockfile && pnpm run build && pnpm run typecheck && pnpm -r --workspace-concurrency=1 run test

# Java 21 (Maven)
cd sdks/java && mvn -B clean test

# C# / .NET 8
cd sdks/dotnet && dotnet test CloudMigrationBridges.sln --configuration Release

# Go 1.24 (all 8 SDK modules in workspace mode + standalone pure-Go core check)
cd sdks/go && GOTOOLCHAIN=local go vet ./core/... ./awsdynamodb/... ./awssqssns/... ./azblob/... ./azcosmos/... ./azservicebus/... ./s3adv/... ./secretskms/... && GOTOOLCHAIN=local go test -race -count=1 ./core/... ./awsdynamodb/... ./awssqssns/... ./azblob/... ./azcosmos/... ./azservicebus/... ./s3adv/... ./secretskms/...
cd sdks/go/core && GOWORK=off GOTOOLCHAIN=local CGO_ENABLED=0 go test -count=1 ./...
```

For per-module `go doc` and standalone `GOWORK=off` Go checks, see [`go/README.md#build-godoc--test-verification`](go/README.md#build-godoc--test-verification).

## References

- [`docs/architecture/02-three-stage-evolution-model.md`](../docs/architecture/02-three-stage-evolution-model.md)
- [`docs/architecture/06-identity-and-audit-architecture.md`](../docs/architecture/06-identity-and-audit-architecture.md)
- [`conformance/vectors/stage2-core.golden.json`](../conformance/vectors/stage2-core.golden.json)
