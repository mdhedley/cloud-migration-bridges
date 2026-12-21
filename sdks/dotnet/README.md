# C# / .NET Stage 2 Compatibility SDKs (`sdks/dotnet/`)

.NET 8.0+ Stage 2 wrapper libraries backed by official `Google.Cloud.*` gRPC SDKs with `.NativeClient` escape hatches, 4-layer audit attribution, and an embedded `Wasmtime` query/filter kernel.

- **Solution:** `CloudMigrationBridges.sln` (classic Format 12.00 `.sln`, `net8.0`, nullable enabled, warnings as errors, version `0.5.0`)
- **Core Package:** [`CloudMigrationBridges.Core`](src/CloudMigrationBridges.Core/README.md) (`Wasmtime 50.0.1` WASI reactor host embedding `bridge-kernel.wasm`, `BatchCodec`, `SchemaMode`, 4-layer audit attribution, `Stage2SdkConfig`, `Stage2Envelope<TNative>`, and `BridgeClient<TNative>`)
- **Bridge Convention:** `CloudMigrationBridges.<Cloud>.<Service>` (8 packages total: `Core` + 7 Tier-A stateful bridges)
- **Interface Compatibility Model:**
  - [`GcpCosmosClient`](src/CloudMigrationBridges.Azure.Cosmos/README.md) directly subclasses `Microsoft.Azure.Cosmos.CosmosClient` (drop-in replacement for Cosmos DB containers, queries, patches, and transactional batches), alongside `CosmosBridgeClient` (`BridgeClient<FirestoreDb>`).
  - [`ServiceBusClient`](src/CloudMigrationBridges.Azure.ServiceBus/README.md) and `QueueClient` mirror Azure Service Bus and Azure Storage Queue naming over `Google.Cloud.PubSub.V1`.
  - AWS bridge clients (`DynamoDbBridgeClient`, `SqsBridgeClient`, `SnsBridgeClient`, `S3BridgeClient`) and `BlobServiceBridgeClient` / `SecretsKmsBridgeClient` inherit `BridgeClient<TNative>` over `Google.Cloud.*` clients with idiomatic sync/async methods rather than implementing `AWSSDK.*` `IAmazon*` interfaces.
- **Scoped Audit Propagation:** Immutable-frame `AsyncLocal<T>` via `using var scope = client.WithAuditActor(actor)`, sync/async callback overloads (`WithAuditActor` / `WithAuditActorAsync`), and immutable `client.ForAuditActor(actor)` views.

## Installing in Consumer Applications

All 8 packages are versioned `0.5.0` and ready for local packing pending NuGet.org publication. Until NuGet.org publication is enabled, consume them either directly from a Git checkout or via a local `dotnet pack` NuGet feed.

### Option 1: Git Checkout + Project Reference

```bash
git clone https://github.com/mdhedley/cloud-migration-bridges.git
dotnet add path/to/YourApp.csproj reference \
  path/to/cloud-migration-bridges/sdks/dotnet/src/CloudMigrationBridges.Aws.DynamoDb/CloudMigrationBridges.Aws.DynamoDb.csproj
```

### Option 2: Local NuGet Feed (`dotnet pack`)

Pack all 8 `.nupkg` archives into a local feed directory (test projects have `<IsPackable>false</IsPackable>` and are skipped):

```bash
cd sdks/dotnet
dotnet pack CloudMigrationBridges.sln --configuration Release --output ./nupkgs
```

Then add the package from the local feed:

```bash
dotnet add path/to/YourApp.csproj package CloudMigrationBridges.Aws.DynamoDb --version 0.5.0 --source ./sdks/dotnet/nupkgs
```

Or register the local feed in your consumer repository's `nuget.config`:

```xml
<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <add key="cloud-migration-bridges-local" value="./sdks/dotnet/nupkgs" />
  </packageSources>
</configuration>
```

> **Note:** Clean up `./sdks/dotnet/nupkgs` before committing if you pack inside your checkout.

## Package Catalog (8 Packages)

> **API Coverage & Preview Packages:** While all 7 Tier-A bridges share golden-vector parity for codecs, checksums, and Wasm query/filter compilation, client operation coverage varies by package. Partial wrappers are published with prerelease `-preview.1` NuGet versions (`[Preview]`): `CloudMigrationBridges.Aws.S3Advanced` currently exposes only `ValidateMultipartParts` + checksum/`aws-chunked` helpers, `CloudMigrationBridges.SecretsConfigKms` exposes only `GetSecretValue` + crypto/cache helpers, `CloudMigrationBridges.Azure.BlobStorage` exposes `UploadBlockBlob` + lease/checksum helpers, and `CloudMigrationBridges.Aws.DynamoDb` lacks `Query` and `UpdateItem`. Use `.NativeClient` (or the Stage 1 Go sidecar) for uncovered operations. See [`sdks/README.md#per-language-stage-2-maturity--implemented-operation-coverage`](../README.md#per-language-stage-2-maturity--implemented-operation-coverage).

| Package ID | Maturity | Implemented Client Operations & Entrypoints | GCP Backend / Runtime | Spec |
|---|---|---|---|---|
| [`CloudMigrationBridges.Core`](src/CloudMigrationBridges.Core/README.md) | **GA** (`0.5.0`) | `BridgeClient<TNative>`, `Stage2SdkConfig`, `Stage2Envelope<TNative>`, `SchemaMode`, `AuditActor`, `BridgeQueryKernel` | `Wasmtime` + `bridge-kernel.wasm` | [Three-Stage Model](../../docs/architecture/02-three-stage-evolution-model.md) |
| [`CloudMigrationBridges.Aws.DynamoDb`](src/CloudMigrationBridges.Aws.DynamoDb/README.md) | **Preview** (`0.5.0-preview.1`) | `PutItemAsync`, `GetItemAsync`, `DeleteItemAsync`, `ScanAsync`, `ExecutePartiQLAsync`, `TransactWritePutsAsync`, Wasm expression helpers *(missing `Query`, `UpdateItem`, `Batch*`)* | `Google.Cloud.Firestore` | [AWS DynamoDB](../../docs/specs/tier-1/01-aws-dynamodb.md) |
| [`CloudMigrationBridges.Azure.Cosmos`](src/CloudMigrationBridges.Azure.Cosmos/README.md) | **GA** (`0.5.0`) | `GcpCosmosClient : CosmosClient`, `CosmosBridgeClient`, full CRUD/SQL/JSON Patch/Batch + `AzureTableProxy` | `Google.Cloud.Firestore` + `Microsoft.Azure.Cosmos` | [Azure Cosmos DB](../../docs/specs/tier-1/02-azure-cosmos-nosql.md) |
| [`CloudMigrationBridges.Aws.SqsSns`](src/CloudMigrationBridges.Aws.SqsSns/README.md) | **GA** (`0.5.0`) | `SqsBridgeClient` (`GetQueueUrl`, `SendMessage*`, `ReceiveMessage`, `DeleteMessage`, `ChangeMessageVisibility`, `PurgeQueue`), `SnsBridgeClient` (`PublishAsync`), `SnsFilterPolicy` | `Google.Cloud.PubSub.V1` | [AWS SQS & SNS](../../docs/specs/tier-1/03-aws-sqs-sns.md) |
| [`CloudMigrationBridges.Azure.ServiceBus`](src/CloudMigrationBridges.Azure.ServiceBus/README.md) | **GA** (`0.5.0`) | `ServiceBusClient`, `ServiceBusSender`, `ServiceBusReceiver`, `QueueClient`, `ServiceBusRuleEvaluator` | `Google.Cloud.PubSub.V1` | [Azure Service Bus & Queues](../../docs/specs/tier-1/04-azure-servicebus-queues.md) |
| [`CloudMigrationBridges.Azure.BlobStorage`](src/CloudMigrationBridges.Azure.BlobStorage/README.md) | **Preview** (`0.5.0-preview.1`) | `UploadBlockBlob`, `ValidatePageRange`, `StageBlockKey`, `BlobLeaseHandle`, `BlobBridgeChecksums` *(missing `DownloadBlob`, `ListBlobs`, `DeleteBlob`, `CommitBlockList`)* | `Google.Cloud.Storage.V1` | [Azure Blob Storage](../../docs/specs/tier-1/09-azure-blob-storage.md) |
| [`CloudMigrationBridges.Aws.S3Advanced`](src/CloudMigrationBridges.Aws.S3Advanced/README.md) | **Preview** (`0.5.0-preview.1`) | `ValidateMultipartParts`, `S3BridgeChecksums` (CRC32 / CRC32C / CRC64-NVME, `aws-chunked`) *(no S3 object I/O methods wrapped yet)* | `Google.Cloud.Storage.V1` | [AWS S3 Advanced](../../docs/specs/tier-1/10-aws-s3-advanced.md) |
| [`CloudMigrationBridges.SecretsConfigKms`](src/CloudMigrationBridges.SecretsConfigKms/README.md) | **Preview** (`0.5.0-preview.1`) | `GetSecretValue`, `SecretsKmsCrypto` (`GKMS` envelope & JCS AAD), `PrincipalCache<T>` *(missing `PutSecretValue`, KMS `Encrypt`/`Decrypt`, SSM, Key Vault, App Config)* | `Google.Cloud.SecretManager.V1` + `Google.Cloud.Kms.V1` | [Secrets, Config & KMS](../../docs/specs/tier-1/11-secrets-config-kms.md) |

## Tier-A Bridges vs. Tier-B / Core Graduation

- **Tier-A Stateful Services (7 Bridge Packages):** DynamoDB, Cosmos DB / Table API, SQS/SNS, Azure Service Bus / Queue Storage, Azure Blob Storage, AWS S3 Advanced, and Secrets/Config/KMS each have a dedicated `CloudMigrationBridges.*` package in `sdks/dotnet/src/`.
- **Tier-B & Tier-2 Services (`CloudMigrationBridges.Core` Only):** Event/streaming/compute services (`aws-eventbridge`, `azure-eventgrid`, `aws-kinesis`, `azure-eventhubs`, `serverless-runtime-shims`) and Tier-2 services (`genai-bedrock-aoai`, `workflows-stepfunctions`, `identity-cognito-entra`) graduate directly from Stage 1 Go gateways to native `Google.Cloud.*` SDKs. Applications can optionally wrap their native `Google.Cloud.*` client with `CloudMigrationBridges.Core` (`Stage2SdkConfig.FromEnv()` / `FromJsonFile()`, `Stage2Envelope<TNative>`, and `WithAuditActor(...)`) to retain 4-layer audit attribution and schema-mode configuration (see [GenAI Bedrock/AOAI spec](../../docs/specs/tier-2/01-genai-bedrock-aoai.md)).

## Wasm Query Kernel Host & Alpine `linux-musl` Compatibility

`CloudMigrationBridges.Core` embeds `bridge-kernel.wasm` (`CloudMigrationBridges.Core.bridge-kernel.wasm`, with `BRIDGE_KERNEL_WASM_PATH` and in-repo `sdks/wasm/bridge-kernel.wasm` fallbacks) and runs it inside a bounded `KernelPool` (`min(ProcessorCount, 8)` WASI reactor instances initialized once via `_initialize()` with `GOGC=500` and `GOMEMLIMIT=64MiB`) over a 1-crossing 64 KiB scratch buffer + `BatchCodec` binary framing protocol.

- **Cranelift `.cwasm` Cache:** Precompiled AOT modules are cached at `${BRIDGE_WASM_CACHE_DIR:-$TMPDIR}/cloud-bridges-kernel-<sha256>-<arch>.cwasm` (with graceful fallback if the directory is not writable).
- **Residual Scan Ceiling:** `BRIDGE_MAX_RESIDUAL_SCAN_DOCS` defaults to `10000` (`"0"` disables the limit); exceeding the ceiling throws a `BridgeQueryException` (`400`, `errorOrigin: "bridge-semantic-strict"`).
- **Alpine `linux-musl` Incompatibility (`glibc` Required):** The `Wasmtime` `50.0.1` NuGet package ships native `libwasmtime` assets only for `linux-x64`, `linux-arm64`, `osx-x64`, `osx-arm64`, `win-x64`, and `win-arm64` — **it does not include `linux-musl-x64` or `linux-musl-arm64` RIDs**. Running on Alpine Linux (`linux-musl`) is unsupported and raises an actionable `PlatformNotSupportedException` explaining the `glibc` requirement. Use a `glibc`-based container image (such as Debian, Ubuntu, or `mcr.microsoft.com/dotnet/aspnet:8.0`) in production.

## Build, Test & Pack

```bash
cd sdks/dotnet
dotnet build CloudMigrationBridges.sln --configuration Release --nologo
dotnet test CloudMigrationBridges.sln --configuration Release --nologo --no-build
dotnet pack CloudMigrationBridges.sln --configuration Release --nologo --no-build -o ./nupkgs
```

- **Golden Vectors:** [`conformance/vectors/stage2-core.golden.json`](../../conformance/vectors/stage2-core.golden.json)
- **Architecture:** [`docs/architecture/02-three-stage-evolution-model.md`](../../docs/architecture/02-three-stage-evolution-model.md), [`docs/architecture/06-identity-and-audit-architecture.md`](../../docs/architecture/06-identity-and-audit-architecture.md)
