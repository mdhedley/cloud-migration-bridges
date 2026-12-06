# Python Stage 2 Compatibility SDKs (`sdks/python/`)

Python 3.11+ source-compatible wrapper libraries (`v0.5.0`, pre-release untagged) matching `boto3` / `botocore` and `azure-*` client interfaces, backed by official `google-cloud-*` gRPC SDKs with `.native` Stage 3 escape hatches and 4-layer audit attribution.

- **Workspace Manager:** `uv` (`pyproject.toml` + `uv.lock`)
- **Core Package:** `cloud-migration-bridges-core` (`cloud_migration_bridges.core` + flat alias `cloud_migration_bridges_core`)
- **Bridge Convention:** `cloud-migration-bridges-<slug>` (8 packages total: `core` + 7 Tier-A bridges, `py.typed`)
- **Scoped Audit Propagation:** `contextvars.ContextVar`-backed dual sync/async `with client.with_audit_actor(...)` / `async with client.with_audit_actor(...)` and immutable `client.for_audit_actor(...)`

## Architecture: Tier-A Bridges vs. Tier-B / Core Helpers

- **Tier-A Bridges (7 packages):** Stateful and semantic-heavy services ship full Stage 2 drop-in client wrappers (`DynamoDBBridgeClient`, `S3Client`, `SQSBridgeClient`, `SNSBridgeClient`, `BlobServiceClient`, `CosmosClient`, `TableServiceClient`, `ServiceBusClient`, `QueueClient`, `SecretsManagerClient`, `SSMClient`, `KMSClient`, `SecretClient`, `KeyClient`, `CertificateClient`, `ConfigurationClient`). Every wrapper exposes `.native` to drop directly into the underlying Google Cloud SDK client during Stage 3 graduation.
- **Tier-B Services (`cloud-migration-bridges-core`):** Stateless and pass-through services graduate directly from Stage 1 runtime gateways to Stage 3 native `google-cloud-*` SDKs using `Stage2SdkConfig` and `Stage2Envelope` from `cloud-migration-bridges-core` (preserving Terraform `stage2_sdk_config` binding, `.native`, and 4-layer audit headers).
- **Embedded WebAssembly Kernel:** `cloud-migration-bridges-core` embeds `bridge-kernel.wasm` loaded via `wasmtime>=51.0.0` for query/filter compilation and evaluation (`aws-dynamodb`, `aws-sqs-sns`, `azure-cosmos-nosql`, `azure-servicebus-queues`). On Linux, `wasmtime` requires a `glibc`-based distribution (not `musl` / Alpine without compatibility layers).

## Packages Catalog

| Package | Distribution Name | Python Import Namespace(s) | Target GCP SDK / Runtime |
|---|---|---|---|
| [core](./packages/core/README.md) | `cloud-migration-bridges-core` | `cloud_migration_bridges.core`, `cloud_migration_bridges_core` | `wasmtime` (embedded Wasm kernel) |
| [aws-dynamodb](./packages/aws-dynamodb/README.md) | `cloud-migration-bridges-aws-dynamodb` | `cloud_migration_bridges.aws.dynamodb` | `google-cloud-firestore` |
| [aws-s3-advanced](./packages/aws-s3-advanced/README.md) | `cloud-migration-bridges-aws-s3-advanced` | `cloud_migration_bridges.aws.s3` | `google-cloud-storage` |
| [aws-sqs-sns](./packages/aws-sqs-sns/README.md) | `cloud-migration-bridges-aws-sqs-sns` | `cloud_migration_bridges.aws.sqs_sns`, `cloud_migration_bridges.aws.sqs`, `cloud_migration_bridges.aws.sns` | `google-cloud-pubsub` |
| [azure-blob-storage](./packages/azure-blob-storage/README.md) | `cloud-migration-bridges-azure-blob-storage` | `cloud_migration_bridges.azure.blob` | `google-cloud-storage` |
| [azure-cosmos-nosql](./packages/azure-cosmos-nosql/README.md) | `cloud-migration-bridges-azure-cosmos-nosql` | `cloud_migration_bridges.azure.cosmos`, `cloud_migration_bridges.azure.tables` | `google-cloud-firestore` |
| [azure-servicebus-queues](./packages/azure-servicebus-queues/README.md) | `cloud-migration-bridges-azure-servicebus-queues` | `cloud_migration_bridges.azure.servicebus`, `cloud_migration_bridges.azure.storage_queue` | `google-cloud-pubsub` |
| [secrets-config-kms](./packages/secrets-config-kms/README.md) | `cloud-migration-bridges-secrets-config-kms` | `cloud_migration_bridges.secrets_kms`, `cloud_migration_bridges.aws.{kms,secretsmanager,ssm}`, `cloud_migration_bridges.azure.{keyvault,appconfiguration}` | `google-cloud-secret-manager`, `google-cloud-kms` |

## Consumer Installation

Because `cloud-migration-bridges-core` is not yet published on PyPI, consumers installing any Tier-A bridge package outside this `uv` workspace **must install `cloud-migration-bridges-core` alongside the bridge package**. (`v0.5.0` is currently an untagged pre-release; use `@main` or a local checkout now, and replace `@main` with `@v0.5.0` once tagged.)

### Local Checkout Path

```bash
# pip (editable install from repository root; core only for Tier-B, or core + bridge for Tier-A)
pip install -e ./sdks/python/packages/core
pip install -e ./sdks/python/packages/core -e ./sdks/python/packages/aws-dynamodb

# uv (inside a consumer project)
uv add --editable ./sdks/python/packages/core --editable ./sdks/python/packages/aws-dynamodb
```

### Git URL

```bash
# pip (replace @main with @v0.5.0 once tagged)
pip install \
  "cloud-migration-bridges-core @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/core" \
  "cloud-migration-bridges-aws-dynamodb @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/aws-dynamodb"

# uv (inside a consumer project)
uv add \
  "cloud-migration-bridges-core @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/core" \
  "cloud-migration-bridges-aws-dynamodb @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/aws-dynamodb"
```

## Contributor Build & Test

```bash
cd sdks/python
uv sync --frozen
uv run --frozen pytest -v
uv run --frozen pytest -q
```

- **Golden Vectors:** [`conformance/vectors/stage2-core.golden.json`](../../conformance/vectors/stage2-core.golden.json)
- **Architecture:** [`docs/architecture/02-three-stage-evolution-model.md`](../../docs/architecture/02-three-stage-evolution-model.md), [`docs/architecture/06-identity-and-audit-architecture.md`](../../docs/architecture/06-identity-and-audit-architecture.md)
