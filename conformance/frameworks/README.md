# Polyglot ORM & Framework Conformance Suite (`F34`)

Layer 2 framework conformance suite that validates unmodified ORMs, message buses, serverless middleware, cloud abstraction drivers, and strict semantic fidelity guards (`BRIDGE_SEMANTIC_MODE=strict`) across **5 languages** (**Python**, **TypeScript**, **Java**, **.NET**, **Go**) against `mockgcp` and Stage 1 Go bridges.

See [`docs/architecture/08-platform-drift-and-production-resilience.md`](../../docs/architecture/08-platform-drift-and-production-resilience.md) (§5) and [`docs/plan/execution-and-oss-launch-plan.md`](../../docs/plan/execution-and-oss-launch-plan.md) (§3.4).

## Workspace Layout

| Path | Purpose |
|---|---|
| [`run_frameworks.py`](run_frameworks.py) | Orchestrates `mockgcp` + 6 Stage 1 Go bridges (`--mode auto\|memory\|emulator`), executes all 5 language suites in isolated build/venv directories, and writes a Markdown report |
| [`python/pyproject.toml`](python/pyproject.toml) | `pytest` suite (`pynamodb`, `boto3` `Table.batch_writer` & paginators, `kombu` SQS transport, `aws-lambda-powertools` Idempotency + `BatchProcessor`, strict DDB/SQS guards) |
| [`typescript/package.json`](typescript/package.json) | `electrodb`, `@aws-sdk/lib-dynamodb` (`if_not_exists`), `@aws-sdk/lib-storage` `Upload` (33 parts / quoted ETag), `@azure/cosmos` hierarchical PK + `FeedIterator`, strict Cosmos/S3 guards |
| [`java/pom.xml`](java/pom.xml) | JUnit 5 suite (`DynamoDbEnhancedClient` `@DynamoDbVersionAttribute`, `SqsClient`, `S3Client` multipart, `CosmosClient`, `ServiceBusClient`, strict `X-Bridge-Error-Origin` guards) |
| [`dotnet/Frameworks.csproj`](dotnet/Frameworks.csproj) | .NET 8 suite (`DynamoDBContext` `[DynamoDBVersion]`, `Microsoft.EntityFrameworkCore.Cosmos` discriminator & `_etag` concurrency, `ServiceBusClient`, `PageBlobClient` strict guard) |
| [`go/go.mod`](go/go.mod) | `go test` suite (`dynamodb/attributevalue` `BS`/`NS` sets + `expression`, `s3/manager` `Uploader`/`Downloader`, `gocloud.dev` `docstore`/`pubsub`/`blob`, strict DDB guards) |

## Usage

```bash
# Auto-detects memory vs emulator mode (uses memory when FIRESTORE/PUBSUB/STORAGE/SPANNER_EMULATOR_HOST are unset):
PYTHONDONTWRITEBYTECODE=1 python3 conformance/frameworks/run_frameworks.py \
  --report-out /tmp/frameworks-report.md

# Or via Makefile:
make test-frameworks

# Filter languages or force memory mode:
PYTHONDONTWRITEBYTECODE=1 python3 conformance/frameworks/run_frameworks.py \
  --mode memory \
  --languages python,go
```
