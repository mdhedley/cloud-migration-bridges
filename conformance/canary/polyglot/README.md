# Polyglot `@latest` SDK Wire-Tap Canary (`F32`)

Zero-cloud-cost (`$0.00`) wire-protocol drift canary that routes unmodified official AWS and Azure SDKs across **5 languages** (**Python**, **TypeScript**, **Java**, **.NET**, **Go**) through an in-process HTTP + AMQP 1.0 wire-tap proxy into local `mockgcp` and Stage 1 Go bridge binaries (`BRIDGE_STORE_DRIVER=memory`, `AUTH_MODE=WORKLOAD_PASSTHROUGH`, `AUTO_PROVISION_DEV=true`).

See [`docs/architecture/08-platform-drift-and-production-resilience.md`](../../../docs/architecture/08-platform-drift-and-production-resilience.md) (§3) and [`docs/plan/execution-and-oss-launch-plan.md`](../../../docs/plan/execution-and-oss-launch-plan.md) (§3.2).

## Workspace Layout

| Path | Purpose |
|---|---|
| [`run_canary.py`](run_canary.py) | Orchestrates `mockgcp` + 7 Stage 1 bridges, 7 HTTP reverse proxies + 1 TCP AMQP wire-tap, sanitizer, invariant checks, and pinned/unpinned execution |
| [`test_wire_tap.py`](test_wire_tap.py) | Unit tests for HTTP/chunked proxy capture, AMQP frame inspection, secret/signature sanitization, and wire-drift assertions |
| [`python/pyproject.toml`](python/pyproject.toml) | Python runner (`boto3`, `azure-cosmos`, `azure-servicebus`, `azure-storage-blob`) |
| [`typescript/package.json`](typescript/package.json) | TypeScript runner (`@aws-sdk/client-*`, `@azure/cosmos`, `@azure/service-bus`, `@azure/storage-blob`) |
| [`java/pom.xml`](java/pom.xml) | Java 21 runner (`software.amazon.awssdk:*`, `com.azure:*`) |
| [`dotnet/Canary.csproj`](dotnet/Canary.csproj) | .NET 8 runner (`AWSSDK.*`, `Microsoft.Azure.Cosmos`, `Azure.Messaging.ServiceBus`, `Azure.Storage.Blobs`) |
| [`go/go.mod`](go/go.mod) | Go runner (`aws-sdk-go-v2`, `azure-sdk-for-go`) |
| [`.github/workflows/weekly-polyglot-sdk-canary.yml`](../../../.github/workflows/weekly-polyglot-sdk-canary.yml) | Weekly Saturday `02:30 UTC` `--unpinned` `@latest` workflow with deduplicated `sdk-wire-drift` GitHub Issue creation |

## 12-Operation Matrix Per Language

1. **DynamoDB `PutItem`** (`ddb_put_item`)
2. **DynamoDB `GetItem`** (`ddb_get_item`)
3. **DynamoDB Conditional `PutItem`** asserting `ConditionalCheckFailedException` (`ddb_conditional_fail`)
4. **SQS `SendMessage`** (`sqs_send`)
5. **SQS `ReceiveMessage` + `DeleteMessage`** (`sqs_receive_delete`)
6. **S3 `PutObject` (buffered + streaming/checksum) + `GetObject`** (`s3_put_get`)
7. **Secrets Manager `CreateSecret` + `GetSecretValue`** (`secrets_create_get`)
8. **KMS `CreateKey` + `Encrypt` + `Decrypt`** (`kms_encrypt_decrypt`)
9. **Azure Cosmos DB (Gateway) `CreateDatabaseIfNotExists` + `CreateContainerIfNotExists` + `UpsertItem` + `QueryItems`** (`cosmos_crud_query`)
10. **Azure Service Bus (AMQP 1.0 TCP) `Send` + `Receive` + `Complete`** (`servicebus_amqp`)
11. **Azure Blob Storage `CreateContainer` + `Upload` + `Download`** (`blob_upload_download`)
12. **Azure Error Round-Trip (`404`/`409`/`412`)** (`azure_error_roundtrip`)

## Usage

```bash
# Run wire-tap proxy unit tests:
python3 -m unittest conformance/canary/polyglot/test_wire_tap.py

# Run pinned workspace canary across all 5 languages (used by `make test-sdk-canary`):
python3 conformance/canary/polyglot/run_canary.py \
  --report-out /tmp/sdk-canary-report.md \
  --wire-dump-out /tmp/sdk-wire-dump.json

# Run unpinned @latest canary in an isolated temp sandbox (used by weekly CI):
python3 conformance/canary/polyglot/run_canary.py \
  --unpinned \
  --report-out /tmp/sdk-canary-report.md \
  --wire-dump-out /tmp/sdk-wire-dump.json
```
