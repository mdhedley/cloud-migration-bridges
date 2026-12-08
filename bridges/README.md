# Stage 1 Go Wire-Protocol Bridges (`bridges/`)

This workspace houses all **15 Stage 1 Zero-Code Wire-Protocol Bridge** binaries (12 Tier-1 + 3 Tier-2 + `bridge-asl-transpiler`) written in **Go 1.24** (Distroless static nonroot multi-arch container images `<30 MiB`), plus the shared `bridgecore` runtime and `querycore` Sans-I/O Wasm kernel.

## Container Images (`ghcr.io`)

Published multi-arch (`linux/amd64`, `linux/arm64`) runtime bridge images are hosted on GitHub Container Registry:

```text
ghcr.io/mdhedley/cloud-migration-bridges/<bridge>:v0.5.1
```

`bridge-asl-transpiler` is distributed as a standalone cross-platform CLI binary attached to GitHub Releases.

## Workspace Layout

`bridges/go.work` unifies the three Go 1.24 modules in this directory (`.`, `./pkg/bridgecore`, and `./pkg/querycore`):

```text
bridges/
├── go.work                     # Go workspace: ., ./pkg/bridgecore, ./pkg/querycore
├── Dockerfile.bridge           # Static CGO_ENABLED=0 distroless nonroot multi-arch OCI build
├── pkg/
│   ├── bridgecore/             # Shared protocol demux (AWS JSON/CBOR/XML, Azure REST, AMQP 1.0),
│   │                           # 3-Mode Identity & 4-Layer Audit Engine (STS Broker, SigV4/JWKS, WIF),
│   │                           # Control-Plane Guard (AUTO_PROVISION_DEV), Semantics, Observe, OTel
│   └── querycore/              # Pure Go 1.24 Sans-I/O query/filter engine (ddbcore, cosmoscore,
│                               # snscore, sbcore, batchcodec, abi) compiled to sdks/wasm/bridge-kernel.wasm
├── internal/
│   ├── bridgeboot/             # Uniform server bootstrap, CLI flags, loopback HTTPS TLS, shutdown drain & faults
│   └── ...                     # Per-bridge translation handlers + nosqlstore (Firestore/Spanner/Bigtable)
└── cmd/
    ├── aws-dynamodb/           # Spec: docs/specs/tier-1/01-aws-dynamodb.md
    ├── azure-cosmos-nosql/     # Spec: docs/specs/tier-1/02-azure-cosmos-nosql.md (native HTTPS + emulator.pem)
    ├── aws-sqs-sns/            # Spec: docs/specs/tier-1/03-aws-sqs-sns.md
    ├── azure-servicebus-queues/# Spec: docs/specs/tier-1/04-azure-servicebus-queues.md
    ├── aws-eventbridge/        # Spec: docs/specs/tier-1/05-aws-eventbridge.md
    ├── azure-eventgrid/        # Spec: docs/specs/tier-1/06-azure-eventgrid.md
    ├── aws-kinesis/            # Spec: docs/specs/tier-1/07-aws-kinesis.md
    ├── azure-eventhubs/        # Spec: docs/specs/tier-1/08-azure-eventhubs.md
    ├── azure-blob-storage/     # Spec: docs/specs/tier-1/09-azure-blob-storage.md
    ├── aws-s3-advanced/        # Spec: docs/specs/tier-1/10-aws-s3-advanced.md
    ├── secrets-config-kms/     # Spec: docs/specs/tier-1/11-secrets-config-kms.md
    ├── serverless-runtime-shims/# Spec: docs/specs/tier-1/12-serverless-runtime-shims.md
    ├── genai-bedrock-aoai/     # Spec: docs/specs/tier-2/01-genai-bedrock-aoai.md (Bedrock / Azure OpenAI -> Vertex AI)
    ├── workflows-stepfunctions/# Spec: docs/specs/tier-2/02-workflows-stepfunctions.md
    ├── bridge-asl-transpiler/  # Offline ASL -> Cloud Workflows YAML transpiler CLI
    └── identity-cognito-entra/ # Spec: docs/specs/tier-2/03-identity-cognito-entra.md
```

## Runtime Bridge Port Map

| Default Port | Bridge Binary | GCP Target | Spec |
|---|---|---|---|
| `8080` | `serverless-runtime-shims` | Cloud Run (`:9001` Lambda Runtime API) | [`12-serverless-runtime-shims.md`](../docs/specs/tier-1/12-serverless-runtime-shims.md) |
| `8081` | `aws-dynamodb` | Firestore / Spanner / Bigtable | [`01-aws-dynamodb.md`](../docs/specs/tier-1/01-aws-dynamodb.md) |
| `8082` | `azure-cosmos-nosql` | Firestore / Spanner / Bigtable | [`02-azure-cosmos-nosql.md`](../docs/specs/tier-1/02-azure-cosmos-nosql.md) |
| `8083` | `aws-sqs-sns` | Pub/Sub | [`03-aws-sqs-sns.md`](../docs/specs/tier-1/03-aws-sqs-sns.md) |
| `8084` | `azure-servicebus-queues` | Pub/Sub | [`04-azure-servicebus-queues.md`](../docs/specs/tier-1/04-azure-servicebus-queues.md) |
| `8085` | `aws-eventbridge` | Eventarc / Pub/Sub | [`05-aws-eventbridge.md`](../docs/specs/tier-1/05-aws-eventbridge.md) |
| `8086` | `azure-eventgrid` | Eventarc / Pub/Sub | [`06-azure-eventgrid.md`](../docs/specs/tier-1/06-azure-eventgrid.md) |
| `8087` | `aws-kinesis` | Pub/Sub | [`07-aws-kinesis.md`](../docs/specs/tier-1/07-aws-kinesis.md) |
| `8088` | `azure-eventhubs` | Pub/Sub | [`08-azure-eventhubs.md`](../docs/specs/tier-1/08-azure-eventhubs.md) |
| `8089` | `azure-blob-storage` | Cloud Storage (GCS) | [`09-azure-blob-storage.md`](../docs/specs/tier-1/09-azure-blob-storage.md) |
| `8090` | `aws-s3-advanced` | Cloud Storage (GCS) | [`10-aws-s3-advanced.md`](../docs/specs/tier-1/10-aws-s3-advanced.md) |
| `8091` | `secrets-config-kms` | Secret Manager / Cloud KMS | [`11-secrets-config-kms.md`](../docs/specs/tier-1/11-secrets-config-kms.md) |
| `8092` | `genai-bedrock-aoai` | Vertex AI | [`01-genai-bedrock-aoai.md`](../docs/specs/tier-2/01-genai-bedrock-aoai.md) |
| `8093` | `workflows-stepfunctions` | Cloud Workflows | [`02-workflows-stepfunctions.md`](../docs/specs/tier-2/02-workflows-stepfunctions.md) |
| `8094` | `identity-cognito-entra` | Identity Platform / Firebase Auth | [`03-identity-cognito-entra.md`](../docs/specs/tier-2/03-identity-cognito-entra.md) |

## CLI Flags (`--help` / `--version`)

- **All 15 runtime bridges**: support `--help` / `-h` (prints usage, default listen address, environment variables, and metadata to `stdout`, exiting `0`) and `--version` / `-v` (prints `<bridge-name> v<version>` to `stdout`, exiting `0`) before loading environment configuration or binding sockets.
- **`serverless-runtime-shims` child-entrypoint boundary**: `--help`, `-h`, `--version`, and `-v` are inspected only **before** `--` or **before** the first non-flag `<child-command>` argument. Flags appearing after `--` or after the child entrypoint command (for example `serverless-runtime-shims /lambda-entrypoint.sh --help` or `serverless-runtime-shims -- /app --version`) are forwarded verbatim to the wrapped child process.
- **`bridge-asl-transpiler`**: supports `--help` / `-h` and `--version` / `-v` (both at top level and after `transpile`, writing to `stdout` and exiting `0`).

## Local Build & Test

Run tests across all workspace modules (`.`, `./pkg/bridgecore`, `./pkg/querycore`):

```bash
cd bridges
GOTOOLCHAIN=local go test -count=1 ./pkg/querycore/... ./pkg/bridgecore/... ./internal/bridgeboot/... ./cmd/...
```

Or test each Go module standalone with `GOWORK=off`:

```bash
cd bridges
GOWORK=off GOTOOLCHAIN=local go vet ./...
GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./...
```

## Core Runtime Invariants

- **Default Bind Address:** `127.0.0.1:<port>` (Sidecar mode) unless `BRIDGE_LISTEN_ADDR=0.0.0.0:$PORT` is configured by the `cloud_run_internal` Terraform profile.
- **Identity & Audit (`AUTH_MODE`):** Supports `FEDERATED_PRINCIPAL` (default for user-attributed workloads & shared gateways: Entra/OIDC JWKS + AWS STS `AssumeRole*` + verified SigV4 -> GCP Workforce/Workload Identity Federation `principalSubject` + 4-layer Cloud Audit attribution), `VERIFIED_HMAC_MAPPING`, and loopback-only `WORKLOAD_PASSTHROUGH`.
- **Schema Mode:** `SCHEMA_MODE=BILINGUAL_NATIVE` (default) or `SCHEMA_MODE=STRICT_ENVELOPE`.
- **Control-Plane Guard:** `AUTO_PROVISION_DEV=false` (default in production; Terraform owns DDL).

See [`docs/architecture/01-system-architecture.md`](../docs/architecture/01-system-architecture.md), [`docs/architecture/06-identity-and-audit-architecture.md`](../docs/architecture/06-identity-and-audit-architecture.md), and [`docs/architecture/04-scaling-and-performance-guide.md`](../docs/architecture/04-scaling-and-performance-guide.md).
