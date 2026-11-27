# Stage 1 Go Wire-Protocol Bridges (`bridges/`)

This workspace will house the **Stage 1 Zero-Code Wire-Protocol Bridge** binaries written in **Go** (`gcr.io/distroless/static-debian12:nonroot`, <30 MiB).

## Planned Workspace Layout

```text
bridges/
├── go.work
├── pkg/
│   └── bridgecore/             # Shared protocol demux (AWS JSON/CBOR/XML, Azure REST, AMQP 1.0),
│                               # 3-Mode Identity & 4-Layer Audit Engine (STS Broker, SigV4/JWKS, WIF),
│                               # Control-Plane Guard (AUTO_PROVISION_DEV), OpenTelemetry, gRPC pools
└── cmd/
    ├── aws-dynamodb/           # Spec: docs/specs/tier-1/01-aws-dynamodb.md
    ├── azure-cosmos-nosql/     # Spec: docs/specs/tier-1/02-azure-cosmos-nosql.md
    ├── aws-sqs-sns/            # Spec: docs/specs/tier-1/03-aws-sqs-sns.md
    ├── azure-servicebus/       # Spec: docs/specs/tier-1/04-azure-servicebus-queues.md
    ├── aws-eventbridge/        # Spec: docs/specs/tier-1/05-aws-eventbridge.md
    ├── azure-eventgrid/        # Spec: docs/specs/tier-1/06-azure-eventgrid.md
    ├── aws-kinesis/            # Spec: docs/specs/tier-1/07-aws-kinesis.md
    ├── azure-eventhubs/        # Spec: docs/specs/tier-1/08-azure-eventhubs.md
    ├── azure-blob-storage/     # Spec: docs/specs/tier-1/09-azure-blob-storage.md
    ├── aws-s3-advanced/        # Spec: docs/specs/tier-1/10-aws-s3-advanced.md
    ├── secrets-config-kms/     # Spec: docs/specs/tier-1/11-secrets-config-kms.md
    └── serverless-shims/       # Spec: docs/specs/tier-1/12-serverless-runtime-shims.md
```

## Core Runtime Invariants

- **Default Bind Address:** `127.0.0.1:<port>` (Sidecar mode) unless `BRIDGE_LISTEN_ADDR=0.0.0.0:$PORT` is configured by the `cloud_run_internal` Terraform profile.
- **Identity & Audit (`AUTH_MODE`):** Supports `FEDERATED_PRINCIPAL` (default for user-attributed workloads & shared gateways: Entra/OIDC JWKS + AWS STS `AssumeRole*` + verified SigV4 -> GCP Workforce/Workload Identity Federation `principalSubject` + 4-layer Cloud Audit attribution), `VERIFIED_HMAC_MAPPING`, and loopback-only `WORKLOAD_PASSTHROUGH`.
- **Schema Mode:** `SCHEMA_MODE=BILINGUAL_NATIVE` (default) or `SCHEMA_MODE=STRICT_ENVELOPE`.
- **Control-Plane Guard:** `AUTO_PROVISION_DEV=false` (default in production; Terraform owns DDL).

See [`docs/architecture/01-system-architecture.md`](../docs/architecture/01-system-architecture.md), [`docs/architecture/06-identity-and-audit-architecture.md`](../docs/architecture/06-identity-and-audit-architecture.md), and [`docs/architecture/04-scaling-and-performance-guide.md`](../docs/architecture/04-scaling-and-performance-guide.md).
