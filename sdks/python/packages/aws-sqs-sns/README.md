# `cloud-migration-bridges-aws-sqs-sns`

- **Distribution:** `cloud-migration-bridges-aws-sqs-sns`
- **Version:** `0.5.0` (pre-release; `v0.5.0` tag created upon public release)
- **Python:** `>=3.11`
- **License:** Apache-2.0
- **Underlying GCP SDK:** `google-cloud-pubsub>=2.23,<3`
- **Wasm Kernel:** Uses `cloud-migration-bridges-core` (`wasmtime>=51.0.0`, embedded `bridge-kernel.wasm`) for SNS filter-policy evaluation and Pub/Sub filter compilation (`compile_pubsub_filter`, `matches_filter_policy`).

Stage 2 source-compatible AWS SQS & SNS Python wrappers (`SQSBridgeClient`, `SNSBridgeClient`) backed by Google Cloud Pub/Sub with HMAC receipt handles, MD5 body/attribute digests, SNS filter policies, `.native` Stage 3 escape hatch, and 4-layer audit attribution.

> **Linux Host Requirement (`wasmtime`):** Because this package uses the embedded Wasm kernel in `cloud-migration-bridges-core`, Linux hosts require a `glibc`-based distribution (not `musl` / Alpine without compatibility layers).

## Installation

### Consumer Install (Outside Monorepo Workspace)

Because `cloud-migration-bridges-core` is not yet published on PyPI, you must install `cloud-migration-bridges-core` alongside `cloud-migration-bridges-aws-sqs-sns`:

```bash
# Local editable install (from repository root)
pip install -e ./sdks/python/packages/core -e ./sdks/python/packages/aws-sqs-sns

# Local editable install with uv (inside your consumer project)
uv add --editable ./sdks/python/packages/core --editable ./sdks/python/packages/aws-sqs-sns
```

```bash
# Git URL install with pip (default branch; replace @main with @v0.5.0 once tagged)
pip install \
  "cloud-migration-bridges-core @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/core" \
  "cloud-migration-bridges-aws-sqs-sns @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/aws-sqs-sns"

# Git URL install with uv
uv add \
  "cloud-migration-bridges-core @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/core" \
  "cloud-migration-bridges-aws-sqs-sns @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/aws-sqs-sns"
```

### Workspace Development Install

```bash
cd sdks/python
uv sync --frozen
```

## Import Paths

- **Primary namespace:** `cloud_migration_bridges.aws.sqs_sns`
- **Convenience aliases:**
  - `cloud_migration_bridges.aws.sqs` (`SQSBridgeClient`, SQS constants & MD5 helpers)
  - `cloud_migration_bridges.aws.sns` (`SNSBridgeClient`, `compile_pubsub_filter`, `matches_filter_policy`)

## Quickstart Usage

```python
from cloud_migration_bridges.aws.sqs import SQSBridgeClient
from cloud_migration_bridges.aws.sns import SNSBridgeClient

sqs = SQSBridgeClient(project_id="my-gcp-project")
sns = SNSBridgeClient(project_id="my-gcp-project")

with sqs.with_audit_actor("alice@example.com", reason="enqueue-job") as scoped_sqs:
    queue_url = scoped_sqs.create_queue(QueueName="orders")["QueueUrl"]
    scoped_sqs.send_message(QueueUrl=queue_url, MessageBody='{"orderId": "123"}')

# Immutable actor-pinned SNS client
pinned_sns = sns.for_audit_actor("svc-notifier@example.com")

# Stage 3 escape hatch: underlying Pub/Sub PublisherClient / SubscriberClient
publisher = sqs.native
subscriber = sqs.subscriber
```

## Testing

```bash
cd sdks/python
uv run --frozen pytest packages/aws-sqs-sns/tests -v
```

## Documentation

- [Python SDK Workspace](../../README.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity & Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)
