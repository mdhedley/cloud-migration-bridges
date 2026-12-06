# `cloud-migration-bridges-azure-servicebus-queues`

- **Distribution:** `cloud-migration-bridges-azure-servicebus-queues`
- **Version:** `0.5.0` (pre-release; `v0.5.0` tag created upon public release)
- **Python:** `>=3.11`
- **License:** Apache-2.0
- **Underlying GCP SDK:** `google-cloud-pubsub>=2.23,<3`
- **Wasm Kernel:** Uses `cloud-migration-bridges-core` (`wasmtime>=51.0.0`, embedded `bridge-kernel.wasm`) for Service Bus SQL rule filter evaluation and Pub/Sub subscription filter compilation (`eval_sql_filter`, `compile_rule_to_pubsub`).

Stage 2 source-compatible Azure Service Bus (`ServiceBusClient`, `ServiceBusSender`, `ServiceBusReceiver`, `ServiceBusMessage`) and Azure Queue Storage (`QueueClient`, `QueueMessage`) Python wrappers backed by Google Cloud Pub/Sub with SQL/correlation subscription filters, lock tokens, `.native` Stage 3 escape hatch, and 4-layer audit attribution.

> **Linux Host Requirement (`wasmtime`):** Because this package uses the embedded Wasm kernel in `cloud-migration-bridges-core`, Linux hosts require a `glibc`-based distribution (not `musl` / Alpine without compatibility layers).

## Installation

### Consumer Install (Outside Monorepo Workspace)

Because `cloud-migration-bridges-core` is not yet published on PyPI, you must install `cloud-migration-bridges-core` alongside `cloud-migration-bridges-azure-servicebus-queues`:

```bash
# Local editable install (from repository root)
pip install -e ./sdks/python/packages/core -e ./sdks/python/packages/azure-servicebus-queues

# Local editable install with uv (inside your consumer project)
uv add --editable ./sdks/python/packages/core --editable ./sdks/python/packages/azure-servicebus-queues
```

```bash
# Git URL install with pip (default branch; replace @main with @v0.5.0 once tagged)
pip install \
  "cloud-migration-bridges-core @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/core" \
  "cloud-migration-bridges-azure-servicebus-queues @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/azure-servicebus-queues"

# Git URL install with uv
uv add \
  "cloud-migration-bridges-core @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/core" \
  "cloud-migration-bridges-azure-servicebus-queues @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/azure-servicebus-queues"
```

### Workspace Development Install

```bash
cd sdks/python
uv sync --frozen
```

## Import Paths

- **Primary namespace:** `cloud_migration_bridges.azure.servicebus` (`ServiceBusClient`, `ServiceBusSender`, `ServiceBusReceiver`, `ServiceBusMessage`, `QueueClient`, `QueueMessage`, rule filter helpers, .NET GUID helpers, and exceptions)
- **Convenience alias:** `cloud_migration_bridges.azure.storage_queue` (`QueueClient`, `QueueMessage`, `MAX_QUEUE_MESSAGE_BYTES`, `PopReceiptMismatchError`)

## Quickstart Usage

```python
from cloud_migration_bridges.azure.servicebus import (
    ServiceBusClient,
    ServiceBusMessage,
)
from cloud_migration_bridges.azure.storage_queue import QueueClient

sb = ServiceBusClient(project_id="my-gcp-project")

with sb.with_audit_actor("alice@example.com", reason="dispatch-event") as scoped_sb:
    with scoped_sb.get_queue_sender("orders") as sender:
        sender.send_messages(ServiceBusMessage(body='{"id": "ord-1"}'))

# Immutable actor-pinned Service Bus client and Azure Queue Storage client
pinned_sb = sb.for_audit_actor("svc-worker@example.com")
queue = QueueClient(project_id="my-gcp-project", queue_name="workitems")

# Stage 3 escape hatch: underlying Pub/Sub PublisherClient / SubscriberClient
publisher = sb.native
subscriber = sb.subscriber
```

## Testing

```bash
cd sdks/python
uv run --frozen pytest packages/azure-servicebus-queues/tests -v
```

## Documentation

- [Python SDK Workspace](../../README.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity & Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)
