# `cloud-migration-bridges-azure-cosmos-nosql`

- **Distribution:** `cloud-migration-bridges-azure-cosmos-nosql`
- **Version:** `0.5.0` (pre-release; `v0.5.0` tag created upon public release)
- **Python:** `>=3.11`
- **License:** Apache-2.0
- **Underlying GCP SDK:** `google-cloud-firestore>=2.19,<3`
- **Wasm Kernel:** Uses `cloud-migration-bridges-core` (`wasmtime>=51.0.0`, embedded `bridge-kernel.wasm`) for Cosmos SQL queries, JSON Patch evaluation, and Azure Table OData filter evaluation.

Stage 2 source-compatible Azure Cosmos DB NoSQL (`GcpCosmosClient` / `CosmosClient`) and Azure Table API (`TableServiceClient`, `TableClient`) Python wrappers backed by Google Cloud Firestore with overflow chunking, `.native` Stage 3 escape hatch, and 4-layer audit attribution.

> **Linux Host Requirement (`wasmtime`):** Because this package uses the embedded Wasm query kernel in `cloud-migration-bridges-core`, Linux hosts require a `glibc`-based distribution (not `musl` / Alpine without compatibility layers).

## Installation

### Consumer Install (Outside Monorepo Workspace)

Because `cloud-migration-bridges-core` is not yet published on PyPI, you must install `cloud-migration-bridges-core` alongside `cloud-migration-bridges-azure-cosmos-nosql`:

```bash
# Local editable install (from repository root)
pip install -e ./sdks/python/packages/core -e ./sdks/python/packages/azure-cosmos-nosql

# Local editable install with uv (inside your consumer project)
uv add --editable ./sdks/python/packages/core --editable ./sdks/python/packages/azure-cosmos-nosql
```

```bash
# Git URL install with pip (default branch; replace @main with @v0.5.0 once tagged)
pip install \
  "cloud-migration-bridges-core @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/core" \
  "cloud-migration-bridges-azure-cosmos-nosql @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/azure-cosmos-nosql"

# Git URL install with uv
uv add \
  "cloud-migration-bridges-core @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/core" \
  "cloud-migration-bridges-azure-cosmos-nosql @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/azure-cosmos-nosql"
```

### Workspace Development Install

```bash
cd sdks/python
uv sync --frozen
```

## Import Paths

- **Primary namespace:** `cloud_migration_bridges.azure.cosmos` (`CosmosClient`, `GcpCosmosClient`, `GcpDatabaseProxy`, `GcpContainerProxy`, `TableServiceClient`, `TableClient`, codec helpers, and Cosmos/Table exceptions)
- **Convenience alias:** `cloud_migration_bridges.azure.tables` (`TableServiceClient`, `TableClient`, `TableBridgeError`)

## Quickstart Usage

```python
from cloud_migration_bridges.azure.cosmos import CosmosClient
from cloud_migration_bridges.azure.tables import TableServiceClient

cosmos = CosmosClient(project_id="my-gcp-project", database_id="(default)")
db = cosmos.get_database_client("appdb")
container = db.get_container_client("orders")

with container.with_audit_actor("alice@example.com", reason="create-order") as scoped:
    scoped.create_item({"id": "ord-1", "pk": "cust-1", "total": 42.50})

# Immutable container view pinned to an actor
pinned = container.for_audit_actor("svc-billing@example.com")

# Azure Table API wrapper
tables = TableServiceClient(project_id="my-gcp-project")
table = tables.get_table_client("sessions")

# Stage 3 escape hatch: access the underlying google.cloud.firestore.Client
firestore_client = cosmos.native
```

## Testing

```bash
cd sdks/python
uv run --frozen pytest packages/azure-cosmos-nosql/tests -v
```

## Documentation

- [Python SDK Workspace](../../README.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity & Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)
