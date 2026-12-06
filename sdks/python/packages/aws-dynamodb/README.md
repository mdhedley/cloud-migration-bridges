# `cloud-migration-bridges-aws-dynamodb`

- **Distribution:** `cloud-migration-bridges-aws-dynamodb`
- **Version:** `0.5.0` (pre-release; `v0.5.0` tag created upon public release)
- **Python:** `>=3.11`
- **License:** Apache-2.0
- **Underlying GCP SDK:** `google-cloud-firestore>=2.19,<3`
- **Wasm Kernel:** Uses `cloud-migration-bridges-core` (`wasmtime>=51.0.0`, embedded `bridge-kernel.wasm`) for DynamoDB filter/condition/key/update expressions and PartiQL compilation.

Stage 2 source-compatible Python wrapper for `boto3.client("dynamodb")` and `boto3.resource("dynamodb")` backed by Google Cloud Firestore with `SchemaMode`, `.native` Stage 3 escape hatch, and 4-layer audit attribution.

> **Linux Host Requirement (`wasmtime`):** Because this package uses the embedded Wasm query kernel in `cloud-migration-bridges-core`, Linux hosts require a `glibc`-based distribution (not `musl` / Alpine without compatibility layers).

## Installation

### Consumer Install (Outside Monorepo Workspace)

Because `cloud-migration-bridges-core` is not yet published on PyPI, you must install `cloud-migration-bridges-core` alongside `cloud-migration-bridges-aws-dynamodb`:

```bash
# Local editable install (from repository root)
pip install -e ./sdks/python/packages/core -e ./sdks/python/packages/aws-dynamodb

# Local editable install with uv (inside your consumer project)
uv add --editable ./sdks/python/packages/core --editable ./sdks/python/packages/aws-dynamodb
```

```bash
# Git URL install with pip (default branch; replace @main with @v0.5.0 once tagged)
pip install \
  "cloud-migration-bridges-core @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/core" \
  "cloud-migration-bridges-aws-dynamodb @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/aws-dynamodb"

# Git URL install with uv
uv add \
  "cloud-migration-bridges-core @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/core" \
  "cloud-migration-bridges-aws-dynamodb @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/aws-dynamodb"
```

### Workspace Development Install

```bash
cd sdks/python
uv sync --frozen
```

## Import Paths

- `cloud_migration_bridges.aws.dynamodb` (`DynamoDBBridgeClient`, `DynamoDBBridgeResource`, `DynamoDBBridgeTable`, typed codec helpers, and DynamoDB-compatible exceptions)

## Quickstart Usage

```python
from cloud_migration_bridges.aws.dynamodb import (
    DynamoDBBridgeClient,
    DynamoDBBridgeResource,
)

# Low-level boto3.client('dynamodb')-compatible client
client = DynamoDBBridgeClient(
    project_id="my-gcp-project",
    database="(default)",
    backend_profile="FIRESTORE_ENTERPRISE",
)

with client.with_audit_actor("alice@example.com", reason="order-upsert") as scoped:
    scoped.put_item(
        TableName="orders",
        Item={"pk": {"S": "order-1"}, "status": {"S": "PAID"}},
    )
    resp = scoped.get_item(TableName="orders", Key={"pk": {"S": "order-1"}})

# High-level boto3.resource('dynamodb').Table(name) wrapper with plain dicts
resource = DynamoDBBridgeResource(project_id="my-gcp-project")
table = resource.Table("orders").for_audit_actor("svc-orders@example.com")
table.put_item(Item={"pk": "order-2", "status": "PENDING"})

# Stage 3 escape hatch: access the underlying google.cloud.firestore.Client
firestore_client = client.native
```

## Testing

```bash
cd sdks/python
uv run --frozen pytest packages/aws-dynamodb/tests -v
```

## Documentation

- [Python SDK Workspace](../../README.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity & Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)
