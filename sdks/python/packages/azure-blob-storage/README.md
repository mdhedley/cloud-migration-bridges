# `cloud-migration-bridges-azure-blob-storage`

- **Distribution:** `cloud-migration-bridges-azure-blob-storage`
- **Version:** `0.5.0` (pre-release; `v0.5.0` tag created upon public release)
- **Python:** `>=3.11`
- **License:** Apache-2.0
- **Underlying GCP SDK:** `google-cloud-storage>=2.18,<4`

Stage 2 source-compatible Azure Blob Storage Python wrapper (`BlobServiceClient`, `ContainerClient`, `BlobClient`, `BlobLeaseClient`) backed by Google Cloud Storage with staged block uploads, lease management, CRC64-NVME / MD5 checksum helpers, `.native` Stage 3 escape hatch, and 4-layer audit attribution.

## Installation

### Consumer Install (Outside Monorepo Workspace)

Because `cloud-migration-bridges-core` is not yet published on PyPI, you must install `cloud-migration-bridges-core` alongside `cloud-migration-bridges-azure-blob-storage`:

```bash
# Local editable install (from repository root)
pip install -e ./sdks/python/packages/core -e ./sdks/python/packages/azure-blob-storage

# Local editable install with uv (inside your consumer project)
uv add --editable ./sdks/python/packages/core --editable ./sdks/python/packages/azure-blob-storage
```

```bash
# Git URL install with pip (default branch; replace @main with @v0.5.0 once tagged)
pip install \
  "cloud-migration-bridges-core @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/core" \
  "cloud-migration-bridges-azure-blob-storage @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/azure-blob-storage"

# Git URL install with uv
uv add \
  "cloud-migration-bridges-core @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/core" \
  "cloud-migration-bridges-azure-blob-storage @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/azure-blob-storage"
```

### Workspace Development Install

```bash
cd sdks/python
uv sync --frozen
```

## Import Paths

- `cloud_migration_bridges.azure.blob` (`BlobServiceClient`, `ContainerClient`, `BlobClient`, `BlobLeaseClient`, checksum helpers, and Azure Blob-compatible exceptions)

## Quickstart Usage

```python
from google.cloud import storage
from cloud_migration_bridges.azure.blob import BlobServiceClient

gcs = storage.Client(project="my-gcp-project")
service = BlobServiceClient(gcs)
container = service.get_container_client("my-gcs-bucket")
blob = container.get_blob_client("exports/snapshot.json")

with blob.with_audit_actor("alice@example.com", reason="snapshot-export") as scoped:
    scoped.upload_blob(b'{"status": "ok"}', content_type="application/json")
    data = scoped.download_blob()

# Immutable client view pinned to an audit actor
pinned = blob.for_audit_actor("svc-archive@example.com")

# Stage 3 escape hatch: access the underlying google.cloud.storage.Client
native_gcs = service.native
```

## Testing

```bash
cd sdks/python
uv run --frozen pytest packages/azure-blob-storage/tests -v
```

## Documentation

- [Python SDK Workspace](../../README.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity & Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)
