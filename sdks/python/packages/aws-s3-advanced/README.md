# `cloud-migration-bridges-aws-s3-advanced`

- **Distribution:** `cloud-migration-bridges-aws-s3-advanced`
- **Version:** `0.5.0` (pre-release; `v0.5.0` tag created upon public release)
- **Python:** `>=3.11`
- **License:** Apache-2.0
- **Underlying GCP SDK:** `google-cloud-storage>=2.18,<4`

Stage 2 source-compatible AWS S3 Advanced Python wrapper backed by Google Cloud Storage (`S3Client`), supporting `put_object`, `get_object`, `head_object`, `delete_object`, `list_objects_v2`, multipart uploads, CRC32 / CRC32C / CRC64-NVME checksums, `aws-chunked` decoding, `.native` Stage 3 escape hatch, and 4-layer audit attribution.

## Installation

### Consumer Install (Outside Monorepo Workspace)

Because `cloud-migration-bridges-core` is not yet published on PyPI, you must install `cloud-migration-bridges-core` alongside `cloud-migration-bridges-aws-s3-advanced`:

```bash
# Local editable install (from repository root)
pip install -e ./sdks/python/packages/core -e ./sdks/python/packages/aws-s3-advanced

# Local editable install with uv (inside your consumer project)
uv add --editable ./sdks/python/packages/core --editable ./sdks/python/packages/aws-s3-advanced
```

```bash
# Git URL install with pip (default branch; replace @main with @v0.5.0 once tagged)
pip install \
  "cloud-migration-bridges-core @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/core" \
  "cloud-migration-bridges-aws-s3-advanced @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/aws-s3-advanced"

# Git URL install with uv
uv add \
  "cloud-migration-bridges-core @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/core" \
  "cloud-migration-bridges-aws-s3-advanced @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/aws-s3-advanced"
```

### Workspace Development Install

```bash
cd sdks/python
uv sync --frozen
```

## Import Paths

- `cloud_migration_bridges.aws.s3` (`S3Client`, checksum & `aws-chunked` helpers, and S3-compatible exceptions)

## Quickstart Usage

```python
from google.cloud import storage
from cloud_migration_bridges.aws.s3 import S3Client

gcs = storage.Client(project="my-gcp-project")
s3 = S3Client(gcs)

with s3.with_audit_actor("alice@example.com", reason="artifact-upload") as scoped:
    scoped.put_object(
        Bucket="my-gcs-bucket",
        Key="reports/daily.json",
        Body=b'{"ok": true}',
        ContentType="application/json",
        ChecksumAlgorithm="CRC32C",
    )
    obj = scoped.get_object(Bucket="my-gcs-bucket", Key="reports/daily.json")

# Immutable client view pinned to an audit actor
pinned = s3.for_audit_actor("svc-etl@example.com")

# Stage 3 escape hatch: access the underlying google.cloud.storage.Client
native_gcs = s3.native
```

## Testing

```bash
cd sdks/python
uv run --frozen pytest packages/aws-s3-advanced/tests -v
```

## Documentation

- [Python SDK Workspace](../../README.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity & Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)
