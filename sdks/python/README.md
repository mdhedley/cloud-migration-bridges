# Python Stage 2 Compatibility SDKs (`sdks/python/`)

Python 3.11+ source-compatible wrapper libraries matching `boto3` / `botocore` and `azure-*` client interfaces, backed by official `google-cloud-*` gRPC SDKs with `.native` client escape hatches.

- **Package Convention:** `gcp-migration-bridges-<bridge>` (import namespace: `gcp_migration_bridges.aws.*`, `gcp_migration_bridges.azure.*`)
- **Architecture:** See [`docs/architecture/02-three-stage-evolution-model.md`](../../docs/architecture/02-three-stage-evolution-model.md).
