# Python Stage 2 Compatibility SDKs (`sdks/python/`)

Python 3.11+ source-compatible wrapper libraries matching `boto3` / `botocore` and `azure-*` client interfaces, backed by official `google-cloud-*` gRPC SDKs with `.native` client escape hatches.

- **Workspace Manager:** `uv` (`pyproject.toml` + `uv.lock`)
- **Core Package:** `cloud-migration-bridges-core` (PEP 420 namespace import: `cloud_migration_bridges.core`, embeds `bridge-kernel.wasm` via `wasmtime` for query/filter Tier-A bridges plus `Stage2SdkConfig`/`Stage2Envelope`, `py.typed`)
- **Bridge Convention:** `cloud-migration-bridges-<bridge>` (`cloud_migration_bridges.aws.*`, `cloud_migration_bridges.azure.*`; 8 packages total: `core` + 7 Tier-A bridges)
- **Scoped Audit Propagation:** `contextvars.ContextVar`-backed dual sync/async `with client.with_audit_actor(...)` / `async with client.with_audit_actor(...)` and immutable `client.for_audit_actor(...)`

## Build & Test

```bash
cd sdks/python
uv sync
uv run pytest -v
uv run --frozen pytest -q
```

- **Golden Vectors:** [`conformance/vectors/stage2-core.golden.json`](../../conformance/vectors/stage2-core.golden.json)
- **Architecture:** [`docs/architecture/02-three-stage-evolution-model.md`](../../docs/architecture/02-three-stage-evolution-model.md), [`docs/architecture/06-identity-and-audit-architecture.md`](../../docs/architecture/06-identity-and-audit-architecture.md)
