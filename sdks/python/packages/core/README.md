# `cloud-migration-bridges-core`

- **Distribution:** `cloud-migration-bridges-core`
- **Version:** `0.5.0` (pre-release; `v0.5.0` tag created upon public release)
- **Python:** `>=3.11`
- **License:** Apache-2.0
- **Core Runtime:** `wasmtime>=51.0.0` (embeds `bridge-kernel.wasm` for query/filter evaluation)

Shared Stage 2 primitives for Cloud Migration Bridges Python SDKs: `SchemaMode`, 4-layer audit attribution (`AuditActor`, `AuditHeaders`, `AuditRecord`, `audit_actor_context`), trace normalization (`TraceContext`, `normalize_trace_id`), `BridgeClient`, Tier-B direct graduation helpers (`Stage2SdkConfig`, `Stage2Envelope`), and the embedded Go WebAssembly query/filter kernel host (`KernelPool`, `compile_query`, `eval_residual_batch`, `eval_cosmos_patch`, `eval_sns_filter`, `eval_sb_sql_filter`).

> **Linux Host Requirement (`wasmtime`):** On Linux, `wasmtime` requires a `glibc`-based distribution (not `musl` / Alpine without compatibility layers). macOS and Windows are supported directly.

## Installation

### Consumer Install (Outside Monorepo Workspace)

`cloud-migration-bridges-core` is not yet published to PyPI. Install it from a local checkout or Git URL:

```bash
# Local editable install (from repository root)
pip install -e ./sdks/python/packages/core

# Local editable install with uv (inside your consumer project)
uv add --editable ./sdks/python/packages/core
```

```bash
# Git URL install with pip (default branch; replace @main with @v0.5.0 once tagged)
pip install "cloud-migration-bridges-core @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/core"

# Git URL install with uv
uv add "cloud-migration-bridges-core @ git+https://github.com/mdhedley/cloud-migration-bridges.git@main#subdirectory=sdks/python/packages/core"
```

### Workspace Development Install

```bash
cd sdks/python
uv sync --frozen
```

## Import Paths

- **Primary PEP 420 namespace:** `cloud_migration_bridges.core`
- **Compatibility flat alias:** `cloud_migration_bridges_core` (re-exports all `cloud_migration_bridges.core` symbols plus `DEFAULT_SCHEMA_MODE` and standalone `with_audit_actor`)

## Quickstart Usage

### Tier-B Direct Graduation (`Stage2SdkConfig` + `Stage2Envelope`)

Tier-B services graduate directly from Stage 1 runtime gateways to Stage 3 native Google Cloud SDKs while keeping Terraform `stage2_sdk_config` wiring, `.native` access, and 4-layer audit headers:

```python
from cloud_migration_bridges.core import Stage2Envelope, Stage2SdkConfig

# Load from STAGE2_SDK_CONFIG_JSON or BRIDGE_SLUG / GCP_PROJECT_ID / SCHEMA_MODE env vars
config = Stage2SdkConfig.from_env()

# Wrap any native Google Cloud SDK client
envelope = Stage2Envelope(native_client, config=config)

# Access the underlying first-party client directly (Stage 3 escape hatch)
raw_client = envelope.native

# Propagate scoped audit actor context (sync or async) and invoke native operations
with envelope.with_audit_actor("alice@example.com", reason="tier-b-migration") as scoped:
    result = scoped.invoke(
        "native.Operation",
        lambda native, headers: (native, headers.to_grpc_metadata()),
    )

# Or create an immutable client view pinned to a specific actor
pinned = envelope.for_audit_actor("svc-worker@example.com", oid="00000000-0000-0000-0000-000000000001")
```

### Standalone Scoped Actor Context (`cloud_migration_bridges_core`)

```python
from cloud_migration_bridges_core import DEFAULT_SCHEMA_MODE, with_audit_actor

with with_audit_actor("alice@example.com", reason="batch-sync") as actor:
    assert DEFAULT_SCHEMA_MODE.value == "BILINGUAL_NATIVE"
```

## Testing

```bash
cd sdks/python
uv run --frozen pytest packages/core/tests -v
```

## Documentation

- [Python SDK Workspace](../../README.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity & Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)
- [Stage 2 Core Golden Vectors](../../../../conformance/vectors/stage2-core.golden.json)
