# `bridge-compass`: Pre-Migration Compatibility & Evolution CLI (`tools/bridge-compass/`)

Designed as an offline pre-flight static readiness scanner, `bridge-compass` statically analyzes AWS and Microsoft Azure application repositories and Infrastructure-as-Code templates against our machine-readable compatibility manifests in [`manifests/`](../../manifests/).

## Build & Test

```bash
cd tools/bridge-compass
CGO_ENABLED=0 go vet ./...
go test -race -count=1 ./...
CGO_ENABLED=0 go build -o ../../bin/bridge-compass ./cmd/bridge-compass
```

## CLI Reference

1. **`bridge-compass scan <path> [--format json|markdown|html] [--output <file>] [--manifests-dir <dir>]`**
   - Detects AWS (`boto3`, `@aws-sdk/*`, AWS Java SDK v2, AWS Go SDK v2, `AWSSDK.*`) and Azure (`Azure.*`, `Microsoft.Azure.Cosmos`, `@azure/*`) SDK calls across Python, TypeScript/JS, Java, C#/.NET, and Go (`go/parser` AST), plus Terraform, CloudFormation/SAM, and Bicep/ARM templates.
   - Scores every call site into 4 deterministic tiers: `PASS_NATIVE_GCP`, `PASS_STAGE1`, `WARN_CONFIG_OR_SCALE`, `BLOCKER_UNSUPPORTED`.
2. **`bridge-compass init-terraform <path> --out-dir <dir> [--topology sidecar_spec|cloud_run_internal|resources_only]`**
   - Generates `terraform fmt`-compliant starter HCL (`versions.tf`, `variables.tf`, `main.tf`, `outputs.tf`) referencing `//terraform/modules/<bridge>` and exporting `app_env_vars` and `stage2_sdk_config`.
3. **`bridge-compass plan-evolution <path> [--target-stage 1|2|3|all] [--format markdown|json] [--output <file>]`**
   - Maps file/line call sites from **Stage 1 (Wire Bridge)** → **Stage 2 (Wrapper SDK, e.g., `cloud-migration-bridges-*` / `@cloud-migration-bridges/*`)** → **Stage 3 (`deployment_topology = "resources_only"` Native GCP)**.
4. **`bridge-compass version`** (or `--version` / `-v`)
   - Prints the installed release version (currently `bridge-compass v0.5.0`).

See [`docs/architecture/05-bridge-compass-and-conformance.md`](../../docs/architecture/05-bridge-compass-and-conformance.md) and [`manifests/schema.json`](../../manifests/schema.json).
