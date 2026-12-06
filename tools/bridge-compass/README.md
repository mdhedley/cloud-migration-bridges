# `bridge-compass`: Pre-Migration Compatibility & Evolution CLI (`tools/bridge-compass/`)

Designed as an offline pre-flight static readiness scanner, deployment generator, capture replayer, and pre-flight doctor, `bridge-compass` analyzes AWS and Microsoft Azure application repositories and Infrastructure-as-Code templates against our machine-readable compatibility manifests in [`manifests/`](../../manifests/).

## Install, Build & Test

### Install via `go install` (Go 1.24+)

```bash
go install github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/cmd/bridge-compass@latest
```

Or install from a local checkout (outside `bridges/go.work`):

```bash
cd tools/bridge-compass
GOWORK=off GOTOOLCHAIN=local go install ./cmd/bridge-compass
```

Standalone cross-platform release binaries are also attached to GitHub Releases.

### Build & Test from Source

```bash
cd tools/bridge-compass
GOWORK=off GOTOOLCHAIN=local CGO_ENABLED=0 go vet ./...
GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./...
GOWORK=off GOTOOLCHAIN=local CGO_ENABLED=0 go build -o ../../bin/bridge-compass ./cmd/bridge-compass
```

## CLI Reference

Run `bridge-compass --help` (or `bridge-compass <subcommand> --help` / `-h`) to print full command and flag usage.

1. **`bridge-compass scan <path> [--runtime-profile <file>] [--format json|markdown|html] [--output <file> | -o <file>] [--manifests-dir <dir>]`**
   - Detects AWS (`boto3`, `@aws-sdk/*`, AWS Java SDK v2, AWS Go SDK v2, `AWSSDK.*`) and Azure (`Azure.*`, `Microsoft.Azure.Cosmos`, `@azure/*`) SDK calls across Python, TypeScript/JS, Java, C#/.NET, and Go (`go/parser` AST), plus Terraform, CloudFormation/SAM, and Bicep/ARM templates.
   - Scores every call site into 4 deterministic tiers: `PASS_NATIVE_GCP`, `PASS_STAGE1`, `WARN_CONFIG_OR_SCALE`, `BLOCKER_UNSUPPORTED`.
   - `--runtime-profile <file>`: optional `bridge.observe.summary.v1` NDJSON runtime profile to enrich static scan results with observed call/guard telemetry.
   - `--format`: `markdown` (alias `md`, default), `json`, or `html`.

2. **`bridge-compass replay --capture <file> [--target <url>] [--filter-errors] [--export-repro <out.json>] [--concurrency <N>] [--max-p99-regression-ms <M>] [--report-out <md> | --output <md> | -o <md>]`**
   - Replays recorded `bridge.capture.v1` NDJSON captures or `bridge.repro.v1` JSON reproducer bundles against a target bridge URL (`--target <url>`) or exports a filtered error reproducer bundle offline (`--export-repro <out.json>`).
   - `--filter-errors`: filters capture records to HTTP `>= 400` or non-empty `semanticGuard`.
   - `--concurrency <N>`: number of concurrent replay workers (default `4`).
   - `--max-p99-regression-ms <M>`: fail replay if p99 latency regresses beyond `<M>` ms (default `-1`, disabled).

3. **`bridge-compass doctor [--bridge <slug>] --bridge-url <url> --config <file> [--format json|markdown] [--strict] [--manifests-dir <dir>] [--output <file> | -o <file>]`**
   - Runs live readiness and configuration diagnostics against a deployed bridge sidecar (`--bridge-url`) and Stage 2 SDK config (`--config`, optionally inferring `bridge_slug` when `--bridge` is omitted).
   - `--strict`: treat `WARN` advisories as `FAIL` (exit code `1`).
   - `--format`: `markdown` (alias `md`, default) or `json`.

4. **`bridge-compass init-terraform <path> [--out-dir <dir> | --output <dir> | -o <dir>] [--topology sidecar_spec|cloud_run_internal|resources_only] [--manifests-dir <dir>]`**
   - Generates `terraform fmt`-compliant starter HCL (`versions.tf`, `variables.tf`, `main.tf`, `outputs.tf`) referencing `//terraform/modules/<bridge>` and exporting `app_env_vars` and `stage2_sdk_config`.
   - `--out-dir` / `--output` / `-o` defaults to `./gcp-migration-tf`; `--topology` defaults to `sidecar_spec`.

5. **`bridge-compass plan-evolution [<path>] [--target-stage 1|2|3|all] [--to-category0] [--metrics-url <url> | --metrics-snapshot <file>] [--format markdown|json] [--output <file> | -o <file>] [--manifests-dir <dir>]`**
   - Maps file/line call sites from **Stage 1 (Wire Bridge)** → **Stage 2 (Wrapper SDK, e.g., `cloud-migration-bridges-*` / `@cloud-migration-bridges/*`)** → **Stage 3 (`deployment_topology = "resources_only"` Native GCP)**.
   - `--to-category0`: emits the Category 0 Native GCP Graduation checklist.
   - `--metrics-url <url>` / `--metrics-snapshot <file>`: scores Stage 3 graduation burn-down from live Prometheus `/metrics` or an exposition snapshot (`<path>` defaults to `.` when a metrics source is supplied).

6. **`bridge-compass version`** (`--version` / `-v`) and **`bridge-compass help`** (`--help` / `-h`)
   - Prints the installed release version (for example `bridge-compass v0.5.0`) or top-level CLI usage.

See [`docs/architecture/05-bridge-compass-and-conformance.md`](../../docs/architecture/05-bridge-compass-and-conformance.md) and [`manifests/schema.json`](../../manifests/schema.json).
