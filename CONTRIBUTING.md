# Contributing to `cloud-migration-bridges`

Thank you for contributing to `cloud-migration-bridges`! Our mission is to make migrating from AWS and Microsoft Azure to Google Cloud Platform seamless, auditable, predictable, and dead-end-free.

Please review our [`CODE_OF_CONDUCT.md`](CODE_OF_CONDUCT.md), [`GOVERNANCE.md`](GOVERNANCE.md), [`SUPPORT.md`](SUPPORT.md), and [`SECURITY.md`](SECURITY.md) before opening an issue or pull request.

---

## 1. Prerequisites & Toolchain

> **Dev Container Ready:** Open the repository in VS Code Dev Containers or GitHub Codespaces using [`.devcontainer/devcontainer.json`](.devcontainer/devcontainer.json) to get all pinned toolchains pre-configured on Ubuntu 24.04.

For local setups, match the CI toolchain pins below (you only need the language toolchains for the component you are modifying):

| Component | Required Version / Tooling | Notes |
|---|---|---|
| **Go** | **`Go 1.26`** (`GOTOOLCHAIN=local`; **`Go 1.24.13`** for `querycore` Wasm rebuilds) | Bridges, `bridge-compass`, `mockgcp`, Go SDKs (`Makefile` runs with `GOWORK=off GOTOOLCHAIN=local`). `bridges/pkg/querycore/` stays pinned to `go1.24.13` for deterministic `bridge-kernel.wasm` builds. |
| **Python** | **`Python 3.12`** + `uv`, `ruff`, `pyright` | Repo automation (`scripts/`, `conformance/scripts/`, `tools/maintbot/`) uses **Python 3.12 stdlib + `unittest` only** (zero external `pip` deps). Python SDK tests use `uv run --frozen pytest -v`. |
| **TypeScript / Node.js** | **Node `22`** + **`pnpm 9`** | `sdks/typescript` workspace (`pnpm install --frozen-lockfile && pnpm run build && pnpm run typecheck && pnpm test`). |
| **Java** | **JDK `21`** (Eclipse Temurin) + **Maven** | `sdks/java` (`mvn -B test`, compiled with `-Xlint:all -Werror`). |
| **.NET** | **.NET SDK `8.0`** | `sdks/dotnet` (`dotnet test CloudMigrationBridges.sln --configuration Release --nologo`). |
| **Terraform** | **Terraform `1.9.8`** + `tflint` | `terraform/modules/` validation and `terraform test` (isolated temp copy avoids polluting `.terraform/`). |
| **Docker** *(Optional)* | Docker Engine + Compose v2 | Only needed for `make build-wasm-docker` or local Compose emulator quickstarts (`conformance/emulators/docker-compose.emulators.yml`). |

---

## 2. Repository Directory Map

| Directory | Contents |
|---|---|
| [`bridges/`](bridges/README.md) | Go `1.26` Stage 1 runtime wire bridges (`cmd/`, `internal/`), `pkg/bridgecore/`, and Sans-I/O `pkg/querycore/` (Go `1.24` Wasm kernel). |
| [`tools/bridge-compass/`](tools/bridge-compass/README.md) | Go `1.26` pre-flight scanner, `init-terraform`, `doctor`, `replay`, and Category 0 `plan-evolution` CLI. |
| [`sdks/`](sdks/README.md) | Optional Stage 2 polyglot SDKs (`python/`, `typescript/`, `java/`, `dotnet/`, `go/` — `40` packages) and `wasm/` kernel artifacts. |
| [`terraform/modules/`](terraform/modules/) | 15 composable bridge Terraform modules + `_shared` core module. |
| [`manifests/`](manifests/) | Compatibility manifests (`*.manifest.json`), [`schema.json`](manifests/schema.json), and [`tier-a-parity.json`](manifests/tier-a-parity.json). |
| [`conformance/`](conformance/README.md) | Golden vectors, `mockgcp`, emulators, query/crypto/protocol/chaos/storage/bilingual/framework/cohort suites, and E2E runner. |
| [`examples/`](examples/hero-demos/README.md) | Six 60-second local quickstart stacks (`quickstart-*`) and unmodified official-repo `hero-demos/`. |
| [`scripts/`](scripts/) | Portal generator (`generate_portal.py`), Wasm build script (`build_wasm_kernel.sh`), Tier-A parity check, and PR checks. |
| [`docs/`](docs/README.md) | Architecture guides, Tier-1/2 specs, playbooks, [`AGENT_ADOPTION.md`](docs/AGENT_ADOPTION.md), and static [`portal/`](docs/portal/index.html). |

---

## 3. Branching & Pull Request Workflow (`staging`)

1. **Always branch from `origin/staging`:**
   ```bash
   git fetch origin
   git checkout -b feat/my-change origin/staging
   ```
2. **Always target `--base staging`:**
   - Direct PRs (including fork PRs) targeting `main` are rejected by `base-branch-guard`. `main` is updated exclusively via certified `staging -> main` promotion PRs.
3. **Complete the PR template honestly:**
   - Fill out [`.github/PULL_REQUEST_TEMPLATE.md`](.github/PULL_REQUEST_TEMPLATE.md), including the **Author Comprehension & AI Disclosure** and **Tier-A Parity (`tier-a-parity.v2`)** sections.
   - This repository does **not** require a DCO `Signed-off-by` bot trailer.

---

## 4. Local Development & Testing (Dockerless & Single-Bridge)

Run `make help` at the repository root to view all targets and variables. Most unit and integration loops require **zero Docker containers** and **zero cloud credentials**:

- **Test a single bridge (Go vet + `-race`, plus its `querycore` package when applicable):**
  ```bash
  make test-bridge BRIDGE=aws-dynamodb
  # Or directly inside bridges/:
  cd bridges && GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./internal/ddb/...
  ```
- **Run a Stage 1 bridge locally without Docker using the in-memory store (`nosqlstore.NewMemoryStore`):**
  ```bash
  cd bridges && BRIDGE_STORE_DRIVER=memory AUTH_MODE=WORKLOAD_PASSTHROUGH AUTO_PROVISION_DEV=true \
    GOWORK=off GOTOOLCHAIN=local go run ./cmd/aws-dynamodb
  ```
- **Run Dockerless Layer 2 integration tests against pure-Go `mockgcp` (`conformance/mockgcp/cmd/mockgcp`):**
  ```bash
  make test-integration
  ```
- **Run all Go modules or the full Layer 1 unit suite:**
  ```bash
  make test-go      # go vet + go test -race across bridges, bridgecore, querycore, bridge-compass, mockgcp, Go SDKs
  make test-unit    # test-go + Python (uv/pytest), TypeScript (pnpm), Java (mvn), .NET, isolated Terraform tests, E2E self-test
  ```
- **Formatting, linting, and E2E verification:**
  ```bash
  make fmt-check
  make lint
  PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --self-test
  PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --feature F27
  ```
  Python scripts in `scripts/`, `conformance/scripts/`, and `tools/maintbot/` must also pass `ruff` and `pyright` using Python 3.12 stdlib only.

---

## 5. Rebuilding the Wasm Kernel & Regenerating the Portal

The four query/filter Tier-A bridges (`aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, `azure-servicebus-queues`) execute one canonical pure Go `1.24` engine in `bridges/pkg/querycore/` compiled to `sdks/wasm/bridge-kernel.wasm`.

Reproducible builds are pinned to **`go1.24.13`** and **`binaryen` `version 108`** (`wasm-opt -O3 --enable-bulk-memory --enable-sign-ext`) with a `<= 2.0 MB` gzip-9 size budget:

- **Recommended reproducible Docker build (rebuilds Wasm, verifies `--check`, and regenerates/checks `docs/portal/`):**
  ```bash
  make build-wasm-docker
  ```
- **Native host build (when `go1.24.13` and `binaryen` `version 108` are installed locally; supports Linux `sha256sum` and macOS `shasum -a 256`):**
  ```bash
  ./scripts/build_wasm_kernel.sh
  ./scripts/build_wasm_kernel.sh --check
  make bench-wasm
  ```
- **Sync manifests & regenerate the interactive portal (whenever `manifests/*.manifest.json`, `bridges/pkg/querycore/`, or `sdks/wasm/` change):**
  ```bash
  make sync-manifests
  # Or check determinism directly:
  PYTHONDONTWRITEBYTECODE=1 python3 scripts/generate_portal.py --check
  ```

---

## 6. How to Add a New API Operation or Query Function

Before writing code, check whether your proposed operation falls within the **80/20 Data-Plane Scope Freeze** (see [`GOVERNANCE.md`](GOVERNANCE.md) and [`docs/architecture/08-platform-drift-and-production-resilience.md`](docs/architecture/08-platform-drift-and-production-resilience.md)):

> **Intentionally Frozen (Do NOT Implement at Runtime):**
> Mutating DDL (`CreateTable`, `DeleteTable`, `UpdateTable`, queue/bucket/key creation in production), account/billing administration, cross-region replication control, and niche proprietary extensions belong in **Terraform** (`terraform/modules/<slug>`) or **Stage 3 native GCP**. They must remain classified as `"ddl_guarded"` or `"unsupported"` in `manifests/*.manifest.json`.
>
> **Welcome Contributions:**
> - Missing **data-plane** operations or startup read-only **discovery** operations (`"supported"` / `"discovery_only"`)
> - Query, filter, expression, or built-in function parity in `bridges/pkg/querycore/` (`ddbcore`, `cosmoscore`, `snscore`, `sbcore`)
> - Backend pushdown optimizations in `bridges/internal/nosqlstore/` (`firestore.go`, `spanner.go`, `bigtable.go`, `memory.go`)
> - Framework/ORM test cases (`conformance/frameworks/`), `bridge-compass` rules, Terraform module enhancements, and quickstart examples

### 5-Step Implementation Workflow

Because every bridge spans coupled artifacts, follow this **Spec-First Workflow**:

1. **Update Spec & Manifest First:**
   - Update the bridge specification in [`docs/specs/`](docs/specs/tier-1/) and classify the operation in `manifests/<bridge>.manifest.json` (validated against [`manifests/schema.json`](manifests/schema.json)).
   - Run `make sync-manifests` to sync `tools/bridge-compass/internal/manifests/embedded/` and verify `scripts/generate_portal.py --check`.
2. **Add a Failing Golden Vector First:**
   - Add language-neutral request/response, query/filter, error-mapping, or `BILINGUAL_NATIVE` round-trip cases under [`conformance/vectors/`](conformance/vectors/). Never mutate or weaken pre-existing `expected` vector outputs.
3. **Implement According to Bridge Tier ([`manifests/tier-a-parity.json`](manifests/tier-a-parity.json)):**
   - **Wasm-backed Tier-A bridges (`aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, `azure-servicebus-queues`):** Implement query/filter logic **once** in `bridges/pkg/querycore/{ddbcore,cosmoscore,snscore,sbcore}/` (and Stage 1 wire/store wiring in `bridges/internal/{ddb,cosmos,sqssns,servicebus}/` + `nosqlstore/`), then rebuild Wasm via `make build-wasm-docker` (or `./scripts/build_wasm_kernel.sh`). Modify `sdks/{python,typescript,java,dotnet}/core/` host bindings only if `querycore/{abi,batchcodec}/` or `cmd/wasmkernel/` exports change.
   - **Native 6-way Tier-A bridges (`azure-blob-storage`, `aws-s3-advanced`, `secrets-config-kms`):** Synchronize Stage 1 (`bridges/internal/{azblob,s3adv,secretskms}/`) and all five Stage 2 SDKs (Go, Python, TypeScript, Java, .NET) against the shared golden vector.
   - **Tier-B & Tier-2 Stage 1 bridges (`aws-eventbridge`, `azure-eventgrid`, `aws-kinesis`, `azure-eventhubs`, `serverless-runtime-shims`, `genai-bedrock-aoai`, `workflows-stepfunctions`, `identity-cognito-entra`):** Implement in `bridges/internal/<pkg>/` only (no separate Stage 2 wrapper packages).
4. **Verify Parity, Formatting & Test Suites:**
   ```bash
   make test-bridge BRIDGE=<slug>
   PYTHONDONTWRITEBYTECODE=1 python3 scripts/check_tier_a_parity.py --base origin/staging --head HEAD --format text
   make test-queries      # When touching querycore or nosqlstore pushdowns
   make fmt-check
   make lint
   ```
   For Tier-A changes across languages, run the `testCommands` listed in `manifests/tier-a-parity.json` (or `make test-unit`). If modifying Terraform under [`terraform/modules/`](terraform/modules/), also verify `tflint`, `terraform validate`, and `terraform test` in an isolated temp copy (as `make test-unit` does).
5. **Open a PR to `staging`:**
   - Complete [`.github/PULL_REQUEST_TEMPLATE.md`](.github/PULL_REQUEST_TEMPLATE.md). Do not add `Tier-A-Sync-Exempt:` trailers unless approved for an explicit single-language bugfix or docs/wire-only change.

---

## 7. Core Architectural Guardrails & Clean-Room Licensing

Every contribution must uphold the invariants in [`docs/architecture/01-system-architecture.md`](docs/architecture/01-system-architecture.md) and [`docs/architecture/06-identity-and-audit-architecture.md`](docs/architecture/06-identity-and-audit-architecture.md):

- **No DNS Hijacking or MITM Certs:** Client routing relies strictly on standard SDK endpoint environment overrides (`AWS_ENDPOINT_URL_*`, Azure endpoints/connection strings).
- **3-Mode Non-Repudiable Identity & 4-Layer Cloud Audit (`AUTH_MODE`):** Preserve verified principal attribution (`principalSubject`, `X-Goog-Request-Reason`, `x-goog-custom-audit-*`, and locked audit sinks) across `FEDERATED_PRINCIPAL`, `VERIFIED_HMAC_MAPPING`, and loopback-guarded `WORKLOAD_PASSTHROUGH`.
- **`BILINGUAL_NATIVE` Default:** Stage 1 and Stage 2 must read and write idiomatic GCP schemas/messages concurrently with Stage 3 native clients without ETL (`STRICT_ENVELOPE` is opt-in only).
- **Strict Semantics & Terraform-Owned Prod DDL:** Default to `BRIDGE_SEMANTIC_MODE=strict` (`X-Bridge-Error-Origin: bridge-semantic-strict`) and `AUTO_PROVISION_DEV=false` in production.
- **Clean-Room & Permissive Licensing (`Apache-2.0`):** All contributions are licensed under the [Apache License 2.0](LICENSE). Protocol parsers and SDK shims must be authored solely from publicly documented specifications and tested against official open-source client SDKs. Imported conformance test corpora must use permissive licenses (`Apache-2.0`, `MIT`, `MIT-0`, `BSD-3-Clause`) with attribution in [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md) and [`NOTICE`](NOTICE)—copyleft (`AGPL-3.0`/`GPL`) and source-available (`SSPL`/`BSL`) test sources are strictly prohibited.

---

## 8. Pull Request Checklist

- [ ] PR branches from `origin/staging` and targets `--base staging` (never `main`).
- [ ] Relevant spec (`docs/specs/`) and manifest (`manifests/*.manifest.json`) updated, embedded manifests synced (`make sync-manifests`), and `PYTHONDONTWRITEBYTECODE=1 python3 scripts/generate_portal.py --check` passes.
- [ ] If `bridges/pkg/querycore/` changed: Wasm rebuilt (`make build-wasm-docker` or `./scripts/build_wasm_kernel.sh --check`) and `make bench-wasm` passes.
- [ ] `PYTHONDONTWRITEBYTECODE=1 python3 scripts/check_tier_a_parity.py --base origin/staging --head HEAD --format text` passes.
- [ ] Identity and Cloud Audit attribution fields (`principalSubject`, `X-Goog-Request-Reason`, service-native audit tags) preserved.
- [ ] Scaling implications or GCP quota interactions documented in the spec and [`docs/architecture/04-scaling-and-performance-guide.md`](docs/architecture/04-scaling-and-performance-guide.md).
- [ ] `make test-bridge BRIDGE=<slug>` (or `make test-unit`), `make fmt-check`, and `make lint` pass without weakened golden vectors or skipped tests.
