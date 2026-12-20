# GEMINI.md — Repository Constitution (`cloud-migration-bridges`)

Non-negotiable invariants for all coding agents and automated tooling on `mdhedley/cloud-migration-bridges` (`40`-package Tier-A-only layout: `5` core + `35` Tier-A). Read [AGENTS.md](AGENTS.md) before editing Tier-A bridges or SDKs.

## 1. Security & Auth
- Default `AUTH_MODE` MUST remain `FEDERATED_PRINCIPAL`; authentication MUST fail closed.
- `WORKLOAD_PASSTHROUGH` MUST enforce a fatal loopback-only (`127.0.0.1` / `::1`) startup guard; never allow non-loopback or Cloud Run ingress passthrough.
- `AUTO_PROVISION_DEV` MUST default to `false` (no runtime table/bucket/topic creation in production).
- Every HTTP `>= 400` bridge response MUST carry `X-Bridge-Error-Origin`.
- Never log secrets, bearer tokens, raw credentials, or unredacted customer payloads.

## 2. Data & Storage
- Default data representation MUST remain `BILINGUAL_NATIVE` (zero proprietary envelopes that break Stage 3 native GCP reads).
- Residual in-memory query/filter evaluation MUST enforce `BRIDGE_MAX_RESIDUAL_SCAN_DOCS=10000` (no unbounded full-collection scans bypassing `nosqlstore`).
- DynamoDB/NoSQL secondary indexes use sparse shadow collections prefixed `__idx__<table>__<index>`.

## 3. Manifest & Portal Sync
- `manifests/*.manifest.json` MUST stay byte-identical with `tools/bridge-compass/internal/manifests/embedded/`.
- Portal data under `docs/portal/` MUST remain synchronized; verify with:
  `PYTHONDONTWRITEBYTECODE=1 python3 scripts/generate_portal.py --check`

## 4. Stage 2 Scope (`F33` / `F47`), Wasm Kernel (`F47`) & Tier-A Parity (`F45f`)
- **Tier-B bridges** (`05`–`08`, `12`, and `tier-2` services) use **Stage 1 Go Gateways -> direct Stage 3 native GCP** (optional `Stage2SDKConfig` and audit-header helpers live once in `sdks/*/core`; **zero** separate Tier-B Stage 2 wrapper packages).
- **4 `wasm_kernel_backed` Tier-A bridges** (`aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, `azure-servicebus-queues`): canonical SQL/expression/filter/codec logic lives once in `bridges/pkg/querycore/` (Go `1.24` -> `sdks/wasm/bridge-kernel.wasm`). Edits only rebuild `.wasm` via [scripts/build_wasm_kernel.sh](scripts/build_wasm_kernel.sh) and update shared golden vectors — **never** duplicate 5-way manual parsers (touch `sdks/*/core` hosts only when `bridges/pkg/querycore/{abi,batchcodec}/` changes).
- **3 `native_6way_sync` Tier-A bridges** (`azure-blob-storage`, `aws-s3-advanced`, `secrets-config-kms`): retain native streaming/FIPS implementations and require strict 6-way parity (`stage1` + Go/Python/TS/Java/.NET + golden vector) per [AGENTS.md](AGENTS.md) and [manifests/tier-a-parity.json](manifests/tier-a-parity.json).

## 5. Licensing & Hygiene
- Upstream test corpora and dependencies MUST obey [GOVERNANCE.md](GOVERNANCE.md)'s SPDX allowlist: `Apache-2.0`, `MIT`, `MIT-0`, `BSD-3-Clause` ONLY (forbid `AGPL-3.0`, `SSPL`, `BSL`, and OASIS/proprietary specs).
- Forbid deprecated env vars/scopes (`AWS_ENDPOINT_URL_EVENTS`, `AWS_ENDPOINT_URL_DYNAMODBSTREAMS`, `AWS_ENDPOINT_URL_STATES`, `AWS_ENDPOINT_URL_COGNITO_IDP`, `@gcp-bridges/`, `@gcp-migration-bridges/`).
- Forbid `TODO`, `TBD`, and `FIXME` in `docs/playbooks/` and `docs/portal/`.
- Never commit `E2E_` / `"e2e"` / `devstoreaccount1` / `cohort_orders_` test fixtures inside non-test `bridges/` production code.

## 6. Workflow, Toolchain & Docker Pins
- Pin Go strictly to **`1.24`** across `go.mod`, CI workflows, and Dockerfiles (never bump Go).
- Python automation scripts and tests under `scripts/`, `conformance/scripts/`, and `tools/maintbot/` MUST use **Python 3.12 stdlib + `unittest` only** (zero external `pip` dependencies).
- [bridges/Dockerfile.bridge](bridges/Dockerfile.bridge) MUST remain `CGO_ENABLED=0` with `gcr.io/distroless/static-debian12:nonroot`.
- Every external `uses:` action in [.github/workflows/release.yml](.github/workflows/release.yml) MUST be pinned to a 40-char commit SHA.
- Everyday PRs target **`staging`** (never `main`); `main` advances only from certified `staging` promotions.

## 7. Strict Subset & Anti-Reward-Hacking
- Never introduce silent error-swallowing (`except: pass`, `except Exception: pass`, empty `catch {}`, unchecked Go errors).
- Never add unjustified type escape hatches (`: any`, `as any`, `@ts-ignore`, `# type: ignore`, unjustified `//nolint`).
- Never weaken, mutate, or delete pre-existing golden vector `expected` entries or add test skips (`t.Skip`, `pytest.mark.skip`, `.skip(`, `@Disabled`, `[Fact(Skip=`) to pass CI; append new regression vectors instead.
- Never write mock-only unit tests when shared golden vectors, `conformance/mockgcp`, or local emulators/fakes apply.
- Reference spec: [10-maintainer-automation-drift-and-triage-os.md](docs/architecture/10-maintainer-automation-drift-and-triage-os.md).
