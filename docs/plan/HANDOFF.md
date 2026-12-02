# Cross-Instance Implementation Handoff — `cloud-migration-bridges`

> **Checkpoint Date**: `2026-12-02` (`M1`–`M11` complete across `PR #2`–`PR #73`, `staging → main` release train active, `v1.0.0` untagged)
> **Repository**: `https://github.com/mdhedley/cloud-migration-bridges` (protected `main` + `staging` integration branch)
> **Purpose**: Self-contained resumption blueprint for starting a fresh Antigravity instance (which clones `origin/main` cleanly without prior VM-local `.agents/` or untracked planning files).

---

## 1. Executive Checkpoint Status

| Track / Milestone | Scope | Status | Merged PRs & References |
| :--- | :--- | :--- | :--- |
| **Phase 1 — Specs, Manifests & CI Bootstrap** | Research, Architecture (`01–11`), 12 Tier-1 specs, 3 Tier-2 specs & manifests, cohort catalog, keyless GCP/Azure/AWS OIDC CI bootstrap, 39 live AWS + Azure golden wire vectors | **DONE** | PRs `#2`–`#4`, `#17`–`#20`, `#25` |
| **E2E Testing Track (`F29`)** | Independent opaque-box E2E harness (`conformance/e2e/`) — **328 verified tests** (`T1=140`, `T2=140`, `T3=34`, `T4=14`) across `F01–F28` + all 39 live golden wire probes | **DONE (100%)** | PRs `#5`, `#7` |
| **M1–M5 — Waves 0–4 (`F01`–`F28`)** | `bridgecore`, all 12 Tier-1 bridges, all 3 Tier-2 bridges (`genai-bedrock-aoai`, `workflows-stepfunctions` + `bridge-asl-transpiler`, `identity-cognito-entra`), Terraform modules, Distroless + SLSA L3 + `cosign` release CI, interactive portal + playbooks | **DONE** | PRs `#4`–`#35` |
| **M6 — Final Local E2E & Tier 5 Hardening (`F30`)** | `328/328` local E2E pass (Tiers 1–4) + Tier 5 white-box adversarial security, protocol & concurrency hardening | **DONE** | PRs `#34`, `#40` |
| **M7 — Platform Drift, Production Resilience & Query Conformance (`F31`–`F37`)** | Azure/Tier-2 spec lock, weekly polyglot `@latest` canary, Category 0 schema, strict semantic guards + 5-lang ORM suite, passive observe/replay, drain/`X-Bridge-Error-Origin`/`doctor`, `>= 1,500`-vector 4-way differential query conformance + `nosqlstore.QueryStore` pushdown & `BRIDGE_MAX_RESIDUAL_SCAN_DOCS` guard | **DONE** | PRs `#41`, `#42`, `#44`, `#45` |
| **M8 — Adversarial Battle-Testing & Chaos Gauntlets (`F38`–`F43`)** | SigV4/Azurite crypto differential fuzzing, Mini-Jepsen linearizability & lease nemesis chaos, S3/Azurite/`rclone`/`terraform` storage gauntlet, binary framing & TCP `RST` leak torture, `BILINGUAL_NATIVE` ping-pong fuzzer, ASL/Lambda event corpus | **DONE** | PRs `#46`, `#49` |
| **M9 — Live-GCP Layer 3 Full E2E Cohort Certification (`F44`)** | Ephemeral live-GCP Terraform micro-stack, real `Makefile` `cohort-*` runner, `weekly-layer3-train.yml` fixes, immutable `pinnedCommit` SHAs on `C-01`..`C-14` (`15/15` bridges), live `cohort_filter=all` certification on `gcp-migration-bridges-ci` | **DONE** | PRs `#50`–`#63` |
| **M10 — Go `1.24` 4-Bridge Wasm Kernel & Tier-B Retirement (`F47`)** | Canonical `bridges/pkg/querycore/` → `sdks/wasm/bridge-kernel.wasm` across Python/TS/Java/.NET (`0 µs` native Go), all 8 high-scale speedups (`make bench-wasm`), Tier-B Stage 2 package retirement (`80 → 40` packages: `5 core` + `35 Tier-A`, `tools/sdkgen/` removed), repo rename to `cloud-migration-bridges` & git email scrub | **DONE** | PRs `#64`–`#67` |
| **M11 — Maintainer Automation CI OS & Pre-GA Day-0 Blockers (`F45`–`F46`)** | Path-filtered `staging → main` CI (`ci-gate`, `base-branch-guard`), PR Decision Cards, AWS Smithy/Cosmos/SQL-grammar AST drift pinning, 24/7 `tools/maintbot/`, two-mode Tier-A parity (`F45f`), native loopback HTTPS Cosmos + `/_explorer/emulator.pem` (`F46a`), 60s 5-lang quickstarts (`F46b`/`F46d`), self-healing hints (`F46c`), repro bundler (`F46e`), unmodified hero demos (`F46f`), OpenSSF Scorecard `v2.6.0` | **DONE** | PRs `#68`–`#73` |
| **`F48` — Strict GenAI Model Garden Routing & Interactive Wasm Portal** | 4-tier zero-forced-migration GenAI routing (Anthropic Claude 4.x/5.x `:rawPredict`, OpenAI GPT-6 `/publishers/openai/v1/responses`, Gemini 4 default tier, fail-closed `bridge-semantic-strict`), `observe_test.go:874` flake fix, docs refresh, and interactive AWS/Azure → GCP API + live in-browser Wasm query translation portal | **ACTIVE** | Spec in `docs/architecture/11-genai-model-garden-routing-spec.md` |
| **`v1.0.0` GA Release Cutover** | Manual maintainer launch checklist (flip repo `PUBLIC`, finish AWS OIDC `aws login`, enable Model Garden Anthropic/OpenAI terms in `gcp-migration-bridges-ci`, tag `v1.0.0`) | **AWAITING MAINTAINER SIGN-OFF** | — |

### What Is Already Merged & Verified
- **`M1`–`M11` (`F01`–`F47`)**: All 15 bridges (12 Tier-1 + 3 Tier-2 + `bridge-asl-transpiler`), `bridgecore`, `querycore` + `sdks/wasm/bridge-kernel.wasm`, **40** Stage 2 SDK packages (`5 core` + `35 Tier-A`), all composable Terraform modules (`tests/*.tftest.hcl`), `bridge-compass`, `tools/maintbot/`, `examples/{quickstart-{dynamodb,cosmos},hero-demos}/`, `docs/portal/`, `docs/playbooks/`, and the full Layer 1–3 conformance suites (`conformance/{e2e,queries,frameworks,chaos,storage-gauntlet,bilingual-fuzz,asl-and-events,canary,cohort}/`) are complete and verified (`PR #2`–`PR #73`).

---

## 2. Active Follow-Up Scope & Launch Cutover Policy

> **Branch & Release Policy:** All everyday PRs target **`staging`** (`base-branch-guard` blocks non-`staging` PRs to `main`). `main` advances exclusively via certified `staging → main` promotion PRs. Tagging **`v1.0.0`** (triggering [`.github/workflows/release.yml`](../../.github/workflows/release.yml)) remains a manual maintainer action after final sign-off.

1. **`F48` GenAI Model Garden Routing (`docs/architecture/11-genai-model-garden-routing-spec.md`)**: Implement `bridges/internal/genai/model_catalog.go`, strict 4-tier routing without `VERTEX_FORCE_GEMINI_TRANSLATION`, Bedrock `/converse` ↔ Vertex Anthropic `:rawPredict`/`:streamRawPredict` (`global`), OpenAI `/chat/completions` ↔ `/publishers/openai/v1/responses` + `/responses` pass-through, Gemini 4 pass-through, `mockgcp` wire fidelity, `TestPublishedModelCatalogDocSync`, Layer 2 E2E & Layer 3 `C-11` updates, and the `observe_test.go:874` flake fix.
2. **Documentation Refresh & Interactive API / Live Wasm Query Portal (`docs/portal/`)**: Keep all repository documentation synchronized with `M10`/`M11`/`F48` and provide interactive AWS/Azure → GCP component/API translation + live in-browser `bridge-kernel.wasm` query/pushdown translation in `docs/portal/`.

---

## 3. Canonical Architecture & Interface Contracts (Must Remain Consistent)

1. **Default Non-Overlapping Sidecar Ports (`BRIDGE_LISTEN_ADDR`, default `127.0.0.1:<port>`)**:
   - `:8081` `aws-dynamodb` (+ Streams + STS)
   - `:8082` `azure-cosmos-nosql` (+ Azure Table API)
   - `:8083` `aws-sqs-sns` (+ STS)
   - `:8084` `azure-servicebus-queues` (+ Queue REST; optional `AMQP_TCP_ADDR=127.0.0.1:5672`)
   - `:8085` `aws-eventbridge` (+ STS)
   - `:8086` `azure-eventgrid`
   - `:8087` `aws-kinesis` (+ CloudWatch `PutMetricData` + STS)
   - `:8088` `azure-eventhubs` (HTTP/WS/REST; optional `AMQP_TCP_ADDR=127.0.0.1:5673`)
   - `:8089` `azure-blob-storage`
   - `:8090` `aws-s3-advanced` (+ STS)
   - `:8091` `secrets-config-kms` (Secrets Mgr, SSM, KMS, Key Vault, App Config + STS)
   - `:8092` `genai-bedrock-aoai` (+ STS)
   - `:8093` `workflows-stepfunctions` (+ STS)
   - `:8094` `identity-cognito-entra` (+ STS)
   - `:8080` (ingress) / `:9001` (Lambda Runtime API loopback): `serverless-runtime-shims`
2. **Stage 1 Runtime Contract**:
   - Auth modes: `FEDERATED_PRINCIPAL` (default), `VERIFIED_HMAC_MAPPING`, `WORKLOAD_PASSTHROUGH` (loopback-only FATAL guard unless `BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH=true`).
   - Schema modes: `BILINGUAL_NATIVE` (default, zero-ETL live data interop across Stages 1/2/3) and opt-in `STRICT_ENVELOPE`.
   - Middleware order: Telemetry -> Protocol Demux -> Auth -> Audit (`bridge.audit.v1`) -> CPGuard (`AUTO_PROVISION_DEV=false`) -> Handler/Codec -> ErrorMapper -> Wire Framing.
   - Endpoints: `GET /healthz/ready`, `GET /healthz/live`, `GET /metrics` (exporting the 5 mandatory metrics).
   - Dynamic Azure `x-ms-version` echo supporting `2019-02-02` through `2026-10-06`+.
3. **Stage 2 5-Language SDK Naming**:
   - Python (`sdks/python/`, `uv`): `cloud-migration-bridges-core`, `cloud-migration-bridges-<slug>` (`client.native`, `with client.with_audit_actor(...)`)
   - TypeScript (`sdks/typescript/`, `pnpm`): `@cloud-migration-bridges/core`, `@cloud-migration-bridges/<slug>` (`client.native`, `client.withAuditActor(...)`)
   - Java (`sdks/java/`, Maven Java 21): `io.github.mdhedley:core` / `io.github.mdhedley:<slug>` (`client.nativeClient()`, `client.withAuditActor(...)`)
   - C#/.NET (`sdks/dotnet/`, .NET 8): `CloudMigrationBridges.Core`, `CloudMigrationBridges.<Cloud>.<Service>` (`client.NativeClient`, `client.WithAuditActor(...)`)
   - Go (`sdks/go/`, Go 1.24): `github.com/mdhedley/cloud-migration-bridges/sdks/go/core`, `.../sdks/go/<compactslug>` (`client.Native()`, `core.WithAuditActor(ctx, ...)`)
4. **Composable Terraform Contract (`terraform/modules/*`)**:
   - Wrap [`terraform/modules/_shared`](../../terraform/modules/_shared/README.md); enforce rejecting `deployment_topology == "cloud_run_internal" && auth_mode == "WORKLOAD_PASSTHROUGH"`; include hermetic `tests/*.tftest.hcl` using `mock_provider "google"`; grant custom Pub/Sub Seek IAM (`pubsub.subscriptions.consume`, `get`, `seek`) on `aws-sqs-sns`, `aws-kinesis`, `azure-eventhubs`.
5. **PR, Git & CI Hygiene**:
   - Never commit `.agents/`, `PROJECT.md`, `TEST_INFRA.md`, `TEST_READY.md`, `.tfstate`, `.terraform/`, or build outputs. Never use `git add -A` or `git add .`.
   - All feature/fix/doc PRs target `--base staging` (`base-branch-guard` blocks non-`staging` PRs to `main`), verified by `CI Gate (Required)` and `Tier-A Parity Gate (Required)`, then promoted via `staging → main` PRs. Always commit as `mdhedley <4700683+mdhedley@users.noreply.github.com>`.

---

## 4. E2E Test Suite Quick Reference (`conformance/e2e/`)

All 328 opaque-box tests are committed on `main` (pure Python 3.12 stdlib, zero external dependencies). See [`conformance/e2e/README.md`](../../conformance/e2e/README.md) for full options:

```bash
# Verify harness integrity + all 39 live AWS/Azure golden wire probes (6/6 PASS)
PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --self-test

# List all 328 registered tests
PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --list

# Target a specific feature or bridge during wave development
PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --tier 1 --feature F10
PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --tier 2 --feature F10

# Full sequential run for Final Milestone M6
PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --tier 1
PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --tier 2
PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --tier 3
PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --tier 4
```

---

## 5. Already-Provisioned Live Cloud & GitHub CI State (Do NOT Re-Bootstrap)

All 3 clouds and GitHub Actions are **already provisioned with keyless OIDC (zero static secrets)**. You do **not** need to re-run `infra/ci-bootstrap/bootstrap-all.sh` on the new VM:

- **GCP CI Sandbox**: Project `gcp-migration-bridges-ci` (Number `828643019387`, region `us-central1`), GitHub WIF provider (`github-actions-ci-pool/providers/github-oidc`), `bridge-federated-test-pool` (trusting Entra tenant `817ae42e-482c-4782-b693-5ccdaa6cf510`), persistent KMS key `bridge-sts-session-aead`, 30-min `ci-ttl-reaper` Cloud Run Job + Scheduler, \$25/mo Cloud Billing Budget + `ci-budget-killswitch` Cloud Run v2 service.
- **Azure CI Sandbox**: Free Trial subscription `a9c981ac-c01e-4a49-b841-c6cb10cf4ed2` (`spendingLimit: On`), tenant `817ae42e-482c-4782-b693-5ccdaa6cf510`, Entra OIDC client `753f71b5-2fb0-4668-9d97-a829669197a3`, isolated `rg-gcp-bridge-vectors` (`eastus`), \$10/mo consumption budget alert.
- **AWS CI Sandbox**: Account `603434660299`, region **`us-east-2`** (required by org SCP `p-mimhmvai`), keyless OIDC role `arn:aws:iam::603434660299:role/GcpBridgeGoldenVectorRecorder` (prefix-scoped to `gcp-bridge-vec-*`), persistent KMS key `arn:aws:kms:us-east-2:603434660299:key/9669a0c9-2e58-49a4-9910-2e8e93d467b7`, \$10/mo AWS Budget alert.
- **GitHub Repository (`mdhedley/cloud-migration-bridges`)**:
  - All 13 keyless OIDC repository variables are already set (`AWS_VECTOR_*`, `AZURE_*`, `GCP_*`).
  - Environments `gcp-live-train` and `golden-vector-capture` and labels (`golden-vector-drift`, `upstream-api-drift`, `live-gcp-canary`, `train-regression`) are active.
  - Scheduled workflows active: [`weekly-golden-vectors.yml`](../../.github/workflows/weekly-golden-vectors.yml) (Sat `02:00 UTC`, 39 live probes + Smithy/TypeSpec/SQL-grammar AST drift locks), [`weekly-layer3-train.yml`](../../.github/workflows/weekly-layer3-train.yml) (Sun `03:00 UTC`, live `cohort-up`/`verify`/`destroy` + `F46d` Cloud Run quickstart probe + certified `staging → main` promotion), [`pr-layer1-layer2.yml`](../../.github/workflows/pr-layer1-layer2.yml) (path-filtered `[main, staging]` PR gate), [`tier-a-parity.yml`](../../.github/workflows/tier-a-parity.yml), and [`scorecard.yml`](../../.github/workflows/scorecard.yml) (`v2.6.0`).
  - Identity federation guide (`PR #35`): [`docs/playbooks/identity-federation-setup.md`](../playbooks/identity-federation-setup.md) documents full GCP WIF + AWS STS/IAM + Microsoft Entra ID setup.

---

## 6. Fresh Antigravity VM Toolchain Note

On a brand-new Antigravity VM, verify/install any missing tools needed for local Layer 1/2 testing before building:
- **Go 1.24+** (check `go version`; `bridges/` and `sdks/go/` target Go 1.24)
- **Terraform >= 1.9** (needed for `terraform fmt` and hermetic `terraform test` in `terraform/modules/*`)
- **Python 3.12 + `uv`** (for `sdks/python/` and `conformance/e2e/`)
- **Node.js 22 + `pnpm`** (for `sdks/typescript/`)
- **Java 21 + Maven (`mvn`)** (for `sdks/java/`)
- **.NET 8 SDK (`dotnet`)** (for `sdks/dotnet/`)
- **Docker** (for `conformance/emulators/docker-compose.emulators.yml` in `W0.4a`+)
- **`gh` CLI** (pre-authenticated via connected GitHub plugin)
