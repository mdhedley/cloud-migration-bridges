# Cross-Instance Implementation Handoff — `gcp-migration-bridges`

> **Checkpoint Date**: `2026-11-28` (`main` at `f828d75` prior to adding this handoff doc)
> **Repository**: `https://github.com/mdhedley/gcp-migration-bridges` (branch `main`, clean working tree, zero open PRs)
> **Purpose**: Self-contained resumption blueprint for starting a fresh Antigravity instance (which clones `origin/main` cleanly without prior VM-local `.agents/` or untracked planning files).

---

## 1. Executive Checkpoint Status

| Track / Milestone | Scope | Status | Merged PRs & `main` Commits |
| :--- | :--- | :--- | :--- |
| **Phase 1 — Specs & CI Bootstrap** | Research, Architecture (`01–07`), 12 Tier-1 specs, Tier-2 roadmap, manifests, cohort catalog, keyless GCP/Azure/AWS OIDC CI bootstrap, 39 live AWS + Azure golden wire vectors | **DONE** | [PR #2](https://github.com/mdhedley/gcp-migration-bridges/pull/2) (`c8b4f0d`), [PR #3](https://github.com/mdhedley/gcp-migration-bridges/pull/3) (`5c0e1ca`) |
| **E2E Testing Track (`F29`)** | Independent opaque-box E2E harness (`conformance/e2e/`) — **328 verified tests** (`T1=140`, `T2=140`, `T3=34`, `T4=14`) across `F01–F28` + all 39 live golden wire probes | **DONE (100%)** | [PR #5](https://github.com/mdhedley/gcp-migration-bridges/pull/5) (`92c0dfa`), [PR #7](https://github.com/mdhedley/gcp-migration-bridges/pull/7) (`b3e2f60`) |
| **M1 — Wave 0 (`v0.1.0`) Foundation** | `5/7` sub-milestones merged green (`W0.1a`–`W0.3`); **`W0.4a` and `W0.4b` remaining** | **IN PROGRESS (5/7)** | [PR #4](https://github.com/mdhedley/gcp-migration-bridges/pull/4) (`eba80fc`), [PR #6](https://github.com/mdhedley/gcp-migration-bridges/pull/6) (`c4f86a7`), [PR #8](https://github.com/mdhedley/gcp-migration-bridges/pull/8) (`62fbb5b`), [PR #10](https://github.com/mdhedley/gcp-migration-bridges/pull/10) (`a5c3d55`), [PR #11](https://github.com/mdhedley/gcp-migration-bridges/pull/11) (`f828d75`) |
| **M2 — Wave 1 (`v0.2.0` Alpha)** | `01-aws-dynamodb`, `02-azure-cosmos-nosql`, `03-aws-sqs-sns`, `04-azure-servicebus-queues` | **NOT STARTED** | — |
| **M3 — Wave 2 (`v0.5.0` Beta)** | `09-azure-blob-storage`, `10-aws-s3-advanced`, `11-secrets-config-kms` | **NOT STARTED** | — |
| **M4 — Wave 3 (`v0.9.0` RC)** | `05-aws-eventbridge`, `06-azure-eventgrid`, `07-aws-kinesis`, `08-azure-eventhubs`, `12-serverless-runtime-shims` | **NOT STARTED** | — |
| **M5 — Wave 4 (`v1.0.0` GA)** | Scale/chaos benchmarks, Distroless + SLSA L3 + `cosign` release CI, interactive portal + playbooks, Tier-2 bridges (`T2-01..T2-03`) | **NOT STARTED** | — |
| **M6 — Final E2E & Tier 5 Hardening** | Phase 1: 100% pass of all 328 E2E tests (Tiers 1–4); Phase 2: Tier 5 white-box adversarial hardening loop until zero gaps | **NOT STARTED** | — |

### What Is Already Merged & Verified on `main`
- **`W0.1a` ([PR #4](https://github.com/mdhedley/gcp-migration-bridges/pull/4))**: Reconciled all 8 `manifests/*.manifest.json`, repo hygiene, Go 1.24 CI prep, verified `AWS_ENDPOINT_URL_EVENTBRIDGE` & `AWS_ENDPOINT_URL_DYNAMODB_STREAMS`.
- **`W0.1b` ([PR #6](https://github.com/mdhedley/gcp-migration-bridges/pull/6))**: `bridges/go.work` and all 6 core `bridges/pkg/bridgecore` packages (`protocol`, `cpguard`, `errmap`, `telemetry`, `gcpclient`, `codec`; 44 files, 39/39 live golden wire probes verified).
- **`W0.1c` ([PR #8](https://github.com/mdhedley/gcp-migration-bridges/pull/8))**: `bridges/pkg/bridgecore` security & stateful runtime (`auth` 3-mode identity + built-in AWS STS Broker + SigV4 + JWKS + SAS, `audit` 4-layer attribution, `lease`, `cache`, full middleware pipeline; all 11 packages passing `go test -race`).
- **`W0.2` ([PR #10](https://github.com/mdhedley/gcp-migration-bridges/pull/10))**: All 5 Stage 2 SDK workspaces & core packages (`sdks/python`, `sdks/typescript`, `sdks/java`, `sdks/dotnet`, `sdks/go`) wired to `conformance/vectors/stage2-core.golden.json` with 6-way Unicode parity and zero external runtime dependencies.
- **`W0.3` ([PR #11](https://github.com/mdhedley/gcp-migration-bridges/pull/11))**: Composable Terraform base [`terraform/modules/_shared`](../../terraform/modules/_shared/README.md) (`sidecar_spec`, `cloud_run_internal`, `resources_only`, `FEDERATED_PRINCIPAL`, WIF/OIDC, KMS, audit profiles, Pub/Sub Seek IAM) + `43/43` hermetic `terraform test` checks (`mock_provider "google"`).
- **E2E Suite ([PR #5](https://github.com/mdhedley/gcp-migration-bridges/pull/5) & [PR #7](https://github.com/mdhedley/gcp-migration-bridges/pull/7))**: Complete opaque-box E2E harness under [`conformance/e2e/`](../../conformance/e2e/README.md) (`328` tests covering `F01–F28` + `C-01..C-10` + 4 Wave 4 scenarios; `--self-test` 6/6 PASS). **Do NOT rebuild the E2E Testing Track** — simply run `conformance/e2e/run_e2e.py` to validate each milestone!

---

## 2. Exact Resume Point & Remaining Roadmap

### Immediate Next Sub-Milestones (Finish Wave 0 `M1`)
1. **`W0.4a` (`F10` — Layer 1/2 Conformance Harness & `mockgcp`)**:
   - `conformance/emulators/docker-compose.emulators.yml` (Firestore, Spanner, Bigtable, Pub/Sub, `fake-gcs-server`).
   - `conformance/mockgcp/` Go 1.24 deterministic gRPC/HTTP mock server covering KMS, Secret Manager, Parameter Manager, Cloud Tasks, Eventarc Publishing, Vertex AI / Model Armor, Cloud Workflows, Identity Platform, RFC 8693 STS, 4-Layer Audit Verifier, and Fault Injector (`429`/`503`/timeout).
   - Verify with `PYTHONDONTWRITEBYTECODE=1 python3 conformance/e2e/run_e2e.py --tier 1 --feature F10` and `--tier 2 --feature F10`.
2. **`W0.4b` (`F11` & `F12-part2` — `bridge-compass` CLI, Root `Makefile`, Full Wave 0 CI Upgrade)**:
   - `tools/bridge-compass/` Go 1.24 CLI: `scan` (5 languages + IaC -> 4-tier readiness report in MD/HTML/JSON), `init-terraform`, `plan-evolution` consuming `manifests/*.manifest.json`.
   - Root `Makefile` implementing `test-unit`, `test-integration`, `lint`, `fmt-check`, `cohort-up`, `cohort-verify`, `cohort-destroy`, `bench`.
   - Upgrade `.github/workflows/pr-layer1-layer2.yml` to run Go 1.24 (`bridges/`, `tools/bridge-compass/`, `conformance/mockgcp/`), all 5 Stage 2 SDK test suites, `terraform fmt`/`validate`/`test`, `conformance/e2e/run_e2e.py --self-test`, and Layer 2 emulator checks.
   - Verify `F11` & `F12` via `conformance/e2e/run_e2e.py` before opening/merging the Wave 0 closing PR.

### Subsequent Waves (`M2` -> `M6`)
- **M2 — Wave 1 (`v0.2.0` Alpha, 4 sequential PRs)**: `F13` (`01-aws-dynamodb` `:8081`), `F14` (`02-azure-cosmos-nosql` `:8082`), `F15` (`03-aws-sqs-sns` `:8083`), `F16` (`04-azure-servicebus-queues` `:8084` / AMQP `:5672`) — each shipping Go Stage 1 bridge + 5-language Stage 2 SDKs + composable Terraform module (`tests/*.tftest.hcl`) + L1/L2 tests.
- **M3 — Wave 2 (`v0.5.0` Beta, 3 sequential PRs)**: `F17` (`09-azure-blob-storage` `:8089`), `F18` (`10-aws-s3-advanced` `:8090`), `F19` (`11-secrets-config-kms` `:8091` 5-in-1).
- **M4 — Wave 3 (`v0.9.0` RC, 5 sequential PRs)**: `F20` (`05-aws-eventbridge` `:8085`), `F21` (`06-azure-eventgrid` `:8086`), `F22` (`07-aws-kinesis` `:8087`), `F23` (`08-azure-eventhubs` `:8088` / AMQP `:5673`), `F24` (`12-serverless-runtime-shims` `:8080`/`:9001`).
- **M5 — Wave 4 (`v1.0.0` GA)**: `F25` Scale & Chaos Benchmarks (`docs/benchmarks/`: `<1.2ms` p99, `<0.35ms` p50, `<28 MiB` idle RSS, 5 GiB O(1) streaming, 5k RPS secrets cache >99% hit), `F26` `bridges/Dockerfile.bridge` (`gcr.io/distroless/static-debian12:nonroot`, `<30 MB`, `UID 65532`) + `.github/workflows/release.yml` (SLSA L3, `cosign`, SPDX-JSON SBOM), `F27` Interactive Compatibility Portal (`docs/portal/`) & Playbooks (`docs/playbooks/`), and **`F28` Tier-2 Bridges (3 sequential PRs, manifests already committed in `manifests/` & `bridge-compass` embedded FS)**:
  - **`M5.4a` (`T2-01` `genai-bedrock-aoai` `:8092`, [Spec](../specs/tier-2/01-genai-bedrock-aoai.md))**: `bridges/cmd/genai-bedrock-aoai` + `bridges/internal/genai/` (Bedrock `Converse`/binary `EventStream` + Azure OpenAI SSE `[DONE]`/embeddings + Model Armor `guardrail_intervened` & `400 content_filter`) + 5 Stage 2 SDKs + `terraform/modules/genai-bedrock-aoai`.
  - **`M5.4b` (`T2-02` `workflows-stepfunctions` `:8093` + `bridge-asl-transpiler`, [Spec](../specs/tier-2/02-workflows-stepfunctions.md))**: `bridges/cmd/bridge-asl-transpiler` (positional & `transpile --input/--output` CLI) + `bridges/cmd/workflows-stepfunctions` + `bridges/internal/workflows/` (dual `AWSStepFunctions.*` & `AmazonStatesService.*`, 90-day name idempotency `ExecutionAlreadyExists`, `InvalidExecutionInput`, `SendTaskSuccess` callback waking) + 5 Stage 2 SDKs + `terraform/modules/workflows-stepfunctions`.
  - **`M5.4c` (`T2-03` `identity-cognito-entra` `:8094`, [Spec](../specs/tier-2/03-identity-cognito-entra.md))**: `bridges/cmd/identity-cognito-entra` + `bridges/internal/identity/` (`AWSCognitoIdentityProviderService.*`, Cognito & Entra B2C OIDC discovery + `/jwks.json` + `/oauth2/userInfo`, `/_blocking/beforeSignIn` `<= 1,000B` `claims_overflow=true` cap) + 5 Stage 2 SDKs + `terraform/modules/identity-cognito-entra`.
- **M6 — Final Milestone (`F30`)**:
  - Phase 1: Run all 328 opaque-box E2E tests sequentially (`--tier 1`, `--tier 2`, `--tier 3`, `--tier 4`) until 100% pass (`0 FAIL`, `0 ERROR`).
  - Phase 2: Tier 5 white-box adversarial hardening loop until zero remaining security, protocol, or concurrency gaps.
- **Cross-Wave Anti-Drift & Production Resilience Hardening Track (`F31`–`F37`, specified in [`docs/architecture/08-platform-drift-and-production-resilience.md`](../architecture/08-platform-drift-and-production-resilience.md))**:
  - **`F31` (Wave 2–3)**: Extend `conformance/scripts/check_upstream_api_drift.py` + `upstream-spec-lock.json` to lock `Azure/azure-rest-api-specs` + Tier-2 AWS `botocore` models + 100% `manifests/*.manifest.json` op classification; expand `record_golden_vectors.py` live probes to Cosmos DB Serverless, Service Bus (AMQP/WS/REST), Key Vault, App Config, and Kinesis.
  - **`F32` (Wave 2–3)**: Add `conformance/canary/polyglot/{python,typescript,java,dotnet,go}/` + `.github/workflows/weekly-polyglot-sdk-canary.yml` (`make test-sdk-canary`) testing floating `@latest` upstream SDKs through a wire-tap recorder against local Stage 1 bridges (`$0` cloud cost).
  - **`F33` (Wave 3)**: Implement `tools/sdkgen/cmd/sdkgen` (`--check` in PR CI) generating deterministic Tier-B Stage 2 thin envelopes (`05`–`08`, `12`, Tier-2) while keeping Tier-A rich 5-language Stage 2 SDKs focused on `01`–`04` & `09`–`11`; add `lifecycleStatus` / `category0Target` fields to `manifests/schema.json`.
  - **`F37` (Wave 2–3)**: Build `conformance/queries/` + `conformance/vectors/queries/*.golden.json` (`make test-queries`): import `Apache-2.0`/`MIT` query/filter suites (`partiql-tests`, `aws/event-ruler`, `dynalite`, `moto`, `cosmosdb-query`, `azure-sdk-for-net`), generate `>= 1,500` oracle-recorded vectors over `torture-seed.v1.json` across all 7 DSLs (`ddb-expr`, `ddb-partiql`, `cosmos-sql`, `cosmos-patch`, `table-odata`, `sns-eventbridge-pattern`, `servicebus-eventgrid-filter`), and enforce 4-way `memory == firestore == spanner == bigtable` pushdown equivalence + `FuzzFilterPushdownSoundness`.
  - **`F34` (Wave 3–4)**: Add `bridges/pkg/bridgecore/semantics/` (`BRIDGE_SEMANTIC_MODE=strict` default + `BRIDGE_ALLOW_RELAXED_SEMANTICS=<guard_csv>` + `gcp_bridge_semantic_rejections_total`) and `conformance/frameworks/` (`make test-frameworks` ORM/framework conformance gate across Java/Python/TS/.NET/Go).
  - **`F35` (Wave 4)**: Add `bridges/pkg/bridgecore/observe/` (`BRIDGE_OBSERVE_MODE=off|passive|record_sanitized`, fuzz-tested PII-free `bridge.observe.summary.v1` & `bridge.capture.v1` NDJSON) + `bridge-compass scan --runtime-profile` & `bridge-compass replay`.
  - **`F36` (Wave 4 / GA)**: Wire `BRIDGE_SHUTDOWN_DRAIN_DELAY=5s` + Cloud Run `app_container_depends_on` + GKE native sidecar drain defaults in `terraform/modules/_shared`; emit `X-Bridge-Error-Origin` in `bridges/pkg/bridgecore/errmap` (`gcp_bridge_error_origins_total`); implement `bridge-compass doctor` (6-stage pre-cutover verifier) and `gcp_bridge_graduation_ops_total` burn-down scoring in `bridge-compass plan-evolution`.
- **Cross-Wave Adversarial Battle-Testing & Chaos Gauntlets (`F38`–`F43`, specified in [`docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md`](../architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md))**:
  - **`F38` (Wave 2–3 — `make test-crypto-fuzz`)**: `conformance/vectors/crypto/` (`awslabs/aws-c-auth` `Apache-2.0` SigV4 + `Azure/Azurite` `MIT` multi-`sv` SAS/SharedKey vectors) + `bridges/pkg/bridgecore/auth/fuzz_differential_test.go` differential signer fuzzing & 1-bit tamper rejection.
  - **`F39` (Wave 3 — `make test-chaos`)**: `conformance/chaos/` Go `-race` Mini-Jepsen harnesses: 50-worker contending multi-key NoSQL bank-transfer linearizability ($\sum B_i == 20{,}000$ under `10%` `Aborted` faults) + `ExpiresAt ± 5ms` lease-expiry races, consumer socket kills, and FIFO/session monotonicity.
  - **`F40` (Wave 2–3 — `make test-storage-gauntlet`)**: `conformance/storage-gauntlet/` (`ceph/s3-tests` `MIT` + `versitygw` `Apache-2.0` S3 suite, `1..150`-block Azure Blob GCS `Compose` tree & Lease suite, unmodified `rclone` sync/check, and concurrent `terraform` S3+DDB `.tfstate` state-locking dogfood test).
  - **`F41` (Wave 3–4 — `make test-protocol-torture`)**: CBOR allocation-bomb guards, EventStream CRC tamper checks, `1..7`-byte split `aws-chunked` & WS-AMQP frames, mid-stream `/$cbs` refresh, and 200 mid-upload TCP `RST` disconnects asserting `0` leaked goroutines (`goleak`) and `< 16 MiB` heap delta.
  - **`F42` (Wave 3–4 — `make test-bilingual-fuzz`)**: `conformance/bilingual-fuzz/` 50-step stateful PRNG ping-pong sequences interleaving Stage 3 direct native GCP SDK writes/patches with Stage 1/2 partial updates across Firestore, Spanner, GCS & Pub/Sub.
  - **`F43` (Wave 3–4 — `make test-asl-events`)**: `conformance/asl-and-events/` (`aws-powertools` `MIT-0` & `aws-lambda-go` `Apache-2.0` trigger envelopes across 5 languages + `aws-stepfunctions-examples` `.asl.json` conformance for `bridge-asl-transpiler`).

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
   - Python (`sdks/python/`, `uv`): `gcp-migration-bridges-core`, `gcp-migration-bridges-<slug>` (`client.native`, `with client.with_audit_actor(...)`)
   - TypeScript (`sdks/typescript/`, `pnpm`): `@gcp-migration-bridges/core`, `@gcp-migration-bridges/<slug>` (`client.native`, `client.withAuditActor(...)`)
   - Java (`sdks/java/`, Maven Java 21): `dev.gcpbridges:core` / `dev.gcpbridges:<slug>` (`client.nativeClient()`, `client.withAuditActor(...)`)
   - C#/.NET (`sdks/dotnet/`, .NET 8): `GcpMigrationBridges.Core`, `GcpMigrationBridges.<Cloud>.<Service>` (`client.NativeClient`, `client.WithAuditActor(...)`)
   - Go (`sdks/go/`, Go 1.24): `github.com/mdhedley/gcp-migration-bridges/sdks/go/core`, `.../sdks/go/<compactslug>` (`client.Native()`, `core.WithAuditActor(ctx, ...)`)
4. **Composable Terraform Contract (`terraform/modules/*`)**:
   - Wrap [`terraform/modules/_shared`](../../terraform/modules/_shared/README.md); enforce rejecting `deployment_topology == "cloud_run_internal" && auth_mode == "WORKLOAD_PASSTHROUGH"`; include hermetic `tests/*.tftest.hcl` using `mock_provider "google"`; grant custom Pub/Sub Seek IAM (`pubsub.subscriptions.consume`, `get`, `seek`) on `aws-sqs-sns`, `aws-kinesis`, `azure-eventhubs`.
5. **PR, Git & CI Hygiene**:
   - Never commit `.agents/`, `PROJECT.md`, `TEST_INFRA.md`, `TEST_READY.md`, `.tfstate`, `.terraform/`, or build outputs. Never use `git add -A` or `git add .`.
   - User explicitly authorized **frequent autonomous PR merges to `main` without waiting for approval**, provided `.github/workflows/pr-layer1-layer2.yml` passes 100% green (`gh pr checks <n> --watch`, `gh pr merge <n> --squash --delete-branch`).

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
- **GitHub Repository (`mdhedley/gcp-migration-bridges`)**:
  - All 13 keyless OIDC repository variables are already set (`AWS_VECTOR_*`, `AZURE_*`, `GCP_*`).
  - Environments `gcp-live-train` and `golden-vector-capture` and labels (`golden-vector-drift`, `upstream-api-drift`, `live-gcp-canary`, `train-regression`) are active.
  - Scheduled workflows active: [`weekly-golden-vectors.yml`](../../.github/workflows/weekly-golden-vectors.yml) (Sat `02:00 UTC`, 39 live probes committed in `conformance/vectors/golden/`), [`weekly-layer3-train.yml`](../../.github/workflows/weekly-layer3-train.yml) (Sun `03:00 UTC`), [`pr-layer1-layer2.yml`](../../.github/workflows/pr-layer1-layer2.yml) (on every PR & push to `main`).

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
