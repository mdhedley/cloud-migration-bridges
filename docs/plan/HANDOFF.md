# Cross-Instance Implementation Handoff — `cloud-migration-bridges`

> **Checkpoint Date**: `2026-11-29` (`main` at `e6fcfaa` / PR #35 prior to locking Pre-`v1.0.0` gates)
> **Repository**: `https://github.com/mdhedley/cloud-migration-bridges` (branch `main`, zero open PRs)
> **Purpose**: Self-contained resumption blueprint for starting a fresh Antigravity instance (which clones `origin/main` cleanly without prior VM-local `.agents/` or untracked planning files).

---

## 1. Executive Checkpoint Status

| Track / Milestone | Scope | Status | Merged PRs & `main` Commits |
| :--- | :--- | :--- | :--- |
| **Phase 1 — Specs, Manifests & CI Bootstrap** | Research, Architecture (`01–09`), 12 Tier-1 specs, 3 Tier-2 specs & manifests, cohort catalog, keyless GCP/Azure/AWS OIDC CI bootstrap, 39 live AWS + Azure golden wire vectors | **DONE** | [PR #2](https://github.com/mdhedley/cloud-migration-bridges/pull/2), [PR #3](https://github.com/mdhedley/cloud-migration-bridges/pull/3), [PR #4](https://github.com/mdhedley/cloud-migration-bridges/pull/4), [PR #17](https://github.com/mdhedley/cloud-migration-bridges/pull/17)–[PR #20](https://github.com/mdhedley/cloud-migration-bridges/pull/20), [PR #25](https://github.com/mdhedley/cloud-migration-bridges/pull/25) |
| **E2E Testing Track (`F29`)** | Independent opaque-box E2E harness (`conformance/e2e/`) — **328 verified tests** (`T1=140`, `T2=140`, `T3=34`, `T4=14`) across `F01–F28` + all 39 live golden wire probes | **DONE (100%)** | [PR #5](https://github.com/mdhedley/cloud-migration-bridges/pull/5), [PR #7](https://github.com/mdhedley/cloud-migration-bridges/pull/7) |
| **M1 — Wave 0 (`v0.1.0` Foundation, `F01`–`F12`)** | `bridgecore`, 5-language Stage 2 cores, Terraform `_shared`, `bridge-compass` MVP, `mockgcp`, emulators & CI bootstrap | **DONE** | [PR #4](https://github.com/mdhedley/cloud-migration-bridges/pull/4), [PR #6](https://github.com/mdhedley/cloud-migration-bridges/pull/6), [PR #8](https://github.com/mdhedley/cloud-migration-bridges/pull/8), [PR #10](https://github.com/mdhedley/cloud-migration-bridges/pull/10)–[PR #12](https://github.com/mdhedley/cloud-migration-bridges/pull/12) |
| **M2 — Wave 1 (`v0.2.0` Alpha, `F13`–`F16`)** | `01-aws-dynamodb`, `02-azure-cosmos-nosql`, `03-aws-sqs-sns`, `04-azure-servicebus-queues` | **DONE** | [PR #13](https://github.com/mdhedley/cloud-migration-bridges/pull/13)–[PR #16](https://github.com/mdhedley/cloud-migration-bridges/pull/16) |
| **M3 — Wave 2 (`v0.5.0` Beta, `F17`–`F19`)** | `09-azure-blob-storage`, `10-aws-s3-advanced`, `11-secrets-config-kms` | **DONE** | [PR #21](https://github.com/mdhedley/cloud-migration-bridges/pull/21) |
| **M4 — Wave 3 (`v0.9.0` RC, `F20`–`F24`)** | `05-aws-eventbridge`, `06-azure-eventgrid`, `07-aws-kinesis`, `08-azure-eventhubs`, `12-serverless-runtime-shims` | **DONE** | [PR #22](https://github.com/mdhedley/cloud-migration-bridges/pull/22)–[PR #24](https://github.com/mdhedley/cloud-migration-bridges/pull/24), [PR #26](https://github.com/mdhedley/cloud-migration-bridges/pull/26), [PR #27](https://github.com/mdhedley/cloud-migration-bridges/pull/27) |
| **M5 — Wave 4 (Core GA Build & Tier-2, `F25`–`F28`)** | Scale benchmarks (`F25`), Distroless + SLSA L3 + `cosign` release CI (`F26`), interactive portal + playbooks (`F27` + identity federation setup guide), Tier-2 bridges (`T2-01..T2-03`, `F28`) | **DONE** | [PR #28](https://github.com/mdhedley/cloud-migration-bridges/pull/28)–[PR #33](https://github.com/mdhedley/cloud-migration-bridges/pull/33), [PR #35](https://github.com/mdhedley/cloud-migration-bridges/pull/35) (`e6fcfaa`) |
| **M6 — Final Local E2E & Tier 5 Hardening (`F30`)** | **Phase 1:** 100% pass of all 328 local E2E tests (Tiers 1–4); **Phase 2:** Tier 5 white-box adversarial hardening loop until zero gaps | **IN PROGRESS (Phase 1 DONE)** | [PR #34](https://github.com/mdhedley/cloud-migration-bridges/pull/34) (`34b6cc7`) · Phase 2 active |
| **M7 — Platform Drift, Production Resilience & Query Conformance (`F31`–`F37`)** | Azure/Tier-2 spec lock, weekly polyglot `@latest` canary, `tools/sdkgen` + Category 0 schema, strict semantic guards + ORM suite, passive observe/replay, drain/`X-Bridge-Error-Origin`/`doctor`, `>= 1,500`-vector 4-way differential query conformance + `nosqlstore.QueryStore` query/GSI pushdown & `BRIDGE_MAX_RESIDUAL_SCAN_DOCS` guard | **NOT STARTED (Pre-`v1.0.0` Gate)** | Spec in `docs/architecture/08-*.md` |
| **M8 — Adversarial Battle-Testing & Chaos Gauntlets (`F38`–`F43`)** | SigV4/Azurite crypto differential fuzzing, Mini-Jepsen linearizability & lease nemesis chaos, S3/Azurite/`rclone`/`terraform` storage gauntlet, binary framing & TCP `RST` leak torture, `BILINGUAL_NATIVE` ping-pong fuzzer, ASL/Lambda event corpus | **NOT STARTED (Pre-`v1.0.0` Gate)** | Spec in `docs/architecture/09-*.md` |
| **M9 — Live-GCP Layer 3 Full E2E Cohort Certification (`F44`)** | Ephemeral live-GCP Terraform micro-stack, real `Makefile` `cohort-*` runner, `weekly-layer3-train.yml` fixes, immutable `pinnedCommit` SHAs on `C-01`..`C-14` (`15/15` bridges), and **>= 1 full 100% green Layer 3 live-GCP run** (`cohort_filter=all` in `gcp-migration-bridges-ci`) passing Gate A/B/C + clean teardown | **NOT STARTED (Pre-`v1.0.0` Gate)** | Spec in `docs/architecture/07-*.md` §7 |
| **`v1.0.0` GA Release Cutover** | Tag `v1.0.0` triggering `.github/workflows/release.yml` multi-arch Distroless OCI + SLSA L3 + `cosign` + SBOM | **BLOCKED UNTIL M6–M9 PASS** | — |

### What Is Already Merged & Verified on `main`
- **Waves 0–4 (`M1`–`M5`, `F01`–`F28`) & E2E Track (`F29`)**: All 12 Tier-1 bridges, all 3 Tier-2 bridges (`genai-bedrock-aoai`, `workflows-stepfunctions` + `bridge-asl-transpiler`, `identity-cognito-entra`), `bridgecore`, `bridge-compass`, `mockgcp` + standalone local emulators, all 5-language Stage 2 SDKs, all composable Terraform modules (`tests/*.tftest.hcl`), `bridges/Dockerfile.bridge` + `.github/workflows/release.yml`, interactive portal (`docs/portal/`), playbooks (including [`docs/playbooks/identity-federation-setup.md`](../playbooks/identity-federation-setup.md)), and the 328-test opaque-box [`conformance/e2e/`](../../conformance/e2e/README.md) harness are merged on `main` (`PR #2`–`PR #35`).
- **`M6 Phase 1` (`PR #34`, `34b6cc7`)**: Verified `328/328 PASS` (`0 FAIL`, `0 ERROR`) sequentially across Tiers 1–4 (`T1=140`, `T2=140`, `T3=34`, `T4=14`) against local emulators (`$0` cloud spend).

---

## 2. Exact Resume Point & Mandatory Pre-`v1.0.0` Remaining Work

> **Release Policy:** All conformance, resilience, chaos, and live-GCP verification milestones (**`M6` Phase 2, `M7`, `M8`, and `M9`**) MUST be completed and verified 100% green on `main` before declaring or tagging **`v1.0.0`**.

### Immediate & Remaining Pre-`v1.0.0` Milestones (`M6 Phase 2` -> `M9`)
1. **`M6 Phase 2` (`F30` — Active)**: Complete Tier 5 white-box adversarial hardening across Go bridges, `mockgcp`, 5-language SDKs, and Terraform modules until zero remaining security, protocol, or concurrency gaps, and re-verify `328/328` local E2E pass.
2. **`M7` (`F31`–`F37` — Platform Drift, Production Resilience & Differential Query Conformance Track, specified in [`docs/architecture/08-platform-drift-and-production-resilience.md`](../architecture/08-platform-drift-and-production-resilience.md))**:
   - **`F31` (Wave 2–3)**: Extend `conformance/scripts/check_upstream_api_drift.py` + `upstream-spec-lock.json` to lock `Azure/azure-rest-api-specs` + Tier-2 AWS `botocore` models + 100% `manifests/*.manifest.json` op classification; expand `record_golden_vectors.py` live probes to Cosmos DB Serverless, Service Bus (AMQP/WS/REST), Key Vault, App Config, and Kinesis.
   - **`F32` (Wave 2–3)**: Add `conformance/canary/polyglot/{python,typescript,java,dotnet,go}/` + `.github/workflows/weekly-polyglot-sdk-canary.yml` (`make test-sdk-canary`) testing floating `@latest` upstream SDKs through a wire-tap recorder against local Stage 1 bridges (`$0` cloud cost).
   - **`F33` (Wave 3)**: Position **`Stage 1 → Stage 3` (`resources_only` Terraform) as the default path** and Stage 2 as an optional accelerator (`sdks/*/core` + Tier-A stateful bridges `01`–`04`, `09`–`11`); implement `tools/sdkgen/cmd/sdkgen` (`--check` in PR CI) generating deterministic Tier-B Stage 2 thin envelopes (`05`–`08`, `12`, Tier-2) so workers focus deep `M7`–`M8` query/protocol engines on **Stage 1 Go bridges** rather than duplicating parsers across 5 languages; add `lifecycleStatus` / `category0Target` fields to `manifests/schema.json`.
   - **`F37` (Wave 2–3)**: Build `conformance/queries/` + `conformance/vectors/queries/*.golden.json` (`make test-queries`): import `Apache-2.0`/`MIT` query/filter suites (`partiql-tests`, `aws/event-ruler`, `dynalite`, `moto`, `cosmosdb-query`, `azure-sdk-for-net`), generate `>= 1,500` oracle-recorded vectors over `torture-seed.v1.json` across all 7 DSLs (`ddb-expr`, `ddb-partiql`, `cosmos-sql`, `cosmos-patch`, `table-odata`, `sns-eventbridge-pattern`, `servicebus-eventgrid-filter`), enforce 4-way `memory == firestore == spanner == bigtable` equivalence + `FuzzFilterPushdownSoundness`, **and eliminate full-collection scans via real backend pushdown** (see [`docs/architecture/08-platform-drift-and-production-resilience.md`](../architecture/08-platform-drift-and-production-resilience.md) §8.6): extend `bridges/internal/nosqlstore/store.go` with `QueryStore` (Firestore `WherePath`/`OrderByPath`/`Limit` + missing-index fallback, Spanner `JSON_VALUE` SQL, Bigtable `RowRange`+`Limit`), fix `bridges/internal/ddb/handler.go` (base SK bounds + `Limit` in `KeyRange`, atomic sparse GSI/LSI shadow index entries `__idx__<table>__<index>`, PartiQL `WHERE PK = ?` key routing), fix `bridges/internal/cosmos/handler.go` (conjunctive `planCosmosPushdown`, strict reject on `ST_*`/`udf.*`/correlated subqueries), enforce **`BRIDGE_MAX_RESIDUAL_SCAN_DOCS=10000`** (`X-Bridge-Error-Origin: bridge-semantic-strict`), and gate CI on 2,000-document spy read-count assertions (`<= 15` rows for DDB SK+Limit, `O(matched)` for GSI & Cosmos).
   - **`F34` (Wave 3–4)**: Add `bridges/pkg/bridgecore/semantics/` (`BRIDGE_SEMANTIC_MODE=strict` default + `BRIDGE_ALLOW_RELAXED_SEMANTICS=<guard_csv>` + `gcp_bridge_semantic_rejections_total`) and `conformance/frameworks/` (`make test-frameworks` ORM/framework conformance gate across Java/Python/TS/.NET/Go).
   - **`F35` (Wave 4)**: Add `bridges/pkg/bridgecore/observe/` (`BRIDGE_OBSERVE_MODE=off|passive|record_sanitized`, fuzz-tested PII-free `bridge.observe.summary.v1` & `bridge.capture.v1` NDJSON) + `bridge-compass scan --runtime-profile` & `bridge-compass replay`.
   - **`F36` (Wave 4 / GA)**: Wire `BRIDGE_SHUTDOWN_DRAIN_DELAY=5s` + Cloud Run `app_container_depends_on` + GKE native sidecar drain defaults in `terraform/modules/_shared`; emit `X-Bridge-Error-Origin` in `bridges/pkg/bridgecore/errmap` (`gcp_bridge_error_origins_total`); implement `bridge-compass doctor` (6-stage pre-cutover verifier) and `gcp_bridge_graduation_ops_total` burn-down scoring in `bridge-compass plan-evolution`.
3. **`M8` (`F38`–`F43` — Cross-Wave Adversarial Battle-Testing & Chaos Gauntlets, specified in [`docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md`](../architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md))**:
   - **`F38` (`make test-crypto-fuzz`)**: `conformance/vectors/crypto/` (`awslabs/aws-c-auth` `Apache-2.0` SigV4 + `Azure/Azurite` `MIT` multi-`sv` SAS/SharedKey vectors) + `bridges/pkg/bridgecore/auth/fuzz_differential_test.go` differential signer fuzzing & 1-bit tamper rejection.
   - **`F39` (`make test-chaos`)**: `conformance/chaos/` Go `-race` Mini-Jepsen harnesses: 50-worker contending multi-key NoSQL bank-transfer linearizability ($\sum B_i == 20{,}000$ under `10%` `Aborted` faults) + `ExpiresAt ± 5ms` lease-expiry races, consumer socket kills, and FIFO/session monotonicity.
   - **`F40` (`make test-storage-gauntlet`)**: `conformance/storage-gauntlet/` (`ceph/s3-tests` `MIT` + `versitygw` `Apache-2.0` S3 suite, `1..150`-block Azure Blob GCS `Compose` tree & Lease suite, unmodified `rclone` sync/check, and concurrent `terraform` S3+DDB `.tfstate` state-locking dogfood test).
   - **`F41` (`make test-protocol-torture`)**: CBOR allocation-bomb guards, EventStream CRC tamper checks, `1..7`-byte split `aws-chunked` & WS-AMQP frames, mid-stream `/$cbs` refresh, and 200 mid-upload TCP `RST` disconnects asserting `0` leaked goroutines (`goleak`) and `< 16 MiB` heap delta.
   - **`F42` (`make test-bilingual-fuzz`)**: `conformance/bilingual-fuzz/` 50-step stateful PRNG ping-pong sequences interleaving Stage 3 direct native GCP SDK writes/patches with Stage 1/2 partial updates across Firestore, Spanner, GCS & Pub/Sub.
   - **`F43` (`make test-asl-events`)**: `conformance/asl-and-events/` (`aws-powertools` `MIT-0` & `aws-lambda-go` `Apache-2.0` trigger envelopes across 5 languages + `aws-stepfunctions-examples` `.asl.json` conformance for `bridge-asl-transpiler`).
4. **`M9` (`F44` — Live-GCP Layer 3 Full E2E Cohort Certification, specified in [`docs/architecture/07-testing-strategy-and-cost-governance.md`](../architecture/07-testing-strategy-and-cost-governance.md) §7)**:
   - Note the distinction: local **E2E Tier 3** (`34/34` pairwise tests) passed in `PR #34`, whereas **Layer 3 Live-GCP** (`make cohort-up cohort-verify cohort-destroy`) is **not yet implemented** (`Makefile` currently holds placeholder `echo` stubs).
   - Build `conformance/cohort/{terraform,runner}/` (`100`-PU Spanner, Firestore, Pub/Sub, GCS, KMS, Distroless Cloud Run + `kind` sidecars, ephemeral Bigtable window), wire real `Makefile` `cohort-*` targets, and pin immutable `pinnedCommit` SHAs across all external repos in `conformance/cohort/cohort-catalog.json` (`C-01`..`C-14`, `15/15` bridges — adding `C-11` Tier-2 live, `C-12` Firestore+Spanner+Bigtable single-table/frameworks, `C-13` storage CLIs/Parquet dogfooding, and `C-14` live Cloud Run drain + `BILINGUAL_NATIVE` coexistence).
   - Fix the 3 exact gaps found in scheduled run `#46219249375` of [`.github/workflows/weekly-layer3-train.yml`](../../.github/workflows/weekly-layer3-train.yml): (1) pass `GCP_PROJECT_ID`, `GCP_REGION`, `COHORT_IDS`, and `RUN_ID` in the `Guaranteed Ephemeral Stack Teardown` step's `env:` block; (2) compute numeric Unix `EXPIRES_EPOCH=$(( $(date +%s) + 2700 ))` instead of ISO-8601 `${{ github.run_started_at }}` (required by GCP labels and [`reap.sh`](../../infra/ci-bootstrap/gcp/janitor/reap.sh)); (3) provision runner toolchains (`terraform`, `go`, `python`, `gcloud`, Docker Buildx, `kind`) and advance `last-green-layer3-train` on full `workflow_dispatch` (`cohort_filter=all`) runs.
   - **Exit Gate for `v1.0.0`:** Execute and archive **>= 1 complete 100% green full Layer 3 Live-GCP cohort + live E2E Tier 3/4 run** (`cohort_filter=all` across `C-01`..`C-14` / `15/15` bridges in `gcp-migration-bridges-ci`) passing Stage 1 cohort/E2E probes, Stage 3 native GCP readback, Cloud Audit Logs, and verified zero-orphan teardown before tagging `v1.0.0` ([`.github/workflows/release.yml`](../../.github/workflows/release.yml)).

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
- **GitHub Repository (`mdhedley/cloud-migration-bridges`)**:
  - All 13 keyless OIDC repository variables are already set (`AWS_VECTOR_*`, `AZURE_*`, `GCP_*`).
  - Environments `gcp-live-train` and `golden-vector-capture` and labels (`golden-vector-drift`, `upstream-api-drift`, `live-gcp-canary`, `train-regression`) are active.
  - Scheduled workflows active: [`weekly-golden-vectors.yml`](../../.github/workflows/weekly-golden-vectors.yml) (Sat `02:00 UTC`, 39 live probes committed in `conformance/vectors/golden/`), [`weekly-layer3-train.yml`](../../.github/workflows/weekly-layer3-train.yml) (Sun `03:00 UTC`; scheduled run `#46219249375` identified missing teardown `env:` `GCP_PROJECT_ID` + ISO-8601 `EXPIRES_EPOCH` + `Makefile` `cohort-*` stubs — tracked in `M9` / `F44`), [`pr-layer1-layer2.yml`](../../.github/workflows/pr-layer1-layer2.yml) (on every PR & push to `main`).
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
