# 3-Layer Testing & Reference Application Cohort Suite (`conformance/`)

This workspace implements the **3-Layer Testing Architecture** and **CI FinOps Governance** specified in [`docs/architecture/07-testing-strategy-and-cost-governance.md`](../docs/architecture/07-testing-strategy-and-cost-governance.md).

## Workspace Layout

```text
conformance/
├── README.md
├── vectors/                    # Layer 1 (Local & PR, $0): Language-neutral YAML/JSON golden codec,
│                               # crypto, query/filter (1,500+ oracle vectors), and upstream spec locks
├── queries/                    # F37 4-way differential query conformance & oracle recorders
├── emulators/                  # Layer 2 (Local & PR, $0): Docker Compose stack running official
│                               # Spanner, Firestore, Bigtable, Pub/Sub, and GCS local emulators
├── mockgcp/                    # Layer 2 (Local & PR, $0): Deterministic Go gRPC/HTTP contract mocks
│                               # for KMS, Secret Manager, Tasks, STS, Vertex Model Garden & Model Armor
├── e2e/                        # Layer 2 (Local & PR, $0): 328-test opaque-box E2E suite (Tiers 1-4)
├── frameworks/                 # F34 unmodified 5-language ORM & framework conformance suite
├── chaos/                      # F39 Mini-Jepsen linearizability & messaging lease-expiry chaos
├── storage-gauntlet/           # F40 S3/Azurite, >32-block Compose, rclone & Terraform lock tests
├── bilingual-fuzz/             # F42 stateful Stage 1 <-> Stage 3 BILINGUAL_NATIVE ping-pong fuzzer
├── asl-and-events/             # F43 Step Functions ASL & Lambda/Functions event-envelope corpus
├── canary/polyglot/            # F32 weekly unpinned @latest 5-language SDK wire canary
└── cohort/                     # Layer 3 (Weekly Test Train + Optional Local Dev Sandbox):
    ├── cohort-catalog.json     # 14 permissively licensed (Apache-2.0/MIT/MIT-0) AWS & Azure GitHub
    │                           # apps giving 100% coverage of all 15 bridges (Tier-1 + Tier-2) & 5 langs
    ├── terraform/              # Ephemeral live-GCP micro-stack (100-PU Spanner, Cloud Run, kind)
    └── runner/                 # Live cohort adapters C-01..C-14 + F46d live Cloud Run quickstart probe
```

## Execution Model & FinOps Guardrails

- **Layer 1 & Layer 2 Run 100% Locally & on Every PR (`$0.00` Cloud Spend):**
  Developers run `make test-unit` and `make test-integration` offline/locally, and GitHub Actions runs both on free standard runners for every PR commit.
- **Layer 3 Runs via the Scheduled Weekly Test Train (`<$5/month` Steady State):**
  Raw PR pushes never provision live GCP resources (preventing PR-storm cost spikes). Instead, merged PRs ride the **Weekly Test Train** (`Sun 03:00 UTC`, skipping automatically if zero bridge code changed) using a shared `100-PU` Spanner micro-stack, scale-to-zero Cloud Run, `kind`-in-runner for K8s sidecar tests, a 30-minute TTL Reaper, hard GCP Consumer Quota caps, and a **\$25/month** Cloud Billing kill-switch.
