# 3-Layer Testing & Reference Application Cohort Suite (`conformance/`)

This workspace implements the **3-Layer Testing Architecture** and **CI FinOps Governance** specified in [`docs/architecture/07-testing-strategy-and-cost-governance.md`](../docs/architecture/07-testing-strategy-and-cost-governance.md).

## Workspace Layout

```text
conformance/
├── README.md
├── vectors/                    # Layer 1 (Local & PR, $0): Language-neutral YAML/JSON golden codec,
│                               # AST/SQL compilation, and error-mapping vectors for Go/Py/TS/Java/C#
├── emulators/                  # Layer 2 (Local & PR, $0): Docker Compose stack running official
│                               # Spanner, Firestore, Bigtable, Pub/Sub, and GCS local emulators
├── mockgcp/                    # Layer 2 (Local & PR, $0): Deterministic Go gRPC contract mocks & I/O
│                               # header verifiers for Cloud KMS, Secret Manager, Tasks, and GCP STS
└── cohort/                     # Layer 3 (Weekly Test Train + Optional Local Dev Sandbox):
    └── cohort-catalog.json     # 10 permissively licensed (Apache-2.0/MIT/MIT-0) AWS & Azure GitHub
                                # apps giving 100% coverage of all 12 Tier-1 bridges & 5 languages
```

## Execution Model & FinOps Guardrails

- **Layer 1 & Layer 2 Run 100% Locally & on Every PR (`$0.00` Cloud Spend):**
  Developers run `make test-unit` and `make test-integration` offline/locally, and GitHub Actions runs both on free standard runners for every PR commit.
- **Layer 3 Runs via the Scheduled Weekly Test Train (`<$5/month` Steady State):**
  Raw PR pushes never provision live GCP resources (preventing PR-storm cost spikes). Instead, merged PRs ride the **Weekly Test Train** (`Sun 03:00 UTC`, skipping automatically if zero bridge code changed) using a shared `100-PU` Spanner micro-stack, scale-to-zero Cloud Run, `kind`-in-runner for K8s sidecar tests, a 30-minute TTL Reaper, hard GCP Consumer Quota caps, and a **\$25/month** Cloud Billing kill-switch.
