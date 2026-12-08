# `cloud-migration-bridges` Documentation Hub (`v0.5.1`)

Welcome to the documentation for **`cloud-migration-bridges`**. Whether you are an individual developer trying to get a personal AWS or Azure app running on Google Cloud in 5 minutes, or an enterprise platform architect reviewing security federation, Terraform topologies, and audit compliance, start with the track that matches your goal.

> **Release & Portal:** [`v0.5.1`](https://github.com/mdhedley/cloud-migration-bridges/releases) is published with signed multi-arch GHCR bridge images, CLI binaries, and Terraform modules pinned to `v0.5.1` (see [`CHANGELOG.md`](../CHANGELOG.md)). Launch the **Interactive Documentation & Live Wasm Portal** locally with `python3 -m http.server --directory docs/portal 8000` or browse it live at `https://mdhedley.github.io/cloud-migration-bridges/`.

---

## Pick Your Track

| Track | Best For | Start Here |
|---|---|---|
| **Fast Start (5 Minutes)** | Individual developers, side projects, prototypes, first-time evaluators (zero GCP Org, zero KMS, zero Entra ID needed) | [DynamoDB Quickstart](../examples/quickstart-dynamodb/README.md) · [Cosmos HTTPS Quickstart](../examples/quickstart-cosmos/README.md) · [SQS/SNS Quickstart](../examples/quickstart-sqs-sns/README.md) · [S3 Quickstart](../examples/quickstart-s3-advanced/README.md) · [Secrets/KMS Quickstart](../examples/quickstart-secrets-kms/README.md) · [GenAI Quickstart](../examples/quickstart-genai/README.md) · [Hero Demos](../examples/hero-demos/README.md) |
| **Authentication & Security** | Understanding and configuring the 3 `AUTH_MODE` paths (`WORKLOAD_PASSTHROUGH`, `VERIFIED_HMAC_MAPPING`, `FEDERATED_PRINCIPAL`) and 4-layer Cloud Audit Logs | [Identity Federation Setup Guide](playbooks/identity-federation-setup.md) · [06 — Identity & Audit Architecture](architecture/06-identity-and-audit-architecture.md) |
| **Terraform & Deployment Topologies** | Deploying via `sidecar_spec` (Cloud Run / GKE 1.29+), `cloud_run_internal`, or retiring sidecars with `resources_only` | [Terraform Modules Catalog](../terraform/README.md) · [03 — Terraform & Deployment Topologies](architecture/03-terraform-and-deployment-topologies.md) |
| **Component Specs & Capabilities** | Inspecting ports, protocols, 4-way NoSQL backends (`firestore-native`, `cloud-spanner`, `cloud-bigtable`, `memory`), quotas, and Stage 2 SDKs for all 15 bridges | [Tier-1 Specs (01–12)](specs/tier-1/) · [Tier-2 Specs (GenAI, Workflows, Identity)](specs/tier-2/) · [Tier-2 Master Overview](specs/tier-2/roadmap-genai-workflows-identity.md) |
| **API Compatibility & Live Wasm Query Lab** | Comparing AWS/Azure APIs against GCP equivalents and testing DynamoDB / Cosmos / OData / SNS / Service Bus queries live in-browser | [Interactive Portal (`docs/portal/index.html`)](portal/index.html) |
| **Coding Agents (`Claude Code`, `Codex`, `agy`, `Cursor`)** | Machine-readable adoption instructions, exact flags/ports/Terraform contracts, and anti-hallucination guardrails so AI agents adopt bridges cleanly | [Agent Adoption Playbook](AGENT_ADOPTION.md) · [`llms.txt`](../llms.txt) · [`data.json`](portal/data.json) |
| **Day-2 Operations & Cutover** | Static repo scanning (`bridge-compass scan`), live diagnostics (`doctor`), staging traffic replay, `X-Bridge-Error-Origin` troubleshooting, and Stage 3 retirement | [Migration Playbooks Index](playbooks/README.md) · [Stage 1 -> Stage 3 Walkthrough](playbooks/stage1-to-stage3-evolution.md) |
| **Contributors & Local Development** | Setting up Go `1.26` runtime (`Go 1.24.13` for Wasm kernel) / polyglot toolchains, Dockerless testing, Wasm rebuilds, and the 80/20 data-plane contribution workflow | [Contributing Guide](../CONTRIBUTING.md) · [Governance](../GOVERNANCE.md) · [Support](../SUPPORT.md) |

---

## Documentation Sections

1. **Quickstarts & Official Hero Demos (`examples/`)**
   - [AWS DynamoDB 60-Second 5-Language Quickstart](../examples/quickstart-dynamodb/README.md)
   - [Azure Cosmos DB 60-Second HTTPS 5-Language Quickstart](../examples/quickstart-cosmos/README.md)
   - [AWS SQS & SNS -> Pub/Sub 60-Second Quickstart](../examples/quickstart-sqs-sns/README.md)
   - [AWS S3 Advanced -> GCS 60-Second Quickstart](../examples/quickstart-s3-advanced/README.md)
   - [Secrets, Config & KMS -> GCP 60-Second Quickstart](../examples/quickstart-secrets-kms/README.md)
   - [GenAI (Bedrock + Azure OpenAI) -> Vertex AI 60-Second Quickstart](../examples/quickstart-genai/README.md)
   - [Unmodified Official-Repo Hero Demos (`awsdocs` & `Azure-Samples`)](../examples/hero-demos/README.md)
2. **Operational Playbooks (`docs/playbooks/`)**
   - [Playbooks Index](playbooks/README.md)
   - [AWS End-to-End Migration Playbook](playbooks/aws-migration-playbook.md)
   - [Azure End-to-End Migration Playbook](playbooks/azure-migration-playbook.md)
   - [Identity Federation Setup Guide (GCP, AWS & Azure)](playbooks/identity-federation-setup.md)
   - [Stage 1 -> Stage 3 Evolution Walkthrough](playbooks/stage1-to-stage3-evolution.md)
3. **Architecture & Engineering Specifications (`docs/architecture/`)**
   - [01 — System Architecture](architecture/01-system-architecture.md)
   - [02 — The 3-Stage Evolution Model & `BILINGUAL_NATIVE` Contract](architecture/02-three-stage-evolution-model.md)
   - [03 — Terraform Modules & Deployment Topologies](architecture/03-terraform-and-deployment-topologies.md)
   - [04 — Scaling Concerns, Quotas & Performance Guide](architecture/04-scaling-and-performance-guide.md)
   - [05 — `bridge-compass` CLI & Conformance Testing](architecture/05-bridge-compass-and-conformance.md)
   - [06 — Identity, Principal Attribution & 4-Layer Cloud Audit](architecture/06-identity-and-audit-architecture.md)
   - [07 — 3-Layer Testing Strategy & CI FinOps](architecture/07-testing-strategy-and-cost-governance.md)
   - [08 — Platform Drift Defense, Semantic Fidelity & Day-2 Resilience](architecture/08-platform-drift-and-production-resilience.md)
   - [09 — Adversarial Battle-Testing & Chaos Gauntlets](architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md)
   - [10 — Maintainer Automation, Drift Repair & Go 1.24 Wasm Kernel](architecture/10-maintainer-automation-drift-and-triage-os.md)
   - [11 — Strict GenAI Model Garden Routing](architecture/11-genai-model-garden-routing-spec.md)
4. **Workspace, Contributor & Tooling Guides**
   - [Contributing Guide](../CONTRIBUTING.md) · [Governance](../GOVERNANCE.md) · [Support](../SUPPORT.md) · [Changelog](../CHANGELOG.md)
   - [Runtime Bridges Workspace (`bridges/README.md`)](../bridges/README.md)
   - [Stage 2 Polyglot SDKs Workspace (`sdks/README.md`)](../sdks/README.md)
   - [Terraform Modules Catalog (`terraform/README.md`)](../terraform/README.md)
   - [`bridge-compass` CLI Reference (`tools/bridge-compass/README.md`)](../tools/bridge-compass/README.md)
5. **Research, Planning & Benchmarks**
   - [Review of Migration Bridges at AWS & Lessons for GCP](research/01-aws-migration-bridges-analysis.md)
   - [AWS & Azure -> GCP Platform Gap Analysis & Master Catalog](research/02-platform-gap-analysis-and-catalog.md)
   - [Execution Plan & Open-Source Launch Roadmap](plan/execution-and-oss-launch-plan.md)
   - [Scale & Chaos Benchmarks](benchmarks/README.md)
