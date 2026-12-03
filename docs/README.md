# `cloud-migration-bridges` Documentation Hub (`v0.5.0`)

Welcome to the documentation for **`cloud-migration-bridges`**. Whether you are an individual developer trying to get a personal AWS or Azure app running on Google Cloud in 5 minutes, or an enterprise platform architect reviewing security federation, Terraform topologies, and audit compliance, start with the track that matches your goal.

> **Interactive Documentation & Live Wasm Portal:** Launch locally with `python3 -m http.server --directory docs/portal 8000` (or browse the deployed GitHub Pages portal at `https://mdhedley.github.io/cloud-migration-bridges/`).

---

## Pick Your Track

| Track | Best For | Start Here |
|---|---|---|
| **Fast Start (5 Minutes)** | Individual developers, side projects, prototypes, first-time evaluators (zero GCP Org, zero KMS, zero Entra ID needed) | [60-Second DynamoDB Quickstart](../examples/quickstart-dynamodb/README.md) · [60-Second Cosmos HTTPS Quickstart](../examples/quickstart-cosmos/README.md) · [Official Unmodified Hero Demos](../examples/hero-demos/README.md) |
| **Authentication & Security** | Understanding and configuring the 3 `AUTH_MODE` paths (`WORKLOAD_PASSTHROUGH`, `VERIFIED_HMAC_MAPPING`, `FEDERATED_PRINCIPAL`) and 4-layer Cloud Audit Logs | [Identity Federation Setup Guide](playbooks/identity-federation-setup.md) · [06 — Identity & Audit Architecture](architecture/06-identity-and-audit-architecture.md) |
| **Terraform & Deployment Topologies** | Deploying via `sidecar_spec` (Cloud Run / GKE 1.29+), `cloud_run_internal`, or retiring sidecars with `resources_only` | [Terraform Modules Catalog](../terraform/README.md) · [03 — Terraform & Deployment Topologies](architecture/03-terraform-and-deployment-topologies.md) |
| **Component Specs & Capabilities** | Inspecting ports, protocols, 4-way NoSQL backends (`firestore-native`, `cloud-spanner`, `cloud-bigtable`), quotas, and Stage 2 SDKs for all 15 bridges | [Tier-1 Specs (01–12)](specs/tier-1/) · [Tier-2 Specs (GenAI, Workflows, Identity)](specs/tier-2/) |
| **API Compatibility & Live Wasm Query Lab** | Comparing AWS/Azure APIs against GCP equivalents and testing DynamoDB / Cosmos / OData / SNS / Service Bus queries live in-browser | [Interactive Portal (`docs/portal/index.html`)](portal/index.html) |
| **Coding Agents (`Claude Code`, `Codex`, `agy`, `Cursor`)** | Machine-readable adoption instructions, exact flags/ports/Terraform contracts, and anti-hallucination guardrails so AI agents adopt bridges cleanly | [Agent Adoption Playbook](AGENT_ADOPTION.md) · [`llms.txt`](../llms.txt) · [`data.json`](portal/data.json) |
| **Day-2 Operations & Cutover** | Static repo scanning (`bridge-compass scan`), live diagnostics (`doctor`), staging traffic replay, `X-Bridge-Error-Origin` troubleshooting, and Stage 3 retirement | [Migration Playbooks Index](playbooks/README.md) · [Stage 1 -> Stage 3 Walkthrough](playbooks/stage1-to-stage3-evolution.md) |

---

## Documentation Sections

1. **Quickstarts & Official Hero Demos (`examples/`)**
   - [AWS DynamoDB 60-Second 5-Language Quickstart](../examples/quickstart-dynamodb/README.md)
   - [Azure Cosmos DB 60-Second HTTPS 5-Language Quickstart](../examples/quickstart-cosmos/README.md)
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
   - [11 — Strict GenAI Model Garden Routing (`F48`)](architecture/11-genai-model-garden-routing-spec.md)
4. **Research & Benchmarks**
   - [AWS & Azure -> GCP Platform Gap Analysis & Master Catalog](research/02-platform-gap-analysis-and-catalog.md)
   - [Scale & Chaos Benchmarks](benchmarks/README.md)
