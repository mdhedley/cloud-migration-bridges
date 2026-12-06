# Project Governance

`cloud-migration-bridges` is an open, vendor-neutral community project licensed under the [Apache License 2.0](LICENSE).

## 1. Roles & Responsibilities

- **Users & Adopters:** Community members using the wire bridges, Stage 2 SDKs, Terraform modules, or `bridge-compass` CLI and reporting real-world migration feedback or edge cases.
- **Contributors:** Anyone submitting specification improvements, conformance vectors, bug fixes, documentation, or bridge/SDK implementations.
- **Subsystem Maintainers:** Domain owners responsible for reviewing PRs across specific pillars:
  - `bridgecore`, `querycore` Sans-I/O Wasm Kernel & Go Wire Proxies (`bridges/`, `sdks/wasm/`)
  - Language SDK Workspaces (`sdks/python`, `sdks/typescript`, `sdks/java`, `sdks/dotnet`, `sdks/go` — 40 packages: `5 core` + `35 Tier-A`)
  - Terraform Modules (`terraform/modules/`)
  - `bridge-compass`, Manifests, Compatibility Portal & Maintainer Automation (`tools/bridge-compass/`, `tools/maintbot/`, `manifests/`, `docs/portal/`, `scripts/`)
- **Steering Maintainers:** Oversee architectural invariants, cross-stage bilingual compatibility guarantees, certified `staging → main` release train promotions, security releases, and roadmap prioritization.

### Current Maintainers

- **Lead / Steering Maintainer:** [`@mdhedley`](https://github.com/mdhedley) — overall project stewardship, architectural invariants, `staging → main` release train promotions, security response, and initial subsystem oversight across `bridges/`, `sdks/`, `terraform/modules/`, `tools/bridge-compass/`, `manifests/`, and `docs/portal/`.

### Becoming a Subsystem Maintainer

Contributors who demonstrate sustained, high-quality pull requests targeting `staging` and consistent architectural judgment in a pillar (Go bridges, Stage 2 SDKs, Terraform modules, `bridge-compass`/portal, or conformance) may be nominated—or self-nominate—for Subsystem Maintainer status via a pull request updating this file, approved by the Steering Maintainer.

Community expectations, security reporting, and support triage channels are documented in [`CODE_OF_CONDUCT.md`](CODE_OF_CONDUCT.md), [`SECURITY.md`](SECURITY.md), and [`SUPPORT.md`](SUPPORT.md).

## 2. Decision Making, Release Train & RFC Process

1. **Routine Changes** (bug fixes, adding already-specified operations, documentation clarifications) target `staging`, require approval from at least one Subsystem Maintainer, and must pass the path-filtered `ci-gate` + `Tier-A Parity Gate`. Certified `staging` states promote to `main` via `staging → main` promotion PRs (`base-branch-guard`).
2. **Architectural Changes** (adding a new Tier-1/Tier-2 bridge, changing a `BILINGUAL_NATIVE` storage/message layout, or altering Terraform module input/output contracts) require a Specification PR in [`docs/specs/`](docs/specs/) with a 7-day review window to ensure backward compatibility across Stage 1, Stage 2, and Stage 3 consumers.

## 3. Compatibility & Deprecation Policy

Because production workloads rely on `BILINGUAL_NATIVE` schemas to run Stage 1 wire bridges alongside Stage 2 and Stage 3 services simultaneously:
- **Storage & Message Wire Layouts** in `BILINGUAL_NATIVE` mode are **strictly backward- and forward-compatible** within a major version (`v1.x`).
- Any schema evolution requires an explicit schema version marker and dual-read support across both Go bridges and all 5 Stage 2 language SDKs.

## 4. Scope Boundaries, Anti-Drift & Category 0 Graduation Policy

To prevent maintenance-surface explosion and keep reliability high across releases (see [`docs/architecture/08-platform-drift-and-production-resilience.md`](docs/architecture/08-platform-drift-and-production-resilience.md)):

1. **Data-Plane 80/20 Scope Freeze:**
   - Bridges intentionally implement the **stable core data-plane subset** plus read-only startup discovery operations (`Describe*`, `GetQueueUrl`, `Head*`).
   - Mutating DDL, account/billing administration, cross-region replication management, and niche proprietary extensions are owned by Terraform or Stage 3 native GCP services and MUST be explicitly recorded as `"ddl_guarded"` or `"unsupported"` (with remediation guidance) in `manifests/*.manifest.json`.
2. **Tiered Stage 2 SDK Sustainability (`Stage 1 → Stage 3` Default):**
   - **Default Migration Path (`Stage 1 → Stage 3`):** For stateless, event-driven, and low-call-density workloads, **`Stage 1` (`sidecar_spec`) → `Stage 3` (direct native Google Cloud SDK cutover via `deployment_topology = "resources_only"`)** is the default recommended path. Stage 2 is an optional accelerator rather than a mandatory intermediate hop.
   - Full hand-crafted 5-language Stage 2 wrapper SDKs (**Tier-A**) are reserved for high-call-site-density stateful data planes (`01`–`04`, `09`–`11`) alongside shared `sdks/*/core` packages.
   - Low-call-site-density event buses, streaming adapters, and serverless runtime shims (**Tier-B**: `05`–`08`, `12`, and Tier-2 bridges) transition directly from **Stage 1 (`sidecar_spec`) Go Gateways to Stage 3 (`resources_only`) native Google Cloud SDKs**, optionally using the shared `Stage2SDKConfig` / `Stage2Envelope` (`.native` + `with_audit_actor(...)`) helper in `sdks/*/core`—with zero separate Tier-B Stage 2 wrapper packages.
3. **Strict Semantic Fidelity Over Silent Approximation:**
   - Bridges MUST default to `BRIDGE_SEMANTIC_MODE=strict`, returning structured `400`/`501` errors (`X-Bridge-Error-Origin: bridge-semantic-strict`) whenever a requested consistency, atomicity, or isolation guarantee cannot be honored by the active `BACKEND_PROFILE`. Relaxed approximations require explicit operator opt-in via `BRIDGE_ALLOW_RELAXED_SEMANTICS`.
4. **Category 0 Native GCP Graduation & Retirement SLA:**
   - Retiring a bridge because Google Cloud shipped general-availability (GA) native protocol compatibility (**Category 0**) is an explicit project success milestone.
   - Upon GA of a Category 0 native GCP capability, the corresponding manifest transitions to `"lifecycleStatus": "maintenance_category0_available"` with `"category0Target"` metadata, `bridge-compass scan` automatically steers new migrations to `PASS_NATIVE_GCP`, `bridge-compass plan-evolution --to-category0` generates the native graduation checklist (`resources_only`), and existing bridge users receive **at least 12 months (or 2 minor release cycles)** of security and bug-fix support before deprecation/archival.
5. **Clean-Room Permissive Test Corpus Licensing (`conformance/`):**
   - External query, expression, filter, or application conformance suites imported into `conformance/` MUST originate exclusively from repositories under `Apache-2.0`, `MIT`, `MIT-0`, or `BSD-3-Clause` licenses with preserved attribution in [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md) and [`NOTICE`](NOTICE). Importing or translating test cases from copyleft (`AGPL-3.0`/`GPL`) or source-available (`SSPL`/`BSL`) repositories is strictly prohibited.
