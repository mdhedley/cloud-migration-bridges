# Project Governance

`gcp-migration-bridges` is an open, vendor-neutral community project licensed under the [Apache License 2.0](LICENSE).

## 1. Roles & Responsibilities

- **Users & Adopters:** Community members using the wire bridges, Stage 2 SDKs, Terraform modules, or `bridge-compass` CLI and reporting real-world migration feedback or edge cases.
- **Contributors:** Anyone submitting specification improvements, conformance vectors, bug fixes, documentation, or bridge/SDK implementations.
- **Subsystem Maintainers:** Domain owners responsible for reviewing PRs across specific pillars:
  - `bridgecore` & Go Wire Proxies (`bridges/`)
  - Language SDK Workspaces (`sdks/python`, `sdks/typescript`, `sdks/java`, `sdks/dotnet`, `sdks/go`)
  - Terraform Modules (`terraform/modules/`)
  - `bridge-compass` & Manifests (`tools/bridge-compass/`, `manifests/`)
- **Steering Maintainers:** Oversee architectural invariants, cross-stage bilingual compatibility guarantees, security releases, and roadmap prioritization.

## 2. Decision Making & RFC Process

1. **Routine Changes** (bug fixes, adding already-specified operations, documentation clarifications) require approval from at least one Subsystem Maintainer and passing CI conformance checks.
2. **Architectural Changes** (adding a new Tier-1/Tier-2 bridge, changing a `BILINGUAL_NATIVE` storage/message layout, or altering Terraform module input/output contracts) require a Specification PR in [`docs/specs/`](docs/specs/) with a 7-day review window to ensure backward compatibility across Stage 1, Stage 2, and Stage 3 consumers.

## 3. Compatibility & Deprecation Policy

Because production workloads rely on `BILINGUAL_NATIVE` schemas to run Stage 1 wire bridges alongside Stage 2 and Stage 3 services simultaneously:
- **Storage & Message Wire Layouts** in `BILINGUAL_NATIVE` mode are **strictly backward- and forward-compatible** within a major version (`v1.x`).
- Any schema evolution requires an explicit schema version marker and dual-read support across both Go bridges and all 5 Stage 2 language SDKs.
