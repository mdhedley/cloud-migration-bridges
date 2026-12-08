# Project Roadmap

> **Release Status:** [`v0.5.1`](https://github.com/mdhedley/cloud-migration-bridges/releases) is publicly released with signed multi-arch GHCR bridge images, standalone CLI binaries, and the live [Interactive Docs & Wasm Query Portal](https://mdhedley.github.io/cloud-migration-bridges/). **Next up:** `v0.6.0` package and Terraform/OpenTofu registry publishing (see [`CHANGELOG.md`](CHANGELOG.md)).

This roadmap outlines what shipped in `v0.5.0`–`v0.5.1`, our planned release progression toward `v1.0.0` GA, and where contributors can jump in today. For detailed architecture and launch checklists, see [`docs/plan/execution-and-oss-launch-plan.md`](docs/plan/execution-and-oss-launch-plan.md).

---

## Shipped in `v0.5.0` – `v0.5.1`

All core runtime, SDK, Terraform, CLI, and conformance foundations are implemented and shipped at `0.5.1`:

- **15 Stage 1 Runtime Wire Bridges (Go `1.26`) + `bridge-asl-transpiler`:** Drop-in protocol proxies across 12 Tier-1 bridges (NoSQL, Queues/Topics, Event Buses, Streaming, Object Storage, Secrets/Config/KMS, Serverless Shims) and 3 Tier-2 bridges (GenAI Model Garden routing, Step Functions/Logic Apps workflows, Cognito/Entra identity).
- **Identity, Audit & Semantic Fidelity:** Non-repudiable `FEDERATED_PRINCIPAL` (GCP Workload/Workforce Identity Federation, built-in AWS STS & SigV4 verification, Entra/OIDC JWKS), `VERIFIED_HMAC_MAPPING`, and loopback-guarded `WORKLOAD_PASSTHROUGH`, paired with `BILINGUAL_NATIVE` coexistence, `BRIDGE_SEMANTIC_MODE=strict`, `X-Bridge-Error-Origin` diagnostics, and graceful `SIGTERM` drain.
- **Canonical Query Engine (`querycore`) & 40 Stage 2 SDK Packages:** Pure Go `1.24` Sans-I/O query/filter engine (`bridges/pkg/querycore/`) imported directly in Go and embedded as `sdks/wasm/bridge-kernel.wasm` across Python, TypeScript, Java, and .NET (`5` `core` packages + `35` Tier-A stateful wrappers with `.native` escape hatches).
- **15 Composable Terraform Modules:** Direct Git-subpath modules (`terraform/modules/<slug>`) supporting Cloud Run / GKE localhost sidecars (`sidecar_spec`), VPC-internal gateways (`cloud_run_internal`), and zero-migration Stage 3 native cutover (`deployment_topology = "resources_only"`).
- **`bridge-compass` CLI & Interactive Portal:** Static repo readiness scanning (`scan`), starter HCL generation (`init-terraform`), 6-stage live diagnostics (`doctor`), sanitized traffic capture replay (`replay`), Category 0 graduation planning (`plan-evolution --to-category0`), and the manifest-synchronized Compatibility Portal & Live Wasm Lab ([`docs/portal/`](docs/portal/index.html)).
- **Quickstarts, Hero Demos & 3-Layer Conformance:** Six 60-second local quickstart stacks (`examples/`), unmodified official AWS/Azure hero demos (`examples/hero-demos/`), differential query/crypto/protocol/chaos/bilingual gauntlets, 5-language framework tests, and live-GCP cohort verification (`conformance/`).

---

## Upcoming Milestones (`v0.5.0` -> `v1.0.0`)

| Release | Theme | Planned Deliverables |
|---|---|---|
| **`v0.5.0` – `v0.5.1`** *(Shipped)* | **Initial Public Tag, Hardening & Release Artifacts** | Tagged `v0.5.0` / `v0.5.1` and published signed distroless Go `1.26` container images to `ghcr.io/mdhedley/cloud-migration-bridges/*` with SLSA L3 provenance, Cosign signatures, SPDX SBOMs, standalone cross-platform CLI binaries (`bridge-compass` and `bridge-asl-transpiler`), and Dependabot/CodeQL/OpenSSF Scorecard hardening. |
| **`v0.6.0`** | **Package & Module Registry Publishing** | Publish Stage 2 SDKs (`40` packages) to PyPI, npm, Maven Central, NuGet, and tagged Go module paths (`sdks/go/*`); publish composable bridge modules to the Terraform / OpenTofu Registry; streamline release notes and upgrade guides. |
| **`v0.7.0` – `v0.9.0`** | **Expanded Data-Plane Parity & Backend Hardening** | Expand data-plane operation coverage, `querycore` expression/built-in parity, and `cloud-spanner` / `cloud-bigtable` pushdown optimizations based on real-world adoption; track upstream AWS Smithy, Azure TypeSpec, and OpenAI OpenAPI shifts; transition bridges cleanly to maintenance mode whenever Google Cloud ships GA **Category 0** native protocol compatibility. |
| **`v1.0.0`** | **GA Stability Commitment** | Long-term SemVer `1.0` compatibility guarantee for bridge wire behavior, `BILINGUAL_NATIVE` storage/message contracts, Stage 2 `.native` APIs, `bridge-compass` CLI schemas, and Terraform module inputs/outputs. |

---

## Open Contribution Areas & Good First Issues

Contributions targeting **`staging`** are welcome across the following self-contained areas (see [`CONTRIBUTING.md`](CONTRIBUTING.md) for toolchain setup and the 80/20 data-plane vs. DDL boundary):

1. **Data-Plane API Operations & Read-Only Discovery:** Add missing data-plane or startup discovery (`Describe*`, `Head*`) operations documented in [`docs/specs/`](docs/specs/tier-1/) and [`manifests/`](manifests/). *(Mutating DDL/admin operations remain intentionally owned by Terraform / Stage 3.)*
2. **Query, Filter & Pushdown Parity (`bridges/pkg/querycore/`):** Implement additional DynamoDB PartiQL/FilterExpression functions, Cosmos DB SQL built-ins, Azure Table OData operators, or SNS/Service Bus filter predicates alongside golden conformance vectors in [`conformance/`](conformance/).
3. **Framework & ORM Compatibility Cases:** Add reproducible test cases for popular Python, TypeScript, Java, .NET, and Go frameworks or ORMs under `conformance/frameworks/`.
4. **`bridge-compass` Scanner & Diagnostic Rules:** Improve AST pattern detection, scale/quota advisories, or `doctor` / `replay` ergonomics in [`tools/bridge-compass/`](tools/bridge-compass/README.md).
5. **60-Second Quickstarts & Example Coverage:** Add language snippets, multi-bridge compose examples, or step-by-step walkthroughs under [`examples/`](examples/hero-demos/README.md) for bridges without a dedicated quickstart yet (`azure-servicebus-queues`, `aws-eventbridge`, `azure-eventgrid`, `aws-kinesis`, `azure-eventhubs`, `azure-blob-storage`, `serverless-runtime-shims`, `workflows-stepfunctions`, `identity-cognito-entra`).
6. **Documentation & Portal Polish:** Clarify edge-case migration guides in [`docs/playbooks/`](docs/playbooks/README.md), add benchmark notes, or refine interactive examples in [`docs/portal/`](docs/portal/index.html).

Ready to get started? Read [`CONTRIBUTING.md`](CONTRIBUTING.md) and [`GOVERNANCE.md`](GOVERNANCE.md).
