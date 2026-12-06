# Changelog

All notable changes to `cloud-migration-bridges` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

> **Release Status:** `v0.5.0` is prepared and versioned across project manifests, SDKs, CLIs, and Terraform modules. **`v0.5.0` remains untagged** and the repository remains **`PRIVATE`** pending final maintainer release sign-off.

## [Unreleased]

### Added
- Community and repository governance files: `.devcontainer/devcontainer.json`, `.gitattributes`, `.editorconfig`, `CODE_OF_CONDUCT.md`, `SUPPORT.md`, `NOTICE`, and `CHANGELOG.md`.
- Maintainer stewardship and nomination process naming `@mdhedley` in [`GOVERNANCE.md`](GOVERNANCE.md).
- `Makefile` developer ergonomics: `.DEFAULT_GOAL := help` with self-documenting `help`, `build-compass`, `test-go`, `test-bridge` (`BRIDGE=<slug>`), `sync-manifests`, and `build-wasm-docker` (`golang:1.24.13-bookworm` + `binaryen` 108 + portal sync).
- Standalone cross-platform CLI binary builds (`bridge-compass` and `bridge-asl-transpiler` with `SHA256SUMS.txt`) in the release workflow.
- Per-module Terraform `README.md` documentation (HCL usage snippets, inputs, outputs), package-level GoDoc comments, Stage 2 SDK consumer install guides and registry metadata, and additional service quickstart examples.

### Changed
- Portable SHA-256 helpers (`sha256sum` with macOS `shasum -a 256` fallback) in `scripts/build_wasm_kernel.sh`.
- `Makefile` `test-unit` TypeScript step now runs `pnpm install --frozen-lockfile` before building, typechecking, and testing, and `test-integration` enforces `GOWORK=off`.
- CLI `--help` / `--version` ergonomics across `bridge-compass`, all 15 runtime bridge binaries, and `bridge-asl-transpiler`.
- Quickstart `smoke.sh` harnesses support single-language execution (`--lang`) and preserve already-running Docker Compose stacks.
- Public documentation (`README.md`, `ROADMAP.md`, `CONTRIBUTING.md`, architecture docs, specifications, playbooks, and examples) refactored for newcomer clarity.

### Fixed & Security
- Pre-public privacy sanitization removing personal email references and real cloud account/tenant/project/organization identifiers across bootstrap scripts, documentation, and test fixtures.
- Fork-PR CI safety hardening across GitHub Actions workflows (`pull_request_target` fork guards, CodeQL fork guards, base-branch guard skip behavior, and fork-safe linting/PR decision checks).

## [0.5.0] - Unreleased

*Versioned across project manifests; Git tag `v0.5.0` pending maintainer sign-off.*

### Added
- **Runtime Wire Bridges (Go 1.24):**
  - 12 Tier-1 bridges: `aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, `azure-servicebus-queues`, `aws-eventbridge`, `azure-eventgrid`, `aws-kinesis`, `azure-eventhubs`, `azure-blob-storage`, `aws-s3-advanced`, `secrets-config-kms`, and `serverless-runtime-shims`.
  - 3 Tier-2 bridges: `genai-bedrock-aoai`, `workflows-stepfunctions`, and `identity-cognito-entra`.
  - Supporting CLIs: `bridge-asl-transpiler` and `bridge-compass` (`scan`, `init-terraform`, `plan-evolution`, `replay`, `doctor`).
- **Identity, Security & Semantic Fidelity:**
  - Three authentication modes: `FEDERATED_PRINCIPAL`, `VERIFIED_HMAC_MAPPING`, and loopback-guarded `WORKLOAD_PASSTHROUGH`.
  - 4-layer Cloud Audit attribution, `BILINGUAL_NATIVE` coexistence default, `BRIDGE_SEMANTIC_MODE=strict`, `X-Bridge-Error-Origin` diagnostics, graceful `SIGTERM` drain, and hardened distroless non-root container images with SLSA provenance, Cosign signatures, and SPDX SBOMs.
- **Query Engine & Stage 2 Polyglot SDKs:**
  - Pure Go 1.24 Sans-I/O query/filter engine (`bridges/pkg/querycore/`) compiled to `sdks/wasm/bridge-kernel.wasm`.
  - 40 Stage 2 packages (`5` shared `core` packages + `35` Tier-A wrappers across Python, TypeScript, Java, .NET, and Go) with `.native` escape hatches.
- **Terraform, Portal & Quickstarts:**
  - 15 composable Terraform modules (`terraform/modules/<bridge>`) supporting `resources_only` Stage 3 graduation.
  - Manifest-synchronized Interactive Compatibility & Live Wasm Portal (`docs/portal/`), 60-second local quickstarts, and official hero demo harnesses.
