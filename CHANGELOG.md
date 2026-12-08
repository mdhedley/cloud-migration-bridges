# Changelog

All notable changes to `cloud-migration-bridges` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

> **Releases:** Published container images, CLI binaries, SLSA L3 attestations, and release notes are available on [GitHub Releases](https://github.com/mdhedley/cloud-migration-bridges/releases).

## [Unreleased]

## [0.5.1] - 2026-12-08

### Changed
- Upgraded the runtime Go toolchain from `1.24` to `1.26` across bridges, CLIs, `bridges/Dockerfile.bridge`, `.devcontainer/devcontainer.json`, and CI workflows (retaining Go `1.24.13` for deterministic `bridges/pkg/querycore/` Wasm kernel builds).
- Bumped runtime bridge binaries, `bridge-compass`, `bridge-asl-transpiler`, Terraform module defaults/examples, and portal metadata to `v0.5.1`.
- Updated Go, Maven, TypeScript (`typescript@7.0.2`, `vitest@5.1.2`), .NET, and GitHub Actions dependencies across workspaces.

### Fixed & Security
- Resolved all 341 Dependabot vulnerability alerts and all 70 CodeQL SAST findings; pinned GitHub Actions to full 40-char commit SHAs and scoped workflow permissions to job-level least privilege for OpenSSF Scorecard.
- Configured `.github/dependabot.yml` targeting `staging` and removed the redundant `renovate.json` config.
- Fixed UTF-8 BOM parsing in `conformance/scripts/check_upstream_api_drift.py` and volatile S3 bucket header scrubbing in `conformance/scripts/record_golden_vectors.py`.
- Implemented `FirestoreRpc.executePipelineCallable()` and migrated deprecated Jackson `JsonNode.fields()` calls in the Java SDKs.
- Stamped release `VERSION` via `bridges/Dockerfile.bridge` build args so `--version` in published container images reports the exact release tag.

## [0.5.0] - 2026-12-06

### Added
- **Runtime Wire Bridges:**
  - 12 Tier-1 bridges: `aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, `azure-servicebus-queues`, `aws-eventbridge`, `azure-eventgrid`, `aws-kinesis`, `azure-eventhubs`, `azure-blob-storage`, `aws-s3-advanced`, `secrets-config-kms`, and `serverless-runtime-shims`.
  - 3 Tier-2 bridges: `genai-bedrock-aoai`, `workflows-stepfunctions`, and `identity-cognito-entra`.
  - Supporting CLIs: `bridge-asl-transpiler` and `bridge-compass` (`scan`, `init-terraform`, `plan-evolution`, `replay`, `doctor`) with `--help` / `--version` support.
- **Identity, Security & Semantic Fidelity:**
  - Three authentication modes: `FEDERATED_PRINCIPAL`, `VERIFIED_HMAC_MAPPING`, and loopback-guarded `WORKLOAD_PASSTHROUGH`.
  - 4-layer Cloud Audit attribution, `BILINGUAL_NATIVE` coexistence default, `BRIDGE_SEMANTIC_MODE=strict`, `X-Bridge-Error-Origin` diagnostics, graceful `SIGTERM` drain, and hardened distroless non-root container images with SLSA L3 provenance, Cosign signatures, and SPDX SBOMs.
- **Query Engine & Stage 2 Polyglot SDKs:**
  - Pure Go 1.24 Sans-I/O query/filter engine (`bridges/pkg/querycore/`) compiled to `sdks/wasm/bridge-kernel.wasm`.
  - 40 Stage 2 packages (`5` shared `core` packages + `35` Tier-A wrappers across Python, TypeScript, Java, .NET, and Go) with `.native` escape hatches, consumer install guides, and registry metadata.
- **Terraform, Portal & Quickstarts:**
  - 15 composable Terraform modules (`terraform/modules/<bridge>`) supporting `resources_only` Stage 3 graduation with per-module `README.md` documentation.
  - Manifest-synchronized Interactive Compatibility & Live Wasm Portal (`docs/portal/`), 60-second local quickstarts (supporting `--lang` and existing Compose stacks), and official hero demo harnesses.
- **Community, Governance & Developer Ergonomics:**
  - Added `.devcontainer/devcontainer.json`, `.gitattributes`, `.editorconfig`, `CODE_OF_CONDUCT.md`, `SUPPORT.md`, `NOTICE`, `CHANGELOG.md`, and maintainer stewardship in [`GOVERNANCE.md`](GOVERNANCE.md).
  - Standalone cross-platform CLI binary builds (`bridge-compass` and `bridge-asl-transpiler` with `SHA256SUMS.txt`) in `.github/workflows/release.yml`, plus `Makefile` targets (`help`, `build-compass`, `test-go`, `test-bridge`, `sync-manifests`, `build-wasm-docker`).
  - Public documentation refactored across `README.md`, `ROADMAP.md`, `CONTRIBUTING.md`, architecture guides, specifications, and playbooks.

### Changed
- Portable SHA-256 helpers (`sha256sum` with macOS `shasum -a 256` fallback) in `scripts/build_wasm_kernel.sh`.
- `Makefile` `test-unit` TypeScript step runs `pnpm install --frozen-lockfile` before building, typechecking, and testing, and `test-integration` enforces `GOWORK=off`.

### Fixed & Security
- Pre-public privacy sanitization removing personal email references and real cloud account/tenant/project/organization identifiers across bootstrap scripts, documentation, and test fixtures.
- Fork-PR CI safety hardening across GitHub Actions workflows (`pull_request_target` fork guards, CodeQL fork guards, base-branch guard skip behavior, and fork-safe linting/PR decision checks).
