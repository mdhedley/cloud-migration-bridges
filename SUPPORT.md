# Support & Triage Guide

Thank you for using **`cloud-migration-bridges`**. Use this guide to find documentation, ask migration questions, and file actionable bug or operation-support reports.

> **Project Scope:** `cloud-migration-bridges` is an independent open-source interoperability project licensed under Apache-2.0. It is **not** an official Google Cloud product and provides best-effort community support with no commercial SLA.

## 1. Check Documentation & Diagnostics First

Before opening a question or issue, review the built-in documentation and diagnostics:

- **Overview & Quickstarts:** [`README.md`](README.md) and [`docs/README.md`](docs/README.md)
- **Compatibility Matrix & Live Wasm Portal:** Open [`docs/portal/index.html`](docs/portal/index.html) locally (or visit the [GitHub Pages Portal](https://mdhedley.github.io/cloud-migration-bridges/)) to inspect per-bridge operation parity (`supported`, `ddl_guarded`, `unsupported`) and test query/filter expressions.
- **Bridge Specifications:** Detailed operation semantics, headers, and GCP backend mappings live under [`docs/specs/tier-1/`](docs/specs/tier-1/) and [`docs/specs/tier-2/`](docs/specs/tier-2/).
- **Environment & Bridge Preflight:** Run `bridge-compass doctor` against your target bridge endpoint or configuration to catch missing flags, port conflicts, or authentication mismatches early.

## 2. Where to Ask Questions

- **Usage, Architecture & Migration Questions:** Start a thread in [GitHub Discussions](https://github.com/mdhedley/cloud-migration-bridges/discussions) rather than opening a bug issue.
- **Contributing Code, Tests, or Docs:** Read [`CONTRIBUTING.md`](CONTRIBUTING.md) and [`GOVERNANCE.md`](GOVERNANCE.md) before opening pull requests (all pull requests target `staging`).

## 3. Filing an Actionable Bug Report

Use the [Issue Chooser](https://github.com/mdhedley/cloud-migration-bridges/issues/new/choose) and include as much of the following as applies:

1. **Bridge slug & component** (e.g., `aws-dynamodb`, `azure-cosmos-nosql`, `bridge-compass`, Terraform module, or Stage 2 SDK package).
2. **SDK language, SDK version, and operation name** (for example, `PutItem` with `ConditionExpression`).
3. **`X-Bridge-Error-Origin` response header** when reporting a runtime HTTP/wire error (distinguishes strict semantic refusals from upstream GCP or bridge-internal errors).
4. **Sanitized reproduction details:**
   - Output of `bridge-compass doctor`
   - A minimal, sanitized request/response capture (for example via `bridge-compass replay --export-repro`)
   - **Never** paste credentials, tokens, private keys, account/tenant/project IDs, or PII into public issues.

## 4. Requesting a New AWS or Azure Operation

If an AWS or Azure API operation returns `501 Not Implemented` or is marked `unsupported` / `ddl_guarded` in the manifest:

- Open an **Operation Request** via the [Issue Chooser](https://github.com/mdhedley/cloud-migration-bridges/issues/new/choose).
- Explain why Stage 1 runtime wire translation is needed for your workload rather than managing the resource via Terraform (`ddl_guarded`) or migrating directly to native Google Cloud SDKs (Stage 3).

## 5. Security Vulnerabilities

**Do not** open public GitHub issues for suspected security vulnerabilities.

Follow [`SECURITY.md`](SECURITY.md) and submit reports privately via [GitHub Private Vulnerability Reporting](https://github.com/mdhedley/cloud-migration-bridges/security/advisories/new).
