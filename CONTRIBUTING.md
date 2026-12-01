# Contributing to `cloud-migration-bridges`

Thank you for contributing to `cloud-migration-bridges`! Our mission is to make migrating from AWS and Microsoft Azure to Google Cloud Platform seamless, auditable, predictable, and dead-end-free.

## 1. Spec-First Workflow

Because every migration bridge spans **four coupled artifacts**—a Go Stage 1 wire proxy, 5 Stage 2 language SDKs (Python, TypeScript, Java, C#/.NET, Go), a Terraform module, and a `bridge-compass` compatibility manifest—we enforce a **Spec-First Workflow**:

1. **Update Specification & Manifest First:**
   - Propose new API operations, backend profiles, or behavioral changes in [`docs/specs/`](docs/specs/) and update the corresponding JSON compatibility manifest in [`manifests/`](manifests/) (validated against [`manifests/schema.json`](manifests/schema.json)).
2. **Add Golden Conformance Vectors:**
   - Add language-neutral request/response, expression/SQL compilation, error-mapping, and `BILINGUAL_NATIVE` schema round-trip vectors in [`conformance/`](conformance/).
3. **Implement Across Stage 1, Stage 2 & Terraform:**
   - Stage 1 wire bridges are implemented in **Go** under [`bridges/`](bridges/).
   - Stage 2 wrapper libraries are maintained across all 5 languages under [`sdks/`](sdks/), each exposing a `.native` / `.NativeClient` escape hatch and `with_audit_actor(...)` attribution context.
   - Terraform updates live under [`terraform/modules/<bridge-slug>`](terraform/modules/).

## 2. Core Architectural Guardrails (Must Not Be Violated)

Every contribution must uphold our core design invariants (see [`docs/architecture/01-system-architecture.md`](docs/architecture/01-system-architecture.md) and [`docs/architecture/06-identity-and-audit-architecture.md`](docs/architecture/06-identity-and-audit-architecture.md)):

- **No DNS Hijacking or MITM Certs:** Client routing relies strictly on standard SDK endpoint environment overrides (`AWS_ENDPOINT_URL*`, Azure connection strings/endpoints).
- **3-Mode Non-Repudiable Identity & 4-Layer Cloud Audit (`AUTH_MODE`):** Bridges support `FEDERATED_PRINCIPAL` (Entra/OIDC JWKS + AWS STS `AssumeRole*` + verified SigV4 -> GCP Workforce/Workload Identity Federation `principalSubject`), `VERIFIED_HMAC_MAPPING`, and loopback-only `WORKLOAD_PASSTHROUGH`, stamping verified user principals across `principalSubject`, `X-Goog-Request-Reason`, `x-goog-custom-audit-*`, and locked audit sinks.
- **`BILINGUAL_NATIVE` Default:** Stage 1 and Stage 2 must read and write native-idiomatic GCP data/messages so Stage 3 native GCP clients can operate on the exact same live resources concurrently without ETL (use `STRICT_ENVELOPE` only as an opt-in flag for documented edge cases).
- **Pure GCP Runtime Translation:** Do not embed historical ETL or multi-cloud dual-write engines inside runtime bridge binaries.
- **Terraform Owns Prod DDL:** Production defaults to `AUTO_PROVISION_DEV=false` (Data Plane + Read/Discovery Control Plane only).

## 3. Clean-Room & Licensing Requirements

- All contributions are licensed under the **Apache License 2.0**.
- Protocol parsers and SDK shims must be authored solely from **publicly documented AWS, Azure, OASIS AMQP 1.0, CloudEvents, and GCP API specifications** and tested against official open-source client SDKs (`boto3`, `@aws-sdk/*`, `Azure.*`, `cloud.google.com/go`).
- Never copy proprietary or non-Apache-compatible source code into this repository.

## 4. Pull Request Checklist

- [ ] Relevant bridge spec in `docs/specs/` and manifest in `manifests/*.manifest.json` updated and schema-valid.
- [ ] Identity & Cloud Audit attribution fields (`principalSubject`, `X-Goog-Request-Reason`, service-native audit tags) preserved across all operations.
- [ ] Scaling implications or GCP quota interactions documented in the spec and [`docs/architecture/04-scaling-and-performance-guide.md`](docs/architecture/04-scaling-and-performance-guide.md).
- [ ] Golden conformance vectors and emulator integration tests passing across Stage 1 → Stage 2 → Stage 3 round trips.
- [ ] `tflint` and `terraform validate` passing for modified Terraform modules.
