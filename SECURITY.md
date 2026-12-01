# Security Policy & Threat Model

For the complete cryptographic identity, federation, and audit trail design, see [`docs/architecture/06-identity-and-audit-architecture.md`](docs/architecture/06-identity-and-audit-architecture.md).

## 1. Security Architecture Summary

`cloud-migration-bridges` enforces defense-in-depth across authentication, authorization, network exposure, and non-repudiable audit logging:

1. **Non-Repudiable User Attribution Without Static Keys (`FEDERATED_PRINCIPAL`):**
   - **Azure / OIDC:** Cryptographically validates incoming Entra ID / IdP `Bearer` JWTs against cached JWKS keys and exchanges them via **GCP Workforce / Workload Identity Federation (`sts.googleapis.com`)** so GCP IAM enforces per-user policies and **Cloud Audit Logs** record the exact user in `authenticationInfo.principalSubject`.
   - **AWS STS + SigV4:** Includes a built-in **AWS STS Identity Broker (`AssumeRoleWithWebIdentity` / `AssumeRole`)** issuing ephemeral `ASIA...` credentials with AEAD-sealed session tokens and **cryptographically verifying `AWS4-HMAC-SHA256` signatures** (including streaming `aws-chunked` chunks and ±5m clock-skew replay windows) on every data-plane call.
2. **Multi-Caller Legacy HMAC Support (`VERIFIED_HMAC_MAPPING`):**
   - When legacy workloads require static AWS `AKIA...` or Azure SharedKey/SAS credentials, verifier secrets are stored exclusively in **GCP Secret Manager** and mapped to least-privilege impersonated GCP Service Accounts.
3. **Strict Loopback Guardrail for `WORKLOAD_PASSTHROUGH` (`127.0.0.1`):**
   - Headless background workers opting into `AUTH_MODE=WORKLOAD_PASSTHROUGH` (pod ADC without per-request SigV4/SAS crypto verification) MUST bind solely to `127.0.0.1` (`::1`). The bridge binary refuses to start (`FATAL`) if `WORKLOAD_PASSTHROUGH` is paired with a non-loopback network interface without an explicit break-glass flag.
4. **4-Layer Tamper-Evident Audit Trail:**
   - Verified caller identities are simultaneously stamped into GCP `principalSubject`/`serviceAccountDelegationInfo`, `X-Goog-Request-Reason`, GCS `x-goog-custom-audit-*` / Spanner `RequestTag`, and an immutable `bridge.audit.v1` stream routed to a **Locked Cloud Logging Bucket**.
5. **Hardened Container Runtime:**
   - Stage 1 Go containers use `gcr.io/distroless/static-debian12:nonroot` (`UID 65532`), `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, drop `ALL` Linux capabilities, and ship with Sigstore `cosign` signatures + SLSA provenance + SPDX SBOMs.

## 2. Reporting a Vulnerability

Please **do not** open public GitHub issues for suspected security vulnerabilities (such as SigV4/JWT verification bypasses, SSRF, path traversal in object keys, expression/SQL injection in AST compilers, or privilege escalation across impersonated principals).

Report security issues privately via **GitHub Private Vulnerability Reporting** (`Security` tab → `Report a vulnerability` on this repository). Maintainers acknowledge reports within **48 hours** and target coordinated patches within **14 days** for critical/high issues.
