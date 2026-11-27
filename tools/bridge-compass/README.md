# `bridge-compass`: Pre-Migration Compatibility & Evolution CLI (`tools/bridge-compass/`)

Inspired by AWS **Babelfish Compass**, `bridge-compass` statically analyzes AWS and Microsoft Azure application repositories and Infrastructure-as-Code templates against our machine-readable compatibility manifests in [`manifests/`](../../manifests/).

## Capabilities

1. **`bridge-compass scan <path>`:**
   - Detects AWS (`boto3`, `@aws-sdk/*`, AWS Java SDK v2, AWS Go SDK v2, `AWSSDK.*`) and Azure (`Azure.*`, `Microsoft.Azure.Cosmos`) SDK calls across Python, TypeScript/JS, Java, C#/.NET, and Go.
   - Outputs an exact **Stage 1 Wire-Bridge Readiness Score**, flags Category 0 native GCP opportunities (e.g., MongoDB → Firestore Mongo compatibility), highlights required backend profiles or scaling alerts, and identifies any unsupported blockers before cutover.
2. **`bridge-compass init-terraform <path>`:**
   - Generates starter Terraform module blocks (`//terraform/modules/<bridge>`) and `app_env_vars` wiring from discovered resources.
3. **`bridge-compass plan-evolution <path>`:**
   - Maps call sites for incremental migration from **Stage 1 (Wire Bridge)** → **Stage 2 (Wrapper SDK)** → **Stage 3 (Native GCP)**.

See [`docs/architecture/05-bridge-compass-and-conformance.md`](../../docs/architecture/05-bridge-compass-and-conformance.md) and [`manifests/schema.json`](../../manifests/schema.json).
