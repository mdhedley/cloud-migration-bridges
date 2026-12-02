# Tier-2 Architectural Overview & Specification Index: Generative AI, Stateful Workflows & Customer Identity

This document serves as the architectural overview and master index for the three **Tier-2 Migration Bridges (`F28` — Wave 4 `M5.4`)**. Full, implementation-ready engineering specifications, Go package layouts, wire codecs, error mappings, Stage 2 SDK coordinates, and Terraform contracts live in the dedicated per-bridge specifications below:

| Bridge ID | Slug & Sidecar Port | Source Cloud Services | Target GCP Services | Authoritative Specification & Manifest |
| :--- | :--- | :--- | :--- | :--- |
| **T2-01** | `genai-bedrock-aoai` (`:8092`) | AWS Bedrock Runtime (`Converse`, `ConverseStream`, `InvokeModel*`, Guardrails) & Azure OpenAI (`Chat Completions`, `Responses`, `Embeddings`, Content Safety) | Vertex AI Model Garden (Anthropic Claude 4.x/5.x `:rawPredict`, OpenAI GPT-6 `/publishers/openai/v1/responses`, OpenAI MaaS, direct Gemini 4 `:generateContent`, Embeddings) & Google Cloud Model Armor | [**`01-genai-bedrock-aoai.md`**](01-genai-bedrock-aoai.md) · [`genai-bedrock-aoai.manifest.json`](../../../manifests/genai-bedrock-aoai.manifest.json) |
| **T2-02** | `workflows-stepfunctions` (`:8093` + `bridge-asl-transpiler`) | AWS Step Functions (Standard & Express, ASL `.asl.json`, Task Tokens) & Azure Logic Apps / Durable Functions | Google Cloud Workflows (`workflows.googleapis.com`, Native Callbacks) & Cloud Tasks | [**`02-workflows-stepfunctions.md`**](02-workflows-stepfunctions.md) · [`workflows-stepfunctions.manifest.json`](../../../manifests/workflows-stepfunctions.manifest.json) |
| **T2-03** | `identity-cognito-entra` (`:8094`) | AWS Cognito User Pools (`AWSCognitoIdentityProviderService.*`, OIDC) & Microsoft Entra External ID / Azure AD B2C | Google Cloud Identity Platform (`identitytoolkit.googleapis.com`, Multi-Tenancy, Blocking Functions) & Cloud Firestore (claims overflow) | [**`03-identity-cognito-entra.md`**](03-identity-cognito-entra.md) · [`identity-cognito-entra.manifest.json`](../../../manifests/identity-cognito-entra.manifest.json) |

---

## 1. Shared Tier-2 Architectural Invariants

Every Tier-2 bridge enforces the exact same core contracts as Tier-1 bridges (`01`–`12`):

1. **Three-Stage Evolution (`BILINGUAL_NATIVE` Default):**
   - **Stage 1 (`sidecar_spec` / `cloud_run_internal`):** Static `CGO_ENABLED=0` Go 1.24 distroless non-root container (`<30 MB`, `<28 MiB` idle RSS) listening on its dedicated collision-free loopback port (`:8092`, `:8093`, `:8094`).
   - **Stage 2 / Graduation Support (`sdks/*/core`):** Tier-B bridges do not ship separate Stage 2 wrapper packages; workloads transition directly from Stage 1 Go Gateways to Stage 3 native GCP SDKs, optionally using the shared `Stage2SDKConfig` + `Stage2Envelope` helpers in `sdks/*/core` (`Python, TypeScript/Node.js, Java 21, C#/.NET 8, Go 1.24`, per [`08-platform-drift-and-production-resilience.md`](../../architecture/08-platform-drift-and-production-resilience.md)) exposing `.native` / `.NativeClient` / `.Native()` escape hatches and `with_audit_actor(...)` attribution.
   - **Stage 3 (`resources_only`):** Direct native Google Cloud SDK execution (`google-genai`, `cloud.google.com/go/workflows/executions`, `firebase-admin`) against the exact same live Vertex AI templates, transpiled Cloud Workflows YAML definitions, and Identity Platform tenants with zero re-migration.
2. **3-Mode Cryptographic Identity & 4-Layer Cloud Audit Attribution (`AUTH_MODE`):**
   - Defaults to **`FEDERATED_PRINCIPAL`** (Entra/OIDC Bearer JWT JWKS verification + GCP Workforce/Workload Identity Federation `sts.googleapis.com`, plus built-in AWS STS Broker `AssumeRoleWithWebIdentity` / `AssumeRole` minting KMS AEAD-sealed `ASIA...` sessions with full `AWS4-HMAC-SHA256` verification).
   - Supports **`VERIFIED_HMAC_MAPPING`** (Secret Manager-backed static key/API-key verification + SA impersonation) and loopback-only **`WORKLOAD_PASSTHROUGH`** (strictly rejected on `cloud_run_internal` both at Terraform plan time and Go startup!).
   - Emits 4-layer audit attribution (`principalSubject`, `X-Goog-Request-Reason`, resource metadata, and `bridge.audit.v1` records) plus `X-Bridge-Error-Origin` diagnostics on all non-2xx responses.
3. **Control-Plane Guard (`AUTO_PROVISION_DEV=false`):**
   - Production runtime serves 100% of data-plane and read-only discovery operations while blocking mutating DDL (`CreateStateMachine`, `CreateUserPool`, etc.) in favor of `//terraform/modules/<slug>`.

---

## 2. Shared `sdks/*/core` Config & Audit Coordinates Across Tier-2 Bridges

Tier-2 bridges route directly from Stage 1 Go Gateways to Stage 3 native Google Cloud SDKs (`resources_only`), optionally wrapping native clients with `sdks/*/core` (`Stage2SDKConfig` + `Stage2Envelope`, enforced by `tools/bridge-compass` `internal/evolution/planner.go`):

| Bridge Slug | Python (`uv`) | TypeScript (`pnpm`) | Java 21 (`Maven`) | C# / .NET 8 (`NuGet`) | Go 1.24 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`genai-bedrock-aoai`** | `cloud-migration-bridges-core` | `@cloud-migration-bridges/core` | `io.github.mdhedley:core` | `CloudMigrationBridges.Core` | `.../sdks/go/core` |
| **`workflows-stepfunctions`** | `cloud-migration-bridges-core` | `@cloud-migration-bridges/core` | `io.github.mdhedley:core` | `CloudMigrationBridges.Core` | `.../sdks/go/core` |
| **`identity-cognito-entra`** | `cloud-migration-bridges-core` | `@cloud-migration-bridges/core` | `io.github.mdhedley:core` | `CloudMigrationBridges.Core` | `.../sdks/go/core` |

---

## 3. Summary of Key Technical Contracts Per Bridge

### 3.1 `T2-01`: `genai-bedrock-aoai` (`:8092`) — [Full Spec](01-genai-bedrock-aoai.md) · [`F48` Spec](../../architecture/11-genai-model-garden-routing-spec.md)
- **Wire Endpoints & Strict 4-Tier Model Garden Routing (`F48`):** Bedrock `POST /model/{modelId}/converse`, `/converse-stream` (RFC-compliant `application/vnd.amazon.eventstream` binary CRC32 framing), `/invoke`, `/invoke-with-response-stream`; Azure OpenAI / OpenAI `POST /openai/deployments/{id}/chat/completions`, `/openai/v1/responses`, `/v1/responses`, `/v1/chat/completions`, and `/embeddings` (`outputDimensionality`). Enforces zero-forced-migration 4-tier routing (`MODEL_ROUTING_MAP` → published `model_catalog.go` table for Anthropic Claude 4.x/5.x `:rawPredict`, OpenAI GPT-6 & prior-gen `/publishers/openai/v1/responses`, Bedrock OpenAI MaaS → direct exact GCP pass-through incl. Gemini 4 `gemini-4-*` → fail-closed `400`/`404` `X-Bridge-Error-Origin: bridge-semantic-strict`).
- **Guardrails:** Integrates Google Cloud Model Armor (`:sanitizeUserPrompt` & `:sanitizeModelResponse`) uniformly across all model routes. Prompt-injection/safety matches return `stopReason: "guardrail_intervened"` on Bedrock `Converse` and HTTP `400` `content_filter` (`ResponsibleAIPolicyViolation` / `jailbreak`) on Azure OpenAI.

### 3.2 `T2-02`: `workflows-stepfunctions` (`:8093` + `bridge-asl-transpiler`) — [Full Spec](02-workflows-stepfunctions.md)
- **Build-Time ASL Transpiler (`bridge-asl-transpiler`):** Compiles `.asl.json` (`Task`, `.waitForTaskToken` → `events.create_callback_endpoint` + `events.await_callback`, `Choice` → `switch:`, `Parallel`, `Map`, `Wait` → `sys.sleep`, `Retry`/`Catch` → `try:`/`except:`, 5-stage I/O paths, 18 `States.*` intrinsics) into idiomatic Google Cloud Workflows YAML. Supports both positional (`bridge-asl-transpiler <in> [-o <out>]`) and subcommand (`transpile --input --output`) CLI forms.
- **Runtime Bridge:** Accepts **both** `X-Amz-Target: AWSStepFunctions.*` and `AmazonStatesService.*` (`StartExecution` with 90-day `(stateMachineArn, name)` idempotency & `400 ExecutionAlreadyExists` / `400 InvalidExecutionInput` validation, `StartSyncExecution`, `DescribeExecution`, `GetExecutionHistory`, `SendTaskSuccess`/`Failure`/`Heartbeat`, `StopExecution`).

### 3.3 `T2-03`: `identity-cognito-entra` (`:8094`) — [Full Spec](03-identity-cognito-entra.md)
- **Multi-Surface CIAM:** Serves `AWSCognitoIdentityProviderService.*` (`InitiateAuth`, `RespondToAuthChallenge`, `SignUp`, `GetUser`, `GlobalSignOut`, `AdminGetUser`, `AdminCreateUser`, group ops), OIDC discovery (`/.well-known/openid-configuration`, `/{poolId}/.well-known/openid-configuration`, `/{tenant}/{policy}/v2.0/.well-known/openid-configuration`), `/jwks.json`, and `/oauth2/{token,userInfo}`.
- **`<= 1,000`-Byte Blocking Claims Overflow (`/_blocking/beforeSignIn`):** Deterministically bounds compact UTF-8 JSON `customClaims` to `<= 950` bytes (`<= 1,000B` hard Identity Platform limit), setting `"claims_overflow": true` and offloading full group/role lists when enterprise memberships exceed 1 KB.

---

## 4. Composable Terraform Modules Summary (`terraform/modules/`)

| Module Path | Provisioned GCP Resources | Least-Privilege Runtime IAM (`auto_provision_dev=false`) |
| :--- | :--- | :--- |
| `//terraform/modules/genai-bedrock-aoai` | Optional `google_model_armor_template`, Locked Audit Sink, Sidecar / Internal Cloud Run spec (`:8092`) | `roles/aiplatform.user`, `roles/modelarmor.user` |
| `//terraform/modules/workflows-stepfunctions` | Transpiled `google_workflows_workflow` definitions, optional `google_cloud_tasks_queue`, Sidecar / Internal spec (`:8093`) | `roles/workflows.invoker`, `roles/workflows.viewer`, `roles/cloudtasks.enqueuer` |
| `//terraform/modules/identity-cognito-entra` | `google_identity_platform_config`, `google_identity_platform_tenant`, SAML/OIDC Inbound configs, Blocking Function & optional Firestore overflow IAM (`:8094`) | `roles/identityplatform.viewer`, `roles/datastore.user` |
