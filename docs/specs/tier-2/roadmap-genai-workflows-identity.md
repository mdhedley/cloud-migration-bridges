# Tier-2 Architectural & API Roadmap Specifications: Generative AI, Stateful Workflows & Customer Identity

| Bridge ID | Slug | Source Cloud Services | Target GCP Services | Stage 1 Binary Target |
| :--- | :--- | :--- | :--- | :--- |
| **T2-01** | `genai-bedrock-aoai` | AWS Bedrock Runtime, Azure OpenAI Service | Vertex AI (`GenerateContent`, OpenAI Endpoint, Model Garden, Model Armor) | `gcr.io/gcp-migration-bridges/genai-bedrock-aoai` (`<26 MB` Go) |
| **T2-02** | `workflows-stepfunctions` | AWS Step Functions (ASL), Azure Logic Apps & Durable Functions | Google Cloud Workflows, Cloud Tasks | `gcr.io/gcp-migration-bridges/workflows-stepfunctions` (`<22 MB` Go + ASL CLI) |
| **T2-03** | `identity-cognito-entra` | AWS Cognito User Pools, Microsoft Entra External ID / B2C | Google Cloud Identity Platform (Firebase Auth) + Blocking Functions | `gcr.io/gcp-migration-bridges/identity-cognito-entra` (`<25 MB` Go) |

---

## Shared Tier-2 Architectural Invariants

Every Tier-2 bridge strictly enforces the repository-wide architectural contract:
1. **Three-Stage Evolution**:
   - **Stage 1**: Zero-code Go distroless wire-protocol bridge (`<30 MB`) deployed as a localhost sidecar (`127.0.0.1`) on Cloud Run / GKE or VPC-internal Cloud Run service.
   - **Stage 2**: Source-compatible wrapper SDKs in **Python, TypeScript/Node.js, Java, C#/.NET, and Go** exposing `.native` / `.Native()` escape hatches to the official Google Cloud SDKs.
   - **Stage 3**: Pure native GCP SDK & resource usage.
2. **Connectivity, Identity & Non-Repudiable Cloud Audit (`AUTH_MODE`)**: Environment-variable endpoint overrides (`AWS_ENDPOINT_URL_BEDROCK_RUNTIME`, `AZURE_OPENAI_ENDPOINT`, `AWS_ENDPOINT_URL_STATES`, `AWS_ENDPOINT_URL_COGNITO_IDP`, `AWS_ENDPOINT_URL_STS`) with zero DNS hijacking and zero Private CA MITM, backed by the repository-wide **3-Mode Identity & Audit Architecture** (see [`06-identity-and-audit-architecture.md`](../../architecture/06-identity-and-audit-architecture.md)):
   - **`FEDERATED_PRINCIPAL` (Recommended Default)**: Verifies Azure/OIDC `Authorization: Bearer <JWT>` via JWKS + GCP Workforce/Workload Identity Federation (`sts.googleapis.com`), or mints ephemeral AWS STS `ASIA...` + AEAD-sealed `SessionToken` and cryptographically verifies full `AWS4-HMAC-SHA256` SigV4 signatures before calling Vertex AI, Cloud Workflows, or Identity Platform with `X-Goog-Request-Reason` + locked `bridge.audit.v1` audit records (attributing exact user/tenant token spend, workflow triggers, and admin IDP actions!).
   - **`VERIFIED_HMAC_MAPPING`**: Verifies static AWS SigV4 (`AKIA...`) or Azure OpenAI `api-key` headers against GCP Secret Manager and impersonates mapped per-caller GCP Service Accounts.
   - **`WORKLOAD_PASSTHROUGH`**: Explicit opt-in restricted strictly to `127.0.0.1` headless background workers using pod Workload Identity (ADC).
3. **Data Representation**: Defaults to **`BILINGUAL_NATIVE`** so Stage 1, Stage 2, and Stage 3 workloads operate concurrently against clean, idiomatic GCP resources without ETL; opt-in **`STRICT_ENVELOPE`** preserves source-cloud-specific metadata wrappers.
4. **Control Plane Boundary**: `AUTO_PROVISION_DEV=false` in production (100% Data Plane + Read/Discovery Control Plane; infrastructure DDL owned by `//terraform/modules/<slug>`).

---

# Bridge T2-01: Generative AI Inference & Guardrails (`genai-bedrock-aoai`)

## 1.1 Protocol & Endpoint Surface

### Environment Variable Overrides
```bash
# AWS Bedrock Runtime + Built-in STS Broker (FEDERATED_PRINCIPAL verifies SigV4 + attributes user/tenant!)
AWS_ENDPOINT_URL_STS=http://127.0.0.1:8092
AWS_ENDPOINT_URL_BEDROCK_RUNTIME=http://127.0.0.1:8092

# Azure OpenAI Service (DefaultAzureCredential / OnBehalfOfCredential sends Entra Bearer JWT in FEDERATED_PRINCIPAL;
# or AZURE_OPENAI_API_KEY verified against Secret Manager in VERIFIED_HMAC_MAPPING)
AZURE_OPENAI_ENDPOINT=http://127.0.0.1:8092
```

### Wire Route Mapping Matrix

| Source Cloud & Route | Wire Encoding | Target Vertex AI Endpoint & Translation |
| :--- | :--- | :--- |
| **Bedrock** `POST /model/{modelId}/converse` | REST JSON | `aiplatform.googleapis.com` `:generateContent` (Gemini or Model Garden) |
| **Bedrock** `POST /model/{modelId}/converse-stream` | **AWS Binary EventStream** (`application/vnd.amazon.eventstream`) | Vertex `:streamGenerateContent` -> framed into binary EventStream packets with prelude/message CRC32! |
| **Bedrock** `POST /model/{modelId}/invoke` | Model-specific JSON (Anthropic Messages, Titan, Llama) | **Anthropic Claude**: Direct pass-through to Vertex Model Garden `publishers/anthropic/models/{claude}:rawPredict` (rewriting `anthropic_version` to `"vertex-2023-10-16"`!) **OR** translated to Gemini `:generateContent` per `MODEL_ROUTING_MAP`. |
| **Bedrock** `POST /model/{modelId}/invoke-with-response-stream` | AWS Binary EventStream wrapping base64 JSON chunks | Vertex `:streamRawPredict` (Anthropic SSE) or `:streamGenerateContent` -> base64 `chunk.bytes` inside EventStream frames. |
| **Azure OpenAI** `POST /openai/deployments/{id}/chat/completions?api-version=*` | REST JSON / `text/event-stream` SSE | Routes to **Vertex AI OpenAI-Compatible Endpoint** (`endpoints/openapi/chat/completions`) or native `:generateContent` translator for advanced Model Armor / Grounding hooks. |
| **Azure OpenAI** `POST /openai/deployments/{id}/responses?api-version=2025-03-01-preview+` | OpenAI Responses API JSON / SSE | Translates `input[]`, `instructions`, `tools`, `text.format` (`json_schema`), and stateless/cached `previous_response_id` turns to Vertex `:generateContent` (`systemInstruction`, `responseSchema`). |
| **Azure OpenAI** `POST /openai/deployments/{id}/embeddings?api-version=*` & **Bedrock** Titan/Cohere Embed | REST JSON | Vertex AI `:predict` (`gemini-embedding-001` / `text-embedding-005`), passing `outputDimensionality` (`1536`, `3072`, `768`, `256`) so existing pgvector/Firestore vector indexes require **zero re-indexing** when dimension-matched! |

```mermaid
sequenceDiagram
    participant App as "App (Bedrock ConverseStream / AOAI SSE)"
    participant Bridge as "genai-bedrock-aoai Sidecar (:8092)"
    participant Armor as "Google Cloud Model Armor (Optional)"
    participant Vertex as "Vertex AI (Gemini / Claude on Model Garden)"

    App->>Bridge: POST /model/us.anthropic.claude-sonnet-4/converse-stream
    Bridge->>Bridge: Map modelId -> Vertex Model + Normalize Tool JSON Schema
    opt Guardrail Configured
        Bridge->>Armor: sanitizeUserPrompt(prompt, template)
        Armor-->>Bridge: SanitizationVerdict (ALLOW / BLOCK)
    end
    Bridge->>Vertex: gRPC/HTTP2 StreamGenerateContent (ADC Auth)
    loop Streaming Tokens & Tool Calls
        Vertex-->>Bridge: GenerateContentResponse Chunk
        Bridge-->>App: Binary AWS EventStream Frame (contentBlockDelta + CRC32) or SSE "data: {...}"
    end
    Bridge-->>App: messageStop + metadata (Token Usage & LatencyMs)
```

## 1.2 Deep Translation Mechanics

### 1.2.1 Model Routing Profiles (`MODEL_ROUTING_MAP`)
Workloads choose between **Same-Weights Parity** (zero prompt drift for Anthropic Claude, Meta Llama, Mistral via Vertex AI Model Garden) and **Gemini Native Consolidation**:
- `anthropic.claude-sonnet-4-*` / `us.anthropic.claude-3-5-sonnet-*` -> `publishers/anthropic/models/claude-sonnet-4@*` (Model Garden) **or** `publishers/google/models/gemini-2.5-pro`.
- `gpt-4o` / `o3-mini` / `gpt-4.1` -> `publishers/google/models/gemini-2.5-pro` (or `gemini-2.5-flash` for `-mini` deployments).
- `text-embedding-3-small` (1536d) -> `publishers/google/models/gemini-embedding-001` with `outputDimensionality: 1536`.

### 1.2.2 Tool-Use & Structured Output Schema Normalization
AWS Bedrock (`toolConfig.tools[].toolSpec.inputSchema.json`), Azure OpenAI (`tools[].function.parameters` with `strict: true`), and Vertex AI (`FunctionDeclaration.parametersJsonSchema` & `GenerationConfig.responseJsonSchema`) have subtle JSON Schema dialect differences that break naive proxies:
1. **Nullable Union Normalization**: OpenAI strict schemas encode optional fields as `"type": ["string", "null"]`; the bridge preserves this on `parametersJsonSchema` (Gemini 2.5+) or rewrites to `{ "type": "string", "nullable": true }` for legacy OpenAPI-mode models.
2. **Meta-Keyword Sanitization**: Strips unsupported `$schema`, `$id`, and non-functional `examples` annotations when targeting strict schema validators while preserving `enum`, `anyOf`, `required`, and `additionalProperties: false`.
3. **Deterministic `toolUseId` / `call_id` Correlation**: Vertex AI `FunctionCall` originally omitted per-call IDs on older models and matched by `name`. When Vertex returns `FunctionCall.id`, the bridge passes it directly; if absent, the bridge generates a deterministic `call_<sha256_prefix(turn, index, name)>` and reconstructs multi-turn `FunctionResponse` blocks in exact positional order!

### 1.2.3 Token Usage & Stop-Reason Mapping

| Vertex AI `UsageMetadata` / `FinishReason` | AWS Bedrock `Converse` Mapping | Azure OpenAI Mapping |
| :--- | :--- | :--- |
| `promptTokenCount` | `usage.inputTokens` | `usage.prompt_tokens` |
| `candidatesTokenCount` + `thoughtsTokenCount` | `usage.outputTokens` | `usage.completion_tokens` (`reasoning_tokens` populated from `thoughtsTokenCount`) |
| `cachedContentTokenCount` | `usage.cacheReadInputTokens` | `usage.prompt_tokens_details.cached_tokens` |
| `FinishReason.STOP` (no tool calls) | `stopReason: "end_turn"` | `finish_reason: "stop"` |
| `FinishReason.STOP` (with `functionCall`) | `stopReason: "tool_use"` | `finish_reason: "tool_calls"` |
| `FinishReason.MAX_TOKENS` | `stopReason: "max_tokens"` | `finish_reason: "length"` |
| `FinishReason.SAFETY` / `PROHIBITED_CONTENT` / Model Armor Block | `stopReason: "guardrail_intervened"` | `finish_reason: "content_filter"` + `content_filter_results` |

### 1.2.4 Guardrails -> Vertex Safety Settings & Google Cloud Model Armor
- **Standard Category Thresholds**: Bedrock Guardrail content filters (`HATE`, `INSULTS`, `SEXUAL`, `VIOLENCE`) and Azure Content Safety severity levels (`safe`, `low`, `medium`, `high`) map to Vertex `SafetySetting` (`HARM_CATEGORY_HATE_SPEECH`, `HARM_CATEGORY_HARASSMENT`, `HARM_CATEGORY_SEXUALLY_EXPLICIT`, `HARM_CATEGORY_DANGEROUS_CONTENT` with `BLOCK_LOW_AND_ABOVE` / `BLOCK_MEDIUM_AND_ABOVE`).
- **Prompt Injection, Jailbreak & Sensitive Data Protection (PII)**: When `X-Amzn-Bedrock-GuardrailIdentifier` or `MODEL_ARMOR_TEMPLATE` is configured, the Go sidecar invokes **Google Cloud Model Armor** (`modelarmor.googleapis.com/v1/{template}:sanitizeUserPrompt` and `:sanitizeModelResponse`), returning exact Bedrock `guardrail_intervened` trace assessments or Azure `400 content_filter` (`ResponsibleAIPolicyViolation` with `jailbreak: { filtered: true, detected: true }`) on violations!

### 1.2.5 Binary EventStream vs SSE Streaming Framing
- **AWS Bedrock `/converse-stream`**: Implements a zero-allocation RFC-compliant **AWS `vnd.amazon.eventstream` binary encoder** in Go (`[total_len:4][headers_len:4][prelude_crc32:4][headers:* (:event-type, :content-type, :message-type)][payload:*][message_crc32:4]`), emitting `messageStart` -> `contentBlockStart` -> `contentBlockDelta` (text, reasoningContent, or incremental `toolUse.input` JSON string chunks) -> `contentBlockStop` -> `messageStop` -> `metadata`.
- **Azure OpenAI `stream: true`**: Emits `Content-Type: text/event-stream` SSE frames (`data: {"id":"chatcmpl-...","object":"chat.completion.chunk","choices":[{"delta":{...}}]}\n\n` terminated by `data: [DONE]\n\n`), honoring `stream_options: { "include_usage": true }` on the final summary chunk.

## 1.3 Scaling, Quotas & Operational Considerations (T2-01)
- **Vertex AI Dynamic Shared Quota (DSQ) vs Provisioned Throughput**: Unlike legacy fixed-RPM quotas, Gemini 2.5 on Vertex AI uses DSQ by default; if DSQ or Model Garden Claude regional TPM saturates (`429 RESOURCE_EXHAUSTED`), the bridge maps to Bedrock `ThrottlingException` (HTTP 429) / Azure `429 Too Many Requests` with `Retry-After` and supports automatic multi-region failover (`us-central1` -> `us-east5` -> `global` endpoint!).
- **Vector Dimension Compatibility Warning**: Migrating runtime `embeddings` calls **does not make existing OpenAI `text-embedding-ada-002` vectors semantically compatible with `gemini-embedding-001` vectors** even at identical `1536` dimensions! Cosine similarity spaces differ across model families: migrating embeddings requires a one-time offline corpus re-embedding batch job (Vertex Batch Prediction) before switching query-time embeddings.

---

# Bridge T2-02: Stateful Orchestration & Workflows (`workflows-stepfunctions`)

## 2.1 Dual-Component Architecture: Build-Time ASL Transpiler + Runtime API Bridge

Migrating stateful workflows requires translating both **workflow definitions** (deployed via IaC) and **runtime execution/callback API calls** (invoked by microservices and async workers).

```mermaid
flowchart TD
    subgraph BuildTime["Build / Terraform Plan Time"]
        ASL["Amazon States Language (.asl.json) or Logic Apps (.json)"]
        Transpiler["bridge-asl-transpiler CLI / Terraform Provider"]
        WFYAML["Idiomatic Google Cloud Workflows YAML (.workflows.yaml)"]
        ASL --> Transpiler --> WFYAML
    end

    subgraph RunTime["Production Runtime (Stage 1 / Stage 2)"]
        Caller["App (SFN StartExecution / SendTaskSuccess)"]
        Bridge["workflows-stepfunctions Sidecar (:8093)"]
        CW["Google Cloud Workflows Executions API"]
        CT["Google Cloud Tasks (Delayed / Rate-Limited Fan-out)"]
        Caller -->|"X-Amz-Target: AWSStepFunctions.*"| Bridge
        Bridge -->|"ADC gRPC/REST"| CW
        CW <-->|"events.create_callback_endpoint"| Bridge
        CW --> CT
    end

    WFYAML -.->|"google_workflows_workflow"| CW
```

## 2.2 ASL & Logic Apps -> Google Cloud Workflows YAML Transpiler

`bridge-asl-transpiler` compiles **Amazon States Language (ASL)** (supporting both classic JSONPath `InputPath`/`Parameters`/`ResultSelector`/`ResultPath`/`OutputPath` and modern `QueryLanguage: "JSONata"`) into readable, maintainable **Google Cloud Workflows YAML** (`BILINGUAL_NATIVE`—no opaque interpreter engine required at runtime!).

| ASL State / Feature | Cloud Workflows YAML Translation | Semantic Notes |
| :--- | :--- | :--- |
| `Task` (`lambda:invoke` / `http:invoke`) | `call: http.post` with `auth: { type: OIDC }` targeting Cloud Run URL | Automatically injects Cloud Run service URLs from Terraform state map! |
| `Task` (Optimized AWS SDK Integrations: `dynamodb:putItem`, `sqs:sendMessage`, `sns:publish`) | Native Workflows Connectors (`googleapis.firestore.v1.*`, `googleapis.pubsub.v1.projects.topics.publish`) — or routed via VPC bridge when complex expressions are used | Zero external compute invocation needed for direct DB/messaging steps! |
| `Task` (`.waitForTaskToken`) | `events.create_callback_endpoint` + `http.post` (passing encoded `taskToken`) + `events.await_callback` | Suspends workflow statefully for up to **1 year** with zero idle compute charge until `SendTaskSuccess` / `SendTaskFailure`! |
| `Choice` (`StringEquals`, `NumericGreaterThan`, `And`, `Or`, `IsPresent`) | `switch:` array of `condition: ${...}` CEL-like Workflows expressions | Preserves `Default` fallback step. |
| `Wait` (`Seconds`, `SecondsPath`, `Timestamp`, `TimestampPath`) | `call: sys.sleep` (`seconds` or `until` ISO-8601 timestamp) | Exact parity. |
| `Parallel` | `parallel: shared: [...] branches: [...]` | Collects branch results into an ordered array matching ASL `[branch0Out, branch1Out]`. |
| `Map` (Inline Map, `MaxConcurrency`) | `parallel: concurrency_limit: N for: value: item in: ${items}` | For **Distributed Map** (`>1,000` S3 objects), transpiles to **Cloud Run Jobs** or **Cloud Tasks** queue fan-out! |
| `Retry` & `Catch` (`ErrorEquals`, `IntervalSeconds`, `BackoffRate`, `MaxAttempts`, `JitterStrategy`) | `try:` + `retry: { predicate, max_retries, backoff: { initial_delay, max_delay, multiplier } }` + `except: as: err` | Maps `States.ALL`, `States.Timeout`, `States.Http.*`, and custom error codes. |
| **Azure Logic Apps / Durable Functions** (`Response`, `Until`, `Foreach`, `CreateTimer`, `WaitForExternalEvent`) | Cloud Workflows `return`, `for` / conditional jump loop, `sys.sleep`, `events.await_callback` | Scheduled one-off durable message dispatches map to **Cloud Tasks** (`scheduleTime`). |

## 2.3 Runtime Wire-Protocol Bridge (`X-Amz-Target: AWSStepFunctions.*` / `AmazonStatesService.*`)

> [!NOTE]
> The Go router accepts **both** `X-Amz-Target: AWSStepFunctions.<Action>` (emitted by official `boto3` and AWS SDK v2/v3 clients) and `X-Amz-Target: AmazonStatesService.<Action>` (service model identifier) seamlessly.

| Step Functions API Action | Plane | Prod Status | GCP Cloud Workflows Translation |
| :--- | :--- | :--- | :--- |
| `StartExecution` | Data | **Supported** | `workflowexecutions.projects.locations.workflows.executions.create` (`argument` = JSON `input`). Encodes `executionArn` as `arn:aws:states:{region}:{proj}:execution:{wfName}:{execId}`. Enforces 90-day `name` idempotency via optional Firestore deduplication key when caller passes explicit `name`. |
| `StartSyncExecution` (Express Workflows) | Data | **Supported** | Creates execution with `callLogLevel = LOG_ERRORS_ONLY` and awaits completion via `WaitExecution` / tight exponential poll (`15ms` -> `200ms`), returning `{ status: "SUCCEEDED"|"FAILED", output, billingDetails }` inline! |
| `DescribeExecution` / `GetExecutionHistory` | Data / Read | **Supported** | `executions.get` + `executions.stepEntries.list` mapped to `ExecutionStarted`, `TaskStateEntered`, `TaskStateExited`, `ExecutionSucceeded` events. |
| `ListExecutions` | Read | **Supported** | `executions.list` with `statusFilter` (`RUNNING`, `SUCCEEDED`, `FAILED`, `CANCELLED`). |
| `StopExecution` | Data | **Supported** | `executions.cancel`. |
| **`SendTaskSuccess`** / **`SendTaskFailure`** | Data | **Supported** | Unpacks signed/base64url `taskToken` -> invokes the embedded Cloud Workflows `callback.url` via ADC-authenticated `POST` with `{"ok": true, "output": ...}` or `{"ok": false, "error": ..., "cause": ...}`, waking `events.await_callback` immediately! |
| `SendTaskHeartbeat` | Data | **Supported** | Records worker liveness timestamp against callback lease coordinator; returns `TaskTimedOut` if workflow execution was cancelled or heartbeat window expired. |
| `CreateStateMachine` / `UpdateStateMachine` / `DeleteStateMachine` | Control (Write) | **`dev_only`** | Owned by Terraform (`google_workflows_workflow`) in production. |

## 2.4 Scaling & Limits Analysis (T2-02)
- **Variable Memory & Payload Limits**: AWS Step Functions enforces a **256 KiB** max payload per state transition; Google Cloud Workflows enforces **512 KiB total variable memory** across an active execution (1 MiB for step responses before variable assignment) and **32 KiB** (or up to **512 KiB** depending on API tier) execution arguments. Large payloads (`>128 KiB`) should follow the **Claim-Check Pattern** (store blob in GCS via `storage-s3-azureblob` and pass `{ "bucket": "...", "key": "..." }`), which our ASL transpiler automatically flags when `ResultPath` accumulates unbounded arrays!
- **Parallelism & Loop Quotas**: Cloud Workflows supports up to **1,000 parallel loop iterations** (`concurrency_limit` max 20 active concurrent branches per workflow execution). Step Functions Distributed Map workloads fanning out over `100,000+` S3 objects must target **Cloud Tasks** (up to 500 dispatches/sec per queue, scalable higher) or **Cloud Run Jobs** (`task_count` up to 10,000 tasks per job).

---

# Bridge T2-03: Customer Identity & Authentication (`identity-cognito-entra`)

## 3.1 Protocol & Federation Surface

Migrating user directories and authentication flows (AWS Cognito User Pools and Microsoft Entra External ID / Azure AD B2C) touches three distinct integration points:
1. **Resource Server JWT Validation** (OIDC Discovery & JWKS verification in API Gateways and backend services).
2. **Browser / Mobile OIDC & OAuth 2.0 Flows** (`/oauth2/authorize`, `/oauth2/token`, `/oauth2/userInfo`, PKCE, Social/SAML Federation).
3. **Programmatic IDP SDK Calls** (`AWSCognitoIdentityProviderService.*` such as `InitiateAuth`, `SignUp`, `AdminCreateUser`, `AdminGetUser`, and Microsoft Graph `/users` B2C identity management).

The target is **Google Cloud Identity Platform** (`identitytoolkit.googleapis.com` / `securetoken.google.com/{project_id}`), Google Cloud's enterprise multi-tenant CIAM built on Firebase Auth infrastructure with native SAML/OIDC federation, MFA, and Cloud Run Blocking Functions.

## 3.2 JWT Claim Compatibility (`BILINGUAL_NATIVE` Custom Claims Architecture)

Rather than forcing backend microservices to run a token-exchange proxy on every API call, **`identity-cognito-entra` deploys a lightweight Identity Platform Blocking Function (`beforeSignIn` & `beforeCreate`)** that stamps source-compatible claims directly into native Google-signed ID/Access JWTs:

| Source Claim | Source IdP | Identity Platform Native / Injected Claim | Consumer Compatibility |
| :--- | :--- | :--- | :--- |
| `sub` | Cognito & Entra | Native `sub` (`user_id`, preserved 1:1 on user import!) | Preserves existing foreign keys (`user_id`) across DynamoDB/Firestore/Postgres tables! |
| `email` / `email_verified` | Cognito & Entra | Native `email` / `email_verified` | 1:1 native parity. |
| `cognito:username` | AWS Cognito | Custom claim `"cognito:username"` | Unmodified Cognito authorizer middleware reads expected claim. |
| `cognito:groups` (`string[]`) | AWS Cognito | Custom claim `"cognito:groups": ["admin", "billing"]` | Unmodified RBAC group checks continue working. |
| `oid`, `scp`, `roles`, `tid` | Entra External ID / B2C | Custom claims `"oid"` (`== sub`), `"scp"`, `"roles"`, `"tid"` (Identity Platform `firebase.tenant`) | Unmodified `Microsoft.Identity.Web` / Spring Security OAuth2 claim extractors work directly upon updating `issuer` + `jwks_uri`! |

- **OIDC Discovery Rewrite (`/.well-known/openid-configuration`)**: The Stage 1 bridge exposes Cognito-style (`/{userPoolId}/.well-known/openid-configuration`) and Entra B2C-style (`/{tenant}/{policy}/v2.0/.well-known/openid-configuration`) discovery documents pointing `jwks_uri` to Google's globally edge-cached public keys (`https://www.googleapis.com/service_accounts/v1/jwk/securetoken@system.gserviceaccount.com`) and proxying `/oauth2/token` (`authorization_code`, `refresh_token`, and `client_credentials` via service account Workload Identity / custom token minting).

## 3.3 AWS Cognito IDP Wire API Mapping (`X-Amz-Target: AWSCognitoIdentityProviderService.*`)

| Cognito Operation | Plane | Status | Identity Platform (`identitytoolkit.googleapis.com/v1`) Translation |
| :--- | :--- | :--- | :--- |
| `InitiateAuth` (`USER_PASSWORD_AUTH`, `REFRESH_TOKEN_AUTH`) | Data | **Supported** | `accounts:signInWithPassword` / `securetoken.googleapis.com/v1/token` (`grant_type=refresh_token`). |
| `InitiateAuth` (`USER_SRP_AUTH`) | Data | **Supported via Challenge / Config** | **Cryptographic Note**: AWS SRP (`USER_SRP_AUTH`) computes a zero-knowledge verifier over `(poolName + username : password)` that cannot verify against bcrypt/scrypt hashes in Identity Platform. Stage 2 SDKs transparently switch `AuthFlow` to TLS-protected `USER_PASSWORD_AUTH`; for Stage 1 clients hardcoding SRP, the bridge either proxies custom SRP challenge state or instructs `ALLOW_USER_PASSWORD_AUTH` env toggle. |
| `RespondToAuthChallenge` (`SMS_MFA`, `SOFTWARE_TOKEN_MFA`, `NEW_PASSWORD_REQUIRED`) | Data | **Supported** | `accounts/mfaSignIn:finalize` (TOTP & SMS MFA) / `accounts:update` (`password`). |
| `SignUp` / `ConfirmSignUp` | Data | **Supported** | `accounts:signUp` + email/SMS OOB verification code (`accounts:sendOobCode` / `accounts:update`). |
| `ForgotPassword` / `ConfirmForgotPassword` | Data | **Supported** | `accounts:sendOobCode( requestType="PASSWORD_RESET" )` + `accounts:resetPassword`. |
| `GetUser` / `UpdateUserAttributes` / `GlobalSignOut` | Data | **Supported** | `accounts:lookup` / `accounts:update` / `projects.accounts:revokeRefreshTokens` (`validSince` revocation). |
| `AdminCreateUser` / `AdminGetUser` / `AdminSetUserPassword` / `AdminDisableUser` / `AdminDeleteUser` / `ListUsers` | Admin Data | **Supported** | IAM-authenticated Identity Platform Admin RPCs (`projects.accounts:batchCreate`, `accounts:lookup`, `accounts:update`, `accounts:delete`, `accounts:batchGet`). |
| `AdminAddUserToGroup` / `AdminRemoveUserFromGroup` / `ListUsersInGroup` | Admin Data | **Supported** | Updates user `customAttributes` (`cognito:groups`) + optional Firestore `_bridge_idp_groups` reverse index for `ListUsersInGroup`. |
| `CreateUserPool` / `CreateUserPoolClient` / `CreateIdentityProvider` | Control (Write) | **`dev_only`** | Provisioned via `//terraform/modules/identity-cognito-entra` (`google_identity_platform_tenant`, `google_identity_platform_inbound_saml_config`, `google_identity_platform_oauth_idp_config`). |

## 3.4 Zero-Password-Reset User Migration Architecture

Because neither AWS Cognito nor Microsoft Entra External ID / B2C allows exporting raw password hashes (`bcrypt`/`scrypt` verifiers are locked inside managed HSMs/databases), migrating active users without forcing a mass password reset uses a two-track architecture:

```mermaid
flowchart LR
    Login["User Login (Email + Password)"] --> CheckMigrated{"User Hash Already in GCP Identity Platform?"}
    CheckMigrated -->|"Yes (Fast Path)"| NativeAuth["Identity Platform Native Auth (<40ms)"]
    CheckMigrated -->|"No (Cutover Window Only)"| Hook["Identity Platform beforeSignIn / Migration Endpoint"]
    Hook -->|"One-Time Verify"| Legacy["Legacy Cognito InitiateAuth / Entra ROPC or Federation"]
    Legacy -->|"Valid"| Upgrade["Import User Profile (Preserving 'sub'!) + Hash Password with SCRYPT in GCP"]
    Upgrade --> NativeAuth
```

1. **Pre-Cutover Profile & Federated User Bulk Import (Offline CLI)**: Exports all user profiles (`sub` -> `localId`, `email`, `phone_number`, MFA enrollment metadata, `cognito:groups` / Entra `roles`, and social/SAML `providerUserInfo` subject links) into Identity Platform via `accounts:batchCreate`. All **Google, Apple, OIDC, and SAML SSO users** cut over **immediately at 100% with zero friction**!
2. **Password Users (Zero-Reset Progressive Hash Capture)**: During the defined migration window (e.g., 60–90 days), an out-of-band migration verification webhook validates first-time password logins against the legacy User Pool, immediately writes a fresh `SCRYPT` hash into GCP Identity Platform preserving the exact `sub`, and marks `migrated: true`. After window close, unmigrated dormant accounts gracefully trigger standard `ForgotPassword` email verification on next visit.

## 3.5 Scaling, Quotas & Security Limits (T2-03)
- **1,000-Byte Custom Claims Hard Ceiling**: Google Cloud Identity Platform enforces a strict **1,000-byte UTF-8 limit** on `customAttributes` serialized into JWTs. Do **not** embed hundreds of fine-grained permission strings or large profile objects into `cognito:groups` / `roles`! If custom claims approach `800 bytes`, the bridge sets `"claims_overflow": true` in the JWT and stores the full group/permission set in Firestore/Memorystore keyed by `sub`.
- **Authentication Rate Limits**: Identity Platform `accounts:signInWithPassword` defaults to **500 QPS per project** (adjustable via quota request) and enforces per-IP anti-abuse throttling unless backend-proxied calls pass the client's original IP securely via authorized Admin/quota headers. Admin bulk mutations (`accounts:update`) are capped below hot sign-in rates—never update custom claims on every login if unchanged!

---

# Stage 2 Multi-Language SDK Suite Across Tier-2 Bridges (All 5 Languages)

Every Tier-2 Stage 2 library provides drop-in source compatibility plus `.native` / `.Native()` escape hatches to the underlying Google Cloud SDKs (`@google/genai` / `google-genai`, `google-cloud-workflows-executions`, `firebase-admin`):

### Python (`gcp-migration-bridges-tier2`)
```python
from gcp_bridges.genai.aws import BedrockRuntimeBridgeClient
from gcp_bridges.workflows.aws import StepFunctionsBridgeClient
from gcp_bridges.identity.aws import CognitoIdpBridgeClient

# T2-01: Drop-in Bedrock Converse -> Vertex AI Gemini / Model Garden
bedrock = BedrockRuntimeBridgeClient(project_id="acme-prod", location="us-central1")
reply = bedrock.converse(
    modelId="anthropic.claude-sonnet-4-20250514-v1:0",
    messages=[{"role": "user", "content": [{"text": "Summarize Q3 revenue risks."}]}],
)
# Escape hatch -> official google.genai.Client
genai_native = bedrock.native

# T2-02: Drop-in Step Functions -> Cloud Workflows
sfn = StepFunctionsBridgeClient(project_id="acme-prod", location="us-central1")
exec_resp = sfn.start_execution(
    stateMachineArn="arn:aws:states:us-east-1:123456789012:stateMachine:order-checkout",
    input='{"orderId": "ord_991"}',
)
workflows_native = sfn.native  # google.cloud.workflows.executions_v1.ExecutionsClient

# T2-03: Drop-in Cognito IDP -> Cloud Identity Platform
cognito = CognitoIdpBridgeClient(project_id="acme-prod")
user = cognito.admin_get_user(UserPoolId="us-east-1_AbCdEf", Username="alice@example.com")
firebase_auth_native = cognito.native  # firebase_admin.auth
```

### TypeScript / Node.js (`@gcp-bridges/tier2`)
```typescript
import { AzureOpenAIBridge } from "@gcp-bridges/genai/azure-openai";
import { SFNBridgeClient, SendTaskSuccessCommand } from "@gcp-bridges/workflows";

// T2-01: Drop-in AzureOpenAI client -> Vertex AI
const aoai = new AzureOpenAIBridge({ projectId: "acme-prod", location: "us-central1" });
const completion = await aoai.chat.completions.create({
  model: "gpt-4o", // Mapped via MODEL_ROUTING_MAP to gemini-2.5-pro
  messages: [{ role: "user", content: "Extract invoice line items." }],
});
const vertexGenAi = aoai.native; // @google/genai GoogleGenAI instance

// T2-02: Resume Cloud Workflows callback using Step Functions taskToken!
const sfn = new SFNBridgeClient({ projectId: "acme-prod" });
await sfn.send(new SendTaskSuccessCommand({ taskToken, output: JSON.stringify({ approved: true }) }));
```

### Java (`dev.gcpbridges:tier2-suite`)
```java
import dev.gcpbridges.genai.aws.BridgeBedrockRuntimeClient;
import software.amazon.awssdk.services.bedrockruntime.BedrockRuntimeClient;
import com.google.genai.Client;

BedrockRuntimeBridgeClient bridge = BridgeBedrockRuntimeClient.builder()
    .projectId("acme-prod")
    .location("us-central1")
    .build();

BedrockRuntimeClient awsCompatible = bridge; // Drop-in for Spring AI / LangChain4j
Client nativeGoogleGenAi = bridge.nativeClient(); // Escape hatch to com.google.genai.Client
```

### C# / .NET (`GcpMigrationBridges.Tier2`)
```csharp
using Azure.AI.OpenAI;
using GcpMigrationBridges.GenAi;
using Google.GenAI;

// Drop-in replacement for AzureOpenAIClient in Semantic Kernel / Microsoft.Extensions.AI
AzureOpenAIClient client = new BridgeAzureOpenAIClient(new BridgeGenAiOptions {
    ProjectId = "acme-prod",
    Location = "us-central1"
});
Client nativeVertexClient = ((BridgeAzureOpenAIClient)client).Native;
```

### Go (`github.com/mdhedley/gcp-migration-bridges/sdks/go/tier2`)
```go
package main

import (
	"context"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/mdhedley/gcp-migration-bridges/sdks/go/tier2/workflows"
)

func triggerWorkflow(ctx context.Context) error {
	client, err := workflows.NewSFNClient(ctx, workflows.Config{ProjectID: "acme-prod", Location: "us-central1"})
	if err != nil {
		return err
	}
	_, err = client.StartExecution(ctx, &sfn.StartExecutionInput{
		StateMachineArn: aws.String("arn:aws:states:us-east-1:123:stateMachine:fulfillment"),
		Input:           aws.String(`{"sku":"ABC-1"}`),
	})
	_ = client.Native() // Returns *executions.Client (cloud.google.com/go/workflows/executions/apiv1)
	return err
}
```

---

## Composable Terraform Modules Summary (Tier-2)

All Tier-2 Terraform modules expose the uniform identity and audit inputs (`auth_mode = "FEDERATED_PRINCIPAL" | "VERIFIED_HMAC_MAPPING" | "WORKLOAD_PASSTHROUGH"`, `workforce_identity_pool_id`, `oidc_jwks_uri`, `sts_session_kms_key_id`, `audit_profile = "compliance_strict" | "mutations_and_denials"`, and `immutable_audit_retention_days`):

| Module Path | Provisioned GCP Resources | Least-Privilege Federated / Workload IAM (`auto_provision_dev=false`) |
| :--- | :--- | :--- |
| `//terraform/modules/genai-bedrock-aoai` | Vertex AI Endpoint config, Model Armor Floor/Templates (`google_model_armor_template`), Locked Audit Sink, Sidecar/Cloud Run spec | `roles/aiplatform.user`, `roles/modelarmor.user` |
| `//terraform/modules/workflows-stepfunctions` | Transpiled `google_workflows_workflow`, `google_cloud_tasks_queue` (for Distributed Map / delayed steps), Sidecar spec | `roles/workflows.invoker`, `roles/workflows.viewer`, `roles/cloudtasks.enqueuer` |
| `//terraform/modules/identity-cognito-entra` | `google_identity_platform_config`, `google_identity_platform_tenant`, OIDC/SAML Inbound configs, Cloud Run Blocking Function (`beforeSignIn` custom claim injector) | `roles/identityplatform.viewer` (read-only routes) or `roles/firebaseauth.admin` (when `Admin*` IDP mutations are enabled) |
