# Tier-2 Bridge Specification 01: Generative AI Inference, Embeddings & Guardrails (`genai-bedrock-aoai`)

| Metadata | Value |
| :--- | :--- |
| **Bridge ID / Slug** | `T2-01` / `genai-bedrock-aoai` |
| **Feature ID** | `F28` (Wave 4 — `M5.4a`) |
| **Tier** | Tier-2 (Generative AI & Foundation Model Inference) |
| **Source Services** | AWS Bedrock Runtime (`Converse`, `ConverseStream`, `InvokeModel`, `InvokeModelWithResponseStream`, Bedrock Guardrails) & Azure OpenAI Service (`Chat Completions`, `Responses API`, `Embeddings`, Azure AI Content Safety) |
| **Target GCP Services** | Vertex AI (`generateContent`, `streamGenerateContent`, OpenAI-Compatible Endpoint, Model Garden `rawPredict`/`streamRawPredict`, Vertex Embeddings `predict`) & Google Cloud Model Armor (`sanitizeUserPrompt`, `sanitizeModelResponse`) |
| **Stage 1 Binary & Port** | `ghcr.io/mdhedley/cloud-migration-bridges/genai-bedrock-aoai` (`127.0.0.1:8092`, Go 1.24, distroless nonroot, `<26 MB`) |
| **Terraform Module** | `//terraform/modules/genai-bedrock-aoai` |
| **Default Data Mode** | `BILINGUAL_NATIVE` (`STRICT_ENVELOPE` opt-in) |
| **Default Identity & Audit Mode** | `FEDERATED_PRINCIPAL` (`VERIFIED_HMAC_MAPPING` & `127.0.0.1`-only `WORKLOAD_PASSTHROUGH` supported; `audit_profile = "mutations_and_denials"`) |

---

## 1. Executive Summary & Architectural Goals

Enterprise applications built on **AWS Bedrock Runtime** (`boto3.client("bedrock-runtime")`, Spring AI, LangChain, LlamaIndex) and **Azure OpenAI Service** (`AzureOpenAI`, Semantic Kernel, `Microsoft.Extensions.AI`) couple tightly to two distinct streaming wire protocols (**AWS binary `application/vnd.amazon.eventstream` with CRC32 framing** vs. **OpenAI `text/event-stream` SSE**), provider-specific tool-calling JSON Schema dialects, and proprietary guardrail error payloads.

`genai-bedrock-aoai` eliminates Day-1 prompt/client rewrites by terminating both AWS Bedrock Runtime and Azure OpenAI wire protocols on a single `127.0.0.1:8092` Go sidecar (Stage 1) and 5-language wrapper SDK suite (Stage 2), routing inference to **Vertex AI** (Gemini 2.5+ or same-weights Anthropic Claude / Llama / Mistral via Vertex Model Garden) and enforcing prompt-injection/jailbreak/PII policies via **Google Cloud Model Armor** with full **4-Layer Cloud Audit Log user/tenant attribution**.

### 1.1 Go Workspace & Package Blueprint (`bridges/`)

Workers implementing `genai-bedrock-aoai` MUST organize the Stage 1 binary under the following structure:

```text
bridges/
├── cmd/genai-bedrock-aoai/
│   └── main.go                         # Boots bridgecore.Server on :8092 via internal/bridgeboot
└── internal/genai/
    ├── config.go                       # Env & JSON config (MODEL_ROUTING_MAP, Vertex/Armor endpoints)
    ├── router.go                       # O(1) path/header mux: Bedrock REST/EventStream, AOAI REST/SSE, STS
    ├── bedrock.go                      # Converse, ConverseStream (binary eventstream), InvokeModel* codecs
    ├── aoai.go                         # Chat Completions (JSON + SSE [DONE]), Responses API, Embeddings
    ├── schema_norm.go                  # Tool JSON Schema & responseSchema sanitizer + deterministic toolUseId
    ├── modelarmor.go                   # Pre-prompt & post-response Model Armor v1 client + wire block mappers
    ├── backend.go                      # Backend interface (Generate, StreamGenerate, Embed, Sanitize)
    ├── backend_vertex.go               # HTTP/2 + ADC/Federated-Token client for Vertex AI & Model Armor (and mockgcp!)
    ├── backend_memory.go               # Deterministic offline unit-test backend
    └── genai_test.go                   # Layer 1 unit, EventStream CRC32, SSE, schema & guardrail tests
```

---

## 2. Connectivity, Environment Variables & Wire Routing (`:8092`)

### 2.1 Environment Variable Contract

| Variable | Sidecar Default / Example | Required | Purpose |
| :--- | :--- | :--- | :--- |
| `BRIDGE_LISTEN_ADDR` | `127.0.0.1:8092` | No | Default collision-free loopback port (`D-5`). |
| `AWS_ENDPOINT_URL_BEDROCK_RUNTIME` | `http://127.0.0.1:8092` | App Env | Redirects AWS SDK v2/v3/`boto3` `bedrock-runtime` clients. |
| `AWS_ENDPOINT_URL_STS` | `http://127.0.0.1:8092` | App Env | Built-in STS Broker (`AssumeRoleWithWebIdentity` / `AssumeRole`) for `FEDERATED_PRINCIPAL`. |
| `AZURE_OPENAI_ENDPOINT` | `http://127.0.0.1:8092` | App Env | Redirects `AzureOpenAI` / `Azure.AI.OpenAI` SDKs. |
| `GCP_PROJECT_ID` | `acme-prod` | Yes | Target Google Cloud project hosting Vertex AI & Model Armor. |
| `GCP_REGION` | `us-central1` | No | Default Vertex AI region (`us-central1`, `us-east5`, `global`). |
| `VERTEX_ENDPOINT` | `https://us-central1-aiplatform.googleapis.com` | No | Overridden in Layer 2 / E2E tests (`MOCKGCP_URL`) to route to `mockgcp` `VertexModelArmorHandler`. |
| `MODEL_ARMOR_ENDPOINT` | `https://modelarmor.us-central1.rep.googleapis.com` | No | Overridden in Layer 2 / E2E tests (`MOCKGCP_URL`) to route to `mockgcp` `/v1/{template}:sanitize*`. |
| `MODEL_ARMOR_TEMPLATE` | `projects/{p}/locations/{l}/templates/default` | No | Default Model Armor template invoked when configured (or overridden per-request by `X-Amzn-Bedrock-GuardrailIdentifier`). |
| `MODEL_ROUTING_MAP` | JSON map (see §3.1) | No | Maps source Bedrock `modelId`s and Azure deployment names to Vertex AI publisher model paths. |

### 2.2 Single-Port HTTP/1.1 + `h2c` Multiplexer (`router.go`)

| Inbound HTTP Method & Path | Protocol Family | Dispatched Handler & Wire Response Framing |
| :--- | :--- | :--- |
| `POST /` (`Action=AssumeRole*` / `GetCallerIdentity`) | AWS STS Query XML | Built-in `bridgecore/auth` STS Broker (`ASIA...` + KMS AEAD `SessionToken`). |
| `POST /model/{modelId}/converse` | AWS Bedrock REST JSON | `bedrock.HandleConverse` → `application/json` (`output`, `usage`, `stopReason`, `metrics`). |
| `POST /model/{modelId}/converse-stream` | AWS Bedrock EventStream | `bedrock.HandleConverseStream` → `Content-Type: application/vnd.amazon.eventstream` binary CRC32 frames. |
| `POST /model/{modelId}/invoke` | AWS Bedrock Raw Model JSON | `bedrock.HandleInvokeModel` → Anthropic Messages (`:rawPredict`) or Gemini translation. |
| `POST /model/{modelId}/invoke-with-response-stream` | AWS Bedrock EventStream | `bedrock.HandleInvokeStream` → EventStream frames with `{"bytes": "<base64-chunk>"}` payloads. |
| `POST /openai/deployments/{deployment}/chat/completions` | Azure OpenAI REST / SSE | `aoai.HandleChatCompletions` → `application/json` (`stream=false`) or `text/event-stream` terminated by `data: [DONE]\n\n` (`stream=true`). |
| `POST /openai/deployments/{deployment}/responses` | Azure OpenAI Responses API | `aoai.HandleResponses` → translates `input`, `instructions`, `tools`, `text.format` to `:generateContent`. |
| `POST /openai/deployments/{deployment}/embeddings` | Azure OpenAI REST JSON | `aoai.HandleEmbeddings` → Vertex `:predict` (`outputDimensionality`) → OpenAI `{"object":"list","data":[{"embedding":[...]}]}`. |
| `GET /healthz/live`, `GET /healthz/ready`, `GET /metrics` | Bridge Observability | Standard `bridgecore/telemetry` probes and Prometheus metrics. |

*(Note: URL-encoded colons `%3A` in `{modelId}`, such as `anthropic.claude-sonnet-4-20250514-v1%3A0`, MUST be URL-unescaped before lookup in `MODEL_ROUTING_MAP`.)*

---

## 3. Deep Protocol, Streaming & Guardrail Translation Specifications

### 3.1 Default `MODEL_ROUTING_MAP` Resolution

If `MODEL_ROUTING_MAP` does not contain an explicit override for `{modelId}` or `{deployment}`, `config.go` applies deterministic prefix rules:

| Source Identifier Pattern | Target Vertex AI Resource & Endpoint Mode |
| :--- | :--- |
| `(?:us\.|eu\.|apac\.)?anthropic\.claude-.*` | `projects/{p}/locations/{l}/publishers/anthropic/models/{mapped}:rawPredict` (or `:generateContent` when `VERTEX_FORCE_GEMINI_TRANSLATION=true` or targeting `mockgcp`). |
| `amazon\.titan-embed-.*` / `cohere\.embed-.*` / `text-embedding-.*` | `projects/{p}/locations/{l}/publishers/google/models/gemini-embedding-001:predict` (preserving caller `dimensions` / `outputDimensionality`). |
| `gpt-4o-mini*` / `gpt-4.1-mini*` / `amazon.nova-lite*` / `amazon.nova-micro*` | `projects/{p}/locations/{l}/publishers/google/models/gemini-2.5-flash:generateContent`. |
| `gpt-4o*` / `gpt-4.1*` / `o1*` / `o3*` / `*` (fallback) | `projects/{p}/locations/{l}/publishers/google/models/gemini-2.5-pro:generateContent`. |

### 3.2 Google Cloud Model Armor Guardrail Contract (`modelarmor.go`)

 Guardrail evaluation runs **before** downstream model invocation (`:sanitizeUserPrompt`) whenever **either** `MODEL_ARMOR_TEMPLATE` is non-empty **or** the request includes `X-Amzn-Bedrock-GuardrailIdentifier: <id>` **or** `MODEL_ARMOR_ENDPOINT` is configured (and optionally post-generation via `:sanitizeModelResponse` when `MODEL_ARMOR_SCAN_OUTPUT=true`):

1. **Outbound RPC to Model Armor / `mockgcp`:**
   - `POST {MODEL_ARMOR_ENDPOINT}/v1/{templatePath}:sanitizeUserPrompt` with body `{"userPromptData": {"text": "<concatenated user text parts>"}}`.
   - Inspects `sanitizationResult.filterMatchState`: `"MATCH_FOUND"` triggers an immediate guardrail intervention **without** billing downstream Vertex AI tokens!
2. **Exact Wire Behavior on `"MATCH_FOUND"` (Verified by `E2E-T2-F28-01` & `E2E-T4-11`):**
   - **AWS Bedrock `/converse`:** Returns HTTP **`200 OK`** (matching real Bedrock `Converse` guardrail behavior!) with:
     ```json
     {
       "output": {
         "message": {
           "role": "assistant",
           "content": [{"text": "Request blocked by Google Cloud Model Armor guardrail policy."}]
         }
       },
       "stopReason": "guardrail_intervened",
       "usage": {"inputTokens": 0, "outputTokens": 0, "totalTokens": 0},
       "trace": {
         "guardrail": {
           "action": "INTERVENED",
           "inputAssessment": {"modelArmor": {"filterMatchState": "MATCH_FOUND"}}
         }
       }
     }
     ```
     *(If `X-Amzn-Bedrock-GuardrailIdentifier` is invalid/malformed, returns HTTP `400` `ValidationException` with `X-Bridge-Error-Origin: bridge-validation`.)*
   - **Azure OpenAI `/openai/deployments/{id}/chat/completions` & `/responses`:** Returns HTTP **`400 Bad Request`** (matching real Azure OpenAI Content Safety prompt-shield behavior!) with:
     ```json
     {
       "error": {
         "message": "The response was filtered due to the prompt triggering Google Cloud Model Armor safety policy (ResponsibleAIPolicyViolation: jailbreak detected).",
         "type": "invalid_request_error",
         "param": "prompt",
         "code": "content_filter",
         "status": 400,
         "innererror": {
           "code": "ResponsibleAIPolicyViolation",
           "content_filter_result": {
             "jailbreak": {"filtered": true, "detected": true}
           }
         }
       }
     }
     ```

### 3.3 Binary EventStream (`converse-stream`) & SSE (`chat/completions`) Wire Framing

1. **Bedrock `POST /model/{modelId}/converse-stream`:**
   - Response headers: `HTTP/1.1 200 OK`, `Content-Type: application/vnd.amazon.eventstream`, `x-amzn-RequestId: <uuid>`.
   - Uses `bridgecore/protocol.EncodeEventStreamMessage` (`eventstream.go` IEEE CRC32 prelude + message checksums) to emit ordered `:message-type = "event"` frames (`:content-type = "application/json"`):
     1. `:event-type = "messageStart"` → `{"role":"assistant"}`
     2. `:event-type = "contentBlockStart"` → `{"contentBlockIndex":0,"start":{}}` (or `{"toolUse":{"toolUseId":"...","name":"..."}}`)
     3. One or more `:event-type = "contentBlockDelta"` → `{"contentBlockIndex":0,"delta":{"text":"..."}}`
     4. `:event-type = "contentBlockStop"` → `{"contentBlockIndex":0}`
     5. `:event-type = "messageStop"` → `{"stopReason":"end_turn"}`
     6. `:event-type = "metadata"` → `{"usage":{"inputTokens":10,"outputTokens":5,"totalTokens":15},"metrics":{"latencyMs":12}}`
2. **Azure OpenAI `POST /openai/deployments/{id}/chat/completions` (`"stream": true`):**
   - Response headers: `HTTP/1.1 200 OK`, `Content-Type: text/event-stream; charset=utf-8`, `Cache-Control: no-cache`, `x-ms-request-id: <uuid>`, `apim-request-id: <uuid>`.
   - Emits initial role chunk `data: {"id":"chatcmpl-...","object":"chat.completion.chunk","created":...,"model":"...","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}]}\n\n`, content delta chunk(s), final `finish_reason: "stop"` (or `"tool_calls"`) chunk, optional `usage` chunk when `stream_options.include_usage == true`, and **mandatory** terminal `data: [DONE]\n\n` flushed via `http.Flusher`.

### 3.4 Tool Schema Sanitization & Embeddings Dimensionality

1. **`schema_norm.go`:**
   - Strips `$schema`, `$id`, and unsupported draft keywords from incoming Bedrock `toolSpec.inputSchema.json` and OpenAI `function.parameters`; converts `"type": ["string", "null"]` unions into Vertex-compatible nullable schemas when required.
   - Assigns deterministic `toolUseId` (`call_<12-hex-sha256(turn, idx, fnName)>`) whenever Vertex `FunctionCall.id` is empty, preserving 1:1 multi-turn tool-result correlation.
2. **Embeddings (`POST /openai/deployments/{id}/embeddings` & Bedrock Embed `InvokeModel`):**
   - Accepts `"input": "string"` OR `"input": ["s1", "s2"]` plus optional `"dimensions": N` (default `1536` for `text-embedding-3-small` / `ada-002`, `3072` for `text-embedding-3-large`, `768` otherwise).
   - Invokes Vertex `:predict` with `{"instances": [{"content": s}, ...], "parameters": {"outputDimensionality": N}}` and formats the response as OpenAI `{"object": "list", "data": [{"object": "embedding", "index": i, "embedding": [...]}], "model": deployment, "usage": {"prompt_tokens": ..., "total_tokens": ...}}`.

---

## 4. Stage 1 &rarr; Stage 3 Direct Cutover, `sdks/*/core` & Composable Terraform Module

### 4.1 Stage 1 &rarr; Stage 3 + Shared `sdks/*/core` Helper

Because `genai-bedrock-aoai` is a **Tier-B** bridge, there are no separate Stage 2 GenAI wrapper packages. Workloads graduate directly from the **Stage 1 Go Gateway** (`:8092`) to **native Google Cloud Vertex AI / `google-genai` SDKs** (`resources_only`), optionally using `Stage2SDKConfig` + `Stage2Envelope` in `sdks/*/core` (per [`08-platform-drift-and-production-resilience.md`](../../architecture/08-platform-drift-and-production-resilience.md)):

| Language | `core` Package Coordinates | Native GCP Client (`.native`) & Audit Helper |
| :--- | :--- | :--- |
| **Python** | `cloud-migration-bridges-core` (`sdks/python/packages/core`) | `google.genai.Client` (`Stage2Envelope`, `Stage2SdkConfig`, `with_audit_actor(...)`) |
| **TypeScript** | `@cloud-migration-bridges/core` (`sdks/typescript/packages/core`) | `@google/genai` (`Stage2Envelope`, `loadStage2SdkConfigFromEnv`, `withAuditActor(...)`) |
| **Java 21** | `io.github.mdhedley:core` (`sdks/java/core`) | `com.google.genai.Client` (`Stage2Envelope`, `Stage2SdkConfig`, `withAuditActor(...)`) |
| **C# / .NET 8** | `CloudMigrationBridges.Core` (`sdks/dotnet/src/CloudMigrationBridges.Core`) | `Google.Cloud.AIPlatform.V1` (`Stage2Envelope`, `Stage2SdkConfig`, `WithAuditActor(...)`) |
| **Go 1.24** | `github.com/mdhedley/cloud-migration-bridges/sdks/go/core` (`sdks/go/core`) | `google.golang.org/genai` (`NewStage2Envelope`, `LoadStage2SDKConfigFromEnv`, `core.WithAuditActor(ctx, ...)`) |

### 4.2 Terraform Module (`terraform/modules/genai-bedrock-aoai/`)

Wraps `../_shared` (`listen_port = 8092`, `source_cloud = "multi-cloud"`) and provisions:
- Optional `google_model_armor_template` (configuring prompt-injection/jailbreak, RAI harm thresholds, and SDP PII templates when `create_model_armor_template = true`).
- Least-privilege IAM bindings (`roles/aiplatform.user` and `roles/modelarmor.user`) on `workload_sa_email` and `workforce_principal_set`.
- Exports `app_env_vars` (`AWS_ENDPOINT_URL_BEDROCK_RUNTIME`, `AWS_ENDPOINT_URL_STS`, `AZURE_OPENAI_ENDPOINT`), `cloud_run_sidecar_container`, `k8s_native_sidecar_spec`, and `stage2_sdk_config`.
- Includes hermetic `tests/module.tftest.hcl` (`mock_provider "google" {}`) verifying `sidecar_spec`, `cloud_run_internal`, `resources_only`, and rejection of `deployment_topology = "cloud_run_internal"` + `auth_mode = "WORKLOAD_PASSTHROUGH"` (`E2E-T1-F28-05`, `E2E-T2-F28-05`).

---

## 5. Scaling, Quotas & Conformance Exit Criteria

1. **Embedding Vector Space Incompatibility Alert (`LIM-T201-01`):** Switching runtime embedding calls from OpenAI `text-embedding-3-*` / Titan to `gemini-embedding-001` preserves vector *dimensionality* (`outputDimensionality = 1536`), avoiding database DDL changes, **but vector cosine spaces are model-specific**—existing stored vectors MUST be re-embedded via a one-time Vertex Batch Prediction job before query cutover.
2. **Vertex Dynamic Shared Quota (DSQ) & Regional Failover (`SCALE-T201-01`):** Maps Vertex `429 RESOURCE_EXHAUSTED` to Bedrock `429 ThrottlingException` / Azure `429 Too Many Requests` (`Retry-After` + `X-Bridge-Error-Origin: gcp-quota`) and supports comma-separated fallback locations (`VERTEX_FALLBACK_LOCATIONS=us-east5,global`).
3. **Mandatory Verification Gates:** Must pass `go test -race ./internal/genai/...`, `sdks/*/core` test suites across all 5 languages, `terraform test` in `terraform/modules/genai-bedrock-aoai`, and E2E tests `E2E-T1-F28-01`, `E2E-T1-F28-05`, `E2E-T2-F28-01`, `E2E-T2-F28-05`, and `E2E-T4-11`.
