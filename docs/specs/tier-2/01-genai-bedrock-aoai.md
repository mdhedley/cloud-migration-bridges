# Tier-2 Bridge Specification 01: Generative AI Inference, Embeddings & Guardrails (`genai-bedrock-aoai`)

| Metadata | Value |
| :--- | :--- |
| **Bridge ID / Slug** | `T2-01` / `genai-bedrock-aoai` |
| **Tier** | Tier-2 (Generative AI & Foundation Model Inference) |
| **Source Services** | AWS Bedrock Runtime (`Converse`, `ConverseStream`, `InvokeModel`, `InvokeModelWithResponseStream`, Bedrock Guardrails) & Azure OpenAI Service (`Chat Completions`, `Responses API`, `Embeddings`, Azure AI Content Safety) |
| **Target GCP Services** | Vertex AI (`generateContent`, `streamGenerateContent`, Anthropic Model Garden `rawPredict`/`streamRawPredict`, OpenAI Publisher `/publishers/openai/v1/responses`, OpenAI-Compatible MaaS `/endpoints/openapi/chat/completions`, Vertex Embeddings `predict`) & Google Cloud Model Armor (`sanitizeUserPrompt`, `sanitizeModelResponse`) |
| **Stage 1 Binary & Port** | `ghcr.io/mdhedley/cloud-migration-bridges/genai-bedrock-aoai` (`127.0.0.1:8092`, Go 1.24, distroless nonroot, `<26 MB`) |
| **Terraform Module** | `//terraform/modules/genai-bedrock-aoai` |
| **Default Data Mode** | `BILINGUAL_NATIVE` (`STRICT_ENVELOPE` opt-in) |
| **Default Identity & Audit Mode** | `FEDERATED_PRINCIPAL` (`VERIFIED_HMAC_MAPPING` & `127.0.0.1`-only `WORKLOAD_PASSTHROUGH` supported; `audit_profile = "mutations_and_denials"`) |

---

## 1. Executive Summary & Architectural Goals

Enterprise applications built on **AWS Bedrock Runtime** (`boto3.client("bedrock-runtime")`, Spring AI, LangChain, LlamaIndex) and **Azure OpenAI Service** (`AzureOpenAI`, Semantic Kernel, `Microsoft.Extensions.AI`) couple tightly to two distinct streaming wire protocols (**AWS binary `application/vnd.amazon.eventstream` with CRC32 framing** vs. **OpenAI `text/event-stream` SSE**), provider-specific tool-calling JSON Schema dialects, and proprietary guardrail error payloads.

`genai-bedrock-aoai` eliminates Day-1 prompt/client rewrites by terminating both AWS Bedrock Runtime and Azure OpenAI wire protocols on a single `127.0.0.1:8092` Go sidecar (Stage 1) with direct Stage 3 native Vertex AI cutover and optional `sdks/*/core` audit/config helpers, routing inference with strict zero-forced-migration fidelity to **Vertex AI Model Garden** (same-family Anthropic Claude 4.x/5.x, OpenAI GPT-6 `/publishers/openai/v1/responses`, open-weight OpenAI MaaS, or direct opt-in **Gemini 4** / `gemini-*` pass-through) and enforcing prompt-injection/jailbreak/PII policies via **Google Cloud Model Armor** with full **4-Layer Cloud Audit Log user/tenant attribution**.

### 1.1 Go Workspace & Package Blueprint (`bridges/`)

The Stage 1 `genai-bedrock-aoai` binary is organized under the following package structure:

```text
bridges/
├── cmd/genai-bedrock-aoai/
│   └── main.go                         # Boots bridgecore.Server on :8092 via internal/bridgeboot
└── internal/genai/
    ├── doc.go                          # Package GoDoc overview
    ├── model_catalog.go                # Single source of truth for Tier-2 published 1:1 translation table
    ├── config.go                       # Env & JSON config (4-tier ResolveRoute, MODEL_ROUTING_MAP, endpoints)
    ├── router.go                       # O(1) path/header mux: Bedrock REST/EventStream, AOAI/OpenAI REST/SSE, STS
    ├── translate.go                    # Wire translators across IR, Anthropic Messages, OpenAI Responses & MaaS
    ├── bedrock.go                      # Converse, ConverseStream (binary eventstream), InvokeModel* codecs
    ├── aoai.go                         # Chat Completions (JSON + SSE [DONE]), Responses API, Embeddings
    ├── schema_norm.go                  # Tool JSON Schema & responseSchema sanitizer + deterministic toolUseId
    ├── modelarmor.go                   # Pre-prompt & post-response Model Armor v1 client + wire block mappers
    ├── backend.go                      # Backend interface (Generate, RawPredict, OpenAIResponses, MaaS, Embed, Sanitize)
    ├── backend_vertex.go               # HTTP/2 + ADC/Federated-Token client for Vertex AI & Model Armor (and mockgcp!)
    ├── backend_memory.go               # Deterministic offline unit-test backend
    └── genai_test.go                   # Layer 1 unit, EventStream CRC32, SSE, catalog doc-sync & guardrail tests
```

---

## 2. Connectivity, Environment Variables & Wire Routing (`:8092`)

### 2.1 Environment Variable Contract

| Variable | Sidecar Default / Example | Required | Purpose |
| :--- | :--- | :--- | :--- |
| `BRIDGE_LISTEN_ADDR` | `127.0.0.1:8092` | No | Default collision-free loopback port. |
| `AWS_ENDPOINT_URL_BEDROCK_RUNTIME` | `http://127.0.0.1:8092` | App Env | Redirects AWS SDK v2/v3/`boto3` `bedrock-runtime` clients. |
| `AWS_ENDPOINT_URL_STS` | `http://127.0.0.1:8092` | App Env | Built-in STS Broker (`AssumeRoleWithWebIdentity` / `AssumeRole`) for `FEDERATED_PRINCIPAL`. |
| `AZURE_OPENAI_ENDPOINT` | `http://127.0.0.1:8092` | App Env | Redirects `AzureOpenAI` / `Azure.AI.OpenAI` SDKs. |
| `GCP_PROJECT_ID` | `acme-prod` | Yes | Target Google Cloud project hosting Vertex AI & Model Armor. |
| `GCP_REGION` | `us-central1` | No | Default Vertex AI region (`us-central1`, `us-east5`, `global`). |
| `VERTEX_ENDPOINT` | `https://us-central1-aiplatform.googleapis.com` | No | Overridden in Layer 2 / E2E tests (`MOCKGCP_URL`) to route to `mockgcp` `VertexModelArmorHandler`. |
| `MODEL_ARMOR_ENDPOINT` | `https://modelarmor.us-central1.rep.googleapis.com` | No | Overridden in Layer 2 / E2E tests (`MOCKGCP_URL`) to route to `mockgcp` `/v1/{template}:sanitize*`. |
| `MODEL_ARMOR_TEMPLATE` | `projects/{p}/locations/{l}/templates/default` | No | Default Model Armor template invoked when configured (or overridden per-request by `X-Amzn-Bedrock-GuardrailIdentifier`). |
| `MODEL_ROUTING_MAP` | JSON map (see §3.1) | No | Maps source Bedrock `modelId`s and Azure deployment names to Vertex AI publisher model paths. |
| `ENABLE_OPENAI_UPGRADE_MAP` | `false` | No | Explicit opt-in (`true`) enabling the published prior-gen OpenAI (`o1`, `o3`, `gpt-4o`, `gpt-4.1`, `gpt-5*`, `gpt-3.5-turbo`, etc.) &rarr; GPT-6 upgrade map (§3.1b). Disabled by default so prior-gen OpenAI models fail closed unless mapped explicitly. |

### 2.2 Single-Port HTTP/1.1 + `h2c` Multiplexer (`router.go`)

| Inbound HTTP Method & Path | Protocol Family | Dispatched Handler & Wire Response Framing |
| :--- | :--- | :--- |
| `POST /` (`Action=AssumeRole*` / `GetCallerIdentity`) | AWS STS Query XML | Built-in `bridgecore/auth` STS Broker (`ASIA...` + KMS AEAD `SessionToken`). |
| `POST /model/{modelId}/converse` | AWS Bedrock REST JSON | `bedrock.handleBedrockConverse` → routes by resolved publisher (`anthropic_raw_predict` `:rawPredict`, `openai_responses`, `openai_maas`, or `gemini_generate`) → `application/json` (`output`, `usage`, `stopReason`, `metrics`). |
| `POST /model/{modelId}/converse-stream` | AWS Bedrock EventStream | `bedrock.handleBedrockConverse` (`stream=true`) → translates Anthropic SSE / OpenAI Responses SSE / MaaS SSE / Gemini SSE → `Content-Type: application/vnd.amazon.eventstream` binary CRC32 frames. |
| `POST /model/{modelId}/invoke` | AWS Bedrock Raw Model JSON | `bedrock.handleBedrockInvoke` → Anthropic Messages (`:rawPredict` on `global`), OpenAI Responses/MaaS, Gemini `:generateContent`, or Vertex `:predict` embeddings. |
| `POST /model/{modelId}/invoke-with-response-stream` | AWS Bedrock EventStream | `bedrock.handleBedrockInvoke` (`stream=true`) → EventStream frames with `{"bytes": "<base64-chunk>"}` payloads. |
| `POST /openai/deployments/{deployment}/chat/completions`, `POST /openai/v1/chat/completions`, `POST /v1/chat/completions` | Azure OpenAI / OpenAI REST & SSE | `aoai.handleAOAIChatCompletions` → transparently translates `/chat/completions` ↔ Vertex `/publishers/openai/v1/responses` (or dispatches to `openai_maas`, `anthropic_raw_predict`, or direct `gemini_generate`) → `application/json` or `text/event-stream` terminated by `data: [DONE]\n\n`. |
| `POST /openai/deployments/{deployment}/responses`, `POST /openai/v1/responses`, `POST /v1/responses` | Azure OpenAI / OpenAI Responses API | `aoai.handleAOAIResponses` → passes OpenAI Responses JSON/SSE straight through to Vertex `/publishers/openai/v1/responses` (`store: false` default), or translates to Anthropic/MaaS/Gemini when targeting those families. |
| `POST /openai/deployments/{deployment}/embeddings`, `POST /openai/v1/embeddings`, `POST /v1/embeddings` | Azure OpenAI / OpenAI REST JSON | `aoai.handleAOAIEmbeddings` → Vertex `:predict` (`outputDimensionality`, `global` for `gemini-embedding-2`, `{region}` for `gemini-embedding-001`) → OpenAI `{"object":"list","data":[{"embedding":[...]}]}`. |
| `GET /healthz/live`, `GET /healthz/ready`, `GET /metrics` | Bridge Observability | Standard `bridgecore/telemetry` probes and Prometheus metrics (including `gcp_bridge_semantic_rejections_total` for Tier-4 strict rejections). |

*(Note: URL-encoded colons `%3A` in `{modelId}`, such as `anthropic.claude-sonnet-4-20250514-v1%3A0`, are URL-unescaped before lookup. On deployment-less `/openai/v1/*` and `/v1/*` routes, the bridge resolves the model from the JSON body's `"model"` field.)*

---

## 3. Deep Protocol, Streaming & Guardrail Translation Specifications

### 3.1 Strict 4-Tier Model Routing, `MODEL_ROUTING_MAP` & Published Translation Table

`genai-bedrock-aoai` enforces **zero forced migration**: it never silently swaps a caller across model families. `ResolveRoute(rawModelID)` evaluates cleanly in four deterministic tiers:

1. **Tier 1 — Explicit Operator `MODEL_ROUTING_MAP`:** Exact lookup (URL-unescaped key, then raw key) in JSON env `MODEL_ROUTING_MAP`. Target values may be full `projects/.../locations/.../publishers/.../models/...[:action]` paths, `publishers/.../models/...` paths, or shorthand GCP model IDs (`gemini-4-hydrogen`, `gemini-4-neon`, `claude-sonnet-4-6`, `claude-sonnet-5-5`, `gpt-6-luna`, `gpt-6.1-sol`, `openai/gpt-oss-120b-maas`, `gemini-embedding-2`).
2. **Tier 2 — Published 1:1 Matching-Weights Translation Table (`model_catalog.go`):** Deterministic lookup across the published matching-weights tables below (Anthropic Claude 4.x/5.x, OpenAI GPT-6 verbatim, and AWS Bedrock OpenAI MaaS). Prior-generation OpenAI models (`o1*`, `o3*`, `o4-mini`, `gpt-4o*`, `gpt-4.1*`, `gpt-4-turbo`, `gpt-5*`, `gpt-3.5-turbo`, `gpt-35-turbo`) do **not** have matching weights on Vertex AI Model Garden and **fail closed by default** unless the operator explicitly binds them in `MODEL_ROUTING_MAP` or sets `ENABLE_OPENAI_UPGRADE_MAP=true`.
3. **Tier 3 — Direct Exact GCP Model Name Pass-Through:** Accepts exact Vertex AI model IDs directly on both AWS Bedrock and Azure OpenAI / OpenAI endpoints (Gemini 4 default tier and version-agnostic `gemini-*`, `gemini-embedding-*`, direct `claude-*`, direct `gpt-6*`, `openai/gpt-oss-*`, `publishers/.../models/...`, and `projects/.../locations/.../publishers/.../models/...`).
4. **Tier 4 — Fail Closed (`Unsupported`):** Any model not matched in Tiers 1–3 fails closed with **HTTP `400 ValidationException`** (Bedrock) or **HTTP `404 DeploymentNotFound`** (Azure OpenAI / OpenAI), stamped with `X-Bridge-Error-Origin: bridge-semantic-strict` and incrementing `gcp_bridge_semantic_rejections_total` (`semantic_guard="genai.unsupported_model"`).

*(Transparency Header: Whenever the bridge maps or translates a caller's source model identifier into a resolved target Vertex AI model — via `MODEL_ROUTING_MAP`, Tier-2 catalog translation, or opt-in `ENABLE_OPENAI_UPGRADE_MAP=true` — it emits the `X-Bridge-Resolved-Model: <resolved-model>` HTTP response header across both JSON and streaming responses. Direct/verbatim pass-through calls such as `gpt-6-luna` or `gemini-4-hydrogen` omit `X-Bridge-Resolved-Model`.)*

#### 3.1a Tier 2 — AWS Bedrock Anthropic Claude (4.x & 5.x) → Vertex AI Anthropic Model Garden

Cross-region AWS Bedrock geo-residency prefixes are preserved as matching regional Vertex AI endpoints (`us.` → `us-central1`, `eu.` → `europe-west4`, `apac.` → `asia-southeast1`) with strict same-boundary 429 failover, while `global.` and unprefixed IDs target `locations/global` (`anthropic_raw_predict`). Unrecognized regional prefixes fail closed in Tier 4. Trailing throughput profile tags (`:0`) are normalized before lookup.

| Source Platform & Model ID Pattern | Canonical Target Vertex AI Model ID | Vertex AI Location | Mode |
| :--- | :--- | :--- | :--- |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-opus-5-5(?:-v[12])?(?::0)?` | `claude-opus-5-5` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-sonnet-5-5(?:-v[12])?(?::0)?` | `claude-sonnet-5-5` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-haiku-5-5(?:-v[12])?(?::0)?` | `claude-haiku-5-5` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-opus-5(?:-v[12])?(?::0)?` | `claude-opus-5` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-sonnet-5(?:-v[12])?(?::0)?` | `claude-sonnet-5` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-fable-5(?:-v[12])?(?::0)?` | `claude-fable-5` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-fable-5-1(?:-v[12])?(?::0)?` | `claude-fable-5-1` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-fable-5-2(?:-v[12])?(?::0)?` | `claude-fable-5-2` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-opus-4-8(?:-v[12])?(?::0)?` | `claude-opus-4-8` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-opus-4-7(?:-v[12])?(?::0)?` | `claude-opus-4-7` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-opus-4-6(?:-v[12])?(?::0)?` | `claude-opus-4-6` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-sonnet-4-6(?:-v[12])?(?::0)?` | `claude-sonnet-4-6` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-opus-4-5-20251101(?:-v[12])?(?::0)?` | `claude-opus-4-5@20251101` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-sonnet-4-5-20250929(?:-v[12])?(?::0)?` | `claude-sonnet-4-5@20250929` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-haiku-4-5-20251001(?:-v[12])?(?::0)?` | `claude-haiku-4-5@20251001` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-opus-4-1-20250805(?:-v[12])?(?::0)?` | `claude-opus-4-1@20250805` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-opus-4(?:-20250514)?(?:-v[12])?(?::0)?` | `claude-opus-4-6` *(unpinned)* / `claude-opus-4@20250514` *(date-pinned)* | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-sonnet-4(?:-20250514)?(?:-v[12])?(?::0)?` | `claude-sonnet-4-6` *(unpinned)* / `claude-sonnet-4@20250514` *(date-pinned)* | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-<family>-<YYYYMMDD>(?:-v[12])?(?::0)?` | `claude-<family>@<YYYYMMDD>` | `global` | `anthropic_raw_predict` |

#### 3.1b Tier 2 — OpenAI / Azure OpenAI & Bedrock OpenAI MaaS → Vertex AI OpenAI Publisher

OpenAI's frontier models on Vertex AI Model Garden execute natively via the Vertex AI OpenAI Responses API at `POST https://aiplatform.googleapis.com/v1/projects/{project}/locations/global/publishers/openai/v1/responses` (`openai_responses`). Because Vertex AI does not expose `publishers/openai/v1/chat/completions`, the bridge transparently translates `/chat/completions` ↔ `/v1/responses` and passes `/responses` straight through. Open-weight Bedrock `openai.gpt-oss-*` models route via `endpoints/openapi/chat/completions` (`openai_maas`).

**Default Matching-Weights Entries (Active by Default):**

| Source Platform & Model ID / Deployment | Canonical Target Vertex AI Model ID | Vertex AI Endpoint / Location | Mode |
| :--- | :--- | :--- | :--- |
| `gpt-6.2-astra`, `gpt-6.2-sol`, `gpt-6.1-sol`, `gpt-6.1-terra`, `gpt-6-astra`, `gpt-6-luna` | Preserved verbatim (`gpt-6*`) | `publishers/openai/v1/responses` (`global`) | `openai_responses` |
| `(?:us.\|eu.\|apac.\|global.)?openai.gpt-oss-120b(?:-1)?(?::0)?` | `openai/gpt-oss-120b-maas` | `endpoints/openapi/chat/completions` (`global`) | `openai_maas` |
| `(?:us.\|eu.\|apac.\|global.)?openai.gpt-oss-20b(?:-1)?(?::0)?` | `openai/gpt-oss-20b-maas` | `endpoints/openapi/chat/completions` (`global`) | `openai_maas` |

**Opt-In Prior-Generation OpenAI Upgrade Map (Disabled by Default — Requires `ENABLE_OPENAI_UPGRADE_MAP=true` or Explicit `MODEL_ROUTING_MAP`; emits `X-Bridge-Resolved-Model`):**

| Source Platform & Model ID / Deployment | Opt-In Target Vertex AI Model ID | Vertex AI Endpoint / Location | Mode |
| :--- | :--- | :--- | :--- |
| `o1`, `o1-pro`, `o3`, `o3-pro`, `gpt-5-pro`, `gpt-5.2-pro`, `gpt-5-codex` *(prior-gen frontier reasoning / Codex)* | `gpt-6.2-astra` | `publishers/openai/v1/responses` (`global`) | `openai_responses` |
| `gpt-4o`, `gpt-4.1`, `gpt-4-turbo`, `gpt-5`, `gpt-5.1`, `gpt-5.2`, `o3-mini`, `o4-mini` *(prior-gen flagship & general coding)* | `gpt-6.1-sol` | `publishers/openai/v1/responses` (`global`) | `openai_responses` |
| `gpt-4o-mini`, `gpt-4.1-mini`, `gpt-4.1-nano`, `gpt-5-mini`, `gpt-5-nano`, `gpt-35-turbo`, `gpt-3.5-turbo` *(fast mini/nano)* | `gpt-6-luna` | `publishers/openai/v1/responses` (`global`) | `openai_responses` |
| `(?:us.\|eu.\|apac.\|global.)?openai.gpt-oss-120b(?:-1)?(?::0)?` | `openai/gpt-oss-120b-maas` | `endpoints/openapi/chat/completions` (`us-central1` / `europe-west4` / `asia-southeast1` / `global`) | `openai_maas` |
| `(?:us.\|eu.\|apac.\|global.)?openai.gpt-oss-20b(?:-1)?(?::0)?` | `openai/gpt-oss-20b-maas` | `endpoints/openapi/chat/completions` (`us-central1` / `europe-west4` / `asia-southeast1` / `global`) | `openai_maas` |

#### 3.1c Tier 3 — Direct Exact GCP Model Name Pass-Through (Bedrock + AOAI APIs)

Callers using AWS Bedrock SDKs, Azure OpenAI SDKs, or OpenAI SDKs can pass exact Vertex AI model names directly to evaluate or adopt GCP models without rewriting client libraries:

| Caller Input Format | Resolved Vertex AI Resource & Location | Mode |
| :--- | :--- | :--- |
| **Gemini 4 (Default Gemini Tier):** `gemini-4-hydrogen` *(fast daily driver)*, `gemini-4-neon` *(balanced high-performance)*, `gemini-4-argon` *(fast efficient reasoning)*, `gemini-4-carbon` *(deep frontier reasoning)* — plus any `gemini-*` *(version-agnostic: `gemini-3.8-flash`, `gemini-3.1-flash-lite`, `gemini-3.1-pro-preview`, future `gemini-5*`)* | `projects/{p}/locations/global/publishers/google/models/{model}` | `gemini_generate` |
| `gemini-embedding-2` | `projects/{p}/locations/global/publishers/google/models/gemini-embedding-2` | `vertex_embed` |
| `gemini-embedding-*` *(e.g., `gemini-embedding-001`)* | `projects/{p}/locations/{region}/publishers/google/models/{model}` | `vertex_embed` |
| Direct `claude-*` *(4.x & 5.x — e.g., `claude-sonnet-4-6`, `claude-sonnet-5-5`, `claude-opus-5-5`, `claude-haiku-5-5`)* | `projects/{p}/locations/global/publishers/anthropic/models/{model}` | `anthropic_raw_predict` |
| Direct `gpt-6*` *(and `gpt-7*` via explicit publisher path)* | `projects/{p}/locations/global/publishers/openai/v1/responses` (`model` preserved) | `openai_responses` |
| `openai/gpt-oss-*` *(e.g., `openai/gpt-oss-120b-maas`, `openai/gpt-oss-20b-maas`)* | `projects/{p}/locations/global/endpoints/openapi/chat/completions` (`model` preserved) | `openai_maas` |
| `publishers/{pub}/models/{id}` or `projects/{p}/locations/{loc}/publishers/{pub}/models/{id}` | Preserved verbatim (`global` or explicit `{loc}`) | Inferred from `{pub}` (`anthropic` → `anthropic_raw_predict`, `openai` + `*-maas` → `openai_maas`, `openai` → `openai_responses`, `gemini-embedding-*` → `vertex_embed`, `google` → `gemini_generate`) |

*(Note on Gemini 4 Inference Parameters: Gemini 4 uses dynamic thinking budgets and ignores legacy `temperature` / `top_p` / `top_k` sampling fields; allow sufficient `max_tokens` / `max_output_tokens`, e.g. `>= 256`, to avoid truncating visible output after thinking tokens.)*

#### 3.1d Tier 4 — Unsupported Unmapped Models & Explicit `MODEL_ROUTING_MAP` Opt-In

| Unmapped Pattern | Default Decision | Explicit Opt-In Example (`MODEL_ROUTING_MAP`) |
| :--- | :--- | :--- |
| `amazon.nova-*`, `amazon.titan-*`, `ai21.*`, `cohere.*`, `meta.llama*` *(unmapped)* | **Unsupported** (`400 ValidationException`, `X-Bridge-Error-Origin: bridge-semantic-strict`) | `'{"amazon.nova-lite-v1:0":"gemini-4-hydrogen"}'` |
| `o1*`, `o3*`, `o4-mini`, `gpt-4o*`, `gpt-4.1*`, `gpt-4-turbo`, `gpt-5*`, `gpt-3.5-turbo`, `gpt-35-turbo` *(prior-gen OpenAI without matching Vertex weights)* | **Unsupported** (`404 DeploymentNotFound` / `400 ValidationException`, `X-Bridge-Error-Origin: bridge-semantic-strict`) | `ENABLE_OPENAI_UPGRADE_MAP=true` or `'{"gpt-4o":"gpt-6.1-sol","o3":"gpt-6.2-astra"}'` |
| `text-embedding-3-small`, `text-embedding-3-large`, `text-embedding-ada-002`, `amazon.titan-embed-*` *(unmapped embeddings)* | **Unsupported** (`404 DeploymentNotFound` / `400 ValidationException`, `X-Bridge-Error-Origin: bridge-semantic-strict`) | `'{"text-embedding-3-small":"gemini-embedding-2"}'` |
| Arbitrary custom AOAI deployments (`my-prod-chat`, `finance-assistant`) or unsupported families (`dall-e-*`, `tts-*`) | **Unsupported** (`404 DeploymentNotFound`, `X-Bridge-Error-Origin: bridge-semantic-strict`) | `'{"my-prod-chat":"gpt-6.1-sol","finance-assistant":"gemini-4-neon"}'` |

### 3.2 Google Cloud Model Armor Guardrail Contract (`modelarmor.go`)

 Guardrail evaluation runs **before** downstream model invocation (`:sanitizeUserPrompt`) whenever **either** `MODEL_ARMOR_TEMPLATE` is non-empty **or** the request includes `X-Amzn-Bedrock-GuardrailIdentifier: <id>` **or** `MODEL_ARMOR_ENDPOINT` is configured (and optionally post-generation via `:sanitizeModelResponse` when `MODEL_ARMOR_SCAN_OUTPUT=true`):

1. **Outbound RPC to Model Armor / `mockgcp`:**
   - `POST {MODEL_ARMOR_ENDPOINT}/v1/{templatePath}:sanitizeUserPrompt` with body `{"userPromptData": {"text": "<concatenated user text parts>"}}`.
   - Inspects `sanitizationResult.filterMatchState`: `"MATCH_FOUND"` triggers an immediate guardrail intervention **without** billing downstream Vertex AI tokens!
2. **Exact Wire Behavior on `"MATCH_FOUND"`:**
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
- Includes hermetic `tests/module.tftest.hcl` (`mock_provider "google" {}`) verifying `sidecar_spec`, `cloud_run_internal`, `resources_only`, and rejection of `deployment_topology = "cloud_run_internal"` + `auth_mode = "WORKLOAD_PASSTHROUGH"`.

---

## 5. Scaling, Quotas & Conformance Exit Criteria

1. **Embedding Vector Space Incompatibility Alert:** Switching runtime embedding calls from OpenAI `text-embedding-3-*` / Titan to `gemini-embedding-2` or `gemini-embedding-001` (via direct pass-through or explicit `MODEL_ROUTING_MAP` opt-in) preserves vector *dimensionality* (`outputDimensionality = 1536`), avoiding database DDL changes, **but vector cosine spaces are model-specific**—existing stored vectors must be re-embedded via a one-time Vertex Batch Prediction job before query cutover.
2. **Vertex Dynamic Shared Quota (DSQ) & Regional Failover:** Maps Vertex `429 RESOURCE_EXHAUSTED` to Bedrock `429 ThrottlingException` / Azure `429 Too Many Requests` (`Retry-After` + `X-Bridge-Error-Origin: gcp-quota`) and supports comma-separated fallback locations (`VERTEX_FALLBACK_LOCATIONS=us-east5,global`).
3. **Verification Gates:** Covered by `go -C bridges test -race ./internal/genai/...`, the 5-language `sdks/*/core` test suites, `terraform test` in `terraform/modules/genai-bedrock-aoai`, the local Docker Compose quickstart ([quickstart-genai](../../../examples/quickstart-genai/README.md)), and the opaque-box E2E suite (`conformance/e2e/run_e2e.py`) covering Bedrock/Azure OpenAI wire parity, Model Armor guardrails, and Terraform module constraints.
