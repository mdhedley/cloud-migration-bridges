# Strict GenAI Model Garden Routing, Published Translation Table & Zero-Forced-Migration (`F48`) — Agent Implementation Specification

> **Document Status:** Approved & Queued (`Post-M10/M11`, Feature **`F48`**)
> **Target Repository:** `mdhedley/cloud-migration-bridges`
> **Affected Subsystems:** [`bridges/internal/genai/`](../../bridges/internal/genai), [`conformance/mockgcp/`](../../conformance/mockgcp), [`docs/specs/tier-2/01-genai-bedrock-aoai.md`](../specs/tier-2/01-genai-bedrock-aoai.md), [`manifests/genai-bedrock-aoai.manifest.json`](../../manifests/genai-bedrock-aoai.manifest.json), [`conformance/cohort/`](../../conformance/cohort), [`conformance/e2e/`](../../conformance/e2e), and [`bridges/pkg/bridgecore/observe/observe_test.go`](../../bridges/pkg/bridgecore/observe/observe_test.go#L871-L876)

---

## 1. Executive Summary & Zero-Forced-Migration Principle

`genai-bedrock-aoai` MUST enforce strict model-family fidelity matching the project-wide fail-loud semantics contract in [`docs/architecture/08-platform-drift-and-production-resilience.md`](08-platform-drift-and-production-resilience.md) (§5): **never silently migrate a caller across model families behind their back.**

### Three Design Rules (`F48`)
1. **1:1 Same-Family Translation (Zero Code Change):** Models available on Vertex AI Model Garden with the matching publisher and weights route natively to their corresponding Vertex AI Model Garden publisher endpoint — **never silently rewritten to Gemini**:
   - **Anthropic Claude (4.x & 5.x)** on AWS Bedrock (`anthropic.claude-*`) → Vertex AI Anthropic Model Garden (`locations/global/publishers/anthropic/models/{model}:rawPredict` / `:streamRawPredict`).
   - **OpenAI / Azure OpenAI** models (`gpt-6*`, `gpt-5*`, `gpt-4o*`, `gpt-4.1*`, `o1*`, `o3*`, `o4-mini`, `gpt-35-turbo`) → Vertex AI OpenAI Publisher (`v1/projects/{p}/locations/global/publishers/openai/v1/responses`), announced October 21, 2026 — translating `/chat/completions` ↔ `/v1/responses` as well as passing `/responses` straight through.
   - **Open-Weight OpenAI MaaS** on AWS Bedrock (`openai.gpt-oss-*`) → Vertex AI OpenAI-compatible MaaS (`locations/global/endpoints/openapi/chat/completions`).
2. **Exact GCP Model Pass-Through (Zero-Code-Change Opt-In Evaluation):** Both AWS Bedrock (`/model/{modelId}/converse*`, `/model/{modelId}/invoke*`) and Azure OpenAI / OpenAI (`/openai/deployments/{id}/chat/completions`, `/responses`, `/embeddings`) APIs accept **exact Vertex AI model names** directly — with **Gemini 4** (`gemini-4-hydrogen`, `gemini-4-neon`, `gemini-4-argon`, `gemini-4-carbon`) as the default Gemini tier, plus version-agnostic `gemini-*` on `global`, `gemini-embedding-*`, direct `claude-*` (4.x & 5.x) on `global`, direct `gpt-6*` on `global`, `openai/gpt-oss-*`, or full `projects/.../publishers/.../models/...` resource paths — so customers can evaluate Vertex Gemini or Model Garden offerings without rewriting SDK code.
3. **Fail Closed When Unsupported (Zero Silent Model Swaps):** Models unavailable in Vertex AI Model Garden (`amazon.nova-*`, `amazon.titan-*`, `ai21.*`, `cohere.*`, unmapped `meta.llama*`, OpenAI embeddings `text-embedding-3-*` / `text-embedding-ada-002`, `dall-e-*`, and arbitrary unmapped deployment aliases such as `my-custom-deployment`) fail closed loudly as **Unsupported** (`400 ValidationException` on Bedrock / `404 DeploymentNotFound` on AOAI, stamped with `X-Bridge-Error-Origin: bridge-semantic-strict`) unless the operator explicitly binds them in `MODEL_ROUTING_MAP`.

### Audited Legacy Bugs Closed by `F48`
Live Layer 3 cohort `C-11` (`gcp-migration-bridges-ci`) and source auditing uncovered four concrete defects in the pre-`F48` `genai` implementation:
1. **Silent `/converse` Override ([`bedrock.go`](../../bridges/internal/genai/bedrock.go#L172-L175)):** `handleBedrockConverse` checked `if route.Mode == RouteAnthropicRawPredict` and **overwrote** `targetModelPath` to `.../publishers/google/models/gemini-2.5-pro` via `:generateContent`, meaning Bedrock `/converse` never actually called Anthropic `:rawPredict` (only `/invoke` did).
2. **Wrong Location on `RawPredictRequest` ([`bedrock.go`](../../bridges/internal/genai/bedrock.go#L423-L445)):** `handleBedrockInvoke` passed `Location: h.cfg.Region` (e.g., `us-central1`) instead of `route.Location` (`"global"`), even though Vertex AI Model Garden serves Anthropic Claude (`4.x` and `5.x`) and OpenAI GPT-6 on `locations/global` (`https://aiplatform.googleapis.com`).
3. **Gemini Mock Masking `:rawPredict` ([`vertex_modelarmor.go`](../../conformance/mockgcp/internal/handlers/vertex_modelarmor.go#L76-L108)):** `mockgcp` handled `rawPredict` and `streamRawPredict` inside the same `switch` branch as `generateContent` / `streamGenerateContent`, returning Gemini `candidates` JSON instead of Anthropic Messages JSON (`type: "message"`, `content`, `stop_reason`, `usage`) and Anthropic SSE events, and had no `/publishers/openai/v1/responses` handler.
4. **Retired `gemini-2.5-*` Fallbacks ([`config.go`](../../bridges/internal/genai/config.go#L286-L325)):** Defaulting unmapped models to regional `us-central1/publishers/google/models/gemini-2.5-pro` returned HTTP `404` on GCP projects where `aiplatform.googleapis.com` was newly enabled, whereas live **Gemini 4** models (`gemini-4-hydrogen`, `gemini-4-neon`, `gemini-4-argon`, `gemini-4-carbon`) and `gemini-3.1-flash-lite` on `global` (`publishers/google/models/*`) return HTTP `200 OK`.

---

## 2. Deterministic 4-Tier Route Resolution (`ResolveRoute`)

Remove `EnvVertexForceGeminiTranslation` (`VERTEX_FORCE_GEMINI_TRANSLATION`) and `Config.ForceGeminiTranslation` completely so there is no configuration flag that silently turns Anthropic or OpenAI calls into Gemini calls. `ResolveRoute(rawModelID)` evaluates cleanly in four deterministic tiers:

| Priority | Tier | Resolution Rule | Failure Mode |
|---:|---|---|---|
| **1** | **Explicit Operator `MODEL_ROUTING_MAP`** | Exact lookup (URL-unescaped key, then raw key) in JSON env `MODEL_ROUTING_MAP`. Target may be a full `projects/.../locations/.../publishers/.../models/...[:action]`, a `publishers/...` path, or a shorthand GCP model ID (`gemini-4-hydrogen`, `gemini-4-neon`, `claude-sonnet-4-6`, `claude-sonnet-5-5`, `gpt-6-luna`, `gpt-6.1-sol`, `openai/gpt-oss-120b-maas`, `gemini-embedding-2`). | Never falls back silently if configured target fails upstream. |
| **2** | **Published 1:1 Same-Family Translation Table** | Lookup in canonical `model_catalog.go` (`ResolvePublishedCatalogRoute`): **(a)** AWS Bedrock Anthropic Claude 4.x & 5.x → Vertex Anthropic Model Garden (`global`, `anthropic_raw_predict`), **(b)** OpenAI / Azure OpenAI GPT-6 & prior-gen chat/reasoning models → Vertex OpenAI Publisher (`global`, `openai_responses`), **(c)** AWS Bedrock open-weight OpenAI MaaS → Vertex OpenAI-compat MaaS (`global`, `openai_maas`). | Unrecognized Bedrock Claude date-stamped variants only map via explicit `claude-*` `@YYYYMMDD` conversion; never rewritten to Google/Gemini. |
| **3** | **Direct Exact GCP Model Name Pass-Through** | Recognizes explicit Vertex AI model IDs passed by callers in either Bedrock or AOAI APIs: **Gemini 4** (`gemini-4-hydrogen`, `gemini-4-neon`, `gemini-4-argon`, `gemini-4-carbon`) and any `gemini-*` (version-agnostic on `global`), `gemini-embedding-*` (`global` for `gemini-embedding-2`, `cfg.Region` for `gemini-embedding-001` and older variants), direct `claude-*` (4.x & 5.x on `global`), direct `gpt-6*` (on `global`), direct `openai/gpt-oss-*` (on `global`), `publishers/.../models/...`, or `projects/.../locations/.../publishers/.../models/...`. | Preserves caller-chosen `location` when full resource path is provided; defaults short names to `global` (`gemini-embedding-001` to `cfg.Region`). |
| **4** | **Fail Closed: Unsupported** | Any model not matched in Tiers 1–3 (`amazon.nova-*`, `amazon.titan-*`, `ai21.*`, `cohere.*`, unmapped `meta.llama*`, `text-embedding-3-*`, `text-embedding-ada-002`, `dall-e-*`, arbitrary unmapped deployments like `my-custom-deployment`) returns `UnsupportedModelError`. | **Bedrock:** HTTP `400 ValidationException`. **AOAI:** HTTP `404 DeploymentNotFound`. Both stamp `X-Bridge-Error-Origin: bridge-semantic-strict`, increment `gcp_bridge_semantic_rejections_total`, and include the docs link + `MODEL_ROUTING_MAP` remediation hint. |

---

## 3. Authoritative Published Model Translation Table (`model_catalog.go`)

This table is owned by `bridges/internal/genai/model_catalog.go` and mirrored verbatim into [`docs/specs/tier-2/01-genai-bedrock-aoai.md`](../specs/tier-2/01-genai-bedrock-aoai.md) (§3.1) and [`manifests/genai-bedrock-aoai.manifest.json`](../../manifests/genai-bedrock-aoai.manifest.json).

### 3.1a Tier 2 — AWS Bedrock Anthropic Claude (4.x & 5.x) → Vertex AI Anthropic Model Garden

Cross-region AWS Bedrock inference prefixes (`us.`, `eu.`, `apac.`, `global.`) and trailing throughput profile tags (`:0`) are stripped deterministically before lookup. All entries target `locations/global` (`anthropic_raw_predict`).

| Source Platform & Model ID Pattern | Canonical Target Vertex AI Model ID | Vertex AI Location | Mode |
|---|---|---|---|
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

*(Note on `MockGCP` unit/E2E mode: when `MOCKGCP_ENDPOINT` is configured locally, `anthropic_raw_predict` still uses `Mode == RouteAnthropicRawPredict` and hits `MockGCP`'s `/publishers/anthropic/models/...:rawPredict` / `:streamRawPredict` Anthropic Messages handlers — never diverting to Gemini.)*

### 3.1b Tier 2 — OpenAI / Azure OpenAI & Bedrock OpenAI MaaS → Vertex AI OpenAI Publisher

OpenAI's frontier models on Vertex AI Model Garden (launched October 21, 2026) execute natively via the Vertex AI OpenAI Responses API at `POST https://aiplatform.googleapis.com/v1/projects/{project}/locations/global/publishers/openai/v1/responses` (`openai_responses`). Because Vertex AI does **not** expose `publishers/openai/v1/chat/completions` (HTTP `404`), the bridge transparently translates `/chat/completions` ↔ `/v1/responses` and passes `/responses` straight through. Open-weight Bedrock `openai.gpt-oss-*` models route via `endpoints/openapi/chat/completions` (`openai_maas`).

| Source Platform & Model ID / Deployment | Canonical Target Vertex AI Model ID | Vertex AI Endpoint / Location | Mode |
|---|---|---|---|
| `gpt-6.2-astra`, `gpt-6.2-sol`, `gpt-6.1-sol`, `gpt-6.1-terra`, `gpt-6-astra`, `gpt-6-luna` | Preserved verbatim (`gpt-6*`) | `publishers/openai/v1/responses` (`global`) | `openai_responses` |
| `o1`, `o1-pro`, `o3`, `o3-pro`, `gpt-5-pro`, `gpt-5.2-pro`, `gpt-5-codex` *(prior-gen frontier reasoning / Codex)* | `gpt-6.2-astra` | `publishers/openai/v1/responses` (`global`) | `openai_responses` |
| `gpt-4o`, `gpt-4.1`, `gpt-4-turbo`, `gpt-5`, `gpt-5.1`, `gpt-5.2`, `o3-mini`, `o4-mini` *(prior-gen flagship & general coding)* | `gpt-6.1-sol` | `publishers/openai/v1/responses` (`global`) | `openai_responses` |
| `gpt-4o-mini`, `gpt-4.1-mini`, `gpt-4.1-nano`, `gpt-5-mini`, `gpt-5-nano`, `gpt-35-turbo`, `gpt-3.5-turbo` *(fast mini/nano)* | `gpt-6-luna` | `publishers/openai/v1/responses` (`global`) | `openai_responses` |
| `(?:us.\|eu.\|apac.\|global.)?openai.gpt-oss-120b(?:-1)?(?::0)?` | `openai/gpt-oss-120b-maas` | `endpoints/openapi/chat/completions` (`global`) | `openai_maas` |
| `(?:us.\|eu.\|apac.\|global.)?openai.gpt-oss-20b(?:-1)?(?::0)?` | `openai/gpt-oss-20b-maas` | `endpoints/openapi/chat/completions` (`global`) | `openai_maas` |

### 3.2 Tier 3 — Direct Exact GCP Model Name Pass-Through (Bedrock + AOAI APIs)

Callers using AWS Bedrock SDKs, Azure OpenAI SDKs, or OpenAI SDKs can pass exact Vertex AI model names to evaluate or adopt GCP models without changing client libraries:

| Caller Input Format | Resolved Vertex AI Resource & Location | Mode |
|---|---|---|
| **Gemini 4 (Default Gemini Tier):** `gemini-4-hydrogen` *(fast daily driver)*, `gemini-4-neon` *(balanced high-performance)*, `gemini-4-argon` *(fast efficient reasoning)*, `gemini-4-carbon` *(deep frontier reasoning)* — plus any `gemini-*` *(version-agnostic: `gemini-3.8-flash`, `gemini-3.1-flash-lite`, `gemini-3.1-pro-preview`, future `gemini-5*`)* | `projects/{p}/locations/global/publishers/google/models/{model}` | `gemini_generate` |
| `gemini-embedding-2` | `projects/{p}/locations/global/publishers/google/models/gemini-embedding-2` | `vertex_embed` |
| `gemini-embedding-*` *(e.g., `gemini-embedding-001`)* | `projects/{p}/locations/{region}/publishers/google/models/{model}` | `vertex_embed` |
| Direct `claude-*` *(4.x & 5.x — e.g., `claude-sonnet-4-6`, `claude-sonnet-5-5`, `claude-opus-5-5`, `claude-haiku-5-5`)* | `projects/{p}/locations/global/publishers/anthropic/models/{model}` | `anthropic_raw_predict` |
| Direct `gpt-6*` *(and `gpt-7*` via explicit publisher path)* | `projects/{p}/locations/global/publishers/openai/v1/responses` (`model` preserved) | `openai_responses` |
| `openai/gpt-oss-*` *(e.g., `openai/gpt-oss-120b-maas`, `openai/gpt-oss-20b-maas`)* | `projects/{p}/locations/global/endpoints/openapi/chat/completions` (`model` preserved) | `openai_maas` |
| `publishers/{pub}/models/{id}` or `projects/{p}/locations/{loc}/publishers/{pub}/models/{id}` | Preserved verbatim (`global` or explicit `{loc}`) | Inferred from `{pub}` (`anthropic` → `anthropic_raw_predict`, `openai` + `*-maas` → `openai_maas`, `openai` → `openai_responses`, `gemini-embedding-*` → `vertex_embed`, `google` → `gemini_generate`) |

*(Note on Gemini 4 Inference Parameters: Gemini 4 uses dynamic thinking budgets and ignores legacy `temperature` / `top_p` / `top_k` sampling fields; callers and tests should allow sufficient `max_tokens` / `max_output_tokens`, e.g., `>= 256`, to avoid truncating visible output after thinking tokens.)*

### 3.3 Tier 4 — Unsupported Unmapped Models & Explicit `MODEL_ROUTING_MAP` Opt-In

Any Bedrock or Azure OpenAI model unavailable in Vertex AI Model Garden — or any arbitrary custom AOAI deployment alias — fails closed unless explicitly mapped by the operator in `MODEL_ROUTING_MAP`:

| Unmapped Pattern | Default Decision | Explicit Opt-In Example (`MODEL_ROUTING_MAP`) |
|---|---|---|
| `amazon.nova-*`, `amazon.titan-*`, `ai21.*`, `cohere.*`, `meta.llama*` *(unmapped)* | **Unsupported** (`400 ValidationException`, `bridge-semantic-strict`) | `'{"amazon.nova-lite-v1:0":"gemini-4-hydrogen"}'` |
| `text-embedding-3-small`, `text-embedding-3-large`, `text-embedding-ada-002`, `amazon.titan-embed-*` *(unmapped embeddings)* | **Unsupported** (`404 DeploymentNotFound` / `400 ValidationException`, `bridge-semantic-strict`) | `'{"text-embedding-3-small":"gemini-embedding-2"}'` |
| Arbitrary custom AOAI deployments (`my-prod-chat`, `finance-assistant`) or unsupported families (`dall-e-*`, `tts-*`) | **Unsupported** (`404 DeploymentNotFound`, `bridge-semantic-strict`) | `'{"my-prod-chat":"gpt-6.1-sol","finance-assistant":"gemini-4-neon"}'` |

---

## 4. Go Bridge Wire & Backend Implementation Plan (`bridges/internal/genai/`)

### 4.1 `bridges/internal/genai/model_catalog.go` (New Single Source of Truth)
- Define structured `CatalogEntry` rows (`Pattern`, `GCPModel`, `Publisher`, `Location`, `Mode`) covering all §3.1a Anthropic 4.x/5.x entries, §3.1b OpenAI GPT-6 + prior-gen same-family entries, and §3.1b Bedrock OpenAI MaaS entries, powering `ResolvePublishedCatalogRoute` and exported `PublishedCatalogEntries() []CatalogEntry` so docs-sync tests verify 1:1 parity against [`docs/specs/tier-2/01-genai-bedrock-aoai.md`](../specs/tier-2/01-genai-bedrock-aoai.md).
- Keep all Bedrock prefix stripping (`us.`, `eu.`, `apac.`, `global.`), `-v1`/`-v2`/`:0` suffix normalization, and `@YYYYMMDD` date conversion inside pure, side-effect-free helpers.

### 4.2 `bridges/internal/genai/config.go`
- Add `Location string` to `RouteTarget` (`"global"` for Gemini/Claude/OpenAI/MaaS short IDs and `gemini-embedding-2`; `c.Region` for `gemini-embedding-001` and older regional embeddings; parsed `{loc}` for full resource paths).
- Add `RouteOpenAIResponses RouteMode = "openai_responses"` and `RouteOpenAIMaaS RouteMode = "openai_maas"`.
- Remove `EnvVertexForceGeminiTranslation` and `Config.ForceGeminiTranslation`, and remove `gemini-2.5-pro` / `gemini-2.5-flash` defaults and wildcard `default:` fallback in `ResolveRoute`.
- Implement the 4-tier resolution order from §2, returning a structured `*errmap.DomainError` (`Origin: errmap.OriginBridgeSemanticStrict`, `Kind: errmap.KindInvalidArgument` or `KindNotFound`, actionable message naming `MODEL_ROUTING_MAP` and [`docs/specs/tier-2/01-genai-bedrock-aoai.md`](../specs/tier-2/01-genai-bedrock-aoai.md)) when no tier matches.
- Support shorthand targets inside `MODEL_ROUTING_MAP` (`"gemini-4-hydrogen"`, `"gemini-4-neon"`, `"claude-sonnet-4-6"`, `"claude-sonnet-5-5"`, `"gpt-6-luna"`, `"gpt-6.1-sol"`, `"openai/gpt-oss-120b-maas"`, `"gemini-embedding-2"`) in addition to full `projects/.../models/...` paths.

### 4.3 `bridges/internal/genai/bedrock.go`
- Delete the silent override in `handleBedrockConverse` (`lines 172–175`).
- Route `RouteAnthropicRawPredict` in `handleBedrockConverse` to real Vertex Anthropic `:rawPredict` (non-streaming) and `:streamRawPredict` (streaming):
  - Translate Bedrock `Converse` request (`system`, `messages` incl. `text` / `toolUse` / `toolResult`, `inferenceConfig` `maxTokens`/`temperature`/`topP`/`stopSequences`, `toolConfig` → `tools`/`tool_choice`) into Anthropic Messages JSON (`anthropic_version: "vertex-2023-10-16"`, `max_tokens` defaulting to `4096` if omitted).
  - Translate non-streaming Anthropic Messages response (`content[]`, `stop_reason` → Bedrock `stopReason`, `usage.{input_tokens,output_tokens}`) back to Bedrock `Converse` JSON.
  - Parse streaming Anthropic SSE (`message_start`, `content_block_start`, `content_block_delta`, `content_block_stop`, `message_delta`, `message_stop`) and emit exact AWS Bedrock `ConverseStream` binary CRC32 EventStream frames (`messageStart`, `contentBlockStart`, `contentBlockDelta`, `contentBlockStop`, `messageStop`, `metadata`).
- Route `RouteOpenAIResponses` (e.g., operator mapping or direct `gpt-6*` via Bedrock SDK) and `RouteOpenAIMaaS` (`openai.gpt-oss-*`) in `handleBedrockConverse` / `handleBedrockInvoke` to `Backend.OpenAIResponses` or `Backend.OpenAIMaaSChatCompletions` and translate response/SSE chunks back to Bedrock `Converse` / EventStream frames.
- Fix `handleBedrockInvoke` (`RawPredictRequest.Location`) to pass `route.Location` (`"global"`) instead of `h.cfg.Region`.
- Return a clean validation error if a caller invokes an embedding route on `/converse` or sends incompatible wire bodies across unrelated routes.

### 4.4 `bridges/internal/genai/aoai.go`
- **In `handleAOAIResponses` (`/openai/v1/responses`, `/v1/responses`):**
  - `RouteOpenAIResponses` → pass OpenAI Responses JSON directly to `Backend.OpenAIResponses` / `StreamOpenAIResponses` (rewriting `model` to `route.ModelName`, defaulting `"store": false` if omitted so Vertex AI ZDR / stateless execution succeeds cleanly, and forwarding Responses SSE events natively when `"stream": true`).
  - `RouteGeminiGenerate` → existing Responses ↔ Vertex `:generateContent` / `:streamGenerateContent` (passing `Location: route.Location`, e.g., `"global"` for Gemini 4).
  - `RouteAnthropicRawPredict` → translate Responses payload ↔ Vertex Anthropic `:rawPredict` / `:streamRawPredict`.
- **In `handleAOAIChatCompletions` (`/openai/deployments/{id}/chat/completions`, `/v1/chat/completions`):**
  - **`RouteOpenAIResponses`** *(required because Vertex AI exposes `/publishers/openai/v1/responses`, not `/chat/completions`)* → translate OpenAI Chat Completions request (`system`/`developer` messages → `instructions`; `user`/`assistant`/`tool` messages & `tool_calls` → Responses `input` items; `tools`/`tool_choice`; `max_tokens`/`max_completion_tokens` → `max_output_tokens`; `response_format` → `text.format`; `"store": false`; `stream`) into Vertex `OpenAIResponsesRequest`, and translate Responses JSON (`output[]`, `usage`) or Responses SSE (`response.output_text.delta`, `response.output_item.added`, `response.function_call_arguments.delta`, `response.completed`) back into standard OpenAI `chat.completion` / `chat.completion.chunk` SSE frames.
  - `RouteGeminiGenerate` → existing Vertex `:generateContent` / `:streamGenerateContent` (passing `Location: route.Location`, e.g., `"global"`).
  - `RouteOpenAIMaaS` → pass OpenAI JSON payload (`model` rewritten to `route.ModelName`) directly to `Backend.OpenAIMaaSChatCompletions` / `StreamOpenAIMaaSChatCompletions`.
  - `RouteAnthropicRawPredict` → translate OpenAI Chat Completions payload ↔ Vertex Anthropic `:rawPredict` / `:streamRawPredict` (`anthropic_version: "vertex-2023-10-16"`).
- **In `handleAOAIEmbeddings`:** Propagate `route.Location` cleanly (`"global"` for `gemini-embedding-2`; `cfg.Region` for `gemini-embedding-001`) and return a clean validation error if given a non-embedding route (`RouteOpenAIResponses`, `RouteAnthropicRawPredict`, `RouteOpenAIMaaS`).

### 4.5 `bridges/internal/genai/backend.go`, `backend_vertex.go`, and `backend_memory.go`
- Add `OpenAIResponses(ctx, OpenAIResponsesRequest) (*RawPredictResponse, error)` and `StreamOpenAIResponses(ctx, OpenAIResponsesRequest, emit func([]byte) error) error` to the `Backend` interface, implemented in both `VertexBackend` (`POST {baseURL}/v1/projects/{project}/locations/{loc}/publishers/openai/v1/responses`, default `loc = "global"`) and `MemoryBackend`.
- Add `OpenAIMaaSChatCompletions(ctx, OpenAIMaaSRequest) (*RawPredictResponse, error)` and `StreamOpenAIMaaSChatCompletions(ctx, OpenAIMaaSRequest, emit func([]byte) error) error` targeting `POST {baseURL}/v1beta1/projects/{project}/locations/{loc}/endpoints/openapi/chat/completions` (default `loc = "global"`).
- Update `backend_vertex.go` SSE streaming in `StreamRawPredict`, `StreamOpenAIResponses`, and `StreamOpenAIMaaSChatCompletions` to forward complete SSE event payloads (`event:` + `data:`) cleanly without dropping multi-line events.
- Verify `VertexBackend.locationCandidates(req.Location)`: when `req.Location == "global"`, `"global"` MUST be tried first (`https://aiplatform.googleapis.com`) without forcing a regional fallback loop onto retired regional models.

---

## 5. `mockgcp` Wire Fidelity (`conformance/mockgcp/internal/handlers/vertex_modelarmor.go`)

`mockgcp` MUST model all three Model Garden publisher protocols faithfully instead of falling back to Gemini `candidates` JSON:
- **Anthropic `:rawPredict` & `:streamRawPredict`:** Split out of the `generateContent` case when `strings.Contains(r.URL.Path, "/publishers/anthropic/")`:
  - `:rawPredict` parses Anthropic Messages input (`system`, `messages`, `max_tokens`) and returns authentic Anthropic Messages JSON: `{"id": "msg_mockgcp_1", "type": "message", "role": "assistant", "model": "...", "content": [{"type": "text", "text": "..."}], "stop_reason": "end_turn", "usage": {"input_tokens": 12, "output_tokens": 6}}` (plus `tool_use` echo when requested in tests).
  - `:streamRawPredict` returns authentic Anthropic SSE (`event: message_start`, `event: content_block_start`, `event: content_block_delta`, `event: content_block_stop`, `event: message_delta`, `event: message_stop`).
- **OpenAI Publisher (`/publishers/openai/v1/responses`):** Handle `strings.HasSuffix(r.URL.Path, "/publishers/openai/v1/responses")`:
  - Non-streaming returns authentic OpenAI Responses JSON (`{"id": "resp_mockgcp_1", "object": "response", "status": "completed", "model": "...", "output": [{"type": "message", "id": "msg_mockgcp_oai_1", "role": "assistant", "status": "completed", "content": [{"type": "output_text", "text": "..."}]}], "usage": {"input_tokens": 12, "output_tokens": 8, "total_tokens": 20}}`, plus `function_call` item echo when requested).
  - Streaming (`"stream": true`) returns authentic OpenAI Responses SSE (`event: response.created`, `event: response.output_text.delta`, `event: response.completed`).
- **OpenAI-Compat MaaS (`/endpoints/openapi/chat/completions`):** Honor `"stream": true` by emitting `text/event-stream` OpenAI delta chunks terminated by `data: [DONE]\n\n`.

---

## 6. Documentation, Portal & Drift-Sync Contract

1. Update [`docs/specs/tier-2/01-genai-bedrock-aoai.md`](../specs/tier-2/01-genai-bedrock-aoai.md) (§2 endpoint table & §3.1 `MODEL_ROUTING_MAP` & Published Translation Table) to publish §3's full translation tables verbatim (Anthropic 4.x/5.x, OpenAI `publishers/openai/v1/responses`, Bedrock OpenAI MaaS), document direct GCP model pass-through (with Gemini 4 as the default Gemini tier), document fail-closed `Unsupported` errors, and remove `VERTEX_FORCE_GEMINI_TRANSLATION`.
2. Update [`manifests/genai-bedrock-aoai.manifest.json`](../../manifests/genai-bedrock-aoai.manifest.json) and its identical mirror [`tools/bridge-compass/internal/manifests/embedded/genai-bedrock-aoai.manifest.json`](../../tools/bridge-compass/internal/manifests/embedded/genai-bedrock-aoai.manifest.json), then run `PYTHONDONTWRITEBYTECODE=1 python3 scripts/generate_portal.py` and verify `--check`.
3. Add a unit test (`TestPublishedModelCatalogDocSync`) in [`bridges/internal/genai/genai_test.go`](../../bridges/internal/genai/genai_test.go) that asserts every canonical entry in `PublishedCatalogEntries()` appears in [`docs/specs/tier-2/01-genai-bedrock-aoai.md`](../specs/tier-2/01-genai-bedrock-aoai.md) so the published translation table can never drift silently from `model_catalog.go`.

---

## 7. Verification, Live Layer 3 (`C-11`) & Bundled `observe_test.go:874` Flake Fix

### 7.1 Unit & Wire Tests (`bridges/internal/genai/genai_test.go`)
- Verify all published Claude 4.x & 5.x, OpenAI GPT-6 + prior-gen `gpt-4o` / `gpt-4o-mini` / `gpt-4.1` / `o3`, Bedrock OpenAI MaaS, direct Gemini 4 (`gemini-4-hydrogen`, `gemini-4-neon`, `gemini-4-argon`, `gemini-4-carbon`), `gemini-embedding-2` / `gemini-embedding-001`, full resource-path, and `MODEL_ROUTING_MAP` routing cases.
- Verify both OpenAI `/chat/completions` ↔ `/publishers/openai/v1/responses` translation and `/responses` direct pass-through (streaming + non-streaming + function/tool calling).
- Assert **zero forced migration**: unmapped `amazon.nova-pro-v1:0`, `amazon.titan-text-express-v1`, `text-embedding-3-small`, and unmapped custom alias `my-custom-deployment` MUST fail closed with `X-Bridge-Error-Origin: bridge-semantic-strict` and increment `gcp_bridge_semantic_rejections_total`.
- Verify Bedrock `/converse`, `/converse-stream`, `/invoke`, and `/invoke-with-response-stream` with Anthropic Claude IDs send real Anthropic Messages requests to `:rawPredict`/`:streamRawPredict` (`Location: "global"`) and translate tool calls, usage, stop reasons, and EventStream frames cleanly.
- Verify Model Armor pre-prompt sanitization runs uniformly before Anthropic `:rawPredict`, OpenAI `/v1/responses`, OpenAI MaaS, and Gemini `:generateContent`.
- Run `TestPublishedModelCatalogDocSync`.

### 7.2 Layer 2 Opaque-Box E2E Updates (`conformance/e2e/suites/`)
- Update [`wave4_ga_tier2.py`](../../conformance/e2e/suites/wave4_ga_tier2.py) and [`tier3_pairwise.py`](../../conformance/e2e/suites/tier3_pairwise.py):
  - Exercise AOAI `gpt-4o` `/chat/completions` and `gpt-6-luna` `/responses` hitting `mockgcp` `/publishers/openai/v1/responses`;
  - Exercise direct exact GCP pass-through using Gemini 4 (`POST /openai/deployments/gemini-4-hydrogen/chat/completions`) hitting `mockgcp` `:generateContent`;
  - Exercise Bedrock `anthropic.claude-sonnet-4-6` & `anthropic.claude-sonnet-5-5` `/converse` & `/converse-stream` hitting `mockgcp` `:rawPredict`/`:streamRawPredict` returning Anthropic-framed output;
  - Assert that unmapped `amazon.nova-pro-v1:0` and unmapped custom `my-unmapped-deployment` (plus unmapped `text-embedding-3-small`) fail closed with `X-Bridge-Error-Origin: bridge-semantic-strict` (`MODEL_ROUTING_MAP` opt-in tested in dedicated positive override check).

### 7.3 Live Layer 3 `C-11` (`conformance/cohort/`)
- **One-Time Project Prerequisites in `gcp-migration-bridges-ci`:**
  1. **Enable Anthropic publisher model(s) in Vertex AI Model Garden:** Click **Enable** once on `claude-sonnet-4-6` (and accept Anthropic + Google Cloud Marketplace terms) via `https://console.cloud.google.com/vertex-ai/publishers/anthropic/model-garden/claude-sonnet-4-6?project=gcp-migration-bridges-ci`.
  2. **Enable OpenAI publisher model(s) in Vertex AI Model Garden:** Open Model Garden (`https://console.cloud.google.com/vertex-ai/model-garden?project=gcp-migration-bridges-ci`), search **OpenAI** (`gpt-6-luna` / `gpt-6.1-sol`), click **Enable** / **Request Access**, and accept OpenAI + Google Cloud Marketplace terms.
- Remove `VERTEX_FORCE_GEMINI_TRANSLATION=true` from [`conformance/cohort/terraform/main.tf`](../../conformance/cohort/terraform/main.tf#L386-L390) and update [`cohort.tftest.hcl`](../../conformance/cohort/terraform/tests/cohort.tftest.hcl#L115-L117).
- Update [`conformance/cohort/runner/adapters/c11.py`](../../conformance/cohort/runner/adapters/c11.py) to verify all four live contracts on `gcp-migration-bridges-ci`:
  1. **Anthropic same-family on Bedrock:** `POST /model/us.anthropic.claude-sonnet-4-6/converse` → HTTP `200` against real Vertex AI Anthropic Model Garden (`:rawPredict` on `global`);
  2. **OpenAI same-family on AOAI (`/chat/completions` translation + native `/responses`):** `POST /openai/deployments/gpt-4o-mini/chat/completions?api-version=2024-10-21` (maps to `gpt-6-luna` via `publishers/openai/v1/responses`) and `POST /openai/v1/responses` (`model: "gpt-6-luna"`) → HTTP `200` against real Vertex AI OpenAI Model Garden (`global`);
  3. **Explicit Gemini 4 pass-through on AOAI SDK:** `POST /openai/deployments/gemini-4-hydrogen/chat/completions?api-version=2024-10-21` (`max_tokens: 256` to allow Gemini 4 thinking tokens) → HTTP `200` against live `global/publishers/google/models/gemini-4-hydrogen` (zero SDK rewrite);
  4. **Fail-closed unsupported checks:** `POST /model/amazon.nova-pro-v1:0/converse` → HTTP `400` and `POST /openai/deployments/my-unmapped-deployment/chat/completions?api-version=2024-10-21` → HTTP `404`, both asserting `X-Bridge-Error-Origin: bridge-semantic-strict`.

### 7.4 Bundled 1-Line `observe_test.go:874` Flake Fix
Fix [`bridges/pkg/bridgecore/observe/observe_test.go`](../../bridges/pkg/bridgecore/observe/observe_test.go#L871-L876) so redaction assertions check `querySummary.SQLSkeleton` (or blank out `querySummary.Timestamp` before scanning `queryOut`) instead of matching `"500"` against the live nanosecond wall-clock timestamp.
