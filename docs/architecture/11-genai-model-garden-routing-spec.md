# Strict GenAI Model Garden Routing, Published Translation Table & Zero-Forced-Migration (`F48`) — Agent Implementation Specification

> **Document Status:** Approved & Queued (`Post-M10/M11`, Feature **`F48`**)
> **Target Repository:** `mdhedley/cloud-migration-bridges`
> **Affected Subsystems:** [`bridges/internal/genai/`](../../bridges/internal/genai), [`conformance/mockgcp/`](../../conformance/mockgcp), [`docs/specs/tier-2/01-genai-bedrock-aoai.md`](../specs/tier-2/01-genai-bedrock-aoai.md), [`manifests/genai-bedrock-aoai.manifest.json`](../../manifests/genai-bedrock-aoai.manifest.json), [`conformance/cohort/`](../../conformance/cohort), [`conformance/e2e/`](../../conformance/e2e), and [`bridges/pkg/bridgecore/observe/observe_test.go`](../../bridges/pkg/bridgecore/observe/observe_test.go#L871-L876)

---

## 1. Executive Summary & Zero-Forced-Migration Principle

`genai-bedrock-aoai` MUST enforce strict model-family fidelity matching the project-wide fail-loud semantics contract in [`docs/architecture/08-platform-drift-and-production-resilience.md`](08-platform-drift-and-production-resilience.md) (§5): **never silently migrate a caller across model families behind their back.**

### Three Design Rules (`F48`)
1. **1:1 Same-Family Translation (Zero Code Change):** Models that exist on Vertex AI Model Garden with the same publisher and weights — specifically **Anthropic Claude** on AWS Bedrock (`anthropic.claude-*`) and **open-weight OpenAI MaaS** models on Bedrock (`openai.gpt-oss-*`) — route natively to their matching Vertex AI Model Garden publisher/MaaS endpoints (**Anthropic → Vertex Anthropic**, never Gemini).
2. **Exact GCP Model Pass-Through (Zero-Code-Change Opt-In Evaluation):** Both AWS Bedrock (`/model/{modelId}/converse*`, `/model/{modelId}/invoke*`) and Azure OpenAI / OpenAI (`/openai/deployments/{id}/chat/completions`, `/responses`, `/embeddings`) APIs accept **exact Vertex AI model names** directly (`gemini-*` version-agnostic on `global`, `gemini-embedding-*` regional, direct `claude-*` on `global`, `openai/gpt-oss-*`, or full `projects/.../publishers/.../models/...` resource paths) so customers can test Vertex Gemini or Model Garden models without rewriting SDK code.
3. **Fail Closed When Unsupported (Zero Silent Model Swaps):** Bedrock and Azure OpenAI models that do **not** exist in Vertex AI Model Garden (`amazon.nova-*`, `amazon.titan-*`, `ai21.*`, unmapped `gpt-4o`, `gpt-4.1`, `o1`, `o3`, `text-embedding-3-*`) are rejected loudly as **Unsupported** (`400 ValidationException` on Bedrock / `404 DeploymentNotFound` on AOAI, stamped with `X-Bridge-Error-Origin: bridge-semantic-strict`) unless the operator explicitly binds them in `MODEL_ROUTING_MAP`.

### Audited Legacy Bugs Closed by `F48`
Live Layer 3 cohort `C-11` (`gcp-migration-bridges-ci`) and source auditing uncovered four concrete defects in the pre-`F48` `genai` implementation:
1. **Silent `/converse` Override ([`bedrock.go`](../../bridges/internal/genai/bedrock.go#L172-L175)):** `handleBedrockConverse` checked `if route.Mode == RouteAnthropicRawPredict` and **overwrote** `targetModelPath` to `.../publishers/google/models/gemini-2.5-pro` via `:generateContent`, meaning Bedrock `/converse` never actually called Anthropic `:rawPredict` (only `/invoke` did).
2. **Wrong Location on `RawPredictRequest` ([`bedrock.go`](../../bridges/internal/genai/bedrock.go#L423-L445)):** `handleBedrockInvoke` passed `Location: h.cfg.Region` (e.g., `us-central1`) instead of `route.Location` (`"global"`), even though Vertex AI Model Garden serves Claude 4.x (`claude-sonnet-4-6`, `claude-opus-4-6`, `claude-sonnet-4-5@20250929`, `claude-haiku-4-5@20251001`) on `locations/global` (`https://aiplatform.googleapis.com`).
3. **Gemini Mock Masking `:rawPredict` ([`vertex_modelarmor.go`](../../conformance/mockgcp/internal/handlers/vertex_modelarmor.go#L76-L108)):** `mockgcp` handled `rawPredict` and `streamRawPredict` inside the same `switch` branch as `generateContent` / `streamGenerateContent`, returning Gemini `candidates` JSON instead of Anthropic Messages JSON (`type: "message"`, `content`, `stop_reason`, `usage`) and Anthropic SSE events.
4. **Retired `gemini-2.5-*` Fallbacks ([`config.go`](../../bridges/internal/genai/config.go#L286-L325)):** Defaulting unmapped models to regional `us-central1/publishers/google/models/gemini-2.5-pro` returned HTTP `404` on GCP projects where `aiplatform.googleapis.com` was newly enabled (`gemini-3.1-pro-preview`, `gemini-3-flash-preview`, and `gemini-3.1-flash-lite` on `global` return HTTP `200 OK`).

---

## 2. Deterministic 4-Tier Route Resolution (`ResolveRoute`)

Remove `EnvVertexForceGeminiTranslation` (`VERTEX_FORCE_GEMINI_TRANSLATION`) and `Config.ForceGeminiTranslation` completely so there is no configuration flag that silently turns Anthropic calls into Gemini calls. `ResolveRoute(rawModelID)` evaluates cleanly in four deterministic tiers:

| Priority | Tier | Resolution Rule | Failure Mode |
|---:|---|---|---|
| **1** | **Explicit Operator `MODEL_ROUTING_MAP`** | Exact lookup (URL-unescaped key, then raw key) in JSON env `MODEL_ROUTING_MAP`. Target may be a full `projects/.../locations/.../publishers/.../models/...[:action]`, a `publishers/...` path, or a shorthand GCP model ID (`gemini-3.1-flash-lite`, `claude-sonnet-4-6`, `openai/gpt-oss-120b-maas`). | Never falls back silently if configured target fails upstream. |
| **2** | **Published 1:1 Same-Family Translation Table** | Lookup in canonical `model_catalog.go` (`ResolvePublishedCatalogRoute`): maps Bedrock Anthropic Claude IDs → Vertex Anthropic Model Garden (`global`) and Bedrock OpenAI open-weight MaaS IDs → Vertex OpenAI-compat MaaS (`global`). | Unrecognized Bedrock Claude date-stamped variants only map via explicit `claude-*` `@YYYYMMDD` conversion; never rewritten to Google/Gemini. |
| **3** | **Direct Exact GCP Model Name Pass-Through** | Recognizes explicit Vertex AI model IDs passed by callers in either Bedrock or AOAI APIs: any `gemini-*` (version-agnostic on `global`, except `gemini-embedding-*` regional), direct `claude-*` (on `global`), direct `openai/gpt-oss-*` (on `global`), `publishers/.../models/...`, or `projects/.../locations/.../publishers/.../models/...`. | Preserves caller-chosen `location` when full resource path is provided; defaults Gemini/Claude/MaaS short names to `global` (`gemini-embedding-*` to `cfg.Region`). |
| **4** | **Fail Closed: Unsupported** | Any model not matched in Tiers 1–3 (`amazon.nova-*`, `amazon.titan-*`, `ai21.*`, unmapped `gpt-4o`, `gpt-4.1`, `o1`, `o3`, `text-embedding-3-*`, unknown IDs) returns `UnsupportedModelError`. | **Bedrock:** HTTP `400 ValidationException`. **AOAI:** HTTP `404 DeploymentNotFound`. Both stamp `X-Bridge-Error-Origin: bridge-semantic-strict`, increment `gcp_bridge_semantic_rejections_total`, and include the docs link + `MODEL_ROUTING_MAP` remediation hint. |

---

## 3. Authoritative Published Model Translation Table (`model_catalog.go`)

This table is owned by `bridges/internal/genai/model_catalog.go` and mirrored verbatim into [`docs/specs/tier-2/01-genai-bedrock-aoai.md`](../specs/tier-2/01-genai-bedrock-aoai.md) (§3.1) and [`manifests/genai-bedrock-aoai.manifest.json`](../../manifests/genai-bedrock-aoai.manifest.json).

### 3.1 Tier 2 — 1:1 Same-Family Translations (Zero Code Change Required)

Cross-region AWS Bedrock inference prefixes (`us.`, `eu.`, `apac.`, `global.`) and trailing throughput profile tags (`:0`) are stripped deterministically before lookup.

| Source Platform & Model ID Pattern | Canonical Target Vertex AI Model ID | Vertex AI Location | Mode |
|---|---|---|---|
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-opus-4-6(?:-v1)?(?::0)?` | `claude-opus-4-6` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-sonnet-4-6(?:-v1)?(?::0)?` | `claude-sonnet-4-6` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-opus-4-5-20251101(?:-v1)?(?::0)?` | `claude-opus-4-5@20251101` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-sonnet-4-5-20250929(?:-v1)?(?::0)?` | `claude-sonnet-4-5@20250929` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-haiku-4-5-20251001(?:-v1)?(?::0)?` | `claude-haiku-4-5@20251001` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-opus-4-1-20250805(?:-v1)?(?::0)?` | `claude-opus-4-1@20250805` | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-opus-4(?:-20250514)?(?:-v1)?(?::0)?` | `claude-opus-4-6` *(alias for unpinned Claude Opus 4 family)* or `claude-opus-4@20250514` *(when date-pinned)* | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-sonnet-4(?:-20250514)?(?:-v1)?(?::0)?` | `claude-sonnet-4-6` *(alias for unpinned Claude Sonnet 4 family)* or `claude-sonnet-4@20250514` *(when date-pinned)* | `global` | `anthropic_raw_predict` |
| `(?:us.\|eu.\|apac.\|global.)?anthropic.claude-<family>-<YYYYMMDD>(?:-v[12])?(?::0)?` | `claude-<family>@<YYYYMMDD>` | `global` | `anthropic_raw_predict` |
| `openai.gpt-oss-120b-1:0` *(and regional inference prefix variants)* | `openai/gpt-oss-120b-maas` | `global` | `openai_maas` |
| `openai.gpt-oss-20b-1:0` *(and regional inference prefix variants)* | `openai/gpt-oss-20b-maas` | `global` | `openai_maas` |

*(Note on `MockGCP` unit/E2E mode: when `MOCKGCP_ENDPOINT` is configured locally, `anthropic_raw_predict` still uses `Mode == RouteAnthropicRawPredict` and hits `MockGCP`'s `/publishers/anthropic/models/...:rawPredict` / `:streamRawPredict` Anthropic Messages handlers — never diverting to Gemini.)*

### 3.2 Tier 3 — Direct Exact GCP Model Name Pass-Through (Bedrock + AOAI APIs)

Callers using AWS Bedrock SDKs, Azure OpenAI SDKs, or OpenAI SDKs can pass exact Vertex AI model names to evaluate or adopt GCP models without changing client libraries:

| Caller Input Format | Resolved Vertex AI Resource & Location | Mode |
|---|---|---|
| `gemini-*` *(version-agnostic — e.g. `gemini-3.1-pro-preview`, `gemini-3-flash-preview`, `gemini-3.1-flash-lite`, future public `gemini-4*`)* | `projects/{p}/locations/global/publishers/google/models/{model}` | `gemini_generate` |
| `gemini-embedding-*` *(e.g. `gemini-embedding-001`)* | `projects/{p}/locations/{region}/publishers/google/models/{model}` | `vertex_embed` |
| Direct `claude-*` *(e.g. `claude-sonnet-4-6`, `claude-haiku-4-5@20251001`)* | `projects/{p}/locations/global/publishers/anthropic/models/{model}` | `anthropic_raw_predict` |
| `openai/gpt-oss-*` *(e.g. `openai/gpt-oss-120b-maas`, `openai/gpt-oss-20b-maas`)* | `projects/{p}/locations/global/endpoints/openapi/chat/completions` (`model` preserved) | `openai_maas` |
| `publishers/{pub}/models/{id}` or `projects/{p}/locations/{loc}/publishers/{pub}/models/{id}` | Preserved verbatim (`global` or explicit `{loc}`) | Inferred from `{pub}` (`anthropic` → `anthropic_raw_predict`, `gemini-embedding-*` → `vertex_embed`, `google` → `gemini_generate`) |

### 3.3 Tier 4 — Unsupported Unmapped Models & Explicit `MODEL_ROUTING_MAP` Opt-In

Any Bedrock or Azure OpenAI model unavailable in Vertex AI Model Garden fails closed unless explicitly mapped by the operator in `MODEL_ROUTING_MAP`:

| Unmapped Pattern | Default Decision | Explicit Opt-In Example (`MODEL_ROUTING_MAP`) |
|---|---|---|
| `amazon.nova-*`, `amazon.titan-*`, `ai21.*`, `cohere.*`, `meta.llama*` *(unmapped)* | **Unsupported** (`400 ValidationException`, `bridge-semantic-strict`) | `'{"amazon.nova-lite-v1:0":"gemini-3.1-flash-lite"}'` |
| `gpt-4o`, `gpt-4o-mini`, `gpt-4.1`, `gpt-4.1-mini`, `o1`, `o3` *(unmapped AOAI deployments)* | **Unsupported** (`404 DeploymentNotFound`, `bridge-semantic-strict`) | `'{"gpt-4o":"claude-sonnet-4-6","gpt-4o-mini":"gemini-3.1-flash-lite"}'` |
| `text-embedding-3-small`, `text-embedding-3-large`, `amazon.titan-embed-*` *(unmapped)* | **Unsupported** (`404 DeploymentNotFound` / `400 ValidationException`, `bridge-semantic-strict`) | `'{"text-embedding-3-small":"gemini-embedding-001"}'` |

---

## 4. Go Bridge Wire & Backend Implementation Plan (`bridges/internal/genai/`)

### 4.1 `bridges/internal/genai/model_catalog.go` (New Single Source of Truth)
- Define structured `CatalogEntry` rows (`Pattern`, `GCPModel`, `Publisher`, `Location`, `Mode`) powering `ResolvePublishedCatalogRoute` and exported `PublishedCatalogEntries() []CatalogEntry` so docs-sync tests can verify 1:1 parity against [`docs/specs/tier-2/01-genai-bedrock-aoai.md`](../specs/tier-2/01-genai-bedrock-aoai.md).
- Keep all Bedrock prefix stripping (`us.`, `eu.`, `apac.`, `global.`), `-v1`/`-v2`/`:0` suffix normalization, and `@YYYYMMDD` date conversion inside pure, side-effect-free helpers.

### 4.2 `bridges/internal/genai/config.go`
- Add `Location string` to `RouteTarget` (`"global"` for Gemini/Claude/MaaS short IDs; `c.Region` for regional embeddings; parsed `{loc}` for full resource paths).
- Add `RouteOpenAIMaaS RouteMode = "openai_maas"`.
- Remove `EnvVertexForceGeminiTranslation` and `Config.ForceGeminiTranslation`, and remove `gemini-2.5-pro` / `gemini-2.5-flash` defaults and wildcard `default:` fallback in `ResolveRoute`.
- Implement the 4-tier resolution order from §2, returning a structured `*errmap.DomainError` (`Origin: errmap.OriginBridgeSemanticStrict`, `Kind: errmap.KindInvalidArgument` or `KindNotFound`, actionable message naming `MODEL_ROUTING_MAP` and [`docs/specs/tier-2/01-genai-bedrock-aoai.md`](../specs/tier-2/01-genai-bedrock-aoai.md)) when no tier matches.
- Support shorthand targets inside `MODEL_ROUTING_MAP` (e.g., `"gemini-3.1-flash-lite"`, `"claude-sonnet-4-6"`, `"openai/gpt-oss-120b-maas"`) in addition to full `projects/.../models/...` paths.

### 4.3 `bridges/internal/genai/bedrock.go`
- Delete the silent override in `handleBedrockConverse` (`lines 172–175`).
- Route `RouteAnthropicRawPredict` in `handleBedrockConverse` to real Vertex Anthropic `:rawPredict` (non-streaming) and `:streamRawPredict` (streaming):
  - Translate Bedrock `Converse` request (`system`, `messages` incl. `text` / `toolUse` / `toolResult`, `inferenceConfig` `maxTokens`/`temperature`/`topP`/`stopSequences`, `toolConfig` → `tools`/`tool_choice`) into Anthropic Messages JSON (`anthropic_version: "vertex-2023-10-16"`, `max_tokens` defaulting to `4096` if omitted).
  - Translate non-streaming Anthropic Messages response (`content[]`, `stop_reason` → Bedrock `stopReason`, `usage.{input_tokens,output_tokens}`) back to Bedrock `Converse` JSON.
  - Parse streaming Anthropic SSE (`message_start`, `content_block_start`, `content_block_delta`, `content_block_stop`, `message_delta`, `message_stop`) and emit exact AWS Bedrock `ConverseStream` binary CRC32 EventStream frames (`messageStart`, `contentBlockStart`, `contentBlockDelta`, `contentBlockStop`, `messageStop`, `metadata`).
- Route `RouteOpenAIMaaS` in `handleBedrockConverse` and `handleBedrockInvoke` to `Backend.OpenAIMaaSChatCompletions` / `StreamOpenAIMaaSChatCompletions` and translate response/SSE chunks back to Bedrock `Converse` / EventStream frames.
- Fix `handleBedrockInvoke` (`RawPredictRequest.Location`) to pass `route.Location` (`"global"`) instead of `h.cfg.Region`.
- Return clean validation error if a caller invokes an embedding route on `/converse` or sends non-compatible bodies across unrelated routes.

### 4.4 `bridges/internal/genai/aoai.go`
- In `handleAOAIChatCompletions`:
  - `RouteGeminiGenerate` → existing Vertex `:generateContent` / `:streamGenerateContent` (passing `Location: route.Location`, e.g. `"global"`).
  - `RouteOpenAIMaaS` → pass OpenAI JSON payload (`model` rewritten to `route.ModelName`, preserving `messages`, `tools`, `stream`, `temperature`, `max_tokens`) directly to `Backend.OpenAIMaaSChatCompletions` / `StreamOpenAIMaaSChatCompletions`.
  - `RouteAnthropicRawPredict` → translate OpenAI Chat Completions payload ↔ Vertex Anthropic `:rawPredict` / `:streamRawPredict` (`anthropic_version: "vertex-2023-10-16"`).
- Propagate `route.Location` cleanly in `handleAOAIResponses` and `handleAOAIEmbeddings` too (returning clear error on `RouteOpenAIMaaS`/`RouteAnthropicRawPredict` on `/embeddings` or `/responses` where incompatible).

### 4.5 `bridges/internal/genai/backend.go`, `backend_vertex.go`, and `backend_memory.go`
- Add `OpenAIMaaSChatCompletions(ctx, OpenAIMaaSRequest) (*RawPredictResponse, error)` and `StreamOpenAIMaaSChatCompletions(ctx, OpenAIMaaSRequest, emit func([]byte) error) error` to the `Backend` interface, implemented in both `VertexBackend` (`POST {baseURL}/v1beta1/projects/{project}/locations/{loc}/endpoints/openapi/chat/completions`, default `loc = "global"`) and `MemoryBackend`.
- Update `backend_vertex.go` SSE streaming in `StreamRawPredict` / `StreamOpenAIMaaSChatCompletions` to forward complete SSE event payloads (`event:` + `data:`) cleanly for both Anthropic Messages SSE and OpenAI MaaS SSE without dropping multi-line events.
- Verify `VertexBackend.locationCandidates(req.Location)`: when `req.Location == "global"`, `"global"` MUST be tried first (`https://aiplatform.googleapis.com`) without forcing a regional fallback loop onto retired regional models.

---

## 5. `mockgcp` Wire Fidelity (`conformance/mockgcp/internal/handlers/vertex_modelarmor.go`)

`mockgcp` MUST stop returning Gemini `candidates` JSON for Anthropic endpoints:
- Split `:rawPredict` and `:streamRawPredict` out of the `generateContent` case when `strings.Contains(r.URL.Path, "/publishers/anthropic/")`:
  - `:rawPredict` parses Anthropic Messages input (`system`, `messages`, `max_tokens`) and returns authentic Anthropic Messages JSON: `{"id": "msg_mockgcp_1", "type": "message", "role": "assistant", "model": "...", "content": [{"type": "text", "text": "..."}], "stop_reason": "end_turn", "usage": {"input_tokens": 12, "output_tokens": 6}}` (plus tool_use echo when requested in tests).
  - `:streamRawPredict` returns authentic Anthropic SSE (`event: message_start`, `event: content_block_start`, `event: content_block_delta`, `event: content_block_stop`, `event: message_delta`, `event: message_stop`).
- Enhance `/endpoints/openapi/chat/completions` in `HandleVertex` to honor `"stream": true` by emitting `text/event-stream` OpenAI delta chunks terminated by `data: [DONE]\n\n`, matching real Vertex OpenAI-compat MaaS wire behavior.

---

## 6. Documentation, Portal & Drift-Sync Contract

1. Update [`docs/specs/tier-2/01-genai-bedrock-aoai.md`](../specs/tier-2/01-genai-bedrock-aoai.md) (§2 endpoint table & §3.1 `MODEL_ROUTING_MAP` & Published Translation Table) to publish §3's full translation tables verbatim, document direct GCP model pass-through (`gemini-*`, `claude-*`, `openai/gpt-oss-*`), document fail-closed `Unsupported` errors, and remove `VERTEX_FORCE_GEMINI_TRANSLATION`.
2. Update [`manifests/genai-bedrock-aoai.manifest.json`](../../manifests/genai-bedrock-aoai.manifest.json) and its identical mirror [`tools/bridge-compass/internal/manifests/embedded/genai-bedrock-aoai.manifest.json`](../../tools/bridge-compass/internal/manifests/embedded/genai-bedrock-aoai.manifest.json), then run `PYTHONDONTWRITEBYTECODE=1 python3 scripts/generate_portal.py` and verify `--check`.
3. Add a unit test (`TestPublishedModelCatalogDocSync`) in [`bridges/internal/genai/genai_test.go`](../../bridges/internal/genai/genai_test.go) that asserts every canonical entry in `PublishedCatalogEntries()` appears in [`docs/specs/tier-2/01-genai-bedrock-aoai.md`](../specs/tier-2/01-genai-bedrock-aoai.md) so the published translation table can never drift silently from `model_catalog.go`.

---

## 7. Verification, Live Layer 3 (`C-11`) & Bundled `observe_test.go:874` Flake Fix

### 7.1 Unit & Wire Tests (`bridges/internal/genai/genai_test.go`)
- Verify all published Claude 4.x / Bedrock OpenAI MaaS / direct `gemini-*` (incl. `gemini-3.1-flash-lite` and arbitrary `gemini-4*` syntax check) / `gemini-embedding-*` / full resource-path / `MODEL_ROUTING_MAP` routing cases.
- Assert **zero forced migration**: unmapped `amazon.nova-pro-v1:0`, `amazon.titan-text-express-v1`, `gpt-4o`, `o3`, and `text-embedding-3-small` MUST fail closed with `X-Bridge-Error-Origin: bridge-semantic-strict` and increment `gcp_bridge_semantic_rejections_total`.
- Verify Bedrock `/converse`, `/converse-stream`, `/invoke`, and `/invoke-with-response-stream` with Anthropic Claude IDs send real Anthropic Messages requests to `:rawPredict`/`:streamRawPredict` (`Location: "global"`) and translate tool calls, usage, stop reasons, and EventStream frames cleanly.
- Verify Model Armor pre-prompt sanitization still runs uniformly before Anthropic `:rawPredict`, OpenAI MaaS, and Gemini `:generateContent`.
- Run `TestPublishedModelCatalogDocSync`.

### 7.2 Layer 2 Opaque-Box E2E Updates (`conformance/e2e/suites/`)
- Update [`wave4_ga_tier2.py`](../../conformance/e2e/suites/wave4_ga_tier2.py) and [`tier3_pairwise.py`](../../conformance/e2e/suites/tier3_pairwise.py):
  - Stop calling unmapped `gpt-4o` directly on `genai-bedrock-aoai` unless either configured via `MODEL_ROUTING_MAP` (testing explicit opt-in) or calling an explicit exact GCP model name (`gemini-3.1-flash-lite`) via AOAI `/openai/deployments/gemini-3.1-flash-lite/chat/completions`;
  - Assert that unmapped `amazon.nova-pro-v1:0` and unmapped `gpt-4o` fail closed with `X-Bridge-Error-Origin: bridge-semantic-strict`;
  - Assert Bedrock `anthropic.claude-sonnet-4-6` `/converse` & `/converse-stream` hit `:rawPredict`/`:streamRawPredict` on `mockgcp` returning Anthropic-framed output.

### 7.3 Live Layer 3 `C-11` (`conformance/cohort/`)
- **One-Time Project Prerequisite in `gcp-migration-bridges-ci`:** Enable Anthropic publisher models in Vertex AI Model Garden (click **Enable** once on `claude-sonnet-4-6` / `claude-haiku-4-5` in `https://console.cloud.google.com/vertex-ai/publishers/anthropic/model-garden/claude-sonnet-4-6?project=gcp-migration-bridges-ci`).
- Remove `VERTEX_FORCE_GEMINI_TRANSLATION=true` from [`conformance/cohort/terraform/main.tf`](../../conformance/cohort/terraform/main.tf#L386-L390) and update [`cohort.tftest.hcl`](../../conformance/cohort/terraform/tests/cohort.tftest.hcl#L115-L117).
- Update [`conformance/cohort/runner/adapters/c11.py`](../../conformance/cohort/runner/adapters/c11.py) to test all three contracts live on GCP:
  1. **Anthropic same-family on Bedrock:** `POST /model/us.anthropic.claude-sonnet-4-6/converse` → HTTP `200` against real Vertex AI Anthropic Model Garden;
  2. **Explicit Gemini pass-through on AOAI SDK:** `POST /openai/deployments/gemini-3.1-flash-lite/chat/completions?api-version=2024-10-21` → HTTP `200` against real Vertex AI `global/publishers/google/models/gemini-3.1-flash-lite` (zero SDK change);
  3. **Fail-closed unsupported check:** `POST /model/amazon.nova-pro-v1:0/converse` → HTTP `400` (`X-Bridge-Error-Origin: bridge-semantic-strict`).

### 7.4 Bundled 1-Line `observe_test.go:874` Flake Fix
Fix [`bridges/pkg/bridgecore/observe/observe_test.go`](../../bridges/pkg/bridgecore/observe/observe_test.go#L871-L876) so redaction assertions check `querySummary.SQLSkeleton` (or blank out `querySummary.Timestamp` before scanning `queryOut`) instead of matching `"500"` against the live nanosecond wall-clock timestamp.
