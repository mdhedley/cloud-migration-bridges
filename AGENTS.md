# AGENTS.md — Coding Agent Playbook (`cloud-migration-bridges`)

Cross-tool engineering instructions for all coding agents (Antigravity `agy`, Claude Code, Copilot, Codex, Cursor, Jules).

> **Adopting `cloud-migration-bridges` in an external AWS or Azure application?** Read [**`docs/AGENT_ADOPTION.md`**](docs/AGENT_ADOPTION.md) and [**`llms.txt`**](llms.txt) for the deterministic adoption workflow, port/env maps, Terraform module contracts, and anti-hallucination checklist.
>
> **Contributing to or maintaining this repository?** Follow the constitution in [GEMINI.md](GEMINI.md) and the parity & PR rules below.

## 1. Branch Target & Context Slicing
- Target **`staging`** for all feature, bugfix, and dependency PRs (never open direct feature PRs against `main`; `main` accepts only certified `staging -> main` promotions).
- Before editing any bridge or SDK, run the deterministic slicer to load only relevant files:
  ```bash
  PYTHONDONTWRITEBYTECODE=1 python3 scripts/context_slice.py --bridge <slug>
  ```
- Inspect [manifests/tier-a-parity.json](manifests/tier-a-parity.json) (`tier-a-parity.v2`) to verify whether a Tier-A bridge is `wasm_kernel_backed` or `native_6way_sync`.

## 2. Two-Mode Tier-A Parity Protocol (`v2`)

### Mode A: `wasm_kernel_backed` (4 Bridges)
Applies to: `aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, `azure-servicebus-queues`.
Canonical SQL, expression, PartiQL, OData, filter, and codec logic lives once in `bridges/pkg/querycore/` (Go `1.24` -> `sdks/wasm/bridge-kernel.wasm`). **Do NOT duplicate 5-way manual parser edits in Stage 2 SDKs.**

1. **Append a failing golden vector first** under `conformance/vectors/queries/` or `conformance/vectors/tier-a/` (never mutate pre-existing `expected` outputs unless repairing verified upstream semantic drift).
2. **Edit canonical Go `1.24` logic ONCE** under `bridges/pkg/querycore/<pkg>/` (Stage 1 `bridges/internal/*` and Stage 2 `sdks/go/*` import it directly).
3. **Rebuild the deterministic Wasm kernel**:
   ```bash
   scripts/build_wasm_kernel.sh
   scripts/build_wasm_kernel.sh --check
   ```
   *(Update thin host bindings in `sdks/{python,typescript,java,dotnet}/core/` ONLY when `bridges/pkg/querycore/{abi,batchcodec}/` changes.)*
4. **Verify parity & all 6 test commands**:
   ```bash
   PYTHONDONTWRITEBYTECODE=1 python3 scripts/check_tier_a_parity.py --base origin/staging --head HEAD --format text
   ```
   And run every command under `bridges.<slug>.testCommands` in [manifests/tier-a-parity.json](manifests/tier-a-parity.json).

### Mode B: `native_6way_sync` (3 Bridges)
Applies to: `azure-blob-storage`, `aws-s3-advanced`, `secrets-config-kms`.
These streaming/FIPS-crypto wrappers require strict 6-way source synchronization.

1. **Append/update a shared golden vector** under `conformance/vectors/tier-a/<slug>.golden.json`.
2. **Apply the identical semantic change across all 6 implementations**:
   - Stage 1 Go (`bridges/internal/{azblob,s3adv,secretskms}/`)
   - Go SDK (`sdks/go/{azblob,s3adv,secretskms}/`)
   - Python SDK (`sdks/python/packages/<slug>/`)
   - TypeScript SDK (`sdks/typescript/packages/<slug>/`)
   - Java SDK (`sdks/java/<slug>/` — compiles with `-Xlint:all -Werror`)
   - .NET SDK (`sdks/dotnet/src/<DotNetProj>/` — compiles with `TreatWarningsAsErrors=true`)
3. **Verify parity & all 6 `testCommands`**:
   ```bash
   PYTHONDONTWRITEBYTECODE=1 python3 scripts/check_tier_a_parity.py --base origin/staging --head HEAD --format text
   ```

### Strict Anti-Exemption Rule
- Agents MUST NEVER emit `Tier-A-Sync-Exempt: ... | stage1-wire-only` unless explicitly instructed by the maintainer.
- Agents MUST NEVER emit `single-lang-bugfix` without adding/updating a shared golden vector and verifying all 5 other implementations pass it untouched.
- Valid `Tier-A-Sync-Exempt: <slug> | <class> | <reason>` trailers require `<reason>` length `>= 15` chars; `stage1-wire-only` and `docs-or-refactor-no-behavior-change` also require the maintainer label `tier-a-exempt-approved`.

## 3. Tier-B Stage 2 Policy (`40`-Package Layout)
- Do **NOT** create Stage 2 wrapper packages for Tier-B bridges (`aws-eventbridge`, `aws-kinesis`, `azure-eventgrid`, `azure-eventhubs`, `serverless-runtime-shims`, `genai-bedrock-aoai`, `workflows-stepfunctions`, `identity-cognito-entra`).
- Tier-B services use Stage 1 Go Gateways -> direct Stage 3 native GCP SDKs (reusing `Stage2SDKConfig` / audit helpers in `sdks/*/core` only).

## 4. Code Quality, Anti-Reward-Hacking & Testing Rules
- **No Reward Hacking:** Never weaken assertions, delete tests, mutate pre-existing golden vector `expected` fields, or add `t.Skip` / `pytest.mark.skip` / `.skip(` / `@Disabled` / `[Fact(Skip=` to pass CI.
- **No Silent Error-Swallowing or Escape Hatches:** Never introduce `except: pass`, `except Exception: pass`, empty `catch {}`, `: any`, `as any`, `@ts-ignore`, `# type: ignore`, or unjustified `//nolint`.
- **No Copy-Paste Accretion:** Consolidate shared Go bridge HTTP/auth/observe/cpguard logic in `bridges/pkg/bridgecore/` and shared query/codec logic in `bridges/pkg/querycore/`.
- **Real Fakes Over Rigid Mocks:** Prefer shared golden vectors, `conformance/mockgcp`, local emulators, or in-memory fakes over mock-only tests (`unittest.mock`, `MagicMock`, `vi.mock`, `jest.mock`, `Mockito`, `Moq`).
- **Python Tooling:** New automation scripts and tests under `scripts/`, `conformance/scripts/`, and `tools/maintbot/` MUST use Python 3.12 stdlib + `unittest` only.
- **Manifest & Portal Sync:** When editing `manifests/*.manifest.json`, sync `tools/bridge-compass/internal/manifests/embedded/` and run `PYTHONDONTWRITEBYTECODE=1 python3 scripts/generate_portal.py --check`.
