## Target Branch
> **Reminder:** Target **`staging`** for all feature, bugfix, and dependency PRs. `main` only accepts certified `staging -> main` promotion PRs (`base-branch-guard` rejects non-`staging` PRs targeting `main`).

## Summary
<!-- Briefly describe what changed and why. Link the related issue (`Fixes #<num>`). -->

## Author Comprehension & AI Disclosure (Mandatory)
- **Root cause & design rationale:** <!-- 2-3 sentences explaining the root cause and why this approach was chosen. -->
- **Rejected alternatives:** <!-- What alternatives were considered and why were they rejected? -->
- **AI-assistance disclosure & personal verification:**
  - [ ] I personally reviewed, ran tests for, and can explain and revise every line of this patch (including any AI-assisted edits).
  - **AI tools used (if any):** <!-- e.g., none / Antigravity / Claude Code / Copilot -->

## Tier-A Parity (`tier-a-parity.v2`)
Consult [AGENTS.md](../AGENTS.md) and [manifests/tier-a-parity.json](../manifests/tier-a-parity.json):
- [ ] **N/A** (no Tier-A bridge, `querycore`, or Tier-A SDK files modified)
- [ ] **Wasm-backed** (`aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, `azure-servicebus-queues`): edited `bridges/pkg/querycore/<pkg>/` + rebuilt `sdks/wasm/bridge-kernel.wasm` via `scripts/build_wasm_kernel.sh` + updated golden vector
- [ ] **Native 6-way** (`azure-blob-storage`, `aws-s3-advanced`, `secrets-config-kms`): synchronized `stage1` + Go + Python + TypeScript + Java + .NET + shared golden vector
- [ ] **Audited Exemption** (maintainer-approved or single-language bugfix backed by shared golden vector)

<!-- If using an exemption, include one trailer line in the PR body (reason >= 15 chars):
Tier-A-Sync-Exempt: <slug> | single-lang-bugfix|stage1-wire-only|docs-or-refactor-no-behavior-change | <concise reason >= 15 chars>
-->

## Verification Checklist
- [ ] `PYTHONDONTWRITEBYTECODE=1 python3 scripts/check_tier_a_parity.py --base origin/staging --head HEAD --format text` passed
- [ ] `PYTHONDONTWRITEBYTECODE=1 python3 scripts/generate_portal.py --check` passed (if manifests, docs, `bridges/pkg/querycore`, or `sdks/wasm` changed)
- [ ] No pre-existing golden vector expectations mutated/weakened and no test skips added
