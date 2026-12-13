# Maintbot Triage & Drift Repair Daemon (`F45d`)

Maintbot is the offline-polling maintainer automation daemon for `mdhedley/cloud-migration-bridges`, specified in [Architecture Doc 10](../../docs/architecture/10-maintainer-automation-drift-and-triage-os.md). It executes on a rootless `systemd --user` 15-minute timer with zero public inbound webhooks and zero external `pip` dependencies (Python 3.12 stdlib + `unittest` only).

## Architecture & Safety Invariants

1. **Zero Inbound Webhooks:** Polls GitHub exclusively via `gh` CLI inside an exclusive `flock`. Idle ticks with zero open `agy:*` items exit `0` in `< 2s` with `0` `agy` LLM calls and `0` git worktree operations.
2. **Two-Stage Prompt-Injection Isolation (`sanitizer.py`):**
   - Only `drift.payload.v1` comments authored by trusted CI/maintainer actors (`github-actions[bot]`, `app/github-actions`, `mdhedley`) bypass Stage 1 LLM extraction.
   - Untrusted user issues (even with forged `<!-- drift-payload-json: ... -->` HTML comments) run through tool-less `agy --print --model <sanitizer_model> --mode plan --sandbox --disable-slash-commands --output-format json --json-schema sanitized_ticket.schema.json`.
   - Python strictly validates `bridge_slug`, `<= 2000` char field bounds, control characters, shell command wrappers, and secret redaction before Stage 2 sees any data.
3. **Credential & GCE Metadata Isolation (`config.py`):** Every `agy` subprocess receives explicit metadata/cloud-credential blockers (`GOOGLE_APPLICATION_CREDENTIALS=/nonexistent-adc.json`, `GH_CONFIG_DIR=/nonexistent-gh-config`, `GCE_METADATA_HOST=127.0.0.1:1`, `GCE_METADATA_IP=127.0.0.1:1`, `NO_GCE_CHECK=true`, `CLOUDSDK_CORE_ACCOUNT=none`, `CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE=""`, `AWS_ACCESS_KEY_ID=""`, `AWS_SECRET_ACCESS_KEY=""`, `AZURE_CLIENT_ID=""`, `PYTHONDONTWRITEBYTECODE=1`) and strips `GH_TOKEN`/`GITHUB_TOKEN`.
4. **Hard Pre-Push Guard (`pre_push_guard.sh`):** Installed as `.git/hooks/pre-push` in `~/.local/share/agy-bot/repo`. Rejects deletions, any ref outside `^refs/heads/agy/.+` (blocking `main` and `staging`), and any diff against `origin/staging` touching `.github/**`, `infra/**`, `tools/maintbot/**`, `scripts/**`, `bridges/Dockerfile.bridge`, `.coderabbit.yaml`, `.golangci.yml`, `AGENTS.md`, `CLAUDE.md`, `.agent/**`, `manifests/tier-a-parity.json`, `GEMINI.md`, or `Makefile`.
5. **Step 0 Orphan Recovery & Circuit Breaker (`state.py`, `sweep.py`):** Step 0 recovers orphaned `agy:working` tickets to `agy:needs-human` (`attempts = 1`). Tickets with `attempts >= 1` for the same `sha256(title + "\n" + body)` are skipped with `0` LLM calls.
6. **Hard Reward-Hacking Gate (Flow 3):** Rejects agent diffs touching zero tests/vectors, mutating pre-existing golden vector `expected` values (unless `C_CLOUD_SEMANTIC`), adding test skips (`t.Skip`, `pytest.mark.skip`, `.skip(`, `@Disabled`, `[Fact(Skip=`), or adding bare error swallowing (`except: pass`, empty `catch {}`), and verifies outside the agent turn before pushing a Draft PR targeting `--base staging`.

## Least-Privilege GitHub PAT

For strict least privilege, store a fine-grained PAT scoped ONLY to `mdhedley/cloud-migration-bridges` in `~/.config/agy-bot/env` (`chmod 0600`) — this is optional if `gh auth login` (`~/.config/gh/hosts.yml`) and SSH git auth are already configured on the host (note `agy` child processes always run with `GH_CONFIG_DIR=/nonexistent-gh-config` and stripped `GH_TOKEN`/`GITHUB_TOKEN`):

- `Contents`: Read and write
- `Pull requests`: Read and write
- `Issues`: Read and write
- `Administration`: **None**
- `Workflows`: **None**

## Label State Machine

| Label | Meaning |
| :--- | :--- |
| `agy:queued` | Ready for Flow 0 (`A_ADDITIVE`, 0 LLM calls) or Flow 3 (`B_SDK_WIRE` / `C_CLOUD_SEMANTIC` / `agy-fix`) |
| `agy:review` | Flow 1 read-only `--mode plan` PR review spliced into sticky `<!-- agy-decision-card -->` |
| `agy:investigate` | Flow 2 read-only `--mode plan` root-cause or `train-regression` investigation |
| `agy:working` | Claimed by active sweep (recovered to `agy:needs-human` on crash/timeout by Step 0) |
| `agy:pr-opened` | Draft PR targeting `staging` opened (`Fixes #<num>`) |
| `agy:reviewed` | Review or root-cause analysis posted |
| `agy:needs-human` | Circuit breaker tripped (`attempts = 1`) |

## Installation

Run [install_user_timer.sh](install_user_timer.sh) to clone `~/.local/share/agy-bot/repo`, install [pre_push_guard.sh](pre_push_guard.sh), and link [agy-triage-sweep.service](systemd/agy-triage-sweep.service) and [agy-triage-sweep.timer](systemd/agy-triage-sweep.timer):

```bash
./tools/maintbot/install_user_timer.sh
```

Environment overrides for model aliases (`AGY_MODEL_SANITIZER`, `AGY_MODEL_FLASH`, `AGY_MODEL_PRO`) can be placed in `~/.config/agy-bot/env`.

## Resetting the Circuit Breaker

To retry an `agy:needs-human` issue after updating guidance or fixing environment state, either edit the issue body (which changes `contentSha256`) or remove the corresponding `"issue:<num>"` entry from `~/.local/share/agy-bot/state.json` and swap `agy:needs-human` back to `agy:queued`.

## Hermetic Verification

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tools/maintbot/tests -p "test_*.py" -v
```

See [sanitized_ticket.schema.json](sanitized_ticket.schema.json) and [test_maintbot.py](tests/test_maintbot.py) for the schema contract and hermetic test suite.
