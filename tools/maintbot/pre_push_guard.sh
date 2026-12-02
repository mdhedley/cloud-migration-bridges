#!/usr/bin/env bash
# Git pre-push hook for ~/.local/share/agy-bot/repo (F45d).
# Enforces:
#   1. Only refs matching ^refs/heads/agy/.+ may be pushed (blocks main, staging, tags, deletions).
#   2. Zero edits to protected CI/governance/infra/maintbot/scripts files vs origin/staging.

set -euo pipefail

BASE_REF="${MAINTBOT_BASE_REF:-origin/staging}"
ZERO_SHA="0000000000000000000000000000000000000000"

is_protected_path() {
  local p="$1"
  p="${p#./}"
  case "$p" in
    .github/*|infra/*|tools/maintbot/*|scripts/*|.agent/*)
      return 0
      ;;
    bridges/Dockerfile.bridge|renovate.json|.coderabbit.yaml|.golangci.yml|AGENTS.md|CLAUDE.md|manifests/tier-a-parity.json|GEMINI.md|Makefile)
      return 0
      ;;
    *)
      return 1
      ;;
  esac
}

seen_ref=0
while IFS=' ' read -r local_ref local_sha remote_ref remote_sha; do
  if [[ -z "${local_ref:-}" && -z "${local_sha:-}" && -z "${remote_ref:-}" ]]; then
    continue
  fi
  seen_ref=1

  if [[ "${local_sha}" == "${ZERO_SHA}" ]]; then
    echo "pre_push_guard: BLOCKED ref deletion on '${remote_ref}'" >&2
    exit 1
  fi

  if [[ ! "${remote_ref}" =~ ^refs/heads/agy/.+ ]]; then
    echo "pre_push_guard: BLOCKED push to '${remote_ref}'; only refs/heads/agy/* is permitted" >&2
    exit 1
  fi

  if ! git rev-parse --verify "${BASE_REF}" >/dev/null 2>&1; then
    echo "pre_push_guard: BLOCKED because base ref '${BASE_REF}' cannot be resolved" >&2
    exit 1
  fi

  changed_files="$(git diff --name-only "${BASE_REF}..${local_sha}")"
  while IFS= read -r path; do
    [[ -z "$path" ]] && continue
    if is_protected_path "$path"; then
      echo "pre_push_guard: BLOCKED protected path modified in '${remote_ref}': ${path}" >&2
      exit 1
    fi
  done <<< "${changed_files}"
done

if [[ "${seen_ref}" -eq 0 ]]; then
  echo "pre_push_guard: BLOCKED empty stdin ref list" >&2
  exit 1
fi

exit 0
