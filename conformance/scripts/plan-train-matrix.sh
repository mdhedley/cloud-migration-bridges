#!/usr/bin/env bash
# ==============================================================================
# Dirty-Diff Gate & Targeted Cohort Planner for the Weekly Layer 3 Test Train
# Exits with should_run=false ($0.00 GCP spend) if zero code/infra paths changed
# since the last certified train tag (`last-green-layer3-train`).
# ==============================================================================
set -euo pipefail

CODE_PATHS=("bridges/" "sdks/" "terraform/" "conformance/")

if [[ "${GITHUB_EVENT_NAME:-}" == "workflow_dispatch" ]]; then
  echo "should_run=true" >> "${GITHUB_OUTPUT:-/dev/stdout}"
  echo "cohort_ids=all"  >> "${GITHUB_OUTPUT:-/dev/stdout}"
  exit 0
fi

if git rev-parse "last-green-layer3-train" >/dev/null 2>&1; then
  if git diff --quiet "last-green-layer3-train..HEAD" -- "${CODE_PATHS[@]}"; then
    echo "No bridge, SDK, Terraform, or conformance changes since last-green-layer3-train. Skipping train ($0)." >&2
    echo "should_run=false" >> "${GITHUB_OUTPUT:-/dev/stdout}"
    echo "cohort_ids=none"  >> "${GITHUB_OUTPUT:-/dev/stdout}"
    exit 0
  fi
fi

# Verify at least one bridge binary exists (gracefully no-op during pre-Wave-0 spec phase)
if ! compgen -G "bridges/cmd/*/main.go" >/dev/null; then
  echo "Repository is in pre-Wave-0 specification phase (no bridge binaries yet). Skipping live deploy ($0)." >&2
  echo "should_run=false" >> "${GITHUB_OUTPUT:-/dev/stdout}"
  echo "cohort_ids=none"  >> "${GITHUB_OUTPUT:-/dev/stdout}"
  exit 0
fi

echo "should_run=true" >> "${GITHUB_OUTPUT:-/dev/stdout}"
echo "cohort_ids=all"  >> "${GITHUB_OUTPUT:-/dev/stdout}"
