#!/usr/bin/env bash
# ==============================================================================
# Layer 3 Release Train & Targeted Canary Matrix Planner (F45e)
#
# Modes:
#   - promote (schedule / workflow_dispatch): diffs origin/main..TARGET_SHA
#     * identical SHA         -> should_run=false, docs_only_fast_forward=false
#     * docs-only delta ($0)  -> should_run=false, docs_only_fast_forward=true
#     * runtime/infra delta   -> should_run=true,  docs_only_fast_forward=false
#   - canary (pull_request_target + live-gcp-canary): diffs BASE_SHA..TARGET_SHA
#     * docs-only / empty     -> should_run=false, cohort_ids=none
#     * shared/global paths   -> should_run=true,  cohort_ids=all
#     * bridge-scoped paths   -> should_run=true,  cohort_ids=<minimal C-01..C-14>
# ==============================================================================
set -euo pipefail

MODE="${MODE:-${TRAIN_MODE:-}}"
BASE_REF="${BASE_REF:-${BASE_SHA:-}}"
TARGET_REF="${TARGET_REF:-${TARGET_SHA:-}}"
COHORT_FILTER_VAL="${INPUT_COHORT_FILTER:-${COHORT_FILTER:-all}}"
FORCE_RUN="${FORCE_RUN:-false}"
CATALOG_PATH="${CATALOG_PATH:-conformance/cohort/cohort-catalog.json}"
CONTEXT_SLICE_SCRIPT="${CONTEXT_SLICE_SCRIPT:-scripts/context_slice.py}"
OUT_TARGET="${GITHUB_OUTPUT:-/dev/stdout}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode)
      MODE="${2:-}"
      shift 2
      ;;
    --base)
      BASE_REF="${2:-}"
      shift 2
      ;;
    --target)
      TARGET_REF="${2:-}"
      shift 2
      ;;
    --cohort-filter)
      COHORT_FILTER_VAL="${2:-all}"
      shift 2
      ;;
    --force-run)
      FORCE_RUN="${2:-true}"
      shift 2
      ;;
    --catalog)
      CATALOG_PATH="${2:-}"
      shift 2
      ;;
    --context-slice)
      CONTEXT_SLICE_SCRIPT="${2:-}"
      shift 2
      ;;
    *)
      echo "Unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

if [[ -z "${MODE}" ]]; then
  if [[ "${GITHUB_EVENT_NAME:-}" == "pull_request_target" ]]; then
    MODE="canary"
  else
    MODE="promote"
  fi
fi

if [[ "${MODE}" != "promote" && "${MODE}" != "canary" ]]; then
  echo "Invalid mode: '${MODE}'. Expected 'promote' or 'canary'." >&2
  exit 2
fi

if [[ -z "${COHORT_FILTER_VAL}" ]]; then
  COHORT_FILTER_VAL="all"
fi

emit_outputs() {
  local should_run="$1"
  local docs_only_ff="$2"
  local cohort_ids="$3"
  local target_sha="$4"
  {
    echo "should_run=${should_run}"
    echo "docs_only_fast_forward=${docs_only_ff}"
    echo "cohort_ids=${cohort_ids}"
    echo "target_sha=${target_sha}"
    echo "mode=${MODE}"
  } >> "${OUT_TARGET}"
}

# Resolve TARGET_REF -> 40-char commit SHA
if [[ -z "${TARGET_REF}" ]]; then
  if [[ "${MODE}" == "promote" ]] && git rev-parse --verify "origin/staging^{commit}" >/dev/null 2>&1; then
    TARGET_REF="origin/staging"
  else
    TARGET_REF="HEAD"
  fi
fi

if ! TARGET_SHA_RESOLVED="$(git rev-parse --verify "${TARGET_REF}^{commit}" 2>/dev/null)"; then
  echo "Unable to resolve target ref '${TARGET_REF}' to a git commit." >&2
  exit 2
fi

# Resolve BASE_REF -> 40-char commit SHA (may be empty in promote on uncertified initial repo)
BASE_SHA_RESOLVED=""
if [[ -n "${BASE_REF}" ]]; then
  if ! BASE_SHA_RESOLVED="$(git rev-parse --verify "${BASE_REF}^{commit}" 2>/dev/null)"; then
    echo "Unable to resolve explicit base ref '${BASE_REF}' to a git commit." >&2
    exit 2
  fi
else
  if [[ "${MODE}" == "promote" ]]; then
    for cand in "origin/main" "main" "last-green-layer3-train"; do
      if BASE_SHA_RESOLVED="$(git rev-parse --verify "${cand}^{commit}" 2>/dev/null)"; then
        break
      fi
    done
  else
    for cand in "origin/staging" "staging" "origin/main" "main"; do
      if BASE_SHA_RESOLVED="$(git rev-parse --verify "${cand}^{commit}" 2>/dev/null)"; then
        break
      fi
    done
    if [[ -z "${BASE_SHA_RESOLVED}" ]]; then
      echo "Unable to resolve base ref for canary mode (tried origin/staging, staging, origin/main, main)." >&2
      exit 2
    fi
  fi
fi

RUNTIME_PATHS=("bridges/" "sdks/" "terraform/" "conformance/" "manifests/")

if [[ "${MODE}" == "promote" ]]; then
  if [[ "${FORCE_RUN}" == "true" ]]; then
    emit_outputs "true" "false" "${COHORT_FILTER_VAL}" "${TARGET_SHA_RESOLVED}"
    exit 0
  fi

  if [[ -z "${BASE_SHA_RESOLVED}" ]]; then
    emit_outputs "true" "false" "${COHORT_FILTER_VAL}" "${TARGET_SHA_RESOLVED}"
    exit 0
  fi

  if [[ "${BASE_SHA_RESOLVED}" == "${TARGET_SHA_RESOLVED}" ]]; then
    echo "Target SHA (${TARGET_SHA_RESOLVED}) matches base SHA (${BASE_SHA_RESOLVED}). Skipping train ($0)." >&2
    emit_outputs "false" "false" "none" "${TARGET_SHA_RESOLVED}"
    exit 0
  fi

  UNPROMOTED_COUNT="$(git rev-list --count "${BASE_SHA_RESOLVED}..${TARGET_SHA_RESOLVED}")"
  if [[ "${UNPROMOTED_COUNT}" -eq 0 ]]; then
    echo "Target SHA (${TARGET_SHA_RESOLVED}) has 0 unpromoted commits ahead of base SHA (${BASE_SHA_RESOLVED}). Skipping train ($0)." >&2
    emit_outputs "false" "false" "none" "${TARGET_SHA_RESOLVED}"
    exit 0
  fi

  if git merge-base "${BASE_SHA_RESOLVED}" "${TARGET_SHA_RESOLVED}" >/dev/null 2>&1; then
    DIFF_RANGE="${BASE_SHA_RESOLVED}...${TARGET_SHA_RESOLVED}"
  else
    DIFF_RANGE="${BASE_SHA_RESOLVED}..${TARGET_SHA_RESOLVED}"
  fi

  if git -c core.quotepath=false diff --quiet "${DIFF_RANGE}" -- "${RUNTIME_PATHS[@]}"; then
    echo "Docs-only delta between ${BASE_SHA_RESOLVED} and ${TARGET_SHA_RESOLVED}. Fast-forwarding ($0)." >&2
    emit_outputs "false" "true" "none" "${TARGET_SHA_RESOLVED}"
    exit 0
  fi

  emit_outputs "true" "false" "${COHORT_FILTER_VAL}" "${TARGET_SHA_RESOLVED}"
  exit 0
fi

# mode == canary
if git merge-base "${BASE_SHA_RESOLVED}" "${TARGET_SHA_RESOLVED}" >/dev/null 2>&1; then
  CHANGED_FILES="$(git -c core.quotepath=false diff --name-only "${BASE_SHA_RESOLVED}...${TARGET_SHA_RESOLVED}")"
else
  CHANGED_FILES="$(git -c core.quotepath=false diff --name-only "${BASE_SHA_RESOLVED}..${TARGET_SHA_RESOLVED}")"
fi
if [[ -z "${CHANGED_FILES}" ]]; then
  echo "No changed files between ${BASE_SHA_RESOLVED} and ${TARGET_SHA_RESOLVED}. Skipping canary ($0)." >&2
  emit_outputs "false" "false" "none" "${TARGET_SHA_RESOLVED}"
  exit 0
fi

HAS_RUNTIME="false"
HAS_GLOBAL="false"
while IFS= read -r fpath; do
  [[ -z "${fpath}" ]] && continue
  if [[ "${fpath}" =~ ^(bridges/|sdks/|terraform/|conformance/|manifests/) ]]; then
    HAS_RUNTIME="true"
  fi
  if [[ "${fpath}" =~ ^bridges/pkg/bridgecore/ ]] || \
     [[ "${fpath}" =~ ^bridges/internal/nosqlstore/ ]] || \
     [[ "${fpath}" =~ ^bridges/internal/gcsstore/ ]] || \
     [[ "${fpath}" =~ ^bridges/pkg/querycore/(abi|batchcodec)/ ]] || \
     [[ "${fpath}" =~ ^sdks/wasm/ ]] || \
     [[ "${fpath}" =~ ^sdks/(go|python|typescript|java)/([^/]+/)*core/ ]] || \
     [[ "${fpath}" =~ ^sdks/dotnet/src/CloudMigrationBridges\.Core/ ]] || \
     [[ "${fpath}" =~ ^terraform/modules/_shared/ ]] || \
     [[ "${fpath}" =~ ^manifests/ ]] || \
     [[ "${fpath}" =~ ^conformance/cohort/ ]]; then
    HAS_GLOBAL="true"
    break
  fi
done <<< "${CHANGED_FILES}"

if [[ "${HAS_RUNTIME}" != "true" ]]; then
  echo "Docs-only PR diff in canary mode. Skipping live GCP canary ($0)." >&2
  emit_outputs "false" "false" "none" "${TARGET_SHA_RESOLVED}"
  exit 0
fi

if [[ "${HAS_GLOBAL}" == "true" ]]; then
  emit_outputs "true" "false" "all" "${TARGET_SHA_RESOLVED}"
  exit 0
fi

RESOLVED_COHORTS="$(
  CHANGED_FILES_ENV="${CHANGED_FILES}" \
  CATALOG_PATH_ENV="${CATALOG_PATH}" \
  CONTEXT_SLICE_ENV="${CONTEXT_SLICE_SCRIPT}" \
  PYTHONDONTWRITEBYTECODE=1 python3 - << 'PYEOF'
import json
import os
import pathlib
import subprocess
import sys

changed = [line.strip() for line in os.environ["CHANGED_FILES_ENV"].splitlines() if line.strip()]
catalog_path = pathlib.Path(os.environ["CATALOG_PATH_ENV"])
context_slice_path = pathlib.Path(os.environ["CONTEXT_SLICE_ENV"])

INTERNAL_PKG_TO_SLUG = {
    "ddb": "aws-dynamodb",
    "cosmos": "azure-cosmos-nosql",
    "sqssns": "aws-sqs-sns",
    "servicebus": "azure-servicebus-queues",
    "eventbridge": "aws-eventbridge",
    "eventgrid": "azure-eventgrid",
    "kinesis": "aws-kinesis",
    "eventhubs": "azure-eventhubs",
    "azblob": "azure-blob-storage",
    "s3adv": "aws-s3-advanced",
    "secretskms": "secrets-config-kms",
    "serverlessshims": "serverless-runtime-shims",
    "genai": "genai-bedrock-aoai",
    "workflows": "workflows-stepfunctions",
    "identity": "identity-cognito-entra",
}

QUERYCORE_TO_SLUG = {
    "ddbcore": "aws-dynamodb",
    "cosmoscore": "azure-cosmos-nosql",
    "snscore": "aws-sqs-sns",
    "sbcore": "azure-servicebus-queues",
}

GO_SDK_TO_SLUG = {
    "awsdynamodb": "aws-dynamodb",
    "azcosmos": "azure-cosmos-nosql",
    "awssqssns": "aws-sqs-sns",
    "azservicebus": "azure-servicebus-queues",
    "azblob": "azure-blob-storage",
    "s3adv": "aws-s3-advanced",
    "secretskms": "secrets-config-kms",
}

DOTNET_PREFIX_TO_SLUG = {
    "CloudMigrationBridges.Aws.DynamoDb": "aws-dynamodb",
    "CloudMigrationBridges.Azure.Cosmos": "azure-cosmos-nosql",
    "CloudMigrationBridges.Aws.SqsSns": "aws-sqs-sns",
    "CloudMigrationBridges.Azure.ServiceBus": "azure-servicebus-queues",
    "CloudMigrationBridges.Azure.BlobStorage": "azure-blob-storage",
    "CloudMigrationBridges.Aws.S3Advanced": "aws-s3-advanced",
    "CloudMigrationBridges.SecretsConfigKms": "secrets-config-kms",
}

CANONICAL_SLUGS = set(INTERNAL_PKG_TO_SLUG.values())
TIER_A_SLUGS = set(GO_SDK_TO_SLUG.values())

def fallback_slugs(files: list[str]) -> tuple[str, list[str]]:
    matched: set[str] = set()
    for fp in files:
        parts = fp.split("/")
        if len(parts) >= 3 and parts[0] == "bridges" and parts[1] == "cmd" and parts[2] in CANONICAL_SLUGS:
            matched.add(parts[2])
        elif len(parts) >= 3 and parts[0] == "bridges" and parts[1] == "internal" and parts[2] in INTERNAL_PKG_TO_SLUG:
            matched.add(INTERNAL_PKG_TO_SLUG[parts[2]])
        elif len(parts) >= 4 and parts[0] == "bridges" and parts[1] == "pkg" and parts[2] == "querycore" and parts[3] in QUERYCORE_TO_SLUG:
            matched.add(QUERYCORE_TO_SLUG[parts[3]])
        elif len(parts) >= 3 and parts[0] == "terraform" and parts[1] == "modules" and parts[2] in CANONICAL_SLUGS:
            matched.add(parts[2])
        elif len(parts) >= 3 and parts[0] == "sdks" and parts[1] == "go" and parts[2] in GO_SDK_TO_SLUG:
            matched.add(GO_SDK_TO_SLUG[parts[2]])
        elif len(parts) >= 4 and parts[0] == "sdks" and parts[1] in ("python", "typescript") and parts[2] == "packages" and parts[3] in TIER_A_SLUGS:
            matched.add(parts[3])
        elif len(parts) >= 3 and parts[0] == "sdks" and parts[1] == "java" and parts[2] in TIER_A_SLUGS:
            matched.add(parts[2])
        elif len(parts) >= 4 and parts[0] == "sdks" and parts[1] == "dotnet" and parts[2] in ("src", "tests"):
            for prefix, slug in DOTNET_PREFIX_TO_SLUG.items():
                if parts[3] == prefix or parts[3].startswith(prefix + "."):
                    matched.add(slug)
                    break
    return ("multi-bridge" if len(matched) > 1 else ("single-bridge" if matched else "infra-ci")), sorted(matched)

scope = ""
matched_slugs: list[str] = []
if context_slice_path.is_file():
    try:
        res = subprocess.run(
            [sys.executable, str(context_slice_path), "--files", *changed, "--format", "json"],
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        data = json.loads(res.stdout)
        scope = str(data.get("scope") or "")
        matched_slugs = [str(s) for s in (data.get("matchedSlugs") or [])]
    except Exception:
        scope, matched_slugs = fallback_slugs(changed)
else:
    scope, matched_slugs = fallback_slugs(changed)

if scope == "docs-only":
    print("NONE")
    sys.exit(0)

if not matched_slugs or not catalog_path.is_file():
    print("all")
    sys.exit(0)

catalog = json.loads(catalog_path.read_text(encoding="utf-8"))
slug_set = set(matched_slugs)
cohorts: list[str] = []
seen: set[str] = set()
for app in catalog.get("cohortApplications", []):
    cid = str(app.get("cohortId") or "")
    covered = set(app.get("bridgesCovered") or [])
    if cid and (slug_set & covered) and cid not in seen:
        seen.add(cid)
        cohorts.append(cid)

if not cohorts:
    print("all")
else:
    print(",".join(cohorts))
PYEOF
)"

if [[ "${RESOLVED_COHORTS}" == "NONE" ]]; then
  emit_outputs "false" "false" "none" "${TARGET_SHA_RESOLVED}"
  exit 0
fi

emit_outputs "true" "false" "${RESOLVED_COHORTS}" "${TARGET_SHA_RESOLVED}"
