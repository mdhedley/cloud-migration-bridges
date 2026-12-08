#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat << 'EOF'
Tag Go submodules with module-prefixed SemVer tags for proxy.golang.org.

Usage:
  tag_go_modules.sh <vX.Y.Z> [--push] [--cli-only]

Options:
  --push       Create annotated tags and push them to origin (default: dry-run)
  --cli-only   Only tag tools/bridge-compass/<vX.Y.Z>
  -h, --help   Show this help message
EOF
}

if [[ "$#" -lt 1 ]]; then
  usage >&2
  exit 2
fi

TAG=""
PUSH=0
CLI_ONLY=0

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --push)
      PUSH=1
      shift
      ;;
    --cli-only)
      CLI_ONLY=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    v*)
      if [[ -n "${TAG}" ]]; then
        echo "ERROR: multiple versions supplied ('${TAG}' and '$1')" >&2
        exit 2
      fi
      TAG="$1"
      shift
      ;;
    *)
      echo "ERROR: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [[ ! "${TAG}" =~ ^v[0-9]+\.[0-9]+\.[0-9]+([-.][A-Za-z0-9.]+)?$ ]]; then
  echo "ERROR: version tag must look like vX.Y.Z (got '${TAG}')" >&2
  exit 2
fi

REPO_ROOT="$(git rev-parse --show-toplevel)"
cd "${REPO_ROOT}"

LEAF_MODULES=(
  "bridges/pkg/querycore"
  "sdks/go/core"
  "tools/bridge-compass"
)

CONSUMER_MODULES=(
  "sdks/go/awsdynamodb"
  "sdks/go/awssqssns"
  "sdks/go/azblob"
  "sdks/go/azcosmos"
  "sdks/go/azservicebus"
  "sdks/go/s3adv"
  "sdks/go/secretskms"
)

emit_or_run_tag() {
  local mod_path="$1"
  local full_tag="${mod_path}/${TAG}"
  if [[ "${PUSH}" -eq 0 ]]; then
    echo "[dry-run] git -c user.name=\"mdhedley\" -c user.email=\"4700683+mdhedley@users.noreply.github.com\" tag -a \"${full_tag}\" HEAD -m \"Go module tag ${full_tag}\""
    echo "[dry-run] git push origin \"${full_tag}\""
  else
    git -c user.name="mdhedley" -c user.email="4700683+mdhedley@users.noreply.github.com" \
      tag -a "${full_tag}" HEAD -m "Go module tag ${full_tag}"
    git push origin "${full_tag}"
  fi
}

if [[ "${CLI_ONLY}" -eq 1 ]]; then
  if grep -qE '(^|[[:space:]])(=>|replace)[[:space:]]' "tools/bridge-compass/go.mod"; then
    echo "ERROR: tools/bridge-compass/go.mod contains replace directives" >&2
    exit 1
  fi
  emit_or_run_tag "tools/bridge-compass"
  exit 0
fi

for mod in "${LEAF_MODULES[@]}"; do
  if [[ ! -f "${mod}/go.mod" ]]; then
    echo "ERROR: missing ${mod}/go.mod" >&2
    exit 1
  fi
done

DIRTY_REPLACES=()
for mod in "${CONSUMER_MODULES[@]}"; do
  gomod="${mod}/go.mod"
  if [[ ! -f "${gomod}" ]]; then
    echo "ERROR: missing ${gomod}" >&2
    exit 1
  fi
  if grep -qE '=>[[:space:]]*\.\.' "${gomod}"; then
    DIRTY_REPLACES+=("${gomod}")
  fi
done

if [[ "${#DIRTY_REPLACES[@]}" -gt 0 ]]; then
  cat << EOF >&2
ERROR: Refusing to tag consumer Go SDK modules while relative replace directives exist in:
$(printf '  - %s\n' "${DIRTY_REPLACES[@]}")

Go's module proxy rejects consumer tags that rely on local '../' replace directives.
Follow this 3-step release sequence:
  1. Tag and push leaf modules first so proxy.golang.org indexes ${TAG}:
       bridges/pkg/querycore/${TAG}
       sdks/go/core/${TAG}
       tools/bridge-compass/${TAG}
  2. In the 7 consumer sdks/go/*/go.mod files, remove the relative 'replace' blocks
     and pin 'require github.com/mdhedley/cloud-migration-bridges/sdks/go/core ${TAG}'
     (and 'bridges/pkg/querycore ${TAG}' where applicable).
  3. Re-run: ./scripts/tag_go_modules.sh ${TAG} --push
EOF
  exit 1
fi

for mod in "${LEAF_MODULES[@]}" "${CONSUMER_MODULES[@]}"; do
  emit_or_run_tag "${mod}"
done
