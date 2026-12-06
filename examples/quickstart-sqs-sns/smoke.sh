#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export PATH="$PATH:$HOME/.local/bin:$HOME/.local/go/bin"
GO_BIN="${GO:-go}"

ENDPOINT="${AWS_ENDPOINT_URL_SQS:-http://127.0.0.1:8083}"
NO_COMPOSE=0
LANGS="all"
RUN_ID="qs-$(date +%s)-$$"
COMPOSE_STARTED_BY_SCRIPT=0

usage() {
  cat <<'EOF'
Usage: smoke.sh [OPTIONS]

Run SQS/SNS quickstart snippets against the aws-sqs-sns bridge.

Options:
  --lang <langs>     Comma-separated languages to run:
                     all | python | go
                     (default: all)
  --endpoint <url>   Bridge endpoint URL (default: $AWS_ENDPOINT_URL_SQS or http://127.0.0.1:8083)
  --no-compose       Skip Docker Compose startup/teardown and target an existing bridge
  -h, --help         Print this help message and exit 0
EOF
}

require_cmd() {
  local cmd="$1"
  local hint="${2:-}"
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "[quickstart-sqs-sns] ERROR: required command '$cmd' not found in PATH${hint:+ ($hint)}" >&2
    exit 1
  fi
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --lang)
      if [ "$#" -lt 2 ]; then
        echo "[quickstart-sqs-sns] ERROR: --lang requires a value" >&2
        exit 2
      fi
      LANGS="$2"
      shift 2
      ;;
    --endpoint)
      if [ "$#" -lt 2 ] || [ -z "$2" ]; then
        echo "[quickstart-sqs-sns] ERROR: --endpoint requires a non-empty value" >&2
        exit 2
      fi
      ENDPOINT="$2"
      shift 2
      ;;
    --no-compose)
      NO_COMPOSE=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

RUN_PYTHON=0
RUN_GO=0

if [ -z "$LANGS" ] || [[ "$LANGS" == *, ]]; then
  echo "[quickstart-sqs-sns] ERROR: --lang value cannot be empty or end with ','" >&2
  exit 2
fi

IFS=',' read -r -a LANG_ITEMS <<< "$LANGS"
for raw_lang in "${LANG_ITEMS[@]}"; do
  lang="${raw_lang#"${raw_lang%%[![:space:]]*}"}"
  lang="${lang%"${lang##*[![:space:]]}"}"
  case "$lang" in
    all)
      RUN_PYTHON=1
      RUN_GO=1
      ;;
    python)
      RUN_PYTHON=1
      ;;
    go)
      RUN_GO=1
      ;;
    *)
      echo "[quickstart-sqs-sns] ERROR: unsupported --lang value '$lang' (expected all, python, or go)" >&2
      exit 2
      ;;
  esac
done

require_cmd curl
if [ "$NO_COMPOSE" -eq 0 ]; then
  require_cmd docker "or pass --no-compose"
fi
if [ "$RUN_PYTHON" -eq 1 ]; then
  require_cmd python3 "required for python snippet"
fi
if [ "$RUN_GO" -eq 1 ]; then
  require_cmd "$GO_BIN" "required for go snippet"
fi

cleanup() {
  if [ "$COMPOSE_STARTED_BY_SCRIPT" -eq 1 ]; then
    docker compose -f "$SCRIPT_DIR/docker-compose.yml" down -v --remove-orphans >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

if [ "$NO_COMPOSE" -eq 0 ]; then
  running_containers="$(docker compose -f "$SCRIPT_DIR/docker-compose.yml" ps --status running -q 2>/dev/null || true)"
  if [ -n "$running_containers" ]; then
    echo "[quickstart-sqs-sns] Reusing already-running Docker Compose stack (will not tear down on exit)..."
    COMPOSE_STARTED_BY_SCRIPT=0
  else
    echo "[quickstart-sqs-sns] Starting Docker Compose stack..."
    COMPOSE_STARTED_BY_SCRIPT=1
    docker compose -f "$SCRIPT_DIR/docker-compose.yml" up -d --build
  fi
  echo "[quickstart-sqs-sns] Waiting for ${ENDPOINT%/}/healthz/ready..."
  ready=0
  for _ in $(seq 1 60); do
    if curl -fsS "${ENDPOINT%/}/healthz/ready" >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 1
  done
  if [ "$ready" -ne 1 ]; then
    echo "[quickstart-sqs-sns] Bridge failed to become ready" >&2
    docker compose -f "$SCRIPT_DIR/docker-compose.yml" logs --tail=50 >&2 || true
    exit 1
  fi
fi

export AWS_ENDPOINT_URL_SQS="$ENDPOINT"
export AWS_ENDPOINT_URL_SNS="$ENDPOINT"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-test}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-test}"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"

ran=0
if [ "$RUN_PYTHON" -eq 1 ]; then
  echo "[quickstart-sqs-sns] Running Python snippet..."
  (cd "$SCRIPT_DIR/snippets/python" && QUICKSTART_RUN_ID="${RUN_ID}-py" python3 quickstart.py)
  ran=$((ran + 1))
fi

if [ "$RUN_GO" -eq 1 ]; then
  echo "[quickstart-sqs-sns] Running Go snippet..."
  (cd "$SCRIPT_DIR/snippets/go" && QUICKSTART_RUN_ID="${RUN_ID}-go" GOWORK=off GOTOOLCHAIN=local "$GO_BIN" run .)
  ran=$((ran + 1))
fi

echo "[quickstart-sqs-sns] PASSED (${ran} language snippet(s))"
