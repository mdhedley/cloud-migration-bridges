#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export PATH="$PATH:$HOME/.local/bin:$HOME/.local/go/bin:$HOME/.local/dotnet:$HOME/.local/share/pnpm"
if [ -z "${JAVA_HOME:-}" ] && [ -d "$HOME/.local/jdk-21" ]; then
  export JAVA_HOME="$HOME/.local/jdk-21"
fi
if [ -n "${JAVA_HOME:-}" ] && [ -d "$JAVA_HOME/bin" ] && [[ ":$PATH:" != *":$JAVA_HOME/bin:"* ]]; then
  export PATH="$PATH:$JAVA_HOME/bin"
fi
if [ -z "${DOTNET_ROOT:-}" ] && [ -d "$HOME/.local/dotnet" ]; then
  export DOTNET_ROOT="$HOME/.local/dotnet"
fi
GO_BIN="${GO:-go}"

ENDPOINT="${AWS_ENDPOINT_URL_DYNAMODB:-http://127.0.0.1:8081}"
NO_COMPOSE=0
LANGS="all"
RUN_ID="qs-$(date +%s)-$$"
COMPOSE_STARTED_BY_SCRIPT=0

usage() {
  cat <<'EOF'
Usage: smoke.sh [OPTIONS]

Run DynamoDB quickstart snippets against the aws-dynamodb bridge.

Options:
  --lang <langs>     Comma-separated languages to run:
                     all | python | typescript | java | dotnet | go
                     (default: all)
  --endpoint <url>   Bridge endpoint URL (default: $AWS_ENDPOINT_URL_DYNAMODB or http://127.0.0.1:8081)
  --no-compose       Skip Docker Compose startup/teardown and target an existing bridge
  -h, --help         Print this help message and exit 0
EOF
}

require_cmd() {
  local cmd="$1"
  local hint="${2:-}"
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "[quickstart-dynamodb] ERROR: required command '$cmd' not found in PATH${hint:+ ($hint)}" >&2
    exit 1
  fi
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --lang)
      if [ "$#" -lt 2 ]; then
        echo "[quickstart-dynamodb] ERROR: --lang requires a value" >&2
        exit 2
      fi
      LANGS="$2"
      shift 2
      ;;
    --endpoint)
      if [ "$#" -lt 2 ] || [ -z "$2" ]; then
        echo "[quickstart-dynamodb] ERROR: --endpoint requires a non-empty value" >&2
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
RUN_TYPESCRIPT=0
RUN_JAVA=0
RUN_DOTNET=0
RUN_GO=0

if [ -z "$LANGS" ] || [[ "$LANGS" == *, ]]; then
  echo "[quickstart-dynamodb] ERROR: --lang value cannot be empty or end with ','" >&2
  exit 2
fi

IFS=',' read -r -a LANG_ITEMS <<< "$LANGS"
for raw_lang in "${LANG_ITEMS[@]}"; do
  lang="${raw_lang#"${raw_lang%%[![:space:]]*}"}"
  lang="${lang%"${lang##*[![:space:]]}"}"
  case "$lang" in
    all)
      RUN_PYTHON=1
      RUN_TYPESCRIPT=1
      RUN_JAVA=1
      RUN_DOTNET=1
      RUN_GO=1
      ;;
    python)
      RUN_PYTHON=1
      ;;
    typescript)
      RUN_TYPESCRIPT=1
      ;;
    java)
      RUN_JAVA=1
      ;;
    dotnet)
      RUN_DOTNET=1
      ;;
    go)
      RUN_GO=1
      ;;
    *)
      echo "[quickstart-dynamodb] ERROR: unsupported --lang value '$lang' (expected all, python, typescript, java, dotnet, or go)" >&2
      exit 2
      ;;
  esac
done

require_cmd curl
if [ "$NO_COMPOSE" -eq 0 ]; then
  require_cmd docker "or pass --no-compose"
fi
if [ "$RUN_PYTHON" -eq 1 ]; then
  require_cmd uv "required for python snippet"
fi
if [ "$RUN_TYPESCRIPT" -eq 1 ]; then
  require_cmd pnpm "required for typescript snippet"
  require_cmd node "required for typescript snippet"
fi
if [ "$RUN_JAVA" -eq 1 ]; then
  require_cmd mvn "required for java snippet"
  require_cmd java "required for java snippet"
fi
if [ "$RUN_DOTNET" -eq 1 ]; then
  require_cmd dotnet "required for dotnet snippet"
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
    echo "[quickstart-dynamodb] Reusing already-running Docker Compose stack (will not tear down on exit)..."
    COMPOSE_STARTED_BY_SCRIPT=0
  else
    echo "[quickstart-dynamodb] Starting Docker Compose stack..."
    COMPOSE_STARTED_BY_SCRIPT=1
    docker compose -f "$SCRIPT_DIR/docker-compose.yml" up -d --build
  fi
  echo "[quickstart-dynamodb] Waiting for ${ENDPOINT%/}/healthz/ready..."
  ready=0
  for _ in $(seq 1 60); do
    if curl -fsS "${ENDPOINT%/}/healthz/ready" >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 1
  done
  if [ "$ready" -ne 1 ]; then
    echo "[quickstart-dynamodb] Bridge failed to become ready" >&2
    docker compose -f "$SCRIPT_DIR/docker-compose.yml" logs --tail=50 >&2 || true
    exit 1
  fi
fi

export AWS_ENDPOINT_URL_DYNAMODB="$ENDPOINT"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-test}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-test}"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"

ran=0
if [ "$RUN_PYTHON" -eq 1 ]; then
  echo "[quickstart-dynamodb] Running Python snippet..."
  (cd "$SCRIPT_DIR/snippets/python" && QUICKSTART_RUN_ID="${RUN_ID}-py" uv run python quickstart.py)
  ran=$((ran + 1))
fi

if [ "$RUN_TYPESCRIPT" -eq 1 ]; then
  echo "[quickstart-dynamodb] Running TypeScript snippet..."
  (cd "$SCRIPT_DIR/snippets/typescript" && pnpm install --no-frozen-lockfile --silent && pnpm exec tsc --skipLibCheck --target es2022 --module nodenext --moduleResolution nodenext --outDir dist quickstart.ts && QUICKSTART_RUN_ID="${RUN_ID}-ts" node dist/quickstart.js)
  ran=$((ran + 1))
fi

if [ "$RUN_JAVA" -eq 1 ]; then
  echo "[quickstart-dynamodb] Running Java snippet..."
  (cd "$SCRIPT_DIR/snippets/java" && QUICKSTART_RUN_ID="${RUN_ID}-java" mvn -q compile exec:java)
  ran=$((ran + 1))
fi

if [ "$RUN_DOTNET" -eq 1 ]; then
  echo "[quickstart-dynamodb] Running .NET snippet..."
  (cd "$SCRIPT_DIR/snippets/dotnet" && QUICKSTART_RUN_ID="${RUN_ID}-dotnet" dotnet run --nologo)
  ran=$((ran + 1))
fi

if [ "$RUN_GO" -eq 1 ]; then
  echo "[quickstart-dynamodb] Running Go snippet..."
  (cd "$SCRIPT_DIR/snippets/go" && QUICKSTART_RUN_ID="${RUN_ID}-go" GOWORK=off GOTOOLCHAIN=local "$GO_BIN" run .)
  ran=$((ran + 1))
fi

echo "[quickstart-dynamodb] PASSED (${ran} language snippet(s))"
