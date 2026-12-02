#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export PATH="$PATH:$HOME/.local/bin:$HOME/.local/go/bin:$HOME/.local/dotnet"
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
RUN_ID="qs-$(date +%s)-$$"

while [ "$#" -gt 0 ]; do
  case "$1" in
    --endpoint)
      ENDPOINT="${2:?missing endpoint URL}"
      shift 2
      ;;
    --no-compose)
      NO_COMPOSE=1
      shift
      ;;
    *)
      echo "Unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

cleanup() {
  if [ "$NO_COMPOSE" -eq 0 ]; then
    docker compose -f "$SCRIPT_DIR/docker-compose.yml" down -v --remove-orphans >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

if [ "$NO_COMPOSE" -eq 0 ]; then
  echo "[quickstart-dynamodb] Starting Docker Compose stack..."
  docker compose -f "$SCRIPT_DIR/docker-compose.yml" up -d --build
  echo "[quickstart-dynamodb] Waiting for ${ENDPOINT}/healthz/ready..."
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

echo "[quickstart-dynamodb] Running Python snippet..."
(cd "$SCRIPT_DIR/snippets/python" && QUICKSTART_RUN_ID="${RUN_ID}-py" uv run python quickstart.py)

echo "[quickstart-dynamodb] Running TypeScript snippet..."
(cd "$SCRIPT_DIR/snippets/typescript" && pnpm install --no-frozen-lockfile --silent && pnpm exec tsc --skipLibCheck --target es2022 --module nodenext --moduleResolution nodenext --outDir dist quickstart.ts && QUICKSTART_RUN_ID="${RUN_ID}-ts" node dist/quickstart.js)

echo "[quickstart-dynamodb] Running Java snippet..."
(cd "$SCRIPT_DIR/snippets/java" && QUICKSTART_RUN_ID="${RUN_ID}-java" mvn -q compile exec:java)

echo "[quickstart-dynamodb] Running .NET snippet..."
(cd "$SCRIPT_DIR/snippets/dotnet" && QUICKSTART_RUN_ID="${RUN_ID}-dotnet" dotnet run --nologo)

echo "[quickstart-dynamodb] Running Go snippet..."
(cd "$SCRIPT_DIR/snippets/go" && QUICKSTART_RUN_ID="${RUN_ID}-go" GOWORK=off GOTOOLCHAIN=local "$GO_BIN" run .)

echo "[quickstart-dynamodb] ALL 5 LANGUAGES PASSED"
