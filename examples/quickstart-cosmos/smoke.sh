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

ENDPOINT="${COSMOS_ENDPOINT:-https://127.0.0.1:8082/}"
KEY="${COSMOS_KEY:-C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw==}"
NO_COMPOSE=0
SKIP_PEM_FETCH=0
RUN_ID="qs-$(date +%s)-$$"

while [ "$#" -gt 0 ]; do
  case "$1" in
    --endpoint)
      ENDPOINT="${2:?missing endpoint URL}"
      shift 2
      ;;
    --key)
      KEY="${2:?missing cosmos key}"
      shift 2
      ;;
    --no-compose)
      NO_COMPOSE=1
      shift
      ;;
    --skip-pem-fetch)
      SKIP_PEM_FETCH=1
      shift
      ;;
    *)
      echo "Unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

WORK_TMP="$(mktemp -d)"
cleanup() {
  rm -rf "$WORK_TMP"
  if [ "$NO_COMPOSE" -eq 0 ]; then
    docker compose -f "$SCRIPT_DIR/docker-compose.yml" down -v --remove-orphans >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

if [ "$NO_COMPOSE" -eq 0 ]; then
  echo "[quickstart-cosmos] Starting Docker Compose stack..."
  docker compose -f "$SCRIPT_DIR/docker-compose.yml" up -d --build
  echo "[quickstart-cosmos] Waiting for ${ENDPOINT%/}/_explorer/emulator.pem..."
  ready=0
  for _ in $(seq 1 60); do
    if curl -fsSk "${ENDPOINT%/}/_explorer/emulator.pem" -o "$WORK_TMP/emulator.pem" >/dev/null 2>&1 && [ -s "$WORK_TMP/emulator.pem" ]; then
      if curl -fsS --cacert "$WORK_TMP/emulator.pem" "${ENDPOINT%/}/healthz/ready" >/dev/null 2>&1; then
        ready=1
        break
      fi
    fi
    sleep 1
  done
  if [ "$ready" -ne 1 ]; then
    echo "[quickstart-cosmos] Bridge failed to become ready" >&2
    docker compose -f "$SCRIPT_DIR/docker-compose.yml" logs --tail=50 >&2 || true
    exit 1
  fi
elif [ "$SKIP_PEM_FETCH" -eq 0 ]; then
  curl -fsSk "${ENDPOINT%/}/_explorer/emulator.pem" -o "$WORK_TMP/emulator.pem"
fi

export COSMOS_ENDPOINT="$ENDPOINT"
export COSMOS_KEY="$KEY"

if [ "$SKIP_PEM_FETCH" -eq 0 ] && [ -s "$WORK_TMP/emulator.pem" ]; then
  export COSMOS_PEM_PATH="$WORK_TMP/emulator.pem"
  export REQUESTS_CA_BUNDLE="$WORK_TMP/emulator.pem"
  export NODE_EXTRA_CA_CERTS="$WORK_TMP/emulator.pem"
  if [ -n "${JAVA_HOME:-}" ] && [ -f "$JAVA_HOME/lib/security/cacerts" ]; then
    cp "$JAVA_HOME/lib/security/cacerts" "$WORK_TMP/truststore.jks"
    chmod 644 "$WORK_TMP/truststore.jks"
    keytool -importcert -noprompt -alias cosmos-bridge \
      -file "$WORK_TMP/emulator.pem" \
      -keystore "$WORK_TMP/truststore.jks" \
      -storepass changeit >/dev/null
    export MAVEN_OPTS="${MAVEN_OPTS:-} -Djavax.net.ssl.trustStore=$WORK_TMP/truststore.jks -Djavax.net.ssl.trustStorePassword=changeit"
  else
    keytool -importcert -noprompt -alias cosmos-bridge \
      -file "$WORK_TMP/emulator.pem" \
      -keystore "$WORK_TMP/truststore.p12" \
      -storetype PKCS12 \
      -storepass changeit >/dev/null
    (cd "$SCRIPT_DIR/snippets/java" && mvn -q compile)
    export MAVEN_OPTS="${MAVEN_OPTS:-} -Djavax.net.ssl.trustStore=$WORK_TMP/truststore.p12 -Djavax.net.ssl.trustStorePassword=changeit"
  fi
fi

echo "[quickstart-cosmos] Running Python snippet..."
(cd "$SCRIPT_DIR/snippets/python" && QUICKSTART_RUN_ID="${RUN_ID}-py" uv run python quickstart.py)

echo "[quickstart-cosmos] Running TypeScript snippet..."
(cd "$SCRIPT_DIR/snippets/typescript" && pnpm install --no-frozen-lockfile --silent && pnpm exec tsc --skipLibCheck --target es2022 --module nodenext --moduleResolution nodenext --outDir dist quickstart.ts && QUICKSTART_RUN_ID="${RUN_ID}-ts" node dist/quickstart.js)

echo "[quickstart-cosmos] Running Java snippet..."
(cd "$SCRIPT_DIR/snippets/java" && QUICKSTART_RUN_ID="${RUN_ID}-java" mvn -q compile exec:java)

echo "[quickstart-cosmos] Running .NET snippet..."
(cd "$SCRIPT_DIR/snippets/dotnet" && QUICKSTART_RUN_ID="${RUN_ID}-dotnet" dotnet run --nologo)

echo "[quickstart-cosmos] Running Go snippet..."
(cd "$SCRIPT_DIR/snippets/go" && QUICKSTART_RUN_ID="${RUN_ID}-go" GOWORK=off GOTOOLCHAIN=local "$GO_BIN" run .)

echo "[quickstart-cosmos] ALL 5 LANGUAGES PASSED"
