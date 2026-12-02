#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
export PATH="$PATH:$HOME/.local/bin:$HOME/.local/go/bin:$HOME/.local/dotnet"
GO_BIN="${GO:-go}"

UPSTREAM_REPO="https://github.com/Azure-Samples/azure-cosmos-db-sql-api-nodejs-todo-app.git"
UPSTREAM_SHA="ee25f0009edbb2585bb37ad5d00f2feed715937d"

MODE="local"
GCP_PROJECT="demo-project"
APP_PORT="3000"
KEEP=0

while [ "$#" -gt 0 ]; do
  case "$1" in
    --local)
      MODE="local"
      shift
      ;;
    --gcp-project)
      MODE="gcp"
      GCP_PROJECT="${2:?missing GCP project ID}"
      shift 2
      ;;
    --port)
      APP_PORT="${2:?missing port}"
      shift 2
      ;;
    --keep)
      KEEP=1
      shift
      ;;
    *)
      echo "Unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

WORK_DIR="$(mktemp -d)"
UPSTREAM_DIR="$WORK_DIR/azure-cosmos-db-sql-api-nodejs-todo-app"
APP_PID=""
BRIDGE_PID=""

cleanup() {
  if [ "$KEEP" -eq 1 ]; then
    echo "[hero-cosmos] --keep specified; workspace preserved at $WORK_DIR"
    return
  fi
  [ -n "$APP_PID" ] && kill "$APP_PID" 2>/dev/null || true
  [ -n "$BRIDGE_PID" ] && kill "$BRIDGE_PID" 2>/dev/null || true
  if [ "$MODE" = "local" ]; then
    docker compose -f "$SCRIPT_DIR/docker-compose.yml" --profile cosmos down -v --remove-orphans >/dev/null 2>&1 || true
  fi
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

echo "[hero-cosmos] Cloning pinned upstream commit $UPSTREAM_SHA..."
git clone -q --depth 1 "$UPSTREAM_REPO" "$UPSTREAM_DIR"
git -C "$UPSTREAM_DIR" fetch -q --depth 1 origin "$UPSTREAM_SHA"
git -C "$UPSTREAM_DIR" checkout -q "$UPSTREAM_SHA"

if [ -n "$(git -C "$UPSTREAM_DIR" status --porcelain)" ] || [ -n "$(git -C "$UPSTREAM_DIR" diff)" ]; then
  echo "[hero-cosmos] ERROR: upstream clone is dirty before start" >&2
  exit 1
fi

if [ "$MODE" = "local" ]; then
  echo "[hero-cosmos] Starting Firestore emulator + azure-cosmos-nosql HTTPS bridge..."
  docker compose -f "$SCRIPT_DIR/docker-compose.yml" --profile cosmos up -d --build
  ready=0
  for _ in $(seq 1 60); do
    if curl -fsSk https://127.0.0.1:8082/_explorer/emulator.pem -o "$WORK_DIR/emulator.pem" >/dev/null 2>&1 && [ -s "$WORK_DIR/emulator.pem" ]; then
      if curl -fsS --cacert "$WORK_DIR/emulator.pem" https://127.0.0.1:8082/healthz/ready >/dev/null 2>&1; then
        ready=1
        break
      fi
    fi
    sleep 1
  done
  if [ "$ready" -ne 1 ]; then
    echo "[hero-cosmos] Bridge failed readiness check" >&2
    docker compose -f "$SCRIPT_DIR/docker-compose.yml" --profile cosmos logs --tail=50 >&2 || true
    exit 1
  fi
else
  echo "[hero-cosmos] Starting azure-cosmos-nosql HTTPS bridge against live GCP project '$GCP_PROJECT'..."
  (cd "$REPO_ROOT/bridges" && GOWORK=off GOTOOLCHAIN=local CGO_ENABLED=0 "$GO_BIN" build -o "$WORK_DIR/azure-cosmos-nosql" ./cmd/azure-cosmos-nosql)
  AUTH_MODE=WORKLOAD_PASSTHROUGH AUTO_PROVISION_DEV=true ALLOW_DESTRUCTIVE_DEV=true \
    BRIDGE_TLS_AUTO_SELF_SIGNED=true GCP_PROJECT_ID="$GCP_PROJECT" BRIDGE_LISTEN_ADDR="127.0.0.1:8082" \
    "$WORK_DIR/azure-cosmos-nosql" > "$WORK_DIR/bridge.log" 2>&1 &
  BRIDGE_PID=$!
  ready=0
  for _ in $(seq 1 30); do
    if curl -fsSk https://127.0.0.1:8082/_explorer/emulator.pem -o "$WORK_DIR/emulator.pem" >/dev/null 2>&1 && [ -s "$WORK_DIR/emulator.pem" ]; then
      if curl -fsS --cacert "$WORK_DIR/emulator.pem" https://127.0.0.1:8082/healthz/ready >/dev/null 2>&1; then
        ready=1
        break
      fi
    fi
    sleep 1
  done
  if [ "$ready" -ne 1 ]; then
    echo "[hero-cosmos] Live-GCP bridge failed readiness check" >&2
    cat "$WORK_DIR/bridge.log" >&2 || true
    exit 1
  fi
fi

echo "[hero-cosmos] Installing Node dependencies with npm ci (preserving upstream lockfile)..."
(cd "$UPSTREAM_DIR" && npm ci --no-audit --no-fund --silent)

# External preload shim to handle upstream's Windows-cased require("../models/TaskDao")
# on case-sensitive Linux filesystems without modifying any file inside the upstream repo.
cat > "$WORK_DIR/case-shim.js" <<'EOF'
const Module = require("module");
const orig = Module._resolveFilename;
Module._resolveFilename = function(request, parent, isMain, options) {
  if (request === "../models/TaskDao") request = "../models/taskDao";
  return orig.call(this, request, parent, isMain, options);
};
EOF

echo "[hero-cosmos] Starting unmodified ToDo app on http://127.0.0.1:${APP_PORT}..."
(
  cd "$UPSTREAM_DIR"
  HOST="https://localhost:8082/" \
  PORT="$APP_PORT" \
  NODE_EXTRA_CA_CERTS="$WORK_DIR/emulator.pem" \
  exec node -r "$WORK_DIR/case-shim.js" ./src/bin/www
) > "$WORK_DIR/app.log" 2>&1 &
APP_PID=$!

app_ready=0
for _ in $(seq 1 30); do
  if curl -fsS "http://127.0.0.1:${APP_PORT}/" >/dev/null 2>&1; then
    app_ready=1
    break
  fi
  sleep 1
done
if [ "$app_ready" -ne 1 ]; then
  echo "[hero-cosmos] ToDo app failed to start" >&2
  cat "$WORK_DIR/app.log" >&2 || true
  exit 1
fi

echo "[hero-cosmos] Running GET / -> POST /addtask -> POST /completetask smoke test..."
TASK_NAME="HeroTask-${$}"
curl -fsS -X POST -d "name=${TASK_NAME}&category=Migration" "http://127.0.0.1:${APP_PORT}/addtask" >/dev/null
HTML="$(curl -fsS "http://127.0.0.1:${APP_PORT}/")"
if ! echo "$HTML" | grep -q "$TASK_NAME"; then
  echo "[hero-cosmos] ERROR: Added task '$TASK_NAME' not rendered on GET /" >&2
  exit 1
fi

TASK_ID="$(echo "$HTML" | sed -n 's/.*type="checkbox" name="\([^"]*\)".*/\1/p' | head -n1)"
if [ -z "$TASK_ID" ]; then
  echo "[hero-cosmos] ERROR: Could not extract checkbox task ID from HTML" >&2
  exit 1
fi

HTTP_CODE="$(curl -sS -o /dev/null -w "%{http_code}" -X POST -d "${TASK_ID}=true" "http://127.0.0.1:${APP_PORT}/completetask")"
if [ "$HTTP_CODE" != "302" ] && [ "$HTTP_CODE" != "200" ]; then
  echo "[hero-cosmos] ERROR: POST /completetask returned HTTP $HTTP_CODE" >&2
  cat "$WORK_DIR/app.log" >&2 || true
  exit 1
fi

AFTER="$(curl -fsS "http://127.0.0.1:${APP_PORT}/")"
if echo "$AFTER" | grep -q "$TASK_NAME"; then
  echo "[hero-cosmos] ERROR: Completed task '$TASK_NAME' still listed as incomplete" >&2
  exit 1
fi
echo "[hero-cosmos] CRUD + completetask passed (task_id=$TASK_ID)"

echo "[hero-cosmos] Verifying direct native Firestore coexistence readback..."
python3 - <<PY
import json
import subprocess
import urllib.request

mode = "${MODE}"
project = "${GCP_PROJECT}"
url = f"http://127.0.0.1:18080/v1/projects/{project}/databases/(default)/documents/Items"
headers = {}
if mode == "gcp":
    url = f"https://firestore.googleapis.com/v1/projects/{project}/databases/(default)/documents/Items"
    tok = subprocess.check_output(["gcloud", "auth", "application-default", "print-access-token"], text=True).strip()
    headers["Authorization"] = f"Bearer {tok}"

req = urllib.request.Request(url, headers=headers)
with urllib.request.urlopen(req, timeout=10) as resp:
    data = json.loads(resp.read().decode("utf-8"))

docs = data.get("documents", [])
match = None
for d in docs:
    fields = d.get("fields", {})
    if fields.get("id", {}).get("stringValue") == "${TASK_ID}":
        match = fields
        break
assert match is not None, f"Firestore document not found for id=${TASK_ID} in {docs}"
assert match.get("name", {}).get("stringValue") == "${TASK_NAME}", match
assert match.get("completed", {}).get("booleanValue") is True, match
print("[hero-cosmos] Native Firestore BILINGUAL_NATIVE coexistence verified!")
PY

if [ -n "$(git -C "$UPSTREAM_DIR" status --porcelain)" ] || [ -n "$(git -C "$UPSTREAM_DIR" diff)" ]; then
  echo "[hero-cosmos] ERROR: upstream clone was modified!" >&2
  exit 1
fi

echo "[hero-cosmos] HERO DEMO PASSED (zero upstream diffs)"
