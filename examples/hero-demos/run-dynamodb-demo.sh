#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
export PATH="$PATH:$HOME/.local/bin:$HOME/.local/go/bin:$HOME/.local/dotnet"
GO_BIN="${GO:-go}"

UPSTREAM_REPO="https://github.com/awsdocs/aws-doc-sdk-examples.git"
UPSTREAM_SHA="7534a45813c46ea0ea915f150286fc2b7764fd0f"
TABLE_NAME="doc-example-work-item-tracker"

MODE="local"
GCP_PROJECT="demo-project"
WITH_UI=0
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
    --with-ui)
      WITH_UI=1
      shift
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
UPSTREAM_DIR="$WORK_DIR/aws-doc-sdk-examples"
FLASK_PID=""
BRIDGE_PID=""
UI_PID=""

cleanup() {
  if [ "$KEEP" -eq 1 ]; then
    echo "[hero-dynamodb] --keep specified; workspace preserved at $WORK_DIR"
    return
  fi
  [ -n "$UI_PID" ] && kill "$UI_PID" 2>/dev/null || true
  [ -n "$FLASK_PID" ] && kill "$FLASK_PID" 2>/dev/null || true
  [ -n "$BRIDGE_PID" ] && kill "$BRIDGE_PID" 2>/dev/null || true
  if [ "$MODE" = "local" ]; then
    docker compose -f "$SCRIPT_DIR/docker-compose.yml" --profile dynamodb down -v --remove-orphans >/dev/null 2>&1 || true
  fi
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

echo "[hero-dynamodb] Sparse-cloning pinned upstream commit $UPSTREAM_SHA..."
git init -q "$UPSTREAM_DIR"
git -C "$UPSTREAM_DIR" remote add origin "$UPSTREAM_REPO"
git -C "$UPSTREAM_DIR" config extensions.partialClone origin
git -C "$UPSTREAM_DIR" sparse-checkout init --cone
git -C "$UPSTREAM_DIR" sparse-checkout set python/cross_service/dynamodb_item_tracker resources/clients/react/elwing
git -C "$UPSTREAM_DIR" fetch -q --depth 1 --filter=blob:none origin "$UPSTREAM_SHA"
git -C "$UPSTREAM_DIR" checkout -q FETCH_HEAD

if [ -n "$(git -C "$UPSTREAM_DIR" status --porcelain)" ] || [ -n "$(git -C "$UPSTREAM_DIR" diff)" ]; then
  echo "[hero-dynamodb] ERROR: upstream clone is dirty before start" >&2
  exit 1
fi

if [ "$MODE" = "local" ]; then
  echo "[hero-dynamodb] Starting Firestore emulator + aws-dynamodb bridge..."
  docker compose -f "$SCRIPT_DIR/docker-compose.yml" --profile dynamodb up -d --build
  ready=0
  for _ in $(seq 1 60); do
    if curl -fsS http://127.0.0.1:8081/healthz/ready >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 1
  done
  if [ "$ready" -ne 1 ]; then
    echo "[hero-dynamodb] Bridge failed readiness check" >&2
    docker compose -f "$SCRIPT_DIR/docker-compose.yml" --profile dynamodb logs --tail=50 >&2 || true
    exit 1
  fi
else
  echo "[hero-dynamodb] Starting aws-dynamodb bridge against live GCP project '$GCP_PROJECT'..."
  (cd "$REPO_ROOT/bridges" && GOWORK=off GOTOOLCHAIN=local CGO_ENABLED=0 "$GO_BIN" build -o "$WORK_DIR/aws-dynamodb" ./cmd/aws-dynamodb)
  AUTH_MODE=WORKLOAD_PASSTHROUGH AUTO_PROVISION_DEV=true ALLOW_DESTRUCTIVE_DEV=true \
    GCP_PROJECT_ID="$GCP_PROJECT" BRIDGE_LISTEN_ADDR="127.0.0.1:8081" \
    "$WORK_DIR/aws-dynamodb" > "$WORK_DIR/bridge.log" 2>&1 &
  BRIDGE_PID=$!
  ready=0
  for _ in $(seq 1 30); do
    if curl -fsS http://127.0.0.1:8081/healthz/ready >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 1
  done
  if [ "$ready" -ne 1 ]; then
    echo "[hero-dynamodb] Live-GCP bridge failed readiness check" >&2
    cat "$WORK_DIR/bridge.log" >&2 || true
    exit 1
  fi
fi

echo "[hero-dynamodb] Setting up isolated Python venv..."
APP_DIR="$UPSTREAM_DIR/python/cross_service/dynamodb_item_tracker"
uv venv -q "$WORK_DIR/venv"
uv pip install -q --python "$WORK_DIR/venv/bin/python" -r "$APP_DIR/requirements.txt"

export AWS_ENDPOINT_URL_DYNAMODB="http://127.0.0.1:8081"
export AWS_ACCESS_KEY_ID="test"
export AWS_SECRET_ACCESS_KEY="test"
export AWS_DEFAULT_REGION="us-east-1"

echo "[hero-dynamodb] Creating table '$TABLE_NAME'..."
"$WORK_DIR/venv/bin/python" - <<PY
import boto3
from botocore.exceptions import ClientError

ddb = boto3.client("dynamodb", endpoint_url="http://127.0.0.1:8081")
try:
    ddb.create_table(
        TableName="${TABLE_NAME}",
        AttributeDefinitions=[{"AttributeName": "iditem", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "iditem", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
    )
except ClientError as exc:
    if exc.response["Error"]["Code"] != "ResourceInUseException":
        raise
PY

echo "[hero-dynamodb] Starting unmodified Flask dynamodb_item_tracker on :8080..."
PYTHONPATH="$APP_DIR" "$WORK_DIR/venv/bin/python" -c \
  "from app import create_app; create_app({'TABLE_NAME': '${TABLE_NAME}', 'SENDER_EMAIL': 'demo@example.com', 'SECRET_KEY': 'hero-demo'}).run(host='127.0.0.1', port=8080)" \
  > "$WORK_DIR/flask.log" 2>&1 &
FLASK_PID=$!

flask_ready=0
for _ in $(seq 1 30); do
  if curl -fsS "http://127.0.0.1:8080/api/items?archived=false" >/dev/null 2>&1; then
    flask_ready=1
    break
  fi
  sleep 1
done
if [ "$flask_ready" -ne 1 ]; then
  echo "[hero-dynamodb] Flask app failed to start" >&2
  cat "$WORK_DIR/flask.log" >&2 || true
  exit 1
fi

echo "[hero-dynamodb] Running CRUD + :archive smoke test..."
ITEM_ID="$("$WORK_DIR/venv/bin/python" - <<'PY'
import json
import urllib.request

def req(method, url, data=None):
    headers = {"Content-Type": "application/json"} if data is not None else {}
    raw = json.dumps(data).encode("utf-8") if data is not None else None
    r = urllib.request.Request(url, data=raw, headers=headers, method=method)
    with urllib.request.urlopen(r, timeout=10) as resp:
        body = resp.read().decode("utf-8")
        return resp.status, (json.loads(body) if body else None)

st, item_id = req("POST", "http://127.0.0.1:8080/api/items", {
    "name": "hero-user",
    "guide": "python",
    "description": "Migrate DynamoDB item tracker",
    "status": "open",
    "archived": False,
})
assert st == 200 and isinstance(item_id, str) and len(item_id) > 0, (st, item_id)

st, active = req("GET", "http://127.0.0.1:8080/api/items?archived=false")
assert st == 200 and any(x["id"] == item_id and x["archived"] is False for x in active), active

st, fetched = req("GET", f"http://127.0.0.1:8080/api/items/{item_id}")
assert st == 200 and len(fetched) == 1 and fetched[0]["id"] == item_id, fetched

st, archived_id = req("PUT", f"http://127.0.0.1:8080/api/items/{item_id}:archive", {})
assert st == 200 and archived_id == item_id, (st, archived_id)

st, archived = req("GET", "http://127.0.0.1:8080/api/items?archived=true")
assert st == 200 and any(x["id"] == item_id and x["archived"] is True for x in archived), archived
print(item_id)
PY
)"
echo "[hero-dynamodb] CRUD + :archive passed (iditem=$ITEM_ID)"

echo "[hero-dynamodb] Verifying direct native Firestore coexistence readback..."
"$WORK_DIR/venv/bin/python" - <<PY
import json
import subprocess
import urllib.request

mode = "${MODE}"
project = "${GCP_PROJECT}"
url = f"http://127.0.0.1:18080/v1/projects/{project}/databases/(default)/documents/${TABLE_NAME}"
headers = {}
if mode == "gcp":
    url = f"https://firestore.googleapis.com/v1/projects/{project}/databases/(default)/documents/${TABLE_NAME}"
    tok = subprocess.check_output(["gcloud", "auth", "application-default", "print-access-token"], text=True).strip()
    headers["Authorization"] = f"Bearer {tok}"

req = urllib.request.Request(url, headers=headers)
with urllib.request.urlopen(req, timeout=10) as resp:
    data = json.loads(resp.read().decode("utf-8"))

docs = data.get("documents", [])
match = None
for d in docs:
    fields = d.get("fields", {})
    if fields.get("iditem", {}).get("stringValue") == "${ITEM_ID}":
        match = fields
        break
assert match is not None, f"Firestore document not found for iditem=${ITEM_ID} in {docs}"
assert match.get("archived", {}).get("booleanValue") is True, match
assert match.get("description", {}).get("stringValue") == "Migrate DynamoDB item tracker", match
print("[hero-dynamodb] Native Firestore BILINGUAL_NATIVE coexistence verified!")
PY

if [ -n "$(git -C "$UPSTREAM_DIR" status --porcelain)" ] || [ -n "$(git -C "$UPSTREAM_DIR" diff)" ]; then
  echo "[hero-dynamodb] ERROR: upstream clone was modified!" >&2
  exit 1
fi

if [ "$WITH_UI" -eq 1 ]; then
  echo "[hero-dynamodb] Starting React elwing UI on http://127.0.0.1:3000..."
  (cd "$UPSTREAM_DIR/resources/clients/react/elwing" && npm ci --no-audit --no-fund --silent && BROWSER=none npm start > "$WORK_DIR/ui.log" 2>&1) &
  UI_PID=$!
fi

echo "[hero-dynamodb] HERO DEMO PASSED (zero upstream diffs)"
