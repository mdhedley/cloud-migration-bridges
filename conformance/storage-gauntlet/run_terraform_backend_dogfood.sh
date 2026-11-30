#!/usr/bin/env bash
# Real Terraform S3 + DynamoDB Remote State & Lock Dogfood Suite (F40).
# Pre-creates tf-state-dogfood (S3) and tf-locks-dogfood (DDB, PK LockID S),
# writes ephemeral HCL with built-in terraform_data + local-exec sleep 4,
# runs terraform init, launches two concurrent terraform apply processes,
# asserts #2 fails fast with ConditionalCheckFailedException + #1 lock info,
# verifies .tfstate in S3 and lock/digest items in DDB, and runs terraform destroy.

set -euo pipefail

S3_ENDPOINT="${S3_ENDPOINT:-http://127.0.0.1:8090}"
S3_ENDPOINT="${S3_ENDPOINT%/}"
DDB_ENDPOINT="${DDB_ENDPOINT:-http://127.0.0.1:8081}"
DDB_ENDPOINT="${DDB_ENDPOINT%/}"
TERRAFORM_BIN="${TERRAFORM:-terraform}"

if ! command -v "$TERRAFORM_BIN" >/dev/null 2>&1; then
  echo "ERROR: terraform binary '$TERRAFORM_BIN' not found in PATH" >&2
  exit 1
fi

export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-test}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-test}"
export AWS_REGION="${AWS_REGION:-us-east-1}"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"
export AWS_EC2_METADATA_DISABLED="true"
export TF_IN_AUTOMATION="1"

BUCKET="tf-state-dogfood"
TABLE="tf-locks-dogfood"
STATE_KEY="prod/terraform.tfstate"
LOCK_ID="${BUCKET}/${STATE_KEY}"
DIGEST_ID="${LOCK_ID}-md5"
RUN_ID="$(python3 -c 'import uuid; print(uuid.uuid4().hex[:10])')"

TF_DIR="$(mktemp -d -t tf-dogfood-XXXXXX)"
PID1=""

cleanup() {
  set +e
  if [[ -n "$PID1" ]] && kill -0 "$PID1" 2>/dev/null; then
    wait "$PID1" >/dev/null 2>&1 || true
  fi
  rm -rf "$TF_DIR"
}
trap cleanup EXIT

echo "==> Pre-creating S3 bucket '${BUCKET}' (${S3_ENDPOINT}) and DDB table '${TABLE}' (${DDB_ENDPOINT})..."
python3 - "$S3_ENDPOINT" "$DDB_ENDPOINT" "$BUCKET" "$TABLE" "$STATE_KEY" "$LOCK_ID" "$DIGEST_ID" << 'EOF'
import json
import sys
import urllib.error
import urllib.request

s3_ep, ddb_ep, bucket, table, state_key, lock_id, digest_id = sys.argv[1:8]

def http_req(method, url, headers=None, body=None):
    req = urllib.request.Request(url, data=body, headers=headers or {}, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()

# 1. Ensure S3 bucket exists
st, body = http_req("PUT", f"{s3_ep}/{bucket}")
if st not in (200, 409):
    raise RuntimeError(f"CreateBucket {bucket} failed: status={st} body={body[:300]!r}")

# Clear any stale state object from a prior aborted run
http_req("DELETE", f"{s3_ep}/{bucket}/{state_key}")

# 2. Ensure DDB lock table exists (LockID S)
ddb_hdrs = {
    "Content-Type": "application/x-amz-json-1.0",
    "X-Amz-Target": "DynamoDB_20120810.CreateTable",
}
create_payload = json.dumps({
    "TableName": table,
    "AttributeDefinitions": [{"AttributeName": "LockID", "AttributeType": "S"}],
    "KeySchema": [{"AttributeName": "LockID", "KeyType": "HASH"}],
    "BillingMode": "PAY_PER_REQUEST",
}).encode("utf-8")
st, body = http_req("POST", f"{ddb_ep}/", headers=ddb_hdrs, body=create_payload)
if st != 200 and b"ResourceInUseException" not in body:
    raise RuntimeError(f"CreateTable {table} failed: status={st} body={body[:300]!r}")

# Clear any stale lock / digest item from a prior aborted run
for key_val in (lock_id, digest_id):
    del_payload = json.dumps({"TableName": table, "Key": {"LockID": {"S": key_val}}}).encode("utf-8")
    http_req("POST", f"{ddb_ep}/", headers={
        "Content-Type": "application/x-amz-json-1.0",
        "X-Amz-Target": "DynamoDB_20120810.DeleteItem",
    }, body=del_payload)
EOF

cat > "${TF_DIR}/main.tf" << EOF
terraform {
  required_version = ">= 1.6.0"
  backend "s3" {
    bucket                      = "${BUCKET}"
    key                         = "${STATE_KEY}"
    region                      = "us-east-1"
    dynamodb_table              = "${TABLE}"
    endpoints                   = { s3 = "${S3_ENDPOINT}", dynamodb = "${DDB_ENDPOINT}" }
    skip_credentials_validation = true
    skip_metadata_api_check     = true
    skip_requesting_account_id  = true
    use_path_style              = true
  }
}

resource "terraform_data" "dogfood_lock_holder" {
  input = "dogfood-run-${RUN_ID}"

  provisioner "local-exec" {
    command = "sleep 4"
  }
}

output "dogfood_id" {
  value = terraform_data.dogfood_lock_holder.output
}
EOF

echo "==> Running terraform init in ${TF_DIR}..."
(cd "$TF_DIR" && "$TERRAFORM_BIN" init -input=false -no-color)

echo "==> Launching concurrent terraform apply #1 (holds DDB lock for 4s)..."
(cd "$TF_DIR" && "$TERRAFORM_BIN" apply -auto-approve -input=false -no-color) >"${TF_DIR}/apply1.log" 2>&1 &
PID1=$!

echo "==> Waiting for DDB lock item '${LOCK_ID}' to be acquired by apply #1..."
LOCK_INFO_JSON="$(python3 - "$DDB_ENDPOINT" "$TABLE" "$LOCK_ID" "$PID1" << 'EOF'
import json
import os
import sys
import time
import urllib.request

ddb_ep, table, lock_id, pid_str = sys.argv[1:5]
pid = int(pid_str)
deadline = time.monotonic() + 12.0
hdrs = {
    "Content-Type": "application/x-amz-json-1.0",
    "X-Amz-Target": "DynamoDB_20120810.GetItem",
}
payload = json.dumps({"TableName": table, "Key": {"LockID": {"S": lock_id}}, "ConsistentRead": True}).encode("utf-8")

while time.monotonic() < deadline:
    try:
        os.kill(pid, 0)
    except OSError:
        raise RuntimeError("terraform apply #1 exited before lock was observed")
    req = urllib.request.Request(f"{ddb_ep}/", data=payload, headers=hdrs, method="POST")
    with urllib.request.urlopen(req, timeout=5) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    item = data.get("Item")
    if item and "Info" in item and "S" in item["Info"]:
        print(item["Info"]["S"])
        sys.exit(0)
    time.sleep(0.15)
raise RuntimeError("Timed out waiting for terraform apply #1 to acquire DDB lock")
EOF
)"

echo "  Observed active DDB lock Info: ${LOCK_INFO_JSON}"
LOCK_UUID="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["ID"])' "$LOCK_INFO_JSON")"

echo "==> Launching contending terraform apply #2 (must fail fast with ConditionalCheckFailedException)..."
set +e
(cd "$TF_DIR" && "$TERRAFORM_BIN" apply -auto-approve -input=false -no-color) >"${TF_DIR}/apply2.log" 2>&1
RC2=$?
set -e

if [[ "$RC2" -eq 0 ]]; then
  echo "ERROR: Contending terraform apply #2 succeeded unexpectedly instead of failing on state lock!" >&2
  cat "${TF_DIR}/apply2.log" >&2
  exit 1
fi

if ! grep -q "ConditionalCheckFailedException" "${TF_DIR}/apply2.log"; then
  echo "ERROR: apply #2 output missing ConditionalCheckFailedException:" >&2
  cat "${TF_DIR}/apply2.log" >&2
  exit 1
fi

if ! grep -q "$LOCK_UUID" "${TF_DIR}/apply2.log"; then
  echo "ERROR: apply #2 output missing lock ID '${LOCK_UUID}' from apply #1:" >&2
  cat "${TF_DIR}/apply2.log" >&2
  exit 1
fi
echo "  [PASS] Contending apply #2 failed fast with ConditionalCheckFailedException and lock ID ${LOCK_UUID}"

set +e
wait "$PID1"
RC1=$?
set -e
PID1=""

if [[ "$RC1" -ne 0 ]]; then
  echo "ERROR: Primary terraform apply #1 failed (exit=${RC1}):" >&2
  cat "${TF_DIR}/apply1.log" >&2
  exit 1
fi
echo "  [PASS] Primary terraform apply #1 completed cleanly"

echo "==> Verifying .tfstate in S3 and lock release + MD5 digest item in DDB..."
python3 - "$S3_ENDPOINT" "$DDB_ENDPOINT" "$BUCKET" "$STATE_KEY" "$TABLE" "$LOCK_ID" "$DIGEST_ID" "$RUN_ID" << 'EOF'
import hashlib
import json
import sys
import urllib.request

s3_ep, ddb_ep, bucket, state_key, table, lock_id, digest_id, run_id = sys.argv[1:9]

# 1. Verify .tfstate in S3
with urllib.request.urlopen(f"{s3_ep}/{bucket}/{state_key}", timeout=10) as resp:
    assert resp.status == 200
    raw_state = resp.read()
state_doc = json.loads(raw_state.decode("utf-8"))
assert state_doc.get("version") == 4, f"Unexpected tfstate version: {state_doc.get('version')}"
out_val = state_doc.get("outputs", {}).get("dogfood_id", {}).get("value")
assert out_val == f"dogfood-run-{run_id}", f"Unexpected tfstate output value: {out_val!r}"
resources = state_doc.get("resources", [])
assert any(r.get("type") == "terraform_data" and r.get("name") == "dogfood_lock_holder" for r in resources), (
    f"Missing terraform_data.dogfood_lock_holder in tfstate: {resources}"
)

# 2. Verify DDB lock item was released
def ddb_get(key_val):
    payload = json.dumps({"TableName": table, "Key": {"LockID": {"S": key_val}}, "ConsistentRead": True}).encode("utf-8")
    req = urllib.request.Request(
        f"{ddb_ep}/",
        data=payload,
        headers={
            "Content-Type": "application/x-amz-json-1.0",
            "X-Amz-Target": "DynamoDB_20120810.GetItem",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8")).get("Item")

assert ddb_get(lock_id) is None, f"DDB lock item {lock_id!r} was not released after apply #1"

# 3. Verify DDB state MD5 digest item matches S3 .tfstate MD5
digest_item = ddb_get(digest_id)
assert digest_item is not None, f"Missing DDB state digest item {digest_id!r}"
got_md5 = digest_item.get("Digest", {}).get("S", "")
want_md5 = hashlib.md5(raw_state).hexdigest()
assert got_md5 == want_md5, f"DDB state MD5 digest mismatch: got {got_md5!r}, want {want_md5!r}"
print(f"  [PASS] Verified .tfstate in S3 (serial={state_doc.get('serial')}) & DDB digest {want_md5}")
EOF

echo "==> Running terraform destroy..."
(cd "$TF_DIR" && "$TERRAFORM_BIN" destroy -auto-approve -input=false -no-color)

echo "Terraform S3 + DynamoDB Backend Dogfood Suite PASSED."
