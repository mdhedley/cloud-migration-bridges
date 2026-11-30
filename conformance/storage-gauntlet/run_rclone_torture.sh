#!/usr/bin/env bash
# Unmodified rclone (MIT) Dual-Bridge Interoperability Torture Suite (F40).
# Exercises S3 (:8090) <-> GCS (STORAGE_EMULATOR_HOST) <-> AzBlob (:8089/e2e)
# with a 200-file corpus (0-byte, special names, nested dirs, 25 MiB multipart,
# custom metadata) and asserts "0 differences found" via `rclone check --download`.

set -euo pipefail

CI_FLAG="$(printf '%s' "${CI:-}" | tr '[:upper:]' '[:lower:]')"
IS_CI=0
if [[ "$CI_FLAG" == "1" || "$CI_FLAG" == "true" || "$CI_FLAG" == "yes" ]]; then
  IS_CI=1
fi

S3_ENDPOINT="${S3_ENDPOINT:-http://127.0.0.1:8090}"
S3_ENDPOINT="${S3_ENDPOINT%/}"
AZBLOB_ENDPOINT="${AZBLOB_ENDPOINT:-http://127.0.0.1:8089/e2e}"
AZBLOB_ENDPOINT="${AZBLOB_ENDPOINT%/}"
AZBLOB_ACCOUNT="${AZBLOB_ACCOUNT:-e2e}"
AZBLOB_KEY="${AZBLOB_KEY:-Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==}"

RAW_GCS="${STORAGE_EMULATOR_HOST:-}"
if [[ -z "$RAW_GCS" ]]; then
  if [[ "$IS_CI" -eq 1 ]]; then
    echo "ERROR: STORAGE_EMULATOR_HOST is required when CI=true" >&2
    exit 1
  fi
  echo "[SKIP] STORAGE_EMULATOR_HOST is unset (local non-CI); skipping rclone S3<->GCS<->AzBlob torture."
  exit 0
fi

GCS_HOST="${RAW_GCS#http://}"
GCS_HOST="${GCS_HOST#https://}"
GCS_HOST="${GCS_HOST%/}"
GCS_ENDPOINT="http://${GCS_HOST}"

RCLONE_IMAGE="rclone/rclone:1.76.0"

RCLONE_MODE=""
if command -v rclone >/dev/null 2>&1; then
  RCLONE_MODE="native"
elif [[ "$IS_CI" -eq 1 ]]; then
  echo "ERROR: CI=true requires rclone binary in PATH (missing 'rclone')." >&2
  exit 1
elif command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  RCLONE_MODE="docker"
elif command -v sg >/dev/null 2>&1 && sg docker -c "docker info >/dev/null 2>&1" 2>/dev/null; then
  RCLONE_MODE="sg-docker"
else
  echo "[SKIP] rclone binary not found and Docker unavailable (local non-CI); skipping rclone torture."
  exit 0
fi

export RCLONE_CONFIG_S3BRIDGE_TYPE="s3"
export RCLONE_CONFIG_S3BRIDGE_PROVIDER="Other"
export RCLONE_CONFIG_S3BRIDGE_ENV_AUTH="false"
export RCLONE_CONFIG_S3BRIDGE_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-test}"
export RCLONE_CONFIG_S3BRIDGE_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-test}"
export RCLONE_CONFIG_S3BRIDGE_REGION="${AWS_REGION:-us-east-1}"
export RCLONE_CONFIG_S3BRIDGE_ENDPOINT="$S3_ENDPOINT"
export RCLONE_CONFIG_S3BRIDGE_FORCE_PATH_STYLE="true"

export RCLONE_CONFIG_AZBRIDGE_TYPE="azureblob"
export RCLONE_CONFIG_AZBRIDGE_ACCOUNT="$AZBLOB_ACCOUNT"
export RCLONE_CONFIG_AZBRIDGE_KEY="$AZBLOB_KEY"
export RCLONE_CONFIG_AZBRIDGE_ENDPOINT="$AZBLOB_ENDPOINT"

export RCLONE_CONFIG_GCS_TYPE="google cloud storage"
export RCLONE_CONFIG_GCS_ANONYMOUS="true"
export RCLONE_CONFIG_GCS_ENDPOINT="${GCS_ENDPOINT}/storage/v1/"
export RCLONE_CONFIG_GCS_PROJECT_NUMBER="000000000000"
export STORAGE_EMULATOR_HOST="$GCS_ENDPOINT"

RUN_ID="$(python3 -c 'import uuid; print(uuid.uuid4().hex[:10])')"
S3_BUCKET="gauntlet-rc-s3-${RUN_ID}"
S3_RT_BUCKET="gauntlet-rc-s3rt-${RUN_ID}"
S3_META_BUCKET="gauntlet-rc-s3meta-${RUN_ID}"
GCS_BUCKET="gauntlet-rc-gcs-${RUN_ID}"
AZ_CONTAINER="gauntlet-rc-az-${RUN_ID}"
AZ_META_CONTAINER="gauntlet-rc-azmeta-${RUN_ID}"

CORPUS_DIR="$(mktemp -d -t rclone-corpus-XXXXXX)"

run_rclone() {
  case "$RCLONE_MODE" in
    native)
      rclone "$@"
      ;;
    docker)
      docker run --rm --network host \
        -v "${CORPUS_DIR}:${CORPUS_DIR}:ro" \
        -e RCLONE_CONFIG_S3BRIDGE_TYPE \
        -e RCLONE_CONFIG_S3BRIDGE_PROVIDER \
        -e RCLONE_CONFIG_S3BRIDGE_ENV_AUTH \
        -e RCLONE_CONFIG_S3BRIDGE_ACCESS_KEY_ID \
        -e RCLONE_CONFIG_S3BRIDGE_SECRET_ACCESS_KEY \
        -e RCLONE_CONFIG_S3BRIDGE_REGION \
        -e RCLONE_CONFIG_S3BRIDGE_ENDPOINT \
        -e RCLONE_CONFIG_S3BRIDGE_FORCE_PATH_STYLE \
        -e RCLONE_CONFIG_AZBRIDGE_TYPE \
        -e RCLONE_CONFIG_AZBRIDGE_ACCOUNT \
        -e RCLONE_CONFIG_AZBRIDGE_KEY \
        -e RCLONE_CONFIG_AZBRIDGE_ENDPOINT \
        -e RCLONE_CONFIG_GCS_TYPE \
        -e RCLONE_CONFIG_GCS_ANONYMOUS \
        -e RCLONE_CONFIG_GCS_ENDPOINT \
        -e RCLONE_CONFIG_GCS_PROJECT_NUMBER \
        -e STORAGE_EMULATOR_HOST \
        "$RCLONE_IMAGE" "$@"
      ;;
    sg-docker)
      local qargs=""
      for a in "$@"; do
        qargs+=" $(printf '%q' "$a")"
      done
      sg docker -c "docker run --rm --network host \
        -v $(printf '%q' "${CORPUS_DIR}:${CORPUS_DIR}:ro") \
        -e RCLONE_CONFIG_S3BRIDGE_TYPE \
        -e RCLONE_CONFIG_S3BRIDGE_PROVIDER \
        -e RCLONE_CONFIG_S3BRIDGE_ENV_AUTH \
        -e RCLONE_CONFIG_S3BRIDGE_ACCESS_KEY_ID \
        -e RCLONE_CONFIG_S3BRIDGE_SECRET_ACCESS_KEY \
        -e RCLONE_CONFIG_S3BRIDGE_REGION \
        -e RCLONE_CONFIG_S3BRIDGE_ENDPOINT \
        -e RCLONE_CONFIG_S3BRIDGE_FORCE_PATH_STYLE \
        -e RCLONE_CONFIG_AZBRIDGE_TYPE \
        -e RCLONE_CONFIG_AZBRIDGE_ACCOUNT \
        -e RCLONE_CONFIG_AZBRIDGE_KEY \
        -e RCLONE_CONFIG_AZBRIDGE_ENDPOINT \
        -e RCLONE_CONFIG_GCS_TYPE \
        -e RCLONE_CONFIG_GCS_ANONYMOUS \
        -e RCLONE_CONFIG_GCS_ENDPOINT \
        -e RCLONE_CONFIG_GCS_PROJECT_NUMBER \
        -e STORAGE_EMULATOR_HOST \
        $(printf '%q' "$RCLONE_IMAGE")${qargs}"
      ;;
  esac
}

BUCKETS_CREATED=0
cleanup() {
  set +e
  if [[ "$BUCKETS_CREATED" -eq 1 ]]; then
    run_rclone purge "s3bridge:${S3_BUCKET}" >/dev/null 2>&1 || true
    run_rclone purge "s3bridge:${S3_RT_BUCKET}" >/dev/null 2>&1 || true
    run_rclone purge "s3bridge:${S3_META_BUCKET}" >/dev/null 2>&1 || true
    run_rclone purge "gcs:${GCS_BUCKET}" >/dev/null 2>&1 || true
    run_rclone purge "azbridge:${AZ_CONTAINER}" >/dev/null 2>&1 || true
    run_rclone purge "azbridge:${AZ_META_CONTAINER}" >/dev/null 2>&1 || true
  fi
  rm -rf "$CORPUS_DIR"
}
trap cleanup EXIT

echo "==> Verifying rclone >= 1.73.0 (azureblob UserMetadata support; mode=${RCLONE_MODE})..."
rclone_ver_out="$(run_rclone version 2>&1)" || {
  echo "$rclone_ver_out" >&2
  echo "ERROR: Failed to invoke 'rclone version' (mode=${RCLONE_MODE})." >&2
  exit 1
}
python3 - "$rclone_ver_out" << 'EOF'
import re
import sys

out = sys.argv[1]
first_line = out.splitlines()[0] if out.splitlines() else ""
m = re.search(r"\bv?(\d+)\.(\d+)\.(\d+)", first_line)
if not m:
    print(f"ERROR: Could not parse rclone version from: {first_line!r}", file=sys.stderr)
    sys.exit(1)
ver = tuple(int(g) for g in m.groups())
if ver < (1, 73, 0):
    print(
        f"ERROR: rclone v{ver[0]}.{ver[1]}.{ver[2]} is too old; "
        "rclone >= v1.73.0 is required for azureblob UserMetadata support (e.g. x-ms-meta-gauntlet).",
        file=sys.stderr,
    )
    sys.exit(1)
print(f"Verified rclone v{ver[0]}.{ver[1]}.{ver[2]} (>= v1.73.0).")
EOF

echo "==> Generating 200-file rclone torture corpus in ${CORPUS_DIR} (mode=${RCLONE_MODE})..."
python3 - "$CORPUS_DIR" << 'EOF'
import os
import sys
from pathlib import Path

root = Path(sys.argv[1])
count = 0

# 1. 20 x 0-byte files
for i in range(20):
    p = root / "zero" / f"empty-{i:03d}.bin"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(b"")
    count += 1

# 2. 25 x special-name files
specials = [
    "special/dir with spaces/file name-{i}.txt",
    "special/plus+sign/a+b-{i}.txt",
    "special/pct%20name/val%20{i}.txt",
    "special/hash#tag/item#{i}.txt",
    "special/utf8/résumé-📦-{i}.txt",
]
for i in range(5):
    for tmpl in specials:
        rel = tmpl.format(i=i)
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(f"special-content-{rel}\n".encode("utf-8"))
        count += 1

# 3. 154 x nested directory files
for i in range(154):
    g = i % 7
    s = (i // 7) % 4
    p = root / "nested" / f"grp-{g:02d}" / f"sub-{s:02d}" / f"file-{i:03d}.dat"
    p.parent.mkdir(parents=True, exist_ok=True)
    size = 17 + ((i * 257) % 16384)
    p.write_bytes((f"file-{i:03d}:".encode("ascii") * ((size // 9) + 1))[:size])
    count += 1

# 4. 1 x 25 MiB multipart file
big = root / "multipart" / "large-25mib.bin"
big.parent.mkdir(parents=True, exist_ok=True)
block = bytes((j * 13 + 5) % 256 for j in range(1024 * 1024))
with big.open("wb") as fh:
    for _ in range(25):
        fh.write(block)
count += 1

assert count == 200, f"Expected 200 corpus files, generated {count}"
print(f"Generated {count} corpus files (including 25 MiB multipart file).")
EOF

check_zero_diffs() {
  local src="$1"
  local dst="$2"
  local label="$3"
  local out
  out="$(run_rclone check --download "$src" "$dst" --checkers 8 --verbose 2>&1)" || {
    echo "$out" >&2
    echo "ERROR: rclone check --download failed for ${label}" >&2
    return 1
  }
  echo "$out"
  if ! printf '%s\n' "$out" | grep -q "0 differences found"; then
    echo "ERROR: Expected '0 differences found' for ${label}" >&2
    return 1
  fi
  echo "  [PASS] rclone check --download (${label}): 0 differences found"
}

echo "==> Creating target buckets/containers..."
BUCKETS_CREATED=1
run_rclone mkdir "s3bridge:${S3_BUCKET}"
run_rclone mkdir "s3bridge:${S3_RT_BUCKET}"
run_rclone mkdir "gcs:${GCS_BUCKET}"
run_rclone mkdir "azbridge:${AZ_CONTAINER}"

echo "==> Step 1: Sync local 200-file corpus -> S3 bridge (with custom metadata & 5 MiB multipart)..."
run_rclone sync "$CORPUS_DIR" "s3bridge:${S3_BUCKET}" \
  --metadata \
  --metadata-set gauntlet=f40 \
  --s3-chunk-size 5M \
  --s3-upload-cutoff 5M \
  --transfers 8 \
  --checkers 8
check_zero_diffs "$CORPUS_DIR" "s3bridge:${S3_BUCKET}" "Local -> S3"

echo "==> Step 2: Sync S3 bridge -> GCS emulator..."
run_rclone sync "s3bridge:${S3_BUCKET}" "gcs:${GCS_BUCKET}" \
  --metadata \
  --transfers 8 \
  --checkers 8
check_zero_diffs "s3bridge:${S3_BUCKET}" "gcs:${GCS_BUCKET}" "S3 -> GCS"

echo "==> Step 3: Sync GCS emulator -> AzBlob bridge..."
run_rclone sync "gcs:${GCS_BUCKET}" "azbridge:${AZ_CONTAINER}" \
  --metadata \
  --azureblob-chunk-size 4M \
  --azureblob-upload-cutoff 4M \
  --transfers 8 \
  --checkers 8
check_zero_diffs "gcs:${GCS_BUCKET}" "azbridge:${AZ_CONTAINER}" "GCS -> AzBlob"

echo "==> Step 4: Round-trip sync AzBlob bridge -> S3 bridge & verify roundtrip metadata..."
run_rclone sync "azbridge:${AZ_CONTAINER}" "s3bridge:${S3_RT_BUCKET}" \
  --metadata \
  --s3-chunk-size 5M \
  --s3-upload-cutoff 5M \
  --transfers 8 \
  --checkers 8
check_zero_diffs "$CORPUS_DIR" "s3bridge:${S3_RT_BUCKET}" "Local <-> S3-Roundtrip"

s3_rt_hdrs="$(curl -fsSI "${S3_ENDPOINT}/${S3_RT_BUCKET}/nested/grp-00/sub-00/file-000.dat" | tr -d '\r')"
if ! printf '%s\n' "$s3_rt_hdrs" | grep -qi "^x-amz-meta-mtime:"; then
  echo "ERROR: System metadata x-amz-meta-mtime lost across S3->GCS->AzBlob->S3 roundtrip:" >&2
  echo "$s3_rt_hdrs" >&2
  exit 1
fi

# Note: upstream rclone's google cloud storage backend reports ReadMetadata/WriteMetadata/UserMetadata=false,
# so also exercise direct S3 <-> AzBlob <-> S3 metadata roundtrip for custom x-amz-meta-gauntlet=f40.
run_rclone mkdir "azbridge:${AZ_META_CONTAINER}"
run_rclone mkdir "s3bridge:${S3_META_BUCKET}"
run_rclone copyto "s3bridge:${S3_BUCKET}/nested/grp-00/sub-00/file-000.dat" "azbridge:${AZ_META_CONTAINER}/nested/grp-00/sub-00/file-000.dat" --metadata
az_meta_hdrs="$(curl -fsSI "${AZBLOB_ENDPOINT}/${AZ_META_CONTAINER}/nested/grp-00/sub-00/file-000.dat" | tr -d '\r')"
if ! printf '%s\n' "$az_meta_hdrs" | grep -qi "^x-ms-meta-gauntlet: *f40$"; then
  echo "ERROR: Custom metadata x-ms-meta-gauntlet=f40 lost across S3->AzBlob:" >&2
  echo "$az_meta_hdrs" >&2
  exit 1
fi
run_rclone copyto "azbridge:${AZ_META_CONTAINER}/nested/grp-00/sub-00/file-000.dat" "s3bridge:${S3_META_BUCKET}/nested/grp-00/sub-00/file-000.dat" --metadata
meta_hdrs="$(curl -fsSI "${S3_ENDPOINT}/${S3_META_BUCKET}/nested/grp-00/sub-00/file-000.dat" | tr -d '\r')"
if ! printf '%s\n' "$meta_hdrs" | grep -qi "^x-amz-meta-gauntlet: *f40$"; then
  echo "ERROR: Custom metadata x-amz-meta-gauntlet=f40 lost across S3->AzBlob->S3 roundtrip:" >&2
  echo "$meta_hdrs" >&2
  exit 1
fi
echo "  [PASS] Custom metadata x-amz-meta-gauntlet=f40 preserved across S3 <-> AzBlob <-> S3 (and mtime across S3 <-> GCS <-> AzBlob <-> S3)"

echo "rclone Dual-Bridge Torture Suite PASSED."
