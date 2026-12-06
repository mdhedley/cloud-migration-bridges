#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
QUERYCORE_DIR="${ROOT_DIR}/bridges/pkg/querycore"
OUT_DIR="${ROOT_DIR}/sdks/wasm"
OUT_WASM="${OUT_DIR}/bridge-kernel.wasm"
OUT_SHA="${OUT_DIR}/bridge-kernel.sha256"
MAX_GZIP_BYTES=2097152

sha256_file() {
  local target="$1"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$target" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$target" | awk '{print $1}'
  else
    echo "ERROR: neither 'sha256sum' nor 'shasum' found in PATH" >&2
    return 1
  fi
}

sha256_check() {
  local sha_file="$1"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum -c "$sha_file"
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 -c "$sha_file"
  else
    echo "ERROR: neither 'sha256sum' nor 'shasum' found in PATH" >&2
    return 1
  fi
}

CHECK_MODE=false
for arg in "$@"; do
  case "$arg" in
    --check)
      CHECK_MODE=true
      ;;
    -h|--help)
      echo "Usage: $0 [--check]" >&2
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument: $arg" >&2
      exit 2
      ;;
  esac
done

# Ensure standard user toolchain locations are searchable when invoked from minimal shells.
if ! command -v go >/dev/null 2>&1; then
  for candidate in "${HOME}/.local/bin" "${HOME}/.local/go/bin" "/usr/local/go/bin"; do
    if [ -x "${candidate}/go" ]; then
      export PATH="${candidate}:${PATH}"
      break
    fi
  done
fi

if ! command -v go >/dev/null 2>&1; then
  echo "ERROR: 'go' binary not found in PATH" >&2
  exit 1
fi

if ! command -v wasm-opt >/dev/null 2>&1; then
  echo "ERROR: 'wasm-opt' (binaryen) not found in PATH" >&2
  exit 1
fi

GO_VER="$(go version 2>/dev/null || true)"
if [[ "$GO_VER" != "go version go1.24."* ]]; then
  export GOTOOLCHAIN="${BRIDGE_WASM_GO_TOOLCHAIN:-go1.24.13}"
  GO_VER="$(go version 2>/dev/null || true)"
fi
if [[ "$GO_VER" != "go version go1.24."* ]]; then
  echo "ERROR: Go 1.24.x is required to build bridge-kernel.wasm (got: ${GO_VER})" >&2
  exit 1
fi

if [ -n "${BRIDGE_WASM_TMP_DIR:-}" ]; then
  TMP_DIR="$(mktemp -d "${BRIDGE_WASM_TMP_DIR}.XXXXXX")"
else
  TMP_DIR="$(mktemp -d)"
fi
trap 'rm -rf "$TMP_DIR"' EXIT

echo "Building bridge-kernel.wasm using ${GO_VER} and $(wasm-opt --version 2>&1 | head -n1)"

(
  cd "$QUERYCORE_DIR"
  GOOS=wasip1 GOARCH=wasm GOWORK=off go build \
    -buildmode=c-shared \
    -buildvcs=false \
    -trimpath \
    -ldflags="-s -w" \
    -o "${TMP_DIR}/raw.wasm" \
    ./cmd/wasmkernel
)

wasm-opt -O3 --enable-bulk-memory --enable-sign-ext \
  "${TMP_DIR}/raw.wasm" \
  -o "${TMP_DIR}/bridge-kernel.wasm"

RAW_BYTES="$(wc -c < "${TMP_DIR}/bridge-kernel.wasm" | tr -d ' ')"
GZIP_BYTES="$(gzip -9 -c "${TMP_DIR}/bridge-kernel.wasm" | wc -c | tr -d ' ')"
BUILT_SHA="$(sha256_file "${TMP_DIR}/bridge-kernel.wasm")"

echo "Built bridge-kernel.wasm: raw=${RAW_BYTES} bytes, gzip-9=${GZIP_BYTES} bytes, sha256=${BUILT_SHA}"

if [ "$GZIP_BYTES" -gt "$MAX_GZIP_BYTES" ]; then
  echo "ERROR: gzip-9 size ${GZIP_BYTES} exceeds budget ${MAX_GZIP_BYTES} bytes (2.0 MB)" >&2
  exit 1
fi

if [ "$CHECK_MODE" = true ]; then
  if [ ! -f "$OUT_WASM" ]; then
    echo "ERROR: missing ${OUT_WASM}" >&2
    exit 1
  fi
  if [ ! -f "$OUT_SHA" ]; then
    echo "ERROR: missing ${OUT_SHA}" >&2
    exit 1
  fi

  (cd "$OUT_DIR" && sha256_check "$(basename "$OUT_SHA")")

  EXISTING_SHA="$(sha256_file "$OUT_WASM")"
  RECORDED_SHA="$(awk '{print $1}' "$OUT_SHA")"
  if [ "$BUILT_SHA" != "$EXISTING_SHA" ] || [ "$BUILT_SHA" != "$RECORDED_SHA" ]; then
    echo "ERROR: deterministic build mismatch!" >&2
    echo "  rebuilt:  ${BUILT_SHA}" >&2
    echo "  artifact: ${EXISTING_SHA}" >&2
    echo "  sha256:   ${RECORDED_SHA}" >&2
    exit 1
  fi

  EXISTING_GZIP="$(gzip -9 -c "$OUT_WASM" | wc -c | tr -d ' ')"
  if [ "$EXISTING_GZIP" -gt "$MAX_GZIP_BYTES" ]; then
    echo "ERROR: existing artifact gzip-9 size ${EXISTING_GZIP} exceeds budget ${MAX_GZIP_BYTES}" >&2
    exit 1
  fi

  echo "PASS: bridge-kernel.wasm matches deterministic Go 1.24 build (${BUILT_SHA}, gzip-9=${EXISTING_GZIP} <= ${MAX_GZIP_BYTES})"
  exit 0
fi

mkdir -p "$OUT_DIR"
cp "${TMP_DIR}/bridge-kernel.wasm" "$OUT_WASM"
printf '%s  bridge-kernel.wasm\n' "$BUILT_SHA" > "$OUT_SHA"
(cd "$OUT_DIR" && sha256_check "$(basename "$OUT_SHA")")
echo "Wrote ${OUT_WASM} and ${OUT_SHA}"
