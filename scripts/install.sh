#!/bin/sh
set -eu

REPO="mdhedley/cloud-migration-bridges"
DEFAULT_VERSION="v0.5.1"
BIN_CHOICE="${BIN_CHOICE:-bridge-compass}"
VERSION="${VERSION:-}"
INSTALL_DIR="${INSTALL_DIR:-}"

usage() {
  cat << 'EOF'
Install pre-built cloud-migration-bridges CLI binaries with SHA-256 verification.

Usage:
  install.sh [--bin <bridge-compass|bridge-asl-transpiler|all>] [--version <vX.Y.Z>] [--install-dir <dir>]

Options:
  --bin <name>          Binary to install: bridge-compass (default), bridge-asl-transpiler, or all
  --version <vX.Y.Z>    Release tag to download (default: latest GitHub release, fallback v0.5.1)
  --install-dir <dir>   Target bin directory (default: /usr/local/bin if writable, else ~/.local/bin)
  -h, --help            Show this help message

Environment variables:
  VERSION               Same as --version
  INSTALL_DIR           Same as --install-dir
  BIN_CHOICE            Same as --bin
EOF
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --bin)
      [ "$#" -ge 2 ] || { echo "ERROR: --bin requires a value" >&2; exit 2; }
      BIN_CHOICE="$2"
      shift 2
      ;;
    --version)
      [ "$#" -ge 2 ] || { echo "ERROR: --version requires a value" >&2; exit 2; }
      VERSION="$2"
      shift 2
      ;;
    --install-dir)
      [ "$#" -ge 2 ] || { echo "ERROR: --install-dir requires a value" >&2; exit 2; }
      INSTALL_DIR="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

case "${BIN_CHOICE}" in
  bridge-compass|bridge-asl-transpiler|all) ;;
  *)
    echo "ERROR: invalid --bin '${BIN_CHOICE}' (expected bridge-compass, bridge-asl-transpiler, or all)" >&2
    exit 2
    ;;
esac

if ! command -v curl >/dev/null 2>&1; then
  echo "ERROR: curl is required" >&2
  exit 1
fi

if command -v sha256sum >/dev/null 2>&1; then
  SHA_CMD="sha256sum"
elif command -v shasum >/dev/null 2>&1; then
  SHA_CMD="shasum -a 256"
else
  echo "ERROR: sha256sum or shasum is required for integrity verification" >&2
  exit 1
fi

UNAME_S="$(uname -s)"
case "${UNAME_S}" in
  Linux*) OS="linux" ;;
  Darwin*) OS="darwin" ;;
  *)
    echo "ERROR: unsupported OS '${UNAME_S}' (Linux and macOS are supported; download .exe manually for Windows)" >&2
    exit 1
    ;;
esac

UNAME_M="$(uname -m)"
case "${UNAME_M}" in
  x86_64|amd64) ARCH="amd64" ;;
  arm64|aarch64) ARCH="arm64" ;;
  *)
    echo "ERROR: unsupported architecture '${UNAME_M}' (supported: amd64, arm64)" >&2
    exit 1
    ;;
esac

if [ -z "${VERSION}" ]; then
  EFFECTIVE_URL="$(curl -fsSLI -o /dev/null -w '%{url_effective}' "https://github.com/${REPO}/releases/latest" 2>/dev/null || true)"
  RESOLVED_TAG="${EFFECTIVE_URL##*/}"
  case "${RESOLVED_TAG}" in
    v[0-9]*)
      VERSION="${RESOLVED_TAG}"
      ;;
    *)
      VERSION="${DEFAULT_VERSION}"
      ;;
  esac
fi

case "${VERSION}" in
  v*) ;;
  *) VERSION="v${VERSION}" ;;
esac

if [ -z "${INSTALL_DIR}" ]; then
  if [ -d "/usr/local/bin" ] && [ -w "/usr/local/bin" ]; then
    INSTALL_DIR="/usr/local/bin"
  else
    INSTALL_DIR="${HOME}/.local/bin"
  fi
fi

mkdir -p "${INSTALL_DIR}"

TMP_DIR="$(mktemp -d)"
cleanup() {
  rm -rf -- "${TMP_DIR}"
}
trap cleanup EXIT INT TERM

BASE_URL="https://github.com/${REPO}/releases/download/${VERSION}"
SUMS_FILE="${TMP_DIR}/SHA256SUMS.txt"

echo "Downloading checksums for ${REPO} ${VERSION}..."
curl -fsSL --retry 3 "${BASE_URL}/SHA256SUMS.txt" -o "${SUMS_FILE}"

install_binary() {
  bin_name="$1"
  asset="${bin_name}-${OS}-${ARCH}"
  expected="$(awk -v target="${asset}" '$2 == target || $2 == ("./" target) { print $1; exit }' "${SUMS_FILE}")"
  if [ -z "${expected}" ]; then
    echo "ERROR: checksum for '${asset}' not found in SHA256SUMS.txt for ${VERSION}" >&2
    exit 1
  fi

  dl_path="${TMP_DIR}/${asset}"
  echo "Downloading ${asset}..."
  curl -fsSL --retry 3 "${BASE_URL}/${asset}" -o "${dl_path}"

  actual="$(${SHA_CMD} "${dl_path}" | awk '{ print $1 }')"
  if [ "${actual}" != "${expected}" ]; then
    echo "ERROR: SHA-256 mismatch for ${asset} (expected ${expected}, got ${actual})" >&2
    exit 1
  fi

  chmod 0755 "${dl_path}"
  dest_path="${INSTALL_DIR}/${bin_name}"
  if command -v install >/dev/null 2>&1; then
    install -m 0755 "${dl_path}" "${dest_path}"
  else
    cp "${dl_path}" "${dest_path}"
    chmod 0755 "${dest_path}"
  fi

  echo "Installed ${bin_name} (${VERSION}) to ${dest_path}"
  "${dest_path}" --version
}

case "${BIN_CHOICE}" in
  bridge-compass)
    install_binary "bridge-compass"
    ;;
  bridge-asl-transpiler)
    install_binary "bridge-asl-transpiler"
    ;;
  all)
    install_binary "bridge-compass"
    install_binary "bridge-asl-transpiler"
    ;;
esac

case ":${PATH}:" in
  *":${INSTALL_DIR}:"*) ;;
  *)
    echo "NOTE: ${INSTALL_DIR} is not on your PATH. Add it with:"
    echo "  export PATH=\"${INSTALL_DIR}:\$PATH\""
    ;;
esac
