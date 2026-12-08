#!/usr/bin/env bash
set -euo pipefail

REPO="mdhedley/cloud-migration-bridges"

usage() {
  cat << 'EOF'
Render Homebrew tap formulas from a GitHub Release's SHA256SUMS.txt.

Usage:
  update_homebrew_tap.sh <vX.Y.Z> <path-to-homebrew-tap-dir>
EOF
}

if [[ "$#" -ne 2 ]]; then
  usage >&2
  exit 2
fi

TAG="$1"
TAP_DIR="$2"

if [[ ! "${TAG}" =~ ^v[0-9]+\.[0-9]+\.[0-9]+([-.][A-Za-z0-9.]+)?$ ]]; then
  echo "ERROR: tag must look like vX.Y.Z (got '${TAG}')" >&2
  exit 2
fi

if [[ ! -d "${TAP_DIR}" ]]; then
  echo "ERROR: tap directory not found: ${TAP_DIR}" >&2
  exit 2
fi

VERSION="${TAG#v}"
BASE_URL="https://github.com/${REPO}/releases/download/${TAG}"
TMP_SUMS="$(mktemp)"
trap 'rm -f -- "${TMP_SUMS}"' EXIT

curl -fsSL --retry 3 "${BASE_URL}/SHA256SUMS.txt" -o "${TMP_SUMS}"

lookup_sha() {
  local asset="$1"
  local sha
  sha="$(awk -v target="${asset}" '$2 == target || $2 == ("./" target) { print $1; exit }' "${TMP_SUMS}")"
  if [[ -z "${sha}" ]]; then
    echo "ERROR: missing SHA-256 for '${asset}' in ${BASE_URL}/SHA256SUMS.txt" >&2
    exit 1
  fi
  printf '%s' "${sha}"
}

mkdir -p "${TAP_DIR}/Formula"

BC_DARWIN_ARM64="$(lookup_sha "bridge-compass-darwin-arm64")"
BC_DARWIN_AMD64="$(lookup_sha "bridge-compass-darwin-amd64")"
BC_LINUX_ARM64="$(lookup_sha "bridge-compass-linux-arm64")"
BC_LINUX_AMD64="$(lookup_sha "bridge-compass-linux-amd64")"

ASL_DARWIN_ARM64="$(lookup_sha "bridge-asl-transpiler-darwin-arm64")"
ASL_DARWIN_AMD64="$(lookup_sha "bridge-asl-transpiler-darwin-amd64")"
ASL_LINUX_ARM64="$(lookup_sha "bridge-asl-transpiler-linux-arm64")"
ASL_LINUX_AMD64="$(lookup_sha "bridge-asl-transpiler-linux-amd64")"

cat << EOF > "${TAP_DIR}/Formula/bridge-compass.rb"
class BridgeCompass < Formula
  desc "Pre-flight readiness scanner, Terraform generator, and migration CLI for cloud-migration-bridges"
  homepage "https://github.com/${REPO}"
  version "${VERSION}"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "${BASE_URL}/bridge-compass-darwin-arm64"
      sha256 "${BC_DARWIN_ARM64}"
    end
    on_intel do
      url "${BASE_URL}/bridge-compass-darwin-amd64"
      sha256 "${BC_DARWIN_AMD64}"
    end
  end

  on_linux do
    on_arm do
      url "${BASE_URL}/bridge-compass-linux-arm64"
      sha256 "${BC_LINUX_ARM64}"
    end
    on_intel do
      url "${BASE_URL}/bridge-compass-linux-amd64"
      sha256 "${BC_LINUX_AMD64}"
    end
  end

  def install
    os = OS.mac? ? "darwin" : "linux"
    arch = Hardware::CPU.arm? ? "arm64" : "amd64"
    bin.install "bridge-compass-#{os}-#{arch}" => "bridge-compass"
  end

  test do
    assert_match "bridge-compass v#{version}", shell_output("#{bin}/bridge-compass --version")
  end
end
EOF

cat << EOF > "${TAP_DIR}/Formula/bridge-asl-transpiler.rb"
class BridgeAslTranspiler < Formula
  desc "Offline AWS Step Functions ASL to Google Cloud Workflows YAML transpiler"
  homepage "https://github.com/${REPO}"
  version "${VERSION}"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "${BASE_URL}/bridge-asl-transpiler-darwin-arm64"
      sha256 "${ASL_DARWIN_ARM64}"
    end
    on_intel do
      url "${BASE_URL}/bridge-asl-transpiler-darwin-amd64"
      sha256 "${ASL_DARWIN_AMD64}"
    end
  end

  on_linux do
    on_arm do
      url "${BASE_URL}/bridge-asl-transpiler-linux-arm64"
      sha256 "${ASL_LINUX_ARM64}"
    end
    on_intel do
      url "${BASE_URL}/bridge-asl-transpiler-linux-amd64"
      sha256 "${ASL_LINUX_AMD64}"
    end
  end

  def install
    os = OS.mac? ? "darwin" : "linux"
    arch = Hardware::CPU.arm? ? "arm64" : "amd64"
    bin.install "bridge-asl-transpiler-#{os}-#{arch}" => "bridge-asl-transpiler"
  end

  test do
    assert_match "bridge-asl-transpiler v#{version}", shell_output("#{bin}/bridge-asl-transpiler --version")
  end
end
EOF

echo "Updated ${TAP_DIR}/Formula/bridge-compass.rb and bridge-asl-transpiler.rb for ${TAG}."
