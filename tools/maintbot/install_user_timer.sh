#!/usr/bin/env bash
# Provision isolated ~/.local/share/agy-bot workspace and systemd --user 15-minute timer.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

AGY_BOT_HOME="${AGY_BOT_HOME:-${HOME}/.local/share/agy-bot}"
AGY_BOT_CONFIG_DIR="${AGY_BOT_CONFIG_DIR:-${HOME}/.config/agy-bot}"
SYSTEMD_USER_DIR="${SYSTEMD_USER_DIR:-${HOME}/.config/systemd/user}"
AGY_BOT_REPO_URL="${AGY_BOT_REPO_URL:-git@github.com:mdhedley/cloud-migration-bridges.git}"

NO_SYSTEMCTL=0
for arg in "$@"; do
  case "$arg" in
    --no-systemctl)
      NO_SYSTEMCTL=1
      ;;
    --help|-h)
      echo "Usage: $0 [--no-systemctl]"
      exit 0
      ;;
    *)
      echo "Unknown argument: $arg" >&2
      exit 2
      ;;
  esac
done

REPO_DIR="${AGY_BOT_HOME}/repo"
WORKTREES_DIR="${AGY_BOT_HOME}/worktrees"
ENV_FILE="${AGY_BOT_CONFIG_DIR}/env"

mkdir -p "${AGY_BOT_HOME}" "${WORKTREES_DIR}" "${AGY_BOT_CONFIG_DIR}" "${SYSTEMD_USER_DIR}"

if [[ ! -d "${REPO_DIR}/.git" ]]; then
  git clone "${AGY_BOT_REPO_URL}" "${REPO_DIR}"
else
  git -C "${REPO_DIR}" fetch origin
fi

git -C "${REPO_DIR}" config user.name "mdhedley"
git -C "${REPO_DIR}" config user.email "4700683+mdhedley@users.noreply.github.com"

HOOK_SRC="${REPO_DIR}/tools/maintbot/pre_push_guard.sh"
if [[ ! -f "${HOOK_SRC}" ]]; then
  HOOK_SRC="${SCRIPT_DIR}/pre_push_guard.sh"
fi
mkdir -p "${REPO_DIR}/.git/hooks"
cp "${HOOK_SRC}" "${REPO_DIR}/.git/hooks/pre-push"
chmod 0755 "${REPO_DIR}/.git/hooks/pre-push"

if [[ ! -f "${ENV_FILE}" ]]; then
  cat << 'EOF' > "${ENV_FILE}"
# Dedicated fine-grained PAT scoped ONLY to mdhedley/cloud-migration-bridges:
#   Contents: Read & Write, Pull requests: Read & Write, Issues: Read & Write
#   (Zero Administration, zero Workflows permissions)
# GH_TOKEN=github_pat_replace_me
EOF
  chmod 0600 "${ENV_FILE}"
fi

SYSTEMD_SRC_DIR="${REPO_DIR}/tools/maintbot/systemd"
if [[ ! -f "${SYSTEMD_SRC_DIR}/agy-triage-sweep.service" ]]; then
  SYSTEMD_SRC_DIR="${SCRIPT_DIR}/systemd"
fi

ln -sfn "${SYSTEMD_SRC_DIR}/agy-triage-sweep.service" "${SYSTEMD_USER_DIR}/agy-triage-sweep.service"
ln -sfn "${SYSTEMD_SRC_DIR}/agy-triage-sweep.timer" "${SYSTEMD_USER_DIR}/agy-triage-sweep.timer"

if [[ "${NO_SYSTEMCTL}" -eq 0 ]]; then
  systemctl --user daemon-reload
  systemctl --user enable --now agy-triage-sweep.timer
  if command -v loginctl >/dev/null 2>&1; then
    loginctl enable-linger "${USER}"
  fi
fi

echo "Maintbot workspace provisioned at ${AGY_BOT_HOME}"
