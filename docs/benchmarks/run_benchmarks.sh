#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [[ $# -ge 1 && -n "$1" ]]; then
  case "$1" in
    /*) OUT_PATH="$1" ;;
    *)  OUT_PATH="$(pwd)/$1" ;;
  esac
else
  OUT_PATH="${SCRIPT_DIR}/report.json"
fi

RUNNER_BIN="$(mktemp "${TMPDIR:-/tmp}/gcp-bench-runner-XXXXXX")"
BENCH_PID=""

cleanup() {
  rm -f "${RUNNER_BIN}"
}

forward_signal() {
  local sig="$1"
  local code=1
  case "${sig}" in
    INT)  code=130 ;;
    TERM) code=143 ;;
    HUP)  code=129 ;;
  esac
  if [[ -n "${BENCH_PID}" ]]; then
    kill -s "${sig}" "${BENCH_PID}" 2>/dev/null || true
    while kill -0 "${BENCH_PID}" 2>/dev/null; do
      wait "${BENCH_PID}" 2>/dev/null || true
    done
    BENCH_PID=""
  fi
  cleanup
  exit "${code}"
}

trap 'cleanup' EXIT
trap 'forward_signal INT' INT
trap 'forward_signal TERM' TERM
trap 'forward_signal HUP' HUP

cd "${SCRIPT_DIR}"
GOWORK=off GOTOOLCHAIN=local go build -o "${RUNNER_BIN}" ./cmd/bench
"${RUNNER_BIN}" -out "${OUT_PATH}" &
BENCH_PID=$!
wait "${BENCH_PID}"
BENCH_PID=""

PYTHONDONTWRITEBYTECODE=1 python3 ./check_budget.py "${OUT_PATH}"
