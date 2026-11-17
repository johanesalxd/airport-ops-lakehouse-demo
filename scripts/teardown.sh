#!/usr/bin/env bash
# Thin compatibility wrapper delegating teardown to scripts/sandbox_cli.py down.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd)"

if command -v uv >/dev/null 2>&1; then
  exec uv run --project "${REPO_ROOT}" python "${REPO_ROOT}/scripts/sandbox_cli.py" down "$@"
fi

exec python3 "${REPO_ROOT}/scripts/sandbox_cli.py" down "$@"
