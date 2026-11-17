#!/usr/bin/env bash
# Thin compatibility wrapper around the Python turnkey sandbox CLI.
# Note: SPARK_CONN_SA storage.objectUser and full Dataform/governance/Insights
# setup are implemented idempotently in airport_ops_demo.sandbox.infra.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd)"

if command -v uv >/dev/null 2>&1; then
  exec uv run --project "${REPO_ROOT}" python "${REPO_ROOT}/scripts/sandbox_cli.py" up "$@"
fi

exec python3 "${REPO_ROOT}/scripts/sandbox_cli.py" up "$@"
