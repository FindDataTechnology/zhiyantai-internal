#!/usr/bin/env bash
# Local retention enforcement for bench_obs (weekly launchd friendly).
#
# Applies only the configured per-tenant TTLs via `prune_retention --apply`;
# every run writes a counts-only audit row to obs_deletion_audit (no row
# contents), and a missing policy fails closed with a non-zero exit.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="${BENCH_OBS_ENV_FILE:-$HOME/.facet/bench-obs.env}"
if [[ -f "$ENV_FILE" ]]; then
  set -a
  # shellcheck disable=SC1090
  source "$ENV_FILE"
  set +a
fi

PYTHON_BIN="${BENCH_OBS_PYTHON:-python3}"
TENANT="${BENCH_OBS_RETENTION_TENANT:-finddata}"
cd "$REPO_ROOT"
export PYTHONPATH="$REPO_ROOT${PYTHONPATH:+:$PYTHONPATH}"

exec "$PYTHON_BIN" "$REPO_ROOT/scripts/bench_obs.py" prune-retention --tenant "$TENANT" --apply