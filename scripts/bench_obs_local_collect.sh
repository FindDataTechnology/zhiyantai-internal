#!/usr/bin/env bash
# Local-only incremental Tide → bench_obs collector (hourly launchd friendly).
# Defaults to the last 30 complete natural days (yesterday CST) and is idempotent.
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
TIDE_DSN="${TIDE_DSN:-postgresql://chengsishi@127.0.0.1:5432/tide}"
cd "$REPO_ROOT"
export PYTHONPATH="$REPO_ROOT${PYTHONPATH:+:$PYTHONPATH}"
exec "$PYTHON_BIN" "$REPO_ROOT/scripts/bench_obs.py" collect --tide-dsn "$TIDE_DSN" --days 30