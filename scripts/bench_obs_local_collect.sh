#!/usr/bin/env bash
# Local-only incremental observation collector (hourly launchd friendly).
# 1) Tide root facts -> snapshots (defaults to last 30 complete natural days, yesterday CST).
# 2) Reuse FACET's existing host/facet metrics snapshot store -> platform snapshots.
# Both steps are idempotent.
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
FACET_METRICS_SNAPSHOT="${FACET_METRICS_SNAPSHOT:-$HOME/.facet/metrics/snapshots.json}"
cd "$REPO_ROOT"
export PYTHONPATH="$REPO_ROOT${PYTHONPATH:+:$PYTHONPATH}"
"$PYTHON_BIN" "$REPO_ROOT/scripts/bench_obs.py" collect --tide-dsn "$TIDE_DSN" --days 30
if [[ -f "$FACET_METRICS_SNAPSHOT" ]]; then
  "$PYTHON_BIN" "$REPO_ROOT/scripts/bench_obs.py" collect-facet-metrics --snapshot "$FACET_METRICS_SNAPSHOT"
else
  echo "bench_obs collect: skipping FACET metrics (missing $FACET_METRICS_SNAPSHOT)" >&2
fi