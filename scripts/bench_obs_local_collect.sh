#!/usr/bin/env bash
# Local-only incremental observation collector (hourly launchd friendly).
# Domains (all reuse existing authoritative metric layers, no recomputation of
# formulas here):
#   1) Tide facts -> snapshots (30 complete natural days, yesterday CST)
#   2) FACET platform metrics snapshot store -> platform snapshots
#   3) Collab: run `facet collab-metrics snapshot` for all supported rolling
#      windows (24h/7d/14d/30d), then ingest facet.collab_metric_snapshots ->
#      collab snapshots (evaluator selects one declared-window source per
#      metric/day so every logical cell has exactly one active value)
#   4) solution-ops: ingest FACET's existing /api/solution/*/ops reports
#   5) Pack/Agent: ingest FACET /api/solution/pack-monitoring/ops (declarations,
#      pack usage, cost/billing tables, MonitoringAdapter snapshot)
#   6) Decisions: ingest real decision/outcome rows from Tide wave reviews /
#      change dispositions and FACET Collab attention / goal rounds into
#      decision.event facts (exported as decisions.jsonl by export-training)
#   7) Ability: ingest FACET ability versions, append-only lineage and spawn
#      execution snapshots from the facet PG database (exported as
#      ability_snapshots.jsonl / ability_lineage.jsonl / spawn_executions.jsonl)
#   8) Work: ingest FACET work-store run/settlement outcome records from the
#      shared work ledger (joined to ability spawn executions by task_id)
# Every step is idempotent; a failing step is logged and the script exits
# non-zero after attempting the remaining steps.
set -uo pipefail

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
FACET_DSN="${FACET_DSN:-postgresql://chengsishi@127.0.0.1:5432/facet}"
# The running FACET runtime writes its packs/ability ledger to the shared PG
# configured by roles.env (FACET_PG_URI). Collect ability facts from that same
# database instead of a stale local facet copy; explicit FACET_ABILITY_DSN wins.
FACET_ABILITY_DSN="${FACET_ABILITY_DSN:-}"
if [[ -z "$FACET_ABILITY_DSN" && -f "$HOME/.config/fd-shared-pg/roles.env" ]]; then
  FACET_ABILITY_DSN="$(
    set -a
    # shellcheck disable=SC1090
    . "$HOME/.config/fd-shared-pg/roles.env"
    set +a
    printf '%s' "${FACET_PG_URI:-}"
  )"
fi
if [[ -z "$FACET_ABILITY_DSN" ]]; then
  FACET_ABILITY_DSN="$FACET_DSN"
fi
FACET_WORK_DSN="${FACET_WORK_DSN:-postgresql://chengsishi@127.0.0.1:5432/facet_work}"
FACET_OPS_BASE_URL="${FACET_OPS_BASE_URL:-http://127.0.0.1:3155}"
FACET_CLI="${FACET_CLI:-$HOME/.facet/runtime/current/facet/cli/facet.js}"
FACET_METRICS_SNAPSHOT="${FACET_METRICS_SNAPSHOT:-$HOME/.facet/metrics/snapshots.json}"
cd "$REPO_ROOT"
export PYTHONPATH="$REPO_ROOT${PYTHONPATH:+:$PYTHONPATH}"

FAILED=0
run_step() {
  echo "== $*"
  if ! "$@"; then
    echo "bench_obs collect: step failed: $*" >&2
    FAILED=1
  fi
}

run_step "$PYTHON_BIN" "$REPO_ROOT/scripts/bench_obs.py" collect --tide-dsn "$TIDE_DSN" --days 30
run_step "$PYTHON_BIN" "$REPO_ROOT/scripts/bench_obs.py" collect-decisions --tide-dsn "$TIDE_DSN" --facet-dsn "$FACET_DSN"

if [[ -f "$FACET_METRICS_SNAPSHOT" ]]; then
  run_step "$PYTHON_BIN" "$REPO_ROOT/scripts/bench_obs.py" collect-facet-metrics --snapshot "$FACET_METRICS_SNAPSHOT"
else
  echo "bench_obs collect: skipping FACET metrics (missing $FACET_METRICS_SNAPSHOT)" >&2
fi

if [[ -f "$FACET_CLI" ]]; then
  for window in 24h 7d 14d 30d; do
    run_step node "$FACET_CLI" collab-metrics snapshot --window "$window" --tenant default \
      --url "$FACET_DSN" --tide-url "$TIDE_DSN" --work-url "$FACET_WORK_DSN"
  done
else
  echo "bench_obs collect: skipping Collab snapshots (missing $FACET_CLI)" >&2
  FAILED=1
fi
run_step "$PYTHON_BIN" "$REPO_ROOT/scripts/bench_obs.py" collect-collab --facet-dsn "$FACET_DSN"

run_step "$PYTHON_BIN" "$REPO_ROOT/scripts/bench_obs.py" collect-solution-ops --base-url "$FACET_OPS_BASE_URL"
run_step "$PYTHON_BIN" "$REPO_ROOT/scripts/bench_obs.py" collect-pack-agent --base-url "$FACET_OPS_BASE_URL"
run_step "$PYTHON_BIN" "$REPO_ROOT/scripts/bench_obs.py" collect-ability --facet-dsn "$FACET_ABILITY_DSN" --days 30
WORK_DSN="$FACET_WORK_DSN"
case "$WORK_DSN" in
  *\?*) WORK_DSN="$WORK_DSN&schema=fleet" ;;
  *) WORK_DSN="$WORK_DSN?schema=fleet" ;;
esac
run_step "$PYTHON_BIN" "$REPO_ROOT/scripts/bench_obs.py" collect-work --work-dsn "$WORK_DSN" --days 30

exit "$FAILED"
