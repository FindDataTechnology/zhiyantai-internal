#!/usr/bin/env bash
# Local deterministic coverage patrol (no LLM). Runs the bench_obs coverage
# report for the default recent window, writes timestamped JSON + latest.json,
# and propagates exit code 3 when alerts reach --fail-on warning.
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
OUT_DIR="${BENCH_OBS_COVERAGE_PATROL_DIR:-$HOME/.facet/obs-patrol}"
FAIL_ON="${BENCH_OBS_COVERAGE_PATROL_FAIL_ON:-warning}"
mkdir -p "$OUT_DIR"

STAMP="$(date +%Y%m%d-%H%M%S)"
OUT_FILE="$OUT_DIR/coverage-$STAMP.json"
TMP_FILE="$OUT_DIR/.coverage-$STAMP.json.tmp"
ERR_FILE="$OUT_DIR/.coverage-$STAMP.err"

cd "$REPO_ROOT"
set +e
"$PYTHON_BIN" "$REPO_ROOT/scripts/bench_obs.py" coverage --fail-on "$FAIL_ON" "$@" >"$TMP_FILE" 2>"$ERR_FILE"
CODE=$?
set -e

if [[ -s "$TMP_FILE" ]] && "$PYTHON_BIN" - "$TMP_FILE" >/dev/null 2>&1 <<'PY'
import json, sys
json.load(open(sys.argv[1], encoding="utf-8"))
PY
then
  mv "$TMP_FILE" "$OUT_FILE"
  cp "$OUT_FILE" "$OUT_DIR/latest.json"
  "$PYTHON_BIN" - "$OUT_FILE" "$CODE" <<'PY'
import json
import sys

path, code = sys.argv[1], sys.argv[2]
report = json.load(open(path, encoding="utf-8"))
alerts = report.get("alerts", {})
cross = report.get("cross_domain", {})
print(
    "coverage patrol: wrote "
    f"{path} exit={code} alerts.status={alerts.get('status')} "
    f"items={len(alerts.get('items', []))} "
    f"from={report.get('from_date')} to={report.get('to_date')} "
    f"effective_days={cross.get('effective_window', {}).get('days')}"
)
PY
  if [[ -s "$ERR_FILE" ]]; then
    cat "$ERR_FILE" >&2
  fi
  rm -f "$ERR_FILE"
  exit "$CODE"
fi

echo "coverage patrol: failed to produce a valid report (exit=$CODE)" >&2
if [[ -s "$ERR_FILE" ]]; then
  cat "$ERR_FILE" >&2
fi
rm -f "$TMP_FILE" "$ERR_FILE"
if [[ "$CODE" -eq 0 ]]; then
  exit 1
fi
exit "$CODE"