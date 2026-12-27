#!/usr/bin/env bash
# Local-only bench_obs kernel API launcher (used by cloud.finddata.bench-obs-api).
# Reads ~/.facet/bench-obs.env when present; no secret is stored in the repo.
# Expected env: FACET_GATEWAY_SECRET, BENCH_OBS_DATABASE_URL, BENCH_OBS_PYTHON,
# BENCH_OBS_API_PORT (default 8110), AUTH_MODE=facet (defaulted below).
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
PORT="${BENCH_OBS_API_PORT:-8110}"
# This launcher only serves behind the FACET trusted gateway; the shared
# FACET_GATEWAY_SECRET is still mandatory (the app fails closed without it).
export AUTH_MODE="${AUTH_MODE:-facet}"
cd "$REPO_ROOT"
export PYTHONPATH="$REPO_ROOT${PYTHONPATH:+:$PYTHONPATH}"
exec "$PYTHON_BIN" -m uvicorn src.web.kernel_app:app --host 127.0.0.1 --port "$PORT"