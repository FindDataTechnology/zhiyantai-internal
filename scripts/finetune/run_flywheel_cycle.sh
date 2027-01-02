#!/usr/bin/env bash
# One model-flywheel cycle: export -> dataset -> shadow -> inventory -> reconcile.
# Fail fast on export errors; keep going to report status for dataset/shadow.
set -euo pipefail

: "${FACET_REPO:?set FACET_REPO}"
: "${FACET_PY:?set FACET_PY}"
: "${FACET_REPORTS:?set FACET_REPORTS}"
: "${FACET_PLATFORM:?set FACET_PLATFORM}"
: "${FACET_PACKS:?set FACET_PACKS}"
mkdir -p "$FACET_REPORTS"
DAY="$(date +%F)"
cd "$FACET_REPO"

# 1) Optional: export task_plan records from FACET work store when CLI + URL are available.
if command -v facet >/dev/null 2>&1 && [ -n "${FACET_WORK_STORE_URL:-}" ]; then
  facet work task-plan-events --out "$FACET_REPORTS/plan-events-$DAY.jsonl"
  "$FACET_PY" scripts/plan_exporter.py export \
    --events "$FACET_REPORTS/plan-events-$DAY.jsonl" \
    --out "$FACET_REPORTS/export-$DAY"
  "$FACET_PY" scripts/plan_exporter.py dataset \
    --export-dir "$FACET_REPORTS/export-$DAY" \
    --out "$FACET_REPORTS/dataset-$DAY"
  "$FACET_PY" scripts/plan_exporter.py shadow \
    --dataset-dir "$FACET_REPORTS/dataset-$DAY" \
    --out "$FACET_REPORTS/shadow-$DAY"
  if [ -f "$FACET_REPORTS/shadow-$DAY/model.json" ]; then
    "$FACET_PY" scripts/plan_eval.py \
      --dataset-dir "$FACET_REPORTS/dataset-$DAY" \
      --model "$FACET_REPORTS/shadow-$DAY/model.json" \
      --out "$FACET_REPORTS/eval-$DAY"
  fi
else
  echo "skip plan export/dataset/shadow: facet CLI or FACET_WORK_STORE_URL not configured"
fi

# 2) Inventory + catalog reconciliation (no network needed for inventory; reconcile probes live API).
"$FACET_PY" scripts/ability_inventory.py \
  --src "$FACET_PLATFORM/abilities" \
  --extra-dir "$FACET_PLATFORM/docs/ability-portfolio/ability-manifests" \
  --catalog-json "$FACET_PLATFORM/web/public/domains.json" \
  --domain-owners "$FACET_PLATFORM/abilities/domain-owners.json" \
  --contract-policy "$FACET_PLATFORM/docs/ability-portfolio/ability-contract-policy.json" \
  --packs-src "$FACET_PACKS" \
  --out-json "$FACET_REPORTS/inventory-$DAY.json" \
  --out-md "$FACET_REPORTS/inventory-$DAY.md"
"$FACET_PY" scripts/reconcile_ability_catalog.py \
  --inventory "$FACET_REPORTS/inventory-$DAY.json" \
  --api-base "${FACET_API_BASE:-https://facet.finddatatech.cloud}" \
  --out-json "$FACET_REPORTS/reconcile-$DAY.json" \
  --out-md "$FACET_REPORTS/reconcile-$DAY.md"
echo "model flywheel cycle finished for $DAY"
