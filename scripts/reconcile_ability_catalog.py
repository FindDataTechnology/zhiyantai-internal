#!/usr/bin/env python3
"""Three-way reconciliation of catalog-only ability entries.

Example:
  python scripts/reconcile_ability_catalog.py \
    --inventory reports/2027-01-02-ability-inventory.json \
    --api-base https://facet.finddatatech.cloud \
    --out-json reports/2027-01-02-ability-catalog-reconciliation.json \
    --out-md reports/2027-01-02-ability-catalog-reconciliation.md
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.bench.model_flywheel.catalog_reconcile import (  # noqa: E402
    probe_live_abilities,
    reconcile_catalog_only,
    write_reconciliation,
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Reconcile ability manifests, domains.json catalog, and live registry")
    parser.add_argument("--inventory", required=True, help="ability inventory JSON produced by scripts/ability_inventory.py")
    parser.add_argument("--api-base", default=None, help="FACET base URL to probe (/api/abilities/<id>); omit to skip live probe")
    parser.add_argument("--timeout", type=float, default=8.0)
    parser.add_argument("--out-json", required=True)
    parser.add_argument("--out-md")
    args = parser.parse_args(argv)

    inventory = json.loads(Path(args.inventory).read_text(encoding="utf-8"))
    live = None
    if args.api_base:
        ids = [e["id"] for e in inventory.get("catalog_only_entries") or [] if isinstance(e, dict) and e.get("id")]
        live = probe_live_abilities(ids, api_base=args.api_base, timeout=args.timeout)
    report = reconcile_catalog_only(inventory, live=live, api_base=args.api_base)
    write_reconciliation(report, out_json=args.out_json, out_md=args.out_md)
    print(json.dumps(report["summary"], ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
