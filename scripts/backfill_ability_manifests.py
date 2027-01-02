#!/usr/bin/env python3
"""Backfill ability/1 manifests from the live registry + catalog declarations.

Example:
  python scripts/backfill_ability_manifests.py \
    --platform /Users/chengsishi/finddata/paas-task-plan-wt \
    --reconcile reports/2027-01-02-ability-catalog-reconciliation.json \
    --api-base https://facet.finddatatech.cloud \
    --out-json reports/2027-01-02-ability-manifest-backfill.json \
    --out-md reports/2027-01-02-ability-manifest-backfill.md \
    --apply
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.bench.model_flywheel.ability_backfill import (  # noqa: E402
    render_backfill_markdown,
    run_backfill,
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Backfill ability/1 manifests from live registry and catalog declarations")
    parser.add_argument("--platform", required=True, help="platform repo root containing web/public/domains.json")
    parser.add_argument("--reconcile", required=True, help="catalog reconciliation JSON report")
    parser.add_argument("--api-base", default="https://facet.finddatatech.cloud")
    parser.add_argument("--timeout", type=float, default=15.0)
    parser.add_argument("--out-json", required=True)
    parser.add_argument("--out-md")
    parser.add_argument("--apply", action="store_true", help="write manifests and normalized policies (default dry-run)")
    parser.add_argument("--no-normalize-existing", action="store_true")
    args = parser.parse_args(argv)

    reconcile_report = json.loads(Path(args.reconcile).read_text(encoding="utf-8"))
    report = run_backfill(
        platform_root=args.platform,
        reconcile_report=reconcile_report,
        api_base=args.api_base,
        timeout=args.timeout,
        apply=args.apply,
        normalize_existing=not args.no_normalize_existing,
    )
    out_json = Path(args.out_json)
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if args.out_md:
        out_md = Path(args.out_md)
        out_md.parent.mkdir(parents=True, exist_ok=True)
        out_md.write_text(render_backfill_markdown(report), encoding="utf-8")
    print(json.dumps(report["summary"], ensure_ascii=False))
    return 0 if not report["errors"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
