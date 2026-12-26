#!/usr/bin/env python3
"""Register and publish the content-production fleet metrics in Zhiyantai.

    uv run python scripts/register_content_production_metrics.py --dry-run
    uv run python scripts/register_content_production_metrics.py \
        --export-snapshot /tmp/content-production-metrics-ontology.json

This is idempotent: re-running with unchanged content returns the same
publication digest/version.  Template version bumps and domain creation are
hard-stop actions, so ``--actor`` must be an operator/human identity.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", default=None,
                    help="metric seed JSON (default data/ontology/content_production_metrics.json)")
    ap.add_argument("--actor", default="operator:content-production-metrics-ontology")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--skip-publish", action="store_true")
    ap.add_argument("--export-snapshot", default=None,
                    help="write the exact pull-API payload to this path")
    return ap


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    from src.bench import content_production_metrics
    from src.eval.db import connect

    conn = connect()
    result = content_production_metrics.register(
        conn,
        data_path=Path(args.data) if args.data else None,
        actor=args.actor,
        dry_run=args.dry_run,
        export_snapshot=Path(args.export_snapshot) if args.export_snapshot else None,
        publish=not args.skip_publish,
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())