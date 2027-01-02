#!/usr/bin/env python3
"""Export task_plan_event/1 ledgers and build plan-level datasets.

Examples:
  python scripts/plan_exporter.py export --events events.jsonl --out /tmp/plan-export
  python scripts/plan_exporter.py dataset --export-dir /tmp/plan-export --out /tmp/plan-dataset
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.bench.model_flywheel.plan_exporter import (  # noqa: E402
    build_plan_dataset,
    export_plan_events,
    plan_export_summary,
)
from src.bench.model_flywheel.plan_shadow import train_and_evaluate_shadow  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="task_plan_event/1 export + dataset builder")
    sub = parser.add_subparsers(dest="command", required=True)

    export = sub.add_parser("export", help="validate + split plan events")
    export.add_argument("--events", required=True, help="JSONL file or directory of JSONL")
    export.add_argument("--out", required=True)
    export.add_argument("--since")
    export.add_argument("--until")
    export.add_argument("--domain")

    dataset = sub.add_parser("dataset", help="join export into plan_examples + manifest")
    dataset.add_argument("--export-dir", required=True)
    dataset.add_argument("--out", required=True)
    dataset.add_argument("--min-labeled-per-domain", type=int, default=200)
    dataset.add_argument("--min-failures-per-domain", type=int, default=20)
    dataset.add_argument("--min-harnesses-per-domain", type=int, default=2)

    shadow = sub.add_parser("shadow", help="train + evaluate CPU baseline selector in shadow mode")
    shadow.add_argument("--dataset-dir", required=True)
    shadow.add_argument("--out", required=True)
    shadow.add_argument("--epochs", type=int, default=80)
    shadow.add_argument("--lr", type=float, default=0.25)
    shadow.add_argument("--l2", type=float, default=0.001)

    args = parser.parse_args(argv)
    if args.command == "export":
        manifest = export_plan_events(
            args.events,
            args.out,
            since=args.since,
            until=args.until,
            domain=args.domain,
        )
        print(plan_export_summary(manifest))
        return 0 if manifest["rejected_events"] == 0 else 1

    if args.command == "shadow":
        report = train_and_evaluate_shadow(
            args.dataset_dir,
            args.out,
            epochs=args.epochs,
            lr=args.lr,
            l2=args.l2,
        )
        print(json.dumps({"model_id": report["model_id"], "mode": report["mode"], "test": report["splits"]["test"]}, ensure_ascii=False))
        return 0

    manifest = build_plan_dataset(
        args.export_dir,
        args.out,
        min_labeled_per_domain=args.min_labeled_per_domain,
        min_failures_per_domain=args.min_failures_per_domain,
        min_harnesses_per_domain=args.min_harnesses_per_domain,
    )
    print(json.dumps({"example_count": manifest["example_count"], "labeled_count": manifest["labeled_count"], "ready": manifest["gate"]["ready"], "ready_domains": manifest["gate"]["ready_domains"]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
