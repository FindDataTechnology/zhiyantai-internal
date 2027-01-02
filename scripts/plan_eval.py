#!/usr/bin/env python3
"""Offline evaluation for task-plan datasets.

Example:
  python scripts/plan_eval.py --dataset-dir /tmp/plan-dataset --out /tmp/plan-eval
  python scripts/plan_eval.py --dataset-dir /tmp/plan-dataset --model /tmp/shadow/model.json --out /tmp/plan-eval
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.bench.model_flywheel.plan_eval import (  # noqa: E402
    DEFAULT_THRESHOLDS,
    evaluate_plan_dataset,
    render_eval_markdown,
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Evaluate task-plan decision examples")
    parser.add_argument("--dataset-dir", required=True)
    parser.add_argument("--model", help="optional shadow model.json; omit for logged-order recall only")
    parser.add_argument("--out", required=True, help="output directory")
    parser.add_argument("--k", type=int, default=3)
    parser.add_argument("--thresholds", default=",".join(str(t) for t in DEFAULT_THRESHOLDS))
    args = parser.parse_args(argv)
    thresholds = tuple(float(x) for x in args.thresholds.split(",") if x.strip())
    report = evaluate_plan_dataset(args.dataset_dir, model_path=args.model, k=args.k, thresholds=thresholds)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "eval_report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    (out / "eval_report.md").write_text(render_eval_markdown(report), encoding="utf-8")
    print(json.dumps({
        "examples": report["examples_total"],
        "labeled": report["labeled_total"],
        "recall_at_k": report["candidate_recall_at_k"]["value"],
        "brier": report["calibration"]["brier"],
        "ece": report["calibration"]["ece"],
        "failure_recall": report["failure_recall"],
    }, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
