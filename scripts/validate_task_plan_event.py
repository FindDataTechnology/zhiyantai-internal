#!/usr/bin/env python3
"""Read-only validator for ``task_plan_event/1`` JSON files.

Examples:
  python scripts/validate_task_plan_event.py --input event.json
  python scripts/validate_task_plan_event.py --input event.json --decision-only
  python scripts/validate_task_plan_event.py --input event.json --json
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.bench.model_flywheel.task_plan import (  # noqa: E402
    validate_decision_snapshot,
    validate_task_plan_event,
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate task_plan_event/1 JSON.")
    parser.add_argument("--input", required=True, help="path to a JSON event file")
    parser.add_argument("--decision-only", action="store_true", help="forbid outcome fields")
    parser.add_argument("--json", action="store_true", dest="as_json")
    args = parser.parse_args(argv)

    try:
        event = json.loads(Path(args.input).read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001
        errors = [f"input: failed to read JSON: {exc}"]
    else:
        errors = (
            validate_decision_snapshot(event)
            if args.decision_only
            else validate_task_plan_event(event)
        )

    if args.as_json:
        print(json.dumps({"valid": not errors, "errors": errors}, ensure_ascii=False))
    elif errors:
        for error in errors:
            print(error)
    else:
        print("valid task_plan_event/1")
    return 0 if not errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
