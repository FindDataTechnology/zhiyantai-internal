#!/usr/bin/env python3
"""model_flywheel CLI — domain pack contracts and legal decision-data export.

Examples:
  python scripts/model_flywheel.py validate-pack --pack domains/law-workbench/model-pack.yaml
  python scripts/model_flywheel.py collect-legal \
      --pack domains/law-workbench/model-pack.yaml \
      --export-dir /path/to/ability-v28 \
      --out /path/to/2027-01-01-law-workbench-pack-v1
  python scripts/model_flywheel.py validate-manifest --manifest /path/to/dataset_manifest.json
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.bench.model_flywheel.contracts import (  # noqa: E402
    ModelFlywheelContractError,
    validate_dataset_manifest,
    validate_domain_pack,
)
from src.bench.model_flywheel.legal_exporter import (  # noqa: E402
    DEFAULT_SPLIT_SEED,
    ModelFlywheelExportError,
    export_legal,
    load_domain_pack,
)


def _emit(payload: dict) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))


def cmd_validate_pack(args: argparse.Namespace) -> int:
    pack = load_domain_pack(Path(args.pack))
    _emit(
        {
            "ok": True,
            "schema": pack["schema"],
            "domain_id": pack["domain_id"],
            "version": pack["version"],
            "abilities": len(pack["abilities"]),
            "decision_points": [d["id"] for d in pack["decision_points"]],
            "model_recipes": [r["id"] for r in pack["model_recipes"]],
        }
    )
    return 0


def cmd_collect_legal(args: argparse.Namespace) -> int:
    summary = export_legal(
        Path(args.pack),
        Path(args.export_dir),
        Path(args.out),
        judge_c_path=Path(args.judge_c) if args.judge_c else None,
        seed=args.seed,
        version=args.version,
    )
    _emit(summary)
    return 0


def cmd_validate_manifest(args: argparse.Namespace) -> int:
    manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
    validate_dataset_manifest(manifest)
    _emit(
        {
            "ok": True,
            "dataset_id": manifest["dataset_id"],
            "decision_point": manifest["decision_point"],
            "record_count": manifest["record_count"],
            "ready": manifest["ready"],
            "blocking_reasons": manifest["blocking_reasons"],
            "digest": manifest["digest"],
        }
    )
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="FACET domain model flywheel contracts/export")
    sub = parser.add_subparsers(dest="command", required=True)

    p_pack = sub.add_parser("validate-pack", help="validate a domain_pack.v1 YAML file")
    p_pack.add_argument("--pack", required=True)
    p_pack.set_defaults(func=cmd_validate_pack)

    p_collect = sub.add_parser("collect-legal", help="export legal ability cards, decision traces and manifests")
    p_collect.add_argument("--pack", required=True)
    p_collect.add_argument("--export-dir", required=True, help="directory containing ability_snapshots.jsonl/spawn_executions.jsonl")
    p_collect.add_argument("--out", required=True)
    p_collect.add_argument("--judge-c", help="optional Judge-C quadruple JSONL path")
    p_collect.add_argument("--seed", default=DEFAULT_SPLIT_SEED)
    p_collect.add_argument("--version", default="0.1.0")
    p_collect.set_defaults(func=cmd_collect_legal)

    p_manifest = sub.add_parser("validate-manifest", help="validate a dataset_manifest.v1 JSON file")
    p_manifest.add_argument("--manifest", required=True)
    p_manifest.set_defaults(func=cmd_validate_manifest)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except (ModelFlywheelContractError, ModelFlywheelExportError) as exc:
        _emit({"ok": False, "error": exc.as_dict()})
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
