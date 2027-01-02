#!/usr/bin/env python3
"""model_flywheel CLI — domain pack contracts and legal decision-data export.

Examples:
  python scripts/model_flywheel.py validate-pack --pack domains/law-workbench/model-pack.yaml
  python scripts/model_flywheel.py collect-legal \
      --pack domains/law-workbench/model-pack.yaml \
      --export-dir /path/to/ability-v28 \
      --out /path/to/2027-01-01-law-workbench-pack-v1
  python scripts/model_flywheel.py collect-spawn \
      --pack domains/finance-workbench/model-pack.yaml \
      --export-dir /path/to/ability-v28 \
      --out /path/to/2027-01-01-finance-workbench-pack-v1
  python scripts/model_flywheel.py collect-labeled \
      --pack domains/education/model-pack.yaml \
      --decision-point education.retrieval_grounding_verdict \
      --input /path/to/edu_labeled_gold.jsonl --out /path/to/edu-labeled-export
  python scripts/model_flywheel.py validate-manifest --manifest /path/to/dataset_manifest.json
  python scripts/model_flywheel.py generate-synthetic \
      --pack domains/finance-workbench/model-pack.yaml \
      --out /path/to/synthetic-fixture --records 400
  python scripts/model_flywheel.py scaffold-catalog \
      --catalog domains/flywheel-catalog.yaml \
      --snapshot /path/to/ability_snapshots.jsonl --out-root .
  python scripts/model_flywheel.py sync-pack-abilities \
      --catalog domains/flywheel-catalog.yaml \
      --snapshot /path/to/ability_snapshots.jsonl --out-root . --write
  python scripts/model_flywheel.py audit-coverage \
      --catalog domains/flywheel-catalog.yaml \
      --export-dir /path/to/ability-v28 \
      --out /path/to/coverage.json --md-out reports/2027-01-01-model-flywheel-coverage.md
  python scripts/model_flywheel.py train-baseline \
      --manifest /path/to/dataset_manifest.json --out /path/to/model-out --allow-unready
  python scripts/model_flywheel.py predict-baseline --model /path/to/model.json --trace trace.json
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
from src.bench.model_flywheel.domain_scaffold import (  # noqa: E402
    audit_coverage,
    scaffold_catalog,
    sync_pack_abilities,
)
from src.bench.model_flywheel.labeled_exporter import export_labeled_pack  # noqa: E402
from src.bench.model_flywheel.legal_exporter import (  # noqa: E402
    DEFAULT_SPLIT_SEED,
    ModelFlywheelExportError,
    export_legal,
    load_domain_pack,
)
from src.bench.model_flywheel.spawn_exporter import export_spawn_pack  # noqa: E402
from src.bench.model_flywheel.synthetic import generate_synthetic_dataset  # noqa: E402
from src.bench.model_flywheel.trainer import (  # noqa: E402
    DEFAULT_ABSTAIN_THRESHOLD,
    DEFAULT_EPOCHS,
    DEFAULT_L2,
    DEFAULT_LR,
    DEFAULT_MAX_VOCAB,
    ModelTrainingError,
    predict_baseline,
    train_baseline,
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


def cmd_collect_spawn(args: argparse.Namespace) -> int:
    export_dirs = [Path(d) for d in args.export_dir]
    summary = export_spawn_pack(
        Path(args.pack),
        export_dirs[0] if len(export_dirs) == 1 else export_dirs,
        Path(args.out),
        decision_point=args.decision_point,
        seed=args.seed,
        version=args.version,
    )
    _emit(summary)
    return 0


def cmd_collect_labeled(args: argparse.Namespace) -> int:
    summary = export_labeled_pack(
        Path(args.pack),
        Path(args.input),
        Path(args.out),
        decision_point=args.decision_point,
        seed=args.seed,
        version=args.version,
    )
    _emit(summary)
    return 0


def cmd_generate_synthetic(args: argparse.Namespace) -> int:
    summary = generate_synthetic_dataset(
        Path(args.pack),
        Path(args.out),
        decision_point=args.decision_point,
        records=args.records,
        seed=args.seed,
        positive_ratio=args.positive_ratio,
        noise_rate=args.noise_rate,
        split_seed=args.split_seed,
        version=args.version,
    )
    _emit(summary)
    return 0


def cmd_scaffold_catalog(args: argparse.Namespace) -> int:
    summary = scaffold_catalog(
        Path(args.catalog),
        Path(args.snapshot),
        Path(args.out_root),
        domains=args.domain or None,
        write=args.write,
        updated_at=args.updated_at,
    )
    _emit(summary)
    return 0


def cmd_sync_pack_abilities(args: argparse.Namespace) -> int:
    summary = sync_pack_abilities(
        Path(args.catalog),
        Path(args.snapshot),
        Path(args.out_root),
        domains=args.domain or None,
        write=args.write,
    )
    _emit(summary)
    return 0


def cmd_audit_coverage(args: argparse.Namespace) -> int:
    report = audit_coverage(
        Path(args.catalog),
        [Path(d) for d in args.export_dir],
        seed=args.seed,
        out=Path(args.out) if args.out else None,
        md_out=Path(args.md_out) if args.md_out else None,
    )
    _emit(report)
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


def cmd_train_baseline(args: argparse.Namespace) -> int:
    artifact = train_baseline(
        Path(args.manifest),
        Path(args.out),
        allow_unready=args.allow_unready,
        max_vocab=args.max_vocab,
        epochs=args.epochs,
        lr=args.lr,
        l2=args.l2,
        abstain_threshold=args.abstain_threshold,
        version=args.version,
    )
    _emit(
        {
            "ok": True,
            "model_id": artifact["model_id"],
            "version": artifact["version"],
            "digest": artifact["digest"],
            "deployment_status": artifact["deployment_status"],
            "production_eligible": artifact["production_eligible"],
            "synthetic_only": bool(artifact.get("synthetic_only", False)),
            "data_gate_ready": artifact["data_gate_ready"],
            "training_summary": artifact["training_summary"],
            "eval": artifact["eval"],
        }
    )
    return 0


def cmd_predict_baseline(args: argparse.Namespace) -> int:
    model = json.loads(Path(args.model).read_text(encoding="utf-8"))
    trace = json.loads(Path(args.trace).read_text(encoding="utf-8"))
    _emit({"ok": True, "prediction": predict_baseline(model, trace)})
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

    p_spawn = sub.add_parser("collect-spawn", help="export ability cards + observed spawn traces for any domain pack")
    p_spawn.add_argument("--pack", required=True)
    p_spawn.add_argument(
        "--export-dir",
        required=True,
        action="append",
        help="directory containing ability_snapshots.jsonl/spawn_executions.jsonl; repeat to merge multiple export dates",
    )
    p_spawn.add_argument("--out", required=True)
    p_spawn.add_argument("--decision-point", help="optional explicit spawn decision point id (defaults to pack source_kind=spawn_execution)")
    p_spawn.add_argument("--seed", default=DEFAULT_SPLIT_SEED)
    p_spawn.add_argument("--version", default="0.1.0")
    p_spawn.set_defaults(func=cmd_collect_spawn)

    p_manifest = sub.add_parser("validate-manifest", help="validate a dataset_manifest.v1 JSON file")
    p_manifest.add_argument("--manifest", required=True)
    p_manifest.set_defaults(func=cmd_validate_manifest)

    p_labeled = sub.add_parser(
        "collect-labeled",
        help="export expert-labeled examples for a labeled_examples decision point",
    )
    p_labeled.add_argument("--pack", required=True)
    p_labeled.add_argument("--input", required=True, help="JSONL rows with context, label, label_source, dataset_tier and evidence_refs")
    p_labeled.add_argument("--out", required=True)
    p_labeled.add_argument("--decision-point", help="optional labeled_examples decision point id (defaults when the pack declares only one)")
    p_labeled.add_argument("--seed", default=DEFAULT_SPLIT_SEED)
    p_labeled.add_argument("--version", default="0.1.0")
    p_labeled.set_defaults(func=cmd_collect_labeled)

    p_synth = sub.add_parser(
        "generate-synthetic",
        help="generate a clearly labeled synthetic fixture dataset for pipeline testing (never real evidence)",
    )
    p_synth.add_argument("--pack", required=True)
    p_synth.add_argument("--out", required=True)
    p_synth.add_argument("--decision-point", help="binary decision point id (defaults to pack spawn point or sole binary point)")
    p_synth.add_argument("--records", type=int, default=400)
    p_synth.add_argument("--seed", default="synthetic-v1")
    p_synth.add_argument("--positive-ratio", type=float, default=0.5)
    p_synth.add_argument("--noise-rate", type=float, default=0.08)
    p_synth.add_argument("--split-seed", default=DEFAULT_SPLIT_SEED)
    p_synth.add_argument("--version", default="0.1.0")
    p_synth.set_defaults(func=cmd_generate_synthetic)

    p_scaffold = sub.add_parser(
        "scaffold-catalog",
        help="scaffold missing domain packs from domains/flywheel-catalog.yaml + real ability snapshots",
    )
    p_scaffold.add_argument("--catalog", required=True)
    p_scaffold.add_argument("--snapshot", required=True, help="path to ability_snapshots.jsonl")
    p_scaffold.add_argument("--out-root", default=".", help="repo root used to resolve solution_pack paths")
    p_scaffold.add_argument("--domain", action="append", help="restrict to catalog domain id; repeatable")
    p_scaffold.add_argument("--write", action="store_true", help="write missing packs/READMEs (never overwrites existing packs)")
    p_scaffold.add_argument("--updated-at", help="override catalog updated_at for generated provenance")
    p_scaffold.set_defaults(func=cmd_scaffold_catalog)

    p_sync = sub.add_parser(
        "sync-pack-abilities",
        help="sync existing domain pack ability version/digest pins from the latest real snapshot (adds missing snapshot abilities)",
    )
    p_sync.add_argument("--catalog", required=True)
    p_sync.add_argument("--snapshot", required=True, help="path to ability_snapshots.jsonl")
    p_sync.add_argument("--out-root", default=".", help="repo root used to resolve solution_pack paths")
    p_sync.add_argument("--domain", action="append", help="restrict to catalog domain id; repeatable")
    p_sync.add_argument("--write", action="store_true", help="apply changes (default is preview only)")
    p_sync.set_defaults(func=cmd_sync_pack_abilities)

    p_audit = sub.add_parser(
        "audit-coverage",
        help="audit all catalog domains against packs + real export dirs (read-only)",
    )
    p_audit.add_argument("--catalog", required=True)
    p_audit.add_argument("--export-dir", required=True, action="append", help="directory containing ability_snapshots.jsonl and spawn_executions.jsonl; repeatable")
    p_audit.add_argument("--seed", default=DEFAULT_SPLIT_SEED)
    p_audit.add_argument("--out", help="optional JSON report output path")
    p_audit.add_argument("--md-out", help="optional Markdown report output path")
    p_audit.set_defaults(func=cmd_audit_coverage)

    p_train = sub.add_parser("train-baseline", help="verify dataset gate and train an experimental linear baseline")
    p_train.add_argument("--manifest", required=True)
    p_train.add_argument("--out", required=True)
    p_train.add_argument("--allow-unready", action="store_true", help="allow an unready dataset; output is experimental_only")
    p_train.add_argument("--max-vocab", type=int, default=DEFAULT_MAX_VOCAB)
    p_train.add_argument("--epochs", type=int, default=DEFAULT_EPOCHS)
    p_train.add_argument("--lr", type=float, default=DEFAULT_LR)
    p_train.add_argument("--l2", type=float, default=DEFAULT_L2)
    p_train.add_argument("--abstain-threshold", type=float, default=DEFAULT_ABSTAIN_THRESHOLD)
    p_train.add_argument("--version", default="0.1.0")
    p_train.set_defaults(func=cmd_train_baseline)

    p_predict = sub.add_parser("predict-baseline", help="run one decision trace through a trained baseline model")
    p_predict.add_argument("--model", required=True)
    p_predict.add_argument("--trace", required=True)
    p_predict.set_defaults(func=cmd_predict_baseline)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except (ModelFlywheelContractError, ModelFlywheelExportError, ModelTrainingError) as exc:
        _emit({"ok": False, "error": exc.as_dict()})
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
