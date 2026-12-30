#!/usr/bin/env python3
"""bench_obs CLI — P1 observation runtime for the first domain (Tide).

Examples:
  python scripts/bench_obs.py bootstrap-schema
  python scripts/bench_obs.py publish-catalog
  python scripts/bench_obs.py collect --tide-dsn postgresql://chengsishi@127.0.0.1:5432/tide --days 30 --to 2026-12-27
  python scripts/bench_obs.py rebuild --from 2026-12-16 --to 2026-12-27 --reason manual_check
  python scripts/bench_obs.py query --definition tide.done_cards --from 2026-12-16 --to 2026-12-27
  python scripts/bench_obs.py health
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.bench.obs import catalog as obs_catalog  # noqa: E402
from src.bench.obs import export as obs_export  # noqa: E402
from src.bench.obs import query as obs_query  # noqa: E402
from src.bench.obs import store  # noqa: E402
from src.bench.obs import training_loop as obs_loop  # noqa: E402
from src.bench.obs import sprint_packets, training_pipeline as obs_pipeline  # noqa: E402
from src.bench.obs import decision_model as obs_decision  # noqa: E402
from src.bench.obs import work_runs as obs_work_runs  # noqa: E402
from src.bench.obs.collectors.facet_metrics import (  # noqa: E402
    DEFAULT_SNAPSHOT_PATH,
    collect_facet_metrics,
)
from src.bench.obs.collectors.collab import collect_collab  # noqa: E402
from src.bench.obs.collectors.decisions import collect_decisions  # noqa: E402
from src.bench.obs.collectors.ability import collect_ability  # noqa: E402
from src.bench.obs.collectors.work import collect_work  # noqa: E402
from src.bench.obs.collectors.solution_ops import collect_solution_ops  # noqa: E402
from src.bench.obs.collectors.pack_agent import collect_pack_agent  # noqa: E402
from src.bench.obs.collectors.tide import collect_tide, rebuild_snapshots  # noqa: E402
from src.bench.obs.contracts import validate_catalog  # noqa: E402

DEFAULT_TIDE_DSN = "postgresql://chengsishi@127.0.0.1:5432/tide"
DEFAULT_FACET_DSN = "postgresql://chengsishi@127.0.0.1:5432/facet"
DEFAULT_WORK_DSN = "postgresql://chengsishi@127.0.0.1:5432/facet_work?schema=fleet"


def _print(payload) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))


def cmd_bootstrap(args) -> int:
    result = store.bootstrap_role_and_database(
        admin_url=args.admin_dsn or None,
        obs_url=args.dsn or None,
    )
    result["dsn"] = args.dsn or store.obs_dsn()
    _print(result)
    return 0


def cmd_publish(args) -> int:
    with store.connect(args.dsn or None) as conn:
        result = obs_catalog.publish_seed_catalog(conn, path=args.file, source=args.source)
    _print(result)
    return 0


def cmd_collect(args) -> int:
    tide_dsn = args.tide_dsn or os.environ.get("TIDE_DATABASE_URL") or DEFAULT_TIDE_DSN
    with store.connect(args.dsn or None) as obs_conn:
        with psycopg.connect(tide_dsn, row_factory=dict_row) as source_conn:
            result = collect_tide(
                obs_conn,
                source_conn,
                tenant_id=args.tenant,
                days=args.days,
                end_date=args.to,
                metric_ids=args.metric or None,
            )
    _print(result)
    return 0


def cmd_collect_facet_metrics(args) -> int:
    with store.connect(args.dsn or None) as conn:
        result = collect_facet_metrics(
            conn,
            snapshot_path=args.snapshot or None,
            tenant_id=args.tenant,
            include_partial=args.include_partial,
        )
    _print(result)
    return 0


def cmd_collect_collab(args) -> int:
    facet_dsn = (
        args.facet_dsn
        or os.environ.get("FACET_DSN")
        or os.environ.get("FACET_DATABASE_URL")
        or DEFAULT_FACET_DSN
    )
    with store.connect(args.dsn or None) as obs_conn:
        with psycopg.connect(facet_dsn, row_factory=dict_row) as source_conn:
            result = collect_collab(
                obs_conn,
                source_conn,
                tenant_id=args.tenant,
                days=args.days,
                end_date=args.to,
                metric_ids=args.metric or None,
            )
    _print(result)
    return 0


def cmd_collect_decisions(args) -> int:
    tide_dsn = (
        args.tide_dsn
        or os.environ.get("TIDE_DSN")
        or os.environ.get("TIDE_DATABASE_URL")
        or DEFAULT_TIDE_DSN
    )
    facet_dsn = (
        args.facet_dsn
        or os.environ.get("FACET_DSN")
        or os.environ.get("FACET_DATABASE_URL")
        or DEFAULT_FACET_DSN
    )
    with store.connect(args.dsn or None) as obs_conn:
        result = collect_decisions(
            obs_conn,
            tide_dsn=tide_dsn,
            facet_dsn=facet_dsn,
            tenant_id=args.tenant,
            days=args.days,
            memory_review_tenant=args.memory_review_tenant,
        )
    _print(result)
    return 0


def cmd_collect_ability(args) -> int:
    facet_dsn = (
        args.facet_dsn
        or os.environ.get("FACET_DSN")
        or os.environ.get("FACET_DATABASE_URL")
        or DEFAULT_FACET_DSN
    )
    with store.connect(args.dsn or None) as obs_conn:
        result = collect_ability(
            obs_conn,
            facet_dsn=facet_dsn,
            tenant_id=args.tenant,
            days=args.days,
        )
    _print(result)
    return 0


def cmd_collect_work(args) -> int:
    work_dsn = (
        args.work_dsn
        or os.environ.get("FACET_WORK_DSN")
        or os.environ.get("FACET_WORK_STORE_URL")
        or DEFAULT_WORK_DSN
    )
    with store.connect(args.dsn or None) as obs_conn:
        result = collect_work(
            obs_conn,
            work_dsn=work_dsn,
            tenant_id=args.tenant,
            days=args.days,
        )
    _print(result)
    return 0


def cmd_collect_solution_ops(args) -> int:
    with store.connect(args.dsn or None) as obs_conn:
        result = collect_solution_ops(
            obs_conn,
            tenant_id=args.tenant,
            base_url=args.base_url,
            days=args.days,
            end_date=args.to,
            metric_ids=args.metric or None,
        )
    _print(result)
    return 0


def cmd_collect_pack_agent(args) -> int:
    with store.connect(args.dsn or None) as obs_conn:
        result = collect_pack_agent(
            obs_conn,
            tenant_id=args.tenant,
            base_url=args.base_url,
            days=args.days,
            end_date=args.to,
            metric_ids=args.metric or None,
        )
    _print(result)
    return 0


def cmd_rebuild(args) -> int:
    with store.connect(args.dsn or None) as conn:
        result = rebuild_snapshots(
            conn,
            tenant_id=args.tenant,
            from_date=args.from_date,
            to_date=args.to_date,
            metric_ids=args.metric or None,
            reason=args.reason,
        )
    _print(result)
    return 0


def cmd_query(args) -> int:
    with store.connect(args.dsn or None) as conn:
        result = obs_query.timeline(
            conn,
            definition_id=args.definition,
            from_date=args.from_date,
            to_date=args.to_date,
            tenant_id=args.tenant,
        )
    _print(result)
    return 0


def cmd_definitions(args) -> int:
    with store.connect(args.dsn or None) as conn:
        result = obs_query.list_definitions(conn, domain=args.domain, release_id=args.release_id)
    _print(result)
    return 0


def cmd_export_training(args) -> int:
    with store.connect(args.dsn or None) as conn:
        dataset = obs_export.build_training_dataset(
            conn,
            tenant_id=args.tenant,
            from_date=args.from_date,
            to_date=args.to_date,
            domains=args.domain or None,
            include_quality_statuses=args.quality or obs_export.DEFAULT_QUALITY_STATUSES,
            include_stale=args.include_stale,
            include_incomplete=args.include_incomplete,
            generated_at=args.generated_at,
            since_computed_at=args.since_computed_at,
            max_records=args.max_records,
            incremental_since=args.incremental_since,
            parent_dataset_id=args.parent_dataset_id,
            split_seed=args.split_seed,
            train_ratio=args.train_ratio,
            validation_ratio=args.validation_ratio,
            test_ratio=args.test_ratio,
            split_basis=args.split_basis,
            min_rows_per_split=args.min_rows_per_split,
            transcript_limit=args.transcript_limit,
            evidence_limit=args.evidence_limit,
        )
    written = obs_export.write_training_dataset(dataset, args.out)
    with store.connect(args.dsn or None) as conn:
        work_runs_export = obs_work_runs.export_work_runs(
            conn,
            Path(args.out) / "work_runs.jsonl",
            tenant_id=args.tenant,
            from_date=args.from_date,
            to_date=args.to_date,
        )
    with store.connect(args.dsn or None) as conn:
        sprint_packets_export = sprint_packets.export_sprint_packets(
            conn,
            Path(args.out) / "tide_sprint_packets.jsonl",
            tenant_id=args.tenant,
            from_date=args.from_date,
            to_date=args.to_date,
        )
    _print(
        {
            "schema": obs_export.TRAINING_MANIFEST_SCHEMA,
            "dataset_id": written["dataset_id"],
            "records": written["records"],
            "out_dir": written["out_dir"],
            "records_path": written["records_path"],
            "decisions_path": written.get("decisions_path"),
            "decision_summaries_path": written.get("decision_summaries_path"),
            "ability_snapshots_path": written.get("ability_snapshots_path"),
            "spawn_executions_path": written.get("spawn_executions_path"),
            "ability_lineage_path": written.get("ability_lineage_path"),
            "training_rows_path": written.get("training_rows_path"),
            "manifest_path": written["manifest_path"],
            "counts": dataset["manifest"]["counts"],
            "watermark": dataset["manifest"]["watermark"],
            "decisions_watermark": dataset["manifest"].get("decisions_watermark"),
            "ability_watermark": dataset["manifest"].get("ability_watermark"),
            "ability_audit": dataset["manifest"].get("ability_audit"),
            "ability_summary": dataset["manifest"].get("ability_summary"),
            "ability_join": dataset["manifest"].get("ability_join"),
            "decision_audit": dataset["manifest"].get("decision_audit"),
            "decision_join": dataset["manifest"].get("decision_join"),
            "training_ready": dataset["manifest"].get("training_ready"),
            "split_manifest": dataset["manifest"].get("split_manifest"),
            "split_coverage": dataset["manifest"].get("split_coverage"),
            "training_leakage": dataset["manifest"].get("training_leakage"),
            "dataset_versioning": dataset["manifest"].get("dataset_versioning"),
            "work_runs_path": work_runs_export["path"],
            "work_runs": work_runs_export["rows"],
            "work_runs_summary": work_runs_export,
            "tide_sprint_packets_path": sprint_packets_export["path"],
            "tide_sprint_packets": sprint_packets_export["rows"],
            "tide_sprint_packets_summary": sprint_packets_export,
            "digest": dataset["manifest"]["digest"],
        }
    )
    return 0


def cmd_export_work_runs(args) -> int:
    with store.connect(args.dsn or None) as conn:
        result = obs_work_runs.export_work_runs(
            conn,
            args.out,
            tenant_id=args.tenant,
            from_date=args.from_date,
            to_date=args.to_date,
        )
    _print(result)
    return 0


def cmd_validate_export(args) -> int:
    result = obs_export.validate_training_export(args.dir)
    _print(result)
    return 0 if result.get("valid") else 1


def cmd_merge_export(args) -> int:
    try:
        result = obs_export.merge_training_exports(
            args.base,
            args.delta,
            args.out,
            generated_at=args.generated_at,
            allow_unrelated=args.allow_unrelated,
            on_conflict=args.on_conflict,
        )
    except ValueError as exc:
        print(f"merge-export: {exc}", file=sys.stderr)
        return 2
    _print(
        {
            "schema": obs_export.TRAINING_MANIFEST_SCHEMA,
            "dataset_id": result["dataset_id"],
            "out_dir": result["out_dir"],
            "manifest_path": result["manifest_path"],
            "counts": result["manifest"]["counts"],
            "merge_provenance": result["merge_provenance"],
            "validation": {
                "valid": result["validation"].get("valid"),
                "failed_checks": result["validation"].get("failed_checks"),
                "warnings": result["validation"].get("warnings"),
            },
        }
    )
    return 0 if result["validation"].get("valid") else 1


def cmd_diff_export(args) -> int:
    try:
        result = obs_export.diff_training_exports(args.left, args.right)
    except ValueError as exc:
        print(f"diff-export: {exc}", file=sys.stderr)
        return 2
    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(
            json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
    _print(result)
    validation = result.get("validation", {})
    if not (
        validation.get("left", {}).get("valid")
        and validation.get("right", {}).get("valid")
    ):
        return 1
    if args.fail_on_regression and result.get("regressions"):
        print(
            f"diff-export: {len(result['regressions'])} regression(s) found",
            file=sys.stderr,
        )
        return 3
    return 0


def cmd_package_export(args) -> int:
    try:
        result = obs_export.build_training_package(
            args.dir,
            args.out,
            require_ready=bool(getattr(args, "require_ready", False)),
            readiness_preset=getattr(args, "readiness_preset", "sft-ready"),
        )
    except ValueError as exc:
        print(f"package-export: {exc}", file=sys.stderr)
        return 2
    _print(
        {
            "schema": obs_export.TRAINING_PACKAGE_SCHEMA,
            "package_id": result["package_id"],
            "out_dir": result["out_dir"],
            "package_manifest_path": result["package_manifest_path"],
            "source": result["manifest"]["source"],
            "counts": result["manifest"]["counts"],
            "split_coverage": result["manifest"]["split_coverage"],
            "training_leakage": result["manifest"]["training_leakage"],
            "normalized_leakage": result["manifest"].get("normalized_leakage"),
            "length_profile": (result["manifest"].get("length_profile") or {}).get(
                "summary"
            ),
            "agentic_projection": result["manifest"].get("agentic_projection"),
            "readiness": result["manifest"].get("readiness"),
            "fidelity": result["manifest"]["fidelity"],
            "files": result["manifest"]["files"],
            "validation": {
                "valid": result["validation"].get("valid"),
                "failed_checks": result["validation"].get("failed_checks"),
                "warnings": result["validation"].get("warnings"),
            },
        }
    )
    return 0 if result["validation"].get("valid") else 1


def cmd_validate_package(args) -> int:
    result = obs_export.validate_training_package(args.dir)
    _print(result)
    return 0 if result.get("valid") else 1


def cmd_assess_export(args) -> int:
    try:
        result = obs_export.assess_training_readiness(
            args.dir,
            preset=args.preset,
            min_eligible_rows=args.min_eligible_rows,
            min_rows_per_split=args.min_rows_per_split,
            max_cross_split_leakage_clusters=args.max_cross_split_leakage_clusters,
            max_normalized_cross_split_leakage_clusters=args.max_normalized_cross_split_leakage_clusters,
            require_messages=False if args.allow_missing_messages else None,
            require_fidelity_complete=False if args.allow_truncated else None,
            require_ability_metadata=False
            if args.allow_missing_ability_metadata
            else None,
            min_samples_per_ability=args.min_samples_per_ability,
            min_labeled_outcomes_per_ability=args.min_labeled_outcomes_per_ability,
            min_outcome_coverage_ratio=args.min_outcome_coverage_ratio,
        )
    except ValueError as exc:
        print(f"assess-export: {exc}", file=sys.stderr)
        return 2
    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(
            json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
    _print(result)
    return 0 if result.get("ready") else 1


def cmd_index_exports(args) -> int:
    try:
        result = obs_export.build_training_artifact_index(args.root)
    except ValueError as exc:
        print(f"index-exports: {exc}", file=sys.stderr)
        return 2
    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(
            json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
    _print(result)
    return 0


def cmd_health(args) -> int:
    try:
        with store.connect(args.dsn or None) as conn:
            result = obs_query.health(
                conn, tenant_id=args.tenant, max_age_seconds=args.max_age_seconds
            )
    except ValueError as exc:
        print(f"health: {exc}", file=sys.stderr)
        return 2
    _print(result)
    return 0


def cmd_coverage(args) -> int:
    try:
        with store.connect(args.dsn or None) as conn:
            result = obs_query.coverage(
                conn,
                tenant_id=args.tenant,
                from_date=args.from_date,
                to_date=args.to_date,
                domains=args.domain or None,
                min_ok_ratio=args.min_ok_ratio,
                max_stale_days=args.max_stale_days,
            )
    except ValueError as exc:
        print(f"coverage: {exc}", file=sys.stderr)
        return 2
    _print(result)
    fail_on = getattr(args, "fail_on", "none")
    rank = {"ok": 0, "warning": 1, "critical": 2}
    threshold = {"none": 99, "warning": 1, "critical": 2}.get(fail_on, 99)
    alert_status = result.get("alerts", {}).get("status", "ok")
    if rank.get(alert_status, 0) >= threshold:
        print(
            f"coverage: alerts.status={alert_status} reached --fail-on {fail_on}",
            file=sys.stderr,
        )
        return 3
    return 0


def _loop_exit_code(exc: obs_loop.TrainingLoopError) -> int:
    usage_codes = {
        "USAGE",
        "CONFIG_INVALID",
        "GATE_CONFIG_INVALID",
        "EVAL_SET_INVALID",
        "EVAL_RESULTS_INVALID",
        "EVAL_REPORT_INVALID",
    }
    return 2 if exc.code in usage_codes else 1


def cmd_prepare_training_job(args) -> int:
    try:
        config = json.loads(Path(args.config).read_text(encoding="utf-8"))
        result = obs_loop.build_training_job(args.package, config, args.out)
    except FileNotFoundError as exc:
        print(f"prepare-training-job: {exc}", file=sys.stderr)
        return 2
    except json.JSONDecodeError as exc:
        print(f"prepare-training-job: invalid config JSON: {exc}", file=sys.stderr)
        return 2
    except obs_loop.TrainingLoopError as exc:
        print(f"prepare-training-job: {json.dumps(exc.as_dict(), ensure_ascii=False)}", file=sys.stderr)
        return _loop_exit_code(exc)
    _print(result)
    return 0


def cmd_run_training_job(args) -> int:
    try:
        result = obs_loop.run_training_job(
            args.job,
            package_dir=args.package,
            adapter_dir=args.adapter_dir,
            trainer_command=args.trainer_command,
            out_dir=args.out,
            timeout=args.timeout,
            trainer_label=args.trainer_label,
        )
    except obs_loop.TrainingLoopError as exc:
        print(f"run-training-job: {json.dumps(exc.as_dict(), ensure_ascii=False)}", file=sys.stderr)
        return _loop_exit_code(exc)
    _print(result)
    return 0


def cmd_build_eval_report(args) -> int:
    try:
        result = obs_loop.build_eval_report(args.run, args.eval_set, args.results, args.out)
    except obs_loop.TrainingLoopError as exc:
        print(f"build-eval-report: {json.dumps(exc.as_dict(), ensure_ascii=False)}", file=sys.stderr)
        return _loop_exit_code(exc)
    _print(result)
    return 0


def cmd_run_eval(args) -> int:
    try:
        result = obs_loop.run_eval(
            args.run,
            args.eval_set,
            args.evaluator_command,
            args.evaluator_label,
            args.out,
            timeout=args.timeout,
        )
    except obs_loop.TrainingLoopError as exc:
        print(f"run-eval: {json.dumps(exc.as_dict(), ensure_ascii=False)}", file=sys.stderr)
        return _loop_exit_code(exc)
    _print(result)
    return 0


def cmd_export_eval_set(args) -> int:
    try:
        result = obs_loop.export_eval_set(args.package, args.out)
    except obs_loop.TrainingLoopError as exc:
        print(f"export-eval-set: {json.dumps(exc.as_dict(), ensure_ascii=False)}", file=sys.stderr)
        return 1
    _print(result)
    return 0


def cmd_validate_eval_set(args) -> int:
    result = obs_loop.validate_eval_set(args.package, args.eval_set)
    _print(result)
    return 0 if result.get("valid") else 1


def cmd_aggregate_eval_reports(args) -> int:
    try:
        result = obs_loop.aggregate_eval_reports(args.run, args.eval_set, args.reports, args.out)
    except obs_loop.TrainingLoopError as exc:
        print(f"aggregate-eval-reports: {json.dumps(exc.as_dict(), ensure_ascii=False)}", file=sys.stderr)
        return _loop_exit_code(exc)
    _print(result)
    return 0


def cmd_apply_eval_gate(args) -> int:
    try:
        result = obs_loop.apply_adapter_gate(
            args.registry,
            args.run,
            args.report,
            args.gate,
            baseline_report_path=args.baseline_report,
            out_path=args.out,
        )
    except obs_loop.TrainingLoopError as exc:
        print(f"apply-eval-gate: {json.dumps(exc.as_dict(), ensure_ascii=False)}", file=sys.stderr)
        return _loop_exit_code(exc)
    _print(result)
    return 0 if result.get("passed") else 1


def cmd_rollback_adapter(args) -> int:
    try:
        result = obs_loop.rollback_adapter(
            args.registry, to_adapter_id=args.to, reason=args.reason
        )
    except obs_loop.TrainingLoopError as exc:
        print(f"rollback-adapter: {json.dumps(exc.as_dict(), ensure_ascii=False)}", file=sys.stderr)
        return _loop_exit_code(exc)
    _print(result)
    return 0


def cmd_adapter_status(args) -> int:
    try:
        result = obs_loop.registry_status(args.registry)
    except obs_loop.TrainingLoopError as exc:
        print(f"adapter-status: {json.dumps(exc.as_dict(), ensure_ascii=False)}", file=sys.stderr)
        return _loop_exit_code(exc)
    _print(result)
    return 0 if result.get("valid") else 1


def cmd_validate_adapter_registry(args) -> int:
    result = obs_loop.validate_adapter_registry(args.registry)
    _print(result)
    return 0 if result.get("valid") else 1


def cmd_resolve_active_adapter(args) -> int:
    try:
        result = obs_loop.resolve_active_adapter(args.registry, args.out)
    except obs_loop.TrainingLoopError as exc:
        print(
            f"resolve-active-adapter: {json.dumps(exc.as_dict(), ensure_ascii=False)}",
            file=sys.stderr,
        )
        return _loop_exit_code(exc)
    sys.stdout.write(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True) + "\n")
    return 0


def cmd_index_training_loop(args) -> int:
    try:
        _document, text = obs_loop.write_training_loop_index(args.root, args.out)
    except obs_loop.TrainingLoopError as exc:
        print(
            f"index-training-loop: {json.dumps(exc.as_dict(), ensure_ascii=False)}",
            file=sys.stderr,
        )
        return _loop_exit_code(exc)
    sys.stdout.write(text)
    return 0


def cmd_run_training_pipeline(args) -> int:
    try:
        manifest, unchanged = obs_pipeline.run_training_pipeline(
            package_dir=args.package,
            config_path=args.config,
            eval_set_dir=args.eval_set,
            trainer_command=args.trainer_command,
            evaluator_command=args.evaluator_command,
            gate_path=args.gate,
            registry_dir=args.registry,
            out_dir=args.out,
        )
    except obs_loop.TrainingLoopError as exc:
        print(
            f"run-training-pipeline: {json.dumps(exc.as_dict(), ensure_ascii=False)}",
            file=sys.stderr,
        )
        return obs_pipeline.pipeline_exit_code(exc)
    _print({**manifest, "unchanged": unchanged})
    status = manifest.get("status")
    if status == "failed":
        error = manifest.get("error") or {}
        print(
            f"run-training-pipeline: {json.dumps(error, ensure_ascii=False)}",
            file=sys.stderr,
        )
        return 1
    if status == "gate_blocked":
        gate_id = manifest.get("gate_id")
        reasons = []
        gate_dir = (manifest.get("stages") or {}).get("gate") or {}
        if gate_dir.get("dir"):
            try:
                gate_doc = json.loads(
                    (Path(gate_dir["dir"]) / "gate_result.json").read_text(encoding="utf-8")
                )
                if isinstance(gate_doc, dict):
                    if gate_doc.get("gate_id"):
                        gate_id = gate_doc.get("gate_id")
                    if isinstance(gate_doc.get("reasons"), list):
                        reasons = gate_doc.get("reasons")
            except Exception:
                pass
        payload = {
            "code": "GATE_BLOCKED",
            "message": "adapter gate did not pass",
            "details": {"gate_id": gate_id, "reasons": reasons},
        }
        print(
            f"run-training-pipeline: {json.dumps(payload, ensure_ascii=False)}",
            file=sys.stderr,
        )
        return 1
    return 0


def cmd_scan_decision_points(args) -> int:
    try:
        result = obs_decision.scan_decision_points(
            args.export,
            split_seed=args.split_seed,
            out=args.out,
        )
    except obs_decision.DecisionModelError as exc:
        print(f"scan-decision-points: {json.dumps(exc.as_dict(), ensure_ascii=False)}", file=sys.stderr)
        return 1
    _print(result)
    return 0


def cmd_build_decision_dataset(args) -> int:
    try:
        result = obs_decision.build_decision_dataset(
            args.export,
            args.point,
            args.out,
            split_seed=args.split_seed,
        )
    except obs_decision.DecisionModelError as exc:
        print(f"build-decision-dataset: {json.dumps(exc.as_dict(), ensure_ascii=False)}", file=sys.stderr)
        return 1
    _print(result)
    return 0


def cmd_train_decision_model(args) -> int:
    try:
        result = obs_decision.train_decision_model(
            args.dataset,
            args.out,
            epochs=args.epochs,
            lr=args.lr,
            l2=args.l2,
            seed=args.seed,
            confidence_threshold=args.confidence_threshold,
            pilot=args.pilot,
        )
    except obs_decision.DecisionModelError as exc:
        print(f"train-decision-model: {json.dumps(exc.as_dict(), ensure_ascii=False)}", file=sys.stderr)
        return 3 if exc.code in ("DATASET_NOT_READY", "PILOT_DATA_INSUFFICIENT") else 1
    _print(result)
    return 0


def _parse_thresholds(raw: str | None) -> list[float] | None:
    if not raw:
        return None
    return [float(x.strip()) for x in raw.split(",") if x.strip()]


def cmd_evaluate_decision_model(args) -> int:
    try:
        result = obs_decision.evaluate_decision_model(
            args.dataset,
            args.model,
            args.out,
            thresholds=_parse_thresholds(args.thresholds),
            target_selective_accuracy=args.target_selective_accuracy,
        )
    except obs_decision.DecisionModelError as exc:
        print(f"evaluate-decision-model: {json.dumps(exc.as_dict(), ensure_ascii=False)}", file=sys.stderr)
        return 1
    _print(result)
    return 0


def cmd_predict_decision(args) -> int:
    try:
        input_obj = json.loads(Path(args.input).read_text(encoding="utf-8"))
        result = obs_decision.predict_decision(args.model, input_obj)
    except (OSError, json.JSONDecodeError) as exc:
        print(f"predict-decision: {json.dumps({'code': 'INPUT_INVALID', 'message': str(exc)}, ensure_ascii=False)}", file=sys.stderr)
        return 1
    except obs_decision.DecisionModelError as exc:
        print(f"predict-decision: {json.dumps(exc.as_dict(), ensure_ascii=False)}", file=sys.stderr)
        return 1
    _print(result)
    return 0


def cmd_run_decision_pipeline(args) -> int:
    try:
        result = obs_decision.run_decision_pipeline(
            args.export,
            args.point,
            args.out,
            split_seed=args.split_seed,
            epochs=args.epochs,
            lr=args.lr,
            l2=args.l2,
            seed=args.seed,
            target_selective_accuracy=args.target_selective_accuracy,
            pilot=args.pilot,
        )
    except obs_decision.DecisionModelError as exc:
        print(f"run-decision-pipeline: {json.dumps(exc.as_dict(), ensure_ascii=False)}", file=sys.stderr)
        return 3 if exc.code in ("DATASET_NOT_READY", "PILOT_DATA_INSUFFICIENT") else 1
    _print(result)
    return 0


def cmd_validate_catalog(args) -> int:
    payload = obs_catalog.load_seed_catalog(args.file)
    _print({"valid": True, "catalog_id": payload["catalog_id"], "definitions": len(payload["definitions"])})
    return 0


def cmd_set_retention(args) -> int:
    with store.connect(args.dsn or None) as conn:
        result = store.set_retention_policy(
            conn,
            args.tenant,
            facts_days=args.facts_days,
            snapshots_days=args.snapshots_days,
            health_days=args.health_days,
            checkpoints_days=args.checkpoints_days,
        )
    _print(result)
    return 0


def cmd_get_retention(args) -> int:
    with store.connect(args.dsn or None) as conn:
        policy = store.get_retention_policy(conn, args.tenant)
    _print({"tenant_id": args.tenant, "policy": policy})
    return 0


def cmd_prune_retention(args) -> int:
    with store.connect(args.dsn or None) as conn:
        result = store.prune_retention(conn, args.tenant, dry_run=not args.apply)
    _print(result)
    return 0


def cmd_delete_tenant(args) -> int:
    with store.connect(args.dsn or None) as conn:
        result = store.delete_tenant(conn, args.tenant, confirm=args.confirm)
    _print(result)
    return 0


def cmd_deletion_audit(args) -> int:
    with store.connect(args.dsn or None) as conn:
        result = store.list_deletion_audit(conn, args.tenant, limit=args.limit)
    _print({"tenant_id": args.tenant, "audit": result})
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="bench_obs", description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("bootstrap-schema", help="create bench_obs role/database and apply idempotent DDL")
    p.add_argument("--admin-dsn", default=None)
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_bootstrap)

    p = sub.add_parser("publish-catalog", help="publish the Tide observation catalog release")
    p.add_argument("--file", default=None)
    p.add_argument("--source", default="seed")
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_publish)

    p = sub.add_parser("collect", help="collect Tide facts from source DB and refresh snapshots")
    p.add_argument("--tide-dsn", default=None)
    p.add_argument("--dsn", default=None)
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--to", dest="to", default=None, help="inclusive complete-day end date YYYY-MM-DD (default yesterday)")
    p.add_argument("--metric", action="append", default=None)
    p.set_defaults(func=cmd_collect)

    p = sub.add_parser(
        "collect-facet-metrics",
        help="adapt existing FACET metrics snapshot store into bench_obs (platform domain)",
    )
    p.add_argument("--snapshot", default=str(DEFAULT_SNAPSHOT_PATH))
    p.add_argument("--dsn", default=None)
    p.add_argument("--tenant", default="finddata")
    p.add_argument(
        "--include-partial",
        action="store_true",
        help="also ingest today's (still overwritten) Asia/Shanghai bucket",
    )
    p.set_defaults(func=cmd_collect_facet_metrics)

    p = sub.add_parser("collect-collab", help="collect Collab metric snapshots into bench_obs")
    p.add_argument("--facet-dsn", default=None)
    p.add_argument("--dsn", default=None)
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--to", dest="to", default=None, help="inclusive end date YYYY-MM-DD (default today SH)")
    p.add_argument("--metric", action="append", default=None)
    p.set_defaults(func=cmd_collect_collab)

    p = sub.add_parser(
        "collect-decisions",
        help="collect real decision/outcome events from Tide and FACET into obs facts",
    )
    p.add_argument("--tide-dsn", default=None)
    p.add_argument("--facet-dsn", default=None)
    p.add_argument("--dsn", default=None)
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--days", type=int, default=90)
    p.add_argument(
        "--memory-review-tenant",
        default="default",
        help="FACET harness_memory_reviews tenant_id to import (local default; avoids synthetic test tenants)",
    )
    p.set_defaults(func=cmd_collect_decisions)

    p = sub.add_parser(
        "collect-ability",
        help="collect ability snapshots, lineage and spawn execution snapshots from FACET",
    )
    p.add_argument("--facet-dsn", default=None)
    p.add_argument("--dsn", default=None)
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--days", type=int, default=90)
    p.set_defaults(func=cmd_collect_ability)

    p = sub.add_parser(
        "collect-work",
        help="collect FACET work-store evidence/ledger/run/settlement/transcript records and task cards",
    )
    p.add_argument("--work-dsn", default=None)
    p.add_argument("--dsn", default=None)
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--days", type=int, default=30)
    p.set_defaults(func=cmd_collect_work)

    p = sub.add_parser("collect-solution-ops", help="collect existing solution-ops/v1 domain reports")
    p.add_argument("--base-url", default=None, help="FACET HTTP base (default http://127.0.0.1:3155)")
    p.add_argument("--dsn", default=None)
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--to", dest="to", default=None, help="inclusive end date YYYY-MM-DD (default today SH)")
    p.add_argument("--metric", action="append", default=None)
    p.set_defaults(func=cmd_collect_solution_ops)

    p = sub.add_parser("collect-pack-agent", help="collect FACET pack/agent monitoring report")
    p.add_argument("--base-url", default=None, help="FACET HTTP base (default http://127.0.0.1:3155)")
    p.add_argument("--dsn", default=None)
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--to", dest="to", default=None, help="inclusive end date YYYY-MM-DD (default today SH)")
    p.add_argument("--metric", action="append", default=None)
    p.set_defaults(func=cmd_collect_pack_agent)

    p = sub.add_parser("rebuild", help="recompute snapshots from facts for a date range")
    p.add_argument("--from", dest="from_date", required=True)
    p.add_argument("--to", dest="to_date", required=True)
    p.add_argument("--reason", default=None)
    p.add_argument("--metric", action="append", default=None)
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_rebuild)

    p = sub.add_parser("query", help="query snapshot timeline for one definition")
    p.add_argument("--definition", required=True)
    p.add_argument("--from", dest="from_date", default=None)
    p.add_argument("--to", dest="to_date", default=None)
    p.add_argument("--tenant", default=None)
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_query)

    p = sub.add_parser("definitions", help="list catalog definitions")
    p.add_argument("--domain", default=None)
    p.add_argument("--release-id", default=None)
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_definitions)

    p = sub.add_parser("health", help="show latest collector health with freshness checks")
    p.add_argument("--tenant", default=None)
    p.add_argument(
        "--max-age-seconds",
        type=int,
        default=7200,
        help="mark collector stale when its latest finished_at is older than this (default 7200)",
    )
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_health)

    p = sub.add_parser(
        "coverage",
        help="per-domain data coverage, quality mix, gaps, baseline and cross-domain alerts",
    )
    p.add_argument("--from", dest="from_date", default=None, help="inclusive YYYY-MM-DD (default: 29 days before --to)")
    p.add_argument("--to", dest="to_date", default=None, help="inclusive YYYY-MM-DD (default: today Asia/Shanghai)")
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--domain", action="append", default=None)
    p.add_argument("--min-ok-ratio", type=float, default=0.5, help="warn when ok/partial ratio is below this (0..1)")
    p.add_argument("--max-stale-days", type=int, default=2, help="warn when last ok/partial bucket is older than N days")
    p.add_argument(
        "--fail-on",
        choices=("none", "warning", "critical"),
        default="none",
        help="exit 3 when alerts.status reaches this level (for patrol/cron use)",
    )
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_coverage)

    p = sub.add_parser(
        "export-training",
        help="export deterministic JSONL training samples + manifest/digest from active snapshots",
    )
    p.add_argument("--from", dest="from_date", required=True)
    p.add_argument("--to", dest="to_date", required=True)
    p.add_argument("--out", required=True, help="output directory for records.jsonl + manifest.json")
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--domain", action="append", default=None)
    p.add_argument("--quality", action="append", default=None, help="quality status to include (repeatable)")
    p.add_argument("--include-stale", action="store_true", help="also include quality.status=stale")
    p.add_argument(
        "--include-incomplete",
        action="store_true",
        help="also include in-progress (not yet closed) daily buckets; records carry time.bucket_complete=false",
    )
    p.add_argument("--generated-at", default=None, help="override generated_at ISO timestamp for deterministic exports")
    p.add_argument(
        "--since-computed-at",
        default=None,
        help="incremental export: only snapshots with computed_at >= this ISO timestamp",
    )
    p.add_argument("--max-records", type=int, default=None)
    p.add_argument(
        "--incremental-since",
        default=None,
        help="incremental export watermark (ISO timestamp): filter metric snapshots/decisions/ability rows to timestamp >= since",
    )
    p.add_argument("--parent-dataset-id", default=None, help="metadata lineage: prior dataset id this delta builds on")
    p.add_argument("--split-seed", default="bench-obs-default-v1")
    p.add_argument("--train-ratio", type=float, default=0.8)
    p.add_argument("--validation-ratio", type=float, default=0.1)
    p.add_argument("--test-ratio", type=float, default=0.1)
    p.add_argument(
        "--split-basis",
        choices=list(obs_export.SPLIT_BASIS_VALUES),
        default="group_key",
        help="split grouping basis: group_key (legacy), task_input or prompt (leakage-aware union components)",
    )
    p.add_argument(
        "--min-rows-per-split",
        type=int,
        default=1,
        help="minimum eligible training rows per split for split_coverage diagnostics (default 1)",
    )
    p.add_argument("--transcript-limit", type=int, default=50)
    p.add_argument("--evidence-limit", type=int, default=20)
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_export_training)

    p = sub.add_parser(
        "export-work-runs",
        help="project collected FACET work run facts into work_runs.jsonl for decision-model training",
    )
    p.add_argument("--out", required=True, help="output JSONL path (e.g. <export_dir>/work_runs.jsonl)")
    p.add_argument("--from", dest="from_date", default=None, help="inclusive YYYY-MM-DD bucket lower bound")
    p.add_argument("--to", dest="to_date", default=None, help="inclusive YYYY-MM-DD bucket upper bound")
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_export_work_runs)

    p = sub.add_parser(
        "validate-export",
        help="validate an exported training dataset directory against manifest digests/counts/joins",
    )
    p.add_argument("--dir", required=True, help="export directory containing manifest.json")
    p.set_defaults(func=cmd_validate_export)

    p = sub.add_parser(
        "package-export",
        help="build a consumer-ready training package (split JSONL, messages-only SFT JSONL, agentic projection JSONL, dataset card) from a validated export",
    )
    p.add_argument("--dir", required=True, help="source export directory containing manifest.json")
    p.add_argument("--out", required=True, help="output directory for the training package")
    p.add_argument(
        "--require-ready",
        action="store_true",
        help="refuse to package unless the source export passes the selected readiness gate",
    )
    p.add_argument(
        "--readiness-preset",
        choices=sorted(obs_export.TRAINING_READINESS_PRESETS),
        default="sft-ready",
        help="readiness gate preset recorded in package_manifest.readiness (default: sft-ready)",
    )
    p.set_defaults(func=cmd_package_export)

    p = sub.add_parser(
        "validate-package",
        help="validate a training package directory against package_manifest.json",
    )
    p.add_argument("--dir", required=True, help="package directory containing package_manifest.json")
    p.set_defaults(func=cmd_validate_package)

    p = sub.add_parser(
        "assess-export",
        help="assess training readiness of an export against volume, split, leakage, fidelity and metadata gates",
    )
    p.add_argument("--dir", required=True, help="export directory containing manifest.json")
    p.add_argument("--out", default=None, help="optional path to write the readiness JSON report")
    p.add_argument(
        "--preset",
        choices=sorted(obs_export.TRAINING_READINESS_PRESETS),
        default="sft-ready",
        help="readiness gate preset (default: sft-ready); explicit numeric/allow flags override preset defaults",
    )
    p.add_argument("--min-eligible-rows", type=int, default=None)
    p.add_argument(
        "--min-rows-per-split",
        type=int,
        default=None,
        help="override per-split minimum eligible rows (default: preset or manifest split_coverage.minimum_rows_per_split then 1)",
    )
    p.add_argument("--max-cross-split-leakage-clusters", type=int, default=None)
    p.add_argument(
        "--max-normalized-cross-split-leakage-clusters",
        type=int,
        default=None,
        help="override normalized cross-split leakage threshold (default: same as --max-cross-split-leakage-clusters)",
    )
    p.add_argument("--allow-missing-messages", action="store_true", default=None)
    p.add_argument("--allow-truncated", action="store_true", default=None)
    p.add_argument(
        "--allow-missing-ability-metadata", action="store_true", default=None
    )
    p.add_argument("--min-samples-per-ability", type=int, default=None)
    p.add_argument("--min-labeled-outcomes-per-ability", type=int, default=None)
    p.add_argument("--min-outcome-coverage-ratio", type=float, default=None)
    p.set_defaults(func=cmd_assess_export)

    p = sub.add_parser(
        "index-exports",
        help="scan a directory of training exports/packages and build a deterministic readiness/validation/lineage index",
    )
    p.add_argument("--root", required=True, help="directory whose direct children are export/package directories")
    p.add_argument("--out", default=None, help="optional path to write the artifact index JSON")
    p.set_defaults(func=cmd_index_exports)

    p = sub.add_parser(
        "merge-export",
        help="materialize a merged training export from base + incremental delta after validating parent chain",
    )
    p.add_argument("--base", required=True, help="base export directory")
    p.add_argument("--delta", required=True, help="incremental delta export directory")
    p.add_argument("--out", required=True, help="output directory for merged export")
    p.add_argument("--generated-at", default=None)
    p.add_argument(
        "--allow-unrelated",
        action="store_true",
        help="allow merging when delta.parent_dataset_id does not match base.dataset_id",
    )
    p.add_argument("--on-conflict", choices=["error", "delta"], default="error")
    p.set_defaults(func=cmd_merge_export)

    p = sub.add_parser(
        "diff-export",
        help="compare two training export directories (row/split/leakage/coverage/manifest deltas) without source queries",
    )
    p.add_argument("--left", required=True, help="old (left) export directory")
    p.add_argument("--right", required=True, help="new (right) export directory")
    p.add_argument("--out", default=None, help="optional path to write the diff JSON")
    p.add_argument(
        "--fail-on-regression",
        action="store_true",
        help="exit 3 when regressions are detected (eligible decrease, leakage increase, new empty/below-minimum splits, invalid right export)",
    )
    p.set_defaults(func=cmd_diff_export)

    p = sub.add_parser(
        "prepare-training-job",
        help="admit a validated + readiness-ready package and write a deterministic training job manifest",
    )
    p.add_argument("--package", required=True, help="training package directory containing package_manifest.json")
    p.add_argument(
        "--config",
        required=True,
        help="training config JSON file (base_model, base_model_revision, adapter_format, seed, optional tokenizer/tokenizer_revision/hyperparameters)",
    )
    p.add_argument("--out", required=True, help="output directory for training_job.json")
    p.set_defaults(func=cmd_prepare_training_job)

    p = sub.add_parser(
        "run-training-job",
        help="run an admitted training job with an external trainer command (or record a prebuilt adapter directory)",
    )
    p.add_argument("--job", required=True, help="training job directory containing training_job.json")
    p.add_argument("--package", default=None, help="optional package directory override (default: job package_dir)")
    p.add_argument("--adapter-dir", default=None, help="adapter output directory (created for trainer command)")
    p.add_argument("--trainer-command", default=None, help="external trainer command; receives BENCH_OBS_* env vars")
    p.add_argument("--trainer-label", default=None, help="human-readable trainer label for the run record")
    p.add_argument("--timeout", type=float, default=None, help="trainer timeout seconds")
    p.add_argument("--out", default=None, help="output directory for training_run.json (default: job dir)")
    p.set_defaults(func=cmd_run_training_job)

    p = sub.add_parser(
        "build-eval-report",
        help="aggregate per-sample evaluator results over a fixed eval set into overall/per-ability metrics",
    )
    p.add_argument("--run", required=True, help="training run directory containing training_run.json")
    p.add_argument(
        "--eval-set",
        required=True,
        help="JSONL file or frozen eval-set directory (eval_set_manifest.json + eval_set.jsonl)",
    )
    p.add_argument("--results", required=True, help="per-sample results JSONL (sample_key, metrics object)")
    p.add_argument("--out", default=None, help="output path for eval_report.json (default: run dir)")
    p.set_defaults(func=cmd_build_eval_report)

    p = sub.add_parser(
        "run-eval",
        help="run an external evaluator command against a training run/adapter and a frozen held-out eval set, then record eval_run.json and the bound eval report",
    )
    p.add_argument("--run", required=True, help="training run directory containing training_run.json")
    p.add_argument("--eval-set", required=True, help="frozen eval set directory (eval_set_manifest.json + eval_set.jsonl)")
    p.add_argument("--evaluator-command", required=True, help="external evaluator command; receives BENCH_OBS_* env vars")
    p.add_argument("--evaluator-label", required=True, help="human-readable evaluator label recorded in eval_run.json")
    p.add_argument("--out", required=True, help="output directory for eval_results.jsonl, eval_run.json and eval_report.json")
    p.add_argument("--timeout", type=float, default=None, help="evaluator timeout seconds")
    p.set_defaults(func=cmd_run_eval)

    p = sub.add_parser(
        "export-eval-set",
        help="deterministically export a frozen held-out eval set from a validate-package-valid ready training package test split",
    )
    p.add_argument("--package", required=True, help="ready training package directory")
    p.add_argument("--out", required=True, help="output directory for eval_set.jsonl and eval_set_manifest.json")
    p.set_defaults(func=cmd_export_eval_set)

    p = sub.add_parser(
        "validate-eval-set",
        help="validate a frozen held-out eval set against a training package and reject train/validation leakage",
    )
    p.add_argument("--package", required=True, help="training package directory")
    p.add_argument("--eval-set", required=True, help="frozen eval set directory (eval_set_manifest.json + eval_set.jsonl)")
    p.set_defaults(func=cmd_validate_eval_set)

    p = sub.add_parser(
        "aggregate-eval-reports",
        help="aggregate multiple eval reports bound to the same run/adapter/frozen eval set into a deterministic eval suite",
    )
    p.add_argument("--run", required=True, help="training run directory containing training_run.json")
    p.add_argument("--eval-set", required=True, help="frozen eval set directory (eval_set_manifest.json + eval_set.jsonl)")
    p.add_argument(
        "--reports",
        required=True,
        nargs="+",
        metavar="REPORT",
        help="eval report JSON files bound to the same run/adapter/frozen eval set",
    )
    p.add_argument("--out", required=True, help="output directory for eval_suite.json")
    p.set_defaults(func=cmd_aggregate_eval_reports)

    p = sub.add_parser(
        "apply-eval-gate",
        help="evaluate a bound eval report against gate thresholds and promote the adapter only when all pass",
    )
    p.add_argument("--registry", required=True, help="adapter registry directory")
    p.add_argument("--run", required=True, help="training run directory containing training_run.json")
    p.add_argument("--report", required=True, help="eval report JSON bound to the run")
    p.add_argument("--gate", required=True, help="gate config JSON (metrics -> {min,max,max_drop}, optional min_samples_per_ability)")
    p.add_argument("--baseline-report", default=None, help="optional baseline eval report (default: active adapter's stored report)")
    p.add_argument("--out", default=None, help="optional path to write the gate result JSON")
    p.set_defaults(func=cmd_apply_eval_gate)

    p = sub.add_parser(
        "rollback-adapter",
        help="move the active adapter pointer back to a previously registered adapter",
    )
    p.add_argument("--registry", required=True, help="adapter registry directory")
    p.add_argument("--to", default=None, help="target adapter id (default: previous active adapter)")
    p.add_argument("--reason", default=None, help="rollback reason for the audit trail")
    p.set_defaults(func=cmd_rollback_adapter)

    p = sub.add_parser(
        "adapter-status",
        help="show and validate the adapter registry active pointer/records/audit trail",
    )
    p.add_argument("--registry", required=True, help="adapter registry directory")
    p.set_defaults(func=cmd_adapter_status)

    p = sub.add_parser(
        "validate-adapter-registry",
        help="validate adapter registry records, provenance fields, file digests, active pointer and audit sequence",
    )
    p.add_argument("--registry", required=True, help="adapter registry directory")
    p.set_defaults(func=cmd_validate_adapter_registry)

    p = sub.add_parser(
        "resolve-active-adapter",
        help="verify the active adapter chain from the registry and write active_adapter.json (read-only)",
    )
    p.add_argument("--registry", required=True, help="adapter registry directory")
    p.add_argument("--out", required=True, help="output path for active_adapter.json")
    p.set_defaults(func=cmd_resolve_active_adapter)

    p = sub.add_parser(
        "index-training-loop",
        help="build a deterministic read-only index of a training loop root (jobs/runs/eval sets/eval runs/reports/gates/registry)",
    )
    p.add_argument("--root", required=True, help="training loop root directory to index recursively")
    p.add_argument(
        "--out",
        required=True,
        help="output path: a .json file path, or a directory receiving training_loop_index.json",
    )
    p.set_defaults(func=cmd_index_training_loop)

    p = sub.add_parser(
        "run-training-pipeline",
        help="run the end-to-end training loop pipeline (prepare/train/eval set/eval/gate)",
    )
    p.add_argument("--package", required=True, help="ready training package directory")
    p.add_argument("--config", required=True, help="training config JSON file")
    p.add_argument(
        "--eval-set",
        required=True,
        help="frozen eval set directory (exported when missing, validated when present)",
    )
    p.add_argument("--trainer-command", required=True, help="external trainer command string")
    p.add_argument("--evaluator-command", required=True, help="external evaluator command string")
    p.add_argument("--gate", required=True, help="gate config JSON file")
    p.add_argument("--registry", required=True, help="adapter registry directory")
    p.add_argument("--out", required=True, help="pipeline output directory")
    p.set_defaults(func=cmd_run_training_pipeline)

    p = sub.add_parser(
        "scan-decision-points",
        help="inventory built-in decision points on a bench_obs export and report data readiness",
    )
    p.add_argument("--export", required=True, help="observation export directory containing decisions.jsonl / spawn_executions.jsonl")
    p.add_argument("--split-seed", default="decision-model-v1")
    p.add_argument("--out", default=None, help="optional path to write the decision-point catalog JSON")
    p.set_defaults(func=cmd_scan_decision_points)

    p = sub.add_parser(
        "build-decision-dataset",
        help="build a deterministic, leakage-aware decision dataset from real observation export records",
    )
    p.add_argument("--export", required=True, help="observation export directory")
    p.add_argument("--point", required=True, help="decision point id (see scan-decision-points)")
    p.add_argument("--out", required=True, help="output directory for decision_samples.jsonl + manifest.json")
    p.add_argument("--split-seed", default="decision-model-v1")
    p.set_defaults(func=cmd_build_decision_dataset)

    p = sub.add_parser(
        "train-decision-model",
        help="train a pure-CPU calibrated binary decision model from a ready decision dataset",
    )
    p.add_argument("--dataset", required=True, help="decision dataset directory containing manifest.json")
    p.add_argument("--out", required=True, help="output directory for decision_model.json / model_card.md / training_report.json")
    p.add_argument("--epochs", type=int, default=600)
    p.add_argument("--lr", type=float, default=0.8)
    p.add_argument("--l2", type=float, default=0.001)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--confidence-threshold", type=float, default=0.9)
    p.add_argument("--pilot", action="store_true", help="allow an explicitly-labelled small-sample pilot model with grouped CV (never production-ready)")
    p.set_defaults(func=cmd_train_decision_model)

    p = sub.add_parser(
        "evaluate-decision-model",
        help="evaluate a trained decision model on the held-out test split (metrics, calibration, coverage, latency)",
    )
    p.add_argument("--dataset", required=True, help="decision dataset directory")
    p.add_argument("--model", required=True, help="trained decision model directory")
    p.add_argument("--out", required=True, help="output directory for decision_eval_report.json + predictions.jsonl")
    p.add_argument("--thresholds", default=None, help="comma-separated confidence thresholds, e.g. 0.5,0.8,0.9,0.95")
    p.add_argument("--target-selective-accuracy", type=float, default=0.95)
    p.set_defaults(func=cmd_evaluate_decision_model)

    p = sub.add_parser(
        "predict-decision",
        help="run one calibration-aware decision inference with explicit accepted/fallback flags",
    )
    p.add_argument("--model", required=True, help="trained decision model directory")
    p.add_argument("--input", required=True, help="JSON file with {text, features} or {input:{text,features}}")
    p.set_defaults(func=cmd_predict_decision)

    p = sub.add_parser(
        "run-decision-pipeline",
        help="build decision dataset, train CPU decision model and evaluate held-out performance in one command",
    )
    p.add_argument("--export", required=True, help="observation export directory")
    p.add_argument("--point", required=True, help="decision point id")
    p.add_argument("--out", required=True, help="output pipeline directory")
    p.add_argument("--split-seed", default="decision-model-v1")
    p.add_argument("--epochs", type=int, default=600)
    p.add_argument("--lr", type=float, default=0.8)
    p.add_argument("--l2", type=float, default=0.001)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--target-selective-accuracy", type=float, default=0.95)
    p.add_argument("--pilot", action="store_true", help="allow an explicitly-labelled small-sample pilot pipeline with grouped CV (never production-ready)")
    p.set_defaults(func=cmd_run_decision_pipeline)

    p = sub.add_parser("validate-catalog", help="validate a catalog YAML locally")
    p.add_argument("--file", default=None)
    p.set_defaults(func=cmd_validate_catalog)

    p = sub.add_parser("set-retention", help="configure per-table TTL days for a tenant (null = keep forever)")
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--facts-days", type=int, default=None)
    p.add_argument("--snapshots-days", type=int, default=None)
    p.add_argument("--health-days", type=int, default=None)
    p.add_argument("--checkpoints-days", type=int, default=None)
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_set_retention)

    p = sub.add_parser("get-retention", help="show a tenant's retention policy")
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_get_retention)

    p = sub.add_parser("prune-retention", help="dry-run or apply TTL pruning with audited counts")
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--apply", action="store_true", help="actually delete matching rows (default is dry-run)")
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_prune_retention)

    p = sub.add_parser("delete-tenant", help="delete all tenant-scoped obs rows after explicit confirmation")
    p.add_argument("--tenant", required=True)
    p.add_argument("--confirm", required=True, help="must exactly equal --tenant")
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_delete_tenant)

    p = sub.add_parser("deletion-audit", help="show deletion/prune audit rows for a tenant")
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--limit", type=int, default=20)
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_deletion_audit)

    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())