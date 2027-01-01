"""Exporters that turn observed legal artifacts into model-flywheel records.

The exporter is deliberately honest about source boundaries:

* ``ability_snapshots.jsonl`` yields ``ability_card.v1`` records, with runtime
  stats computed only from matching real ``spawn_executions.jsonl`` rows;
* legal multi-ability spawn executions yield observed team-decision traces;
* an optional Judge-C quadruple file yields labeled contract-clause-verdict
  traces.  Verdict/reasoning never enter ``context`` (leakage guard);
* every dataset manifest lists its source hashes, split policy and explicit
  readiness blockers.  A small or incomplete dataset stays ``ready: false``.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import yaml

from .contracts import (
    ABILITY_CARD_SCHEMA,
    DATASET_MANIFEST_SCHEMA,
    DECISION_TRACE_SCHEMA,
    DATASET_TIERS,
    SPLITS,
    canonical_sha256,
    dataset_manifest_digest,
    validate_ability_card,
    validate_dataset_manifest,
    validate_decision_trace,
    validate_domain_pack,
)


class ModelFlywheelExportError(RuntimeError):
    """Structured export failure."""

    def __init__(self, code: str, message: str, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details or {}

    def as_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, "details": self.details}


DEFAULT_SPLIT_SEED = "model-flywheel-v1"
DEFAULT_SPLIT_RATIOS = {
    "train": 0.70,
    "calibration": 0.10,
    "validation": 0.10,
    "test": 0.10,
}


def load_domain_pack(path: Path) -> dict[str, Any]:
    with open(path, encoding="utf-8") as fh:
        pack = yaml.safe_load(fh)
    return validate_domain_pack(pack)


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                rows.append(json.loads(line))
    return rows


def write_jsonl(path: Path, rows: Iterable[dict[str, Any]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with open(path, "w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")
            count += 1
    return count


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _percentile(values: list[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    # Nearest-rank percentile; deterministic and safe for tiny samples.
    rank = max(1, min(len(ordered), int(round(q * len(ordered) + 0.5 - 1e-9))))
    return float(ordered[rank - 1])


def split_for_group(decision_point: str, split_group: str, seed: str = DEFAULT_SPLIT_SEED) -> str:
    """Deterministic group split: same task/clause group always lands together."""
    digest = hashlib.sha256(f"{seed}|{decision_point}|{split_group}".encode("utf-8")).digest()
    bucket = int.from_bytes(digest[:4], "big") % 10_000
    if bucket < 7_000:
        return "train"
    if bucket < 8_000:
        return "calibration"
    if bucket < 9_000:
        return "validation"
    return "test"


def _ability_keys(pack: dict[str, Any]) -> dict[tuple[str, str], dict[str, Any]]:
    return {(a["ability_id"], a["version"]): a for a in pack["abilities"]}


def _pack_ability_ids(pack: dict[str, Any]) -> set[str]:
    return {a["ability_id"] for a in pack["abilities"]}


def _matching_spawn_rows(spawn_rows: list[dict[str, Any]], ability_id: str, version: str) -> list[dict[str, Any]]:
    matched: list[dict[str, Any]] = []
    for row in spawn_rows:
        for ability in row.get("abilities") or []:
            if ability.get("ability_id") == ability_id and ability.get("version") == version:
                matched.append(row)
                break
    return matched


def _runtime_stats(spawn_rows: list[dict[str, Any]]) -> dict[str, Any]:
    statuses = [str((row.get("outcome") or {}).get("status") or "") for row in spawn_rows]
    passed = sum(1 for status in statuses if status == "passed")
    latencies: list[float] = []
    costs: list[float] = []
    failure_modes: set[str] = set()
    for row in spawn_rows:
        signals = row.get("training_signals") or {}
        latency = signals.get("latency_ms")
        if isinstance(latency, (int, float)) and not isinstance(latency, bool):
            latencies.append(float(latency))
        cost = signals.get("cost")
        if isinstance(cost, (int, float)) and not isinstance(cost, bool):
            costs.append(float(cost))
        outcome = row.get("outcome") or {}
        if outcome.get("status") not in ("passed",):
            mode = outcome.get("work_state") or outcome.get("work_verdict")
            if isinstance(mode, str) and mode and mode not in ("passed",):
                failure_modes.add(mode)
    n = len(spawn_rows)
    return {
        "n": n,
        "success_rate": (passed / n) if n else None,
        "p50_latency_ms": _percentile(latencies, 0.50),
        "p95_latency_ms": _percentile(latencies, 0.95),
        "avg_cost_usd": (sum(costs) / len(costs)) if costs else None,
        "failure_modes": sorted(failure_modes),
        "updated_at": _now_iso() if n else None,
    }


def build_ability_cards(
    pack: dict[str, Any],
    snapshots: list[dict[str, Any]],
    spawn_rows: list[dict[str, Any]],
    *,
    source_name: str = "ability_snapshots.jsonl",
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Build ability cards for abilities declared by the pack.

    Returns ``(cards, missing)``; missing pack abilities are reported instead of
    being silently invented.
    """
    by_key: dict[tuple[str, str], dict[str, Any]] = {}
    for snap in snapshots:
        key = (str(snap.get("ability_id") or ""), str(snap.get("version") or ""))
        by_key[key] = snap

    cards: list[dict[str, Any]] = []
    missing: list[dict[str, Any]] = []
    for key, pack_entry in _ability_keys(pack).items():
        snap = by_key.get(key)
        if snap is None:
            missing.append({"ability_id": key[0], "version": key[1], "reason": "snapshot_missing"})
            continue
        contract = snap.get("contract") if isinstance(snap.get("contract"), dict) else {}
        description = str(snap.get("description") or "").strip()
        matched = _matching_spawn_rows(spawn_rows, key[0], key[1])
        card = {
            "schema": ABILITY_CARD_SCHEMA,
            "ability_id": key[0],
            "version": key[1],
            "digest": str(snap.get("digest") or pack_entry.get("digest") or ""),
            "domain": str(snap.get("domain") or pack["domain_id"]),
            "name": str(snap.get("name") or key[0]),
            "description": description or str(pack_entry.get("role") or ""),
            "capabilities": list(pack_entry.get("capabilities") or [key[0]]),
            "when_to_use": [description] if description else [],
            "not_for": list(pack_entry.get("not_for") or []),
            "input_schema": {"summary": str(contract.get("input") or "")} if contract.get("input") else {},
            "output_schema": {"summary": str(contract.get("output") or "")} if contract.get("output") else {},
            "artifacts": list(pack_entry.get("artifacts") or []),
            "preconditions": list(pack_entry.get("preconditions") or []),
            "dependencies": list(pack_entry.get("dependencies") or []),
            "side_effects": list(pack_entry.get("side_effects") or []),
            "risk_level": str(pack_entry.get("risk_level") or "unknown"),
            "approval_required": pack_entry.get("approval_required"),
            "cost_model": {"latency_ms": None, "cost_usd": None, "unit": "unknown"},
            "verifiers": list(contract.get("verifiers") or []),
            "runtime_stats": _runtime_stats(matched),
            "provenance": {
                "source": "bench-obs.ability_snapshots",
                "source_ref": f"{source_name}:{key[0]}@{key[1]}",
                "snapshot_at": str(snap.get("published_at") or snap.get("published_at_ms") or "unknown"),
            },
            "metadata_completeness": "partial_snapshot",
        }
        validate_ability_card(card)
        cards.append(card)
    return cards, missing


def build_legal_spawn_traces(
    pack: dict[str, Any],
    spawn_rows: list[dict[str, Any]],
    *,
    decision_point: str = "legal.contract_review_spawn",
    source_name: str = "spawn_executions.jsonl",
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Observed legal multi-ability spawn outcomes -> decision traces.

    Only the actually selected configuration is present in historical rows, so
    ``candidate_set_complete`` is ``false`` — we never fabricate rejected
    alternatives.
    """
    dp_ids = {dp["id"] for dp in pack["decision_points"]}
    if decision_point not in dp_ids:
        raise ModelFlywheelExportError(
            "UNKNOWN_DECISION_POINT",
            f"pack does not declare decision point {decision_point!r}",
            {"available": sorted(dp_ids)},
        )
    legal_ids = _pack_ability_ids(pack)
    traces: list[dict[str, Any]] = []
    stats = {"scanned": len(spawn_rows), "matched": 0, "skipped_unlabeled": 0, "skipped_not_legal": 0}
    for row in spawn_rows:
        abilities = row.get("abilities") or []
        if not any(a.get("ability_id") in legal_ids for a in abilities):
            stats["skipped_not_legal"] += 1
            continue
        if int(row.get("ability_count") or len(abilities)) < 2:
            stats["skipped_not_legal"] += 1
            continue
        stats["matched"] += 1
        outcome = row.get("outcome") or {}
        status = str(outcome.get("status") or "")
        if status not in ("passed", "failed"):
            stats["skipped_unlabeled"] += 1
            continue
        task = row.get("task") or {}
        task_id = str(row.get("task_id") or task.get("id") or "")
        if not task_id:
            stats["skipped_unlabeled"] += 1
            continue
        execution_id = str(row.get("spawn_execution_id") or outcome.get("execution_id") or "")
        if not execution_id:
            execution_id = f"{task_id}:{len(traces)}"
        signals = row.get("training_signals") or {}
        trace = {
            "schema": DECISION_TRACE_SCHEMA,
            "decision_id": f"{decision_point}:{execution_id}",
            "trace_type": "decision",
            "decision_point": decision_point,
            "domain": pack["domain_id"],
            "task_id": task_id,
            "tenant_id": str(row.get("tenant_id") or "default"),
            "occurred_at": str(row.get("created_at") or outcome.get("latest_at") or "unknown"),
            "policy_version": "observed-working-configuration.v1",
            "model_version": row.get("model") if isinstance(row.get("model"), str) else None,
            "context": {
                "task": {
                    "id": task_id,
                    "title": task.get("title"),
                    "packRef": task.get("packRef"),
                    "roleId": task.get("roleId"),
                },
                "abilities": abilities,
                "ability_count": len(abilities),
                "ability_domains": row.get("ability_domains") or [],
                "ability_lineage_families": row.get("ability_lineage_families") or [],
                "ability_set_digest": row.get("ability_set_digest"),
                "harness": row.get("harness"),
                "mode": row.get("mode"),
                "agent_id": row.get("agent_id"),
            },
            "candidates": [
                {
                    "candidate_id": "observed_team_config",
                    "kind": "team_config",
                    "abilities": abilities,
                    "ability_set_digest": row.get("ability_set_digest"),
                    "harness": row.get("harness"),
                    "model": row.get("model"),
                }
            ],
            "candidate_set_complete": False,
            "chosen": {
                "candidate_id": "observed_team_config",
                "action": "execute_team",
                "score": None,
                "confidence": None,
                "abstain": False,
                "reason_codes": ["observed_execution"],
            },
            "outcome": {
                "status": status,
                "label": status,
                "label_source": "facet.work_record.work_verdict",
                "evidence_refs": [f"spawn_execution:{execution_id}", f"task:{task_id}"],
                "failure_class": (row.get("training_sample") or {}).get("failure_class"),
                "cost_usd": signals.get("cost"),
                "latency_ms": signals.get("latency_ms"),
                "human_override": None,
                "observed_at": outcome.get("done_at") or outcome.get("latest_at"),
            },
            "provenance": {
                "source_system": "bench-obs",
                "source_ref": f"{source_name}#{execution_id}",
                "dataset_tier": "observed",
                "training_eligibility": True,
                "eligibility_basis": "team_level_decision",
                "source_training_eligibility": row.get("training_eligibility"),
                "split_group": f"task:{task_id}",
            },
            "split": "unassigned",
        }
        validate_decision_trace(trace)
        traces.append(trace)
    return traces, stats


def build_judge_c_traces(
    pack: dict[str, Any],
    rows: list[dict[str, Any]],
    *,
    decision_point: str = "legal.contract_clause_verdict",
    source_name: str = "judge_c_gold.grounded.jsonl",
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Judge-C quadruples -> labeled clause-verdict traces.

    ``verdict`` and ``reasoning`` are excluded from ``context`` by construction;
    the label lives only under ``outcome``.
    """
    dp_ids = {dp["id"] for dp in pack["decision_points"]}
    if decision_point not in dp_ids:
        raise ModelFlywheelExportError(
            "UNKNOWN_DECISION_POINT",
            f"pack does not declare decision point {decision_point!r}",
            {"available": sorted(dp_ids)},
        )
    traces: list[dict[str, Any]] = []
    stats = {"scanned": len(rows), "matched": 0, "skipped_unlabeled": 0}
    for idx, row in enumerate(rows):
        verdict = str(row.get("verdict") or "").strip().lower()
        if verdict not in ("pass", "fail"):
            stats["skipped_unlabeled"] += 1
            continue
        clause = row.get("clause_text") if isinstance(row.get("clause_text"), dict) else {}
        legal_base = row.get("legal_base") if isinstance(row.get("legal_base"), dict) else {}
        provenance = row.get("provenance") if isinstance(row.get("provenance"), dict) else {}
        if not clause.get("body") or not legal_base.get("text"):
            stats["skipped_unlabeled"] += 1
            continue
        reviewer = str(provenance.get("reviewer") or provenance.get("annotated_by") or "unknown")
        tier = str(row.get("tier") or "raw")
        if tier not in DATASET_TIERS:
            tier = "raw"
        group_src = f"{clause.get('body','')}|{legal_base.get('source','')}|{legal_base.get('text','')}"
        split_group = f"clause:{canonical_sha256(group_src)[:16]}"
        trace = {
            "schema": DECISION_TRACE_SCHEMA,
            "decision_id": f"{decision_point}:{row.get('task_id') or idx}",
            "trace_type": "labeled_example",
            "decision_point": decision_point,
            "domain": pack["domain_id"],
            "task_id": str(row.get("task_id") or f"judge_c:{idx}"),
            "tenant_id": str(row.get("tenant_id") or "law-bench"),
            "occurred_at": str(row.get("created_at") or row.get("annotated_at") or _now_iso()),
            "policy_version": "law-finetune-label-policy.v1",
            "model_version": None,
            "context": {
                "clause_text": {
                    "body": clause.get("body"),
                    "section": clause.get("section"),
                },
                "legal_base": {
                    "source": legal_base.get("source"),
                    "text": legal_base.get("text"),
                },
                "contract_type": row.get("contract_type"),
                "rubric_id": row.get("rubric_id"),
                "jurisdiction": row.get("jurisdiction"),
            },
            "candidates": [
                {"candidate_id": "pass", "kind": "label"},
                {"candidate_id": "fail", "kind": "label"},
            ],
            "candidate_set_complete": True,
            "chosen": None,
            "outcome": {
                "status": "passed" if verdict == "pass" else "failed",
                "label": verdict,
                "label_source": reviewer,
                "evidence_refs": [str(legal_base.get("source") or "legal_base")],
                "failure_class": None if verdict == "pass" else "clause_compliance_fail",
                "cost_usd": None,
                "latency_ms": None,
                "human_override": None,
                "observed_at": row.get("annotated_at") or row.get("created_at"),
            },
            "provenance": {
                "source_system": "law-bench.finetune.judge_c",
                "source_ref": f"{source_name}#{idx}",
                "dataset_tier": tier,
                "training_eligibility": tier == "gold",
                "split_group": split_group,
                "reviewer": reviewer,
            },
            "split": "unassigned",
        }
        validate_decision_trace(trace)
        traces.append(trace)
        stats["matched"] += 1
    return traces, stats


def assign_splits(traces: list[dict[str, Any]], seed: str = DEFAULT_SPLIT_SEED) -> None:
    for trace in traces:
        trace["split"] = split_for_group(trace["decision_point"], trace["provenance"]["split_group"], seed)


def _counts(values: Iterable[str]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for value in values:
        counts[value] = counts.get(value, 0) + 1
    return dict(sorted(counts.items()))


def build_dataset_manifest(
    pack: dict[str, Any],
    decision_point: str,
    traces: list[dict[str, Any]],
    source_files: list[dict[str, Any]],
    *,
    dataset_id: str,
    version: str,
    created_at: str,
    seed: str = DEFAULT_SPLIT_SEED,
) -> dict[str, Any]:
    dp = next((d for d in pack["decision_points"] if d["id"] == decision_point), None)
    if dp is None:
        raise ModelFlywheelExportError("UNKNOWN_DECISION_POINT", f"unknown decision point {decision_point!r}")
    label_counts = _counts(str((t.get("outcome") or {}).get("label") or "unlabeled") for t in traces)
    tier_counts = _counts(str((t.get("provenance") or {}).get("dataset_tier") or "unknown") for t in traces)
    split_counts = _counts(str(t.get("split") or "unassigned") for t in traces)
    label_sources = _counts(str((t.get("outcome") or {}).get("label_source") or "unknown") for t in traces)
    blockers: list[str] = []
    if len(traces) < dp["min_labeled_samples"]:
        blockers.append(f"sample_count_below_minimum: {len(traces)} < {dp['min_labeled_samples']}")
    for label in dp["labels"]:
        n = label_counts.get(label, 0)
        if n < dp["min_per_class"]:
            blockers.append(f"label_class_below_minimum: {label}={n} < {dp['min_per_class']}")
    unknown_labels = sorted(set(label_counts) - set(dp["labels"]) - {"unlabeled"})
    if unknown_labels:
        blockers.append(f"labels_not_declared_by_pack: {unknown_labels}")
    if dp["instrumentation_status"] != "active":
        blockers.append(f"instrumentation_not_active: {dp['instrumentation_status']}")
    manifest = {
        "schema": DATASET_MANIFEST_SCHEMA,
        "dataset_id": dataset_id,
        "version": version,
        "created_at": created_at,
        "domain_id": pack["domain_id"],
        "decision_point": decision_point,
        "source_files": source_files,
        "record_count": len(traces),
        "label_counts": label_counts,
        "tier_counts": tier_counts,
        "split_counts": split_counts,
        "label_sources": label_sources,
        "split_policy": {
            "seed": seed,
            "ratios": dict(DEFAULT_SPLIT_RATIOS),
            "group_basis": "provenance.split_group",
        },
        "ready": len(blockers) == 0,
        "blocking_reasons": blockers,
        "provenance": {
            "generator": "scripts/model_flywheel.py",
            "generated_at": created_at,
        },
    }
    manifest["digest"] = dataset_manifest_digest(manifest)
    validate_dataset_manifest(manifest)
    return manifest


def exporter_summary(
    pack: dict[str, Any],
    *,
    output_dir: Path,
    ability_cards: list[dict[str, Any]],
    missing_abilities: list[dict[str, Any]],
    datasets: list[dict[str, Any]],
    stats: dict[str, Any],
) -> dict[str, Any]:
    return {
        "schema": "model_flywheel_export_summary.v1",
        "domain_id": pack["domain_id"],
        "domain_pack_version": pack["version"],
        "output_dir": str(output_dir),
        "ability_cards": {
            "written": len(ability_cards),
            "missing": missing_abilities,
            "file": "ability_cards.jsonl",
        },
        "datasets": datasets,
        "stats": stats,
    }


def export_legal(
    pack_path: Path,
    export_dir: Path,
    output_dir: Path,
    *,
    judge_c_path: Path | None = None,
    seed: str = DEFAULT_SPLIT_SEED,
    version: str = "0.1.0",
) -> dict[str, Any]:
    """Export legal ability cards + legal decision traces + dataset manifests."""
    pack = load_domain_pack(pack_path)
    snapshots_path = export_dir / "ability_snapshots.jsonl"
    spawn_path = export_dir / "spawn_executions.jsonl"
    if not snapshots_path.exists():
        raise ModelFlywheelExportError("SOURCE_MISSING", f"missing {snapshots_path}")
    if not spawn_path.exists():
        raise ModelFlywheelExportError("SOURCE_MISSING", f"missing {spawn_path}")
    snapshots = read_jsonl(snapshots_path)
    spawn_rows = read_jsonl(spawn_path)
    created_at = _now_iso()

    output_dir.mkdir(parents=True, exist_ok=True)
    cards, missing = build_ability_cards(pack, snapshots, spawn_rows)
    cards_path = output_dir / "ability_cards.jsonl"
    write_jsonl(cards_path, cards)

    datasets: list[dict[str, Any]] = []
    stats: dict[str, Any] = {}

    traces, spawn_stats = build_legal_spawn_traces(pack, spawn_rows)
    assign_splits(traces, seed)
    dp = "legal.contract_review_spawn"
    trace_path = output_dir / f"traces.{dp}.jsonl"
    write_jsonl(trace_path, traces)
    manifest = build_dataset_manifest(
        pack,
        dp,
        traces,
        [
            {"path": str(trace_path), "sha256": file_sha256(trace_path), "rows": len(traces)},
            {"path": str(spawn_path), "sha256": file_sha256(spawn_path), "rows": len(spawn_rows)},
            {"path": str(snapshots_path), "sha256": file_sha256(snapshots_path), "rows": len(snapshots)},
        ],
        dataset_id=f"{pack['domain_id']}.{dp}",
        version=version,
        created_at=created_at,
        seed=seed,
    )
    manifest_path = output_dir / f"dataset_manifest.{dp}.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    datasets.append({"decision_point": dp, "manifest": str(manifest_path), "manifest_digest": manifest["digest"], "record_count": len(traces), "ready": manifest["ready"], "blocking_reasons": manifest["blocking_reasons"]})
    stats[dp] = spawn_stats

    if judge_c_path is not None:
        judge_rows = read_jsonl(judge_c_path)
        jtraces, jstats = build_judge_c_traces(pack, judge_rows)
        assign_splits(jtraces, seed)
        jdp = "legal.contract_clause_verdict"
        jtrace_path = output_dir / f"traces.{jdp}.jsonl"
        write_jsonl(jtrace_path, jtraces)
        jmanifest = build_dataset_manifest(
            pack,
            jdp,
            jtraces,
            [
                {"path": str(jtrace_path), "sha256": file_sha256(jtrace_path), "rows": len(jtraces)},
                {"path": str(judge_c_path), "sha256": file_sha256(judge_c_path), "rows": len(judge_rows)},
            ],
            dataset_id=f"{pack['domain_id']}.{jdp}",
            version=version,
            created_at=created_at,
            seed=seed,
        )
        jmanifest_path = output_dir / f"dataset_manifest.{jdp}.json"
        jmanifest_path.write_text(json.dumps(jmanifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        datasets.append({"decision_point": jdp, "manifest": str(jmanifest_path), "manifest_digest": jmanifest["digest"], "record_count": len(jtraces), "ready": jmanifest["ready"], "blocking_reasons": jmanifest["blocking_reasons"]})
        stats[jdp] = jstats

    summary = exporter_summary(
        pack,
        output_dir=output_dir,
        ability_cards=cards,
        missing_abilities=missing,
        datasets=datasets,
        stats=stats,
    )
    (output_dir / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return summary
