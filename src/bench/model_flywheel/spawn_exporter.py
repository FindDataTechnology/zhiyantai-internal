"""Generic observed-spawn exporter for domain model flywheel packs.

Unlike ``legal_exporter.py`` (which also handles Judge-C labeled examples), this
module focuses on the reusable part shared by every domain that can observe
real ``spawn_executions.jsonl`` rows: ability cards + spawn-outcome decision
traces + dataset manifest.

No rejected candidates are fabricated: historical observations only contain
the selected configuration, so ``candidate_set_complete`` stays ``false``.
Observed runtime evidence (prompt/acceptance, executor output, transcript and
tool events) is carried in a bounded ``context.observed_runtime`` block.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

from .contracts import (
    DECISION_TRACE_SCHEMA,
    validate_decision_trace,
)
from .legal_exporter import (
    DEFAULT_SPLIT_SEED,
    ModelFlywheelExportError,
    assign_splits,
    build_ability_cards,
    build_dataset_manifest,
    exporter_summary,
    file_sha256,
    load_domain_pack,
    read_jsonl,
    write_jsonl,
)


def _now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


_OBSERVED_TEXT_LIMIT = 4000
_OBSERVED_TOOL_TEXT_LIMIT = 2000
_OBSERVED_MAX_EVIDENCE = 5
_OBSERVED_MAX_TURNS = 8
_OBSERVED_MAX_TOOLS_PER_TURN = 20


def _clip_text(value: Any, limit: int) -> tuple[str | None, bool]:
    """Return (text, truncated) for non-empty strings; None when absent."""
    if not isinstance(value, str) or not value.strip():
        return None, False
    if len(value) <= limit:
        return value, False
    return value[:limit], True


def _observed_runtime_context(row: dict[str, Any]) -> dict[str, Any] | None:
    """Bounded runtime evidence attached to observed spawn traces.

    The spawn row from ``bench-obs export-training`` carries the actual task
    input, executor output/evidence and per-turn transcript/tool events.  They
    are essential context for semantic decision points (quality cannot be
    inferred from pass/fail alone) and for models that need to see what the
    agent actually did.  Keep the context bounded so traces stay diffable; all
    truncation is explicit via ``observed_runtime.truncated``.
    """
    observed: dict[str, Any] = {}
    truncated = False

    task_input = row.get("task_input")
    if isinstance(task_input, dict):
        prompt, cut = _clip_text(task_input.get("prompt"), _OBSERVED_TEXT_LIMIT)
        if prompt is not None:
            observed["prompt"] = prompt
            truncated = truncated or cut
        acceptance = task_input.get("acceptance")
        if acceptance not in (None, [], {}):
            observed["acceptance"] = acceptance

    runtime = row.get("runtime")
    if isinstance(runtime, dict):
        pack = runtime.get("pack")
        if isinstance(pack, dict):
            observed["pack"] = {
                key: pack.get(key)
                for key in ("id", "name", "role", "version")
                if pack.get(key) is not None
            }
        if "prompt" not in observed:
            prompt, cut = _clip_text(runtime.get("promptText") or runtime.get("prompt_text"), _OBSERVED_TEXT_LIMIT)
            if prompt is not None:
                observed["prompt"] = prompt
                truncated = truncated or cut

    evidence_blob = row.get("execution_evidence")
    evidence_items: list[dict[str, Any]] = []
    if isinstance(evidence_blob, dict):
        raw_evidence = evidence_blob.get("evidence")
        if isinstance(raw_evidence, list):
            for item in raw_evidence[-_OBSERVED_MAX_EVIDENCE:]:
                if not isinstance(item, dict):
                    continue
                record: dict[str, Any] = {}
                for key in (
                    "kind",
                    "executor",
                    "success",
                    "failure_class",
                    "verdict_outcome",
                    "verdict_failed_ids",
                    "verdict_unknown_ids",
                    "at",
                    "source_fact_id",
                ):
                    if key in item and item[key] is not None:
                        record[key] = item[key]
                for key in ("output", "error"):
                    text, cut = _clip_text(item.get(key), _OBSERVED_TEXT_LIMIT)
                    if text is not None:
                        record[key] = text
                        truncated = truncated or cut
                if record:
                    evidence_items.append(record)
        if evidence_items:
            observed["evidence"] = evidence_items
            observed["evidence_status"] = evidence_blob.get("status")

    transcript = row.get("execution_transcript")
    turns: list[dict[str, Any]] = []
    if isinstance(transcript, dict):
        entries = transcript.get("entries")
        if isinstance(entries, list):
            for entry in entries[-_OBSERVED_MAX_TURNS:]:
                if not isinstance(entry, dict):
                    continue
                turn: dict[str, Any] = {}
                for key in ("turn_index", "tool_event_count"):
                    if isinstance(entry.get(key), int) and not isinstance(entry.get(key), bool):
                        turn[key] = entry[key]
                for key in ("prompt", "response", "stop_reason", "error"):
                    text, cut = _clip_text(entry.get(key), _OBSERVED_TEXT_LIMIT)
                    if text is not None:
                        turn[key] = text
                        truncated = truncated or cut
                tools: list[dict[str, Any]] = []
                raw_tools = entry.get("tool_events")
                if isinstance(raw_tools, list):
                    for tool in raw_tools[:_OBSERVED_MAX_TOOLS_PER_TURN]:
                        if not isinstance(tool, dict):
                            continue
                        tool_record: dict[str, Any] = {}
                        for key in ("type", "tool_name", "is_error", "call_id"):
                            if tool.get(key) is not None:
                                tool_record[key] = tool.get(key)
                        for key in ("arguments", "result_text", "error"):
                            text, cut = _clip_text(tool.get(key), _OBSERVED_TOOL_TEXT_LIMIT)
                            if text is not None:
                                tool_record[key] = text
                                truncated = truncated or cut
                        if tool_record:
                            tools.append(tool_record)
                if tools:
                    turn["tool_events"] = tools
                if turn:
                    turns.append(turn)
        if turns:
            observed["turns"] = turns
            observed["transcript_status"] = transcript.get("status")

    if not observed:
        return None
    if truncated:
        observed["truncated"] = True
    return observed


def _number_or_none(value: Any) -> float | None:
    """Extract a numeric metric; tolerate ``{"amount": .., "currency": ..}``."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return value
    if isinstance(value, dict):
        amount = value.get("amount")
        if isinstance(amount, (int, float)) and not isinstance(amount, bool):
            return amount
    return None


def _pack_ability_ids(pack: dict[str, Any]) -> set[str]:
    return {a["ability_id"] for a in pack["abilities"]}


def _normalize_export_dirs(export_dir: Path | Sequence[Path]) -> list[Path]:
    if isinstance(export_dir, (str, Path)):
        dirs = [Path(export_dir)]
    else:
        dirs = [Path(d) for d in export_dir]
    if not dirs:
        raise ModelFlywheelExportError("SOURCE_MISSING", "at least one export-dir is required")
    return dirs


def _merge_snapshots(batches: list[list[dict[str, Any]]]) -> list[dict[str, Any]]:
    """Merge ability snapshots across exports; latest published_at wins per version."""
    merged: dict[tuple[str, str], dict[str, Any]] = {}
    for batch in batches:
        for snap in batch:
            key = (str(snap.get("ability_id") or ""), str(snap.get("version") or ""))
            stamp = str(snap.get("published_at") or snap.get("published_at_ms") or "")
            previous = merged.get(key)
            if previous is None:
                merged[key] = snap
                continue
            prev_stamp = str(previous.get("published_at") or previous.get("published_at_ms") or "")
            if stamp >= prev_stamp:
                merged[key] = snap
    return list(merged.values())


def select_spawn_decision_point(pack: dict[str, Any], decision_point: str | None = None) -> dict[str, Any]:
    """Pick the decision point for spawn outcomes (explicit or source_kind)."""
    if decision_point:
        dp = next((d for d in pack["decision_points"] if d["id"] == decision_point), None)
        if dp is None:
            raise ModelFlywheelExportError(
                "UNKNOWN_DECISION_POINT",
                f"pack does not declare decision point {decision_point!r}",
                {"available": [d["id"] for d in pack["decision_points"]]},
            )
        return dp
    matches = [d for d in pack["decision_points"] if d.get("source_kind") == "spawn_execution"]
    if len(matches) != 1:
        raise ModelFlywheelExportError(
            "SPAWN_DECISION_POINT_AMBIGUOUS",
            "pass --decision-point or declare exactly one decision point with source_kind=spawn_execution",
            {"matches": [d["id"] for d in matches]},
        )
    return matches[0]


def build_spawn_traces(
    pack: dict[str, Any],
    spawn_rows: list[dict[str, Any]],
    *,
    decision_point: str,
    source_name: str = "spawn_executions.jsonl",
    min_ability_count: int | None = None,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Observed spawn outcomes for a domain pack -> decision_trace.v1 rows.

    Matching is by pack ability ids; duplicates by spawn_execution_id are
    skipped deterministically. Only passed/failed outcomes become labeled
    traces; unavailable/pending rows are counted but never used.
    """
    dp = next((d for d in pack["decision_points"] if d["id"] == decision_point), None)
    if dp is None:
        raise ModelFlywheelExportError(
            "UNKNOWN_DECISION_POINT",
            f"pack does not declare decision point {decision_point!r}",
            {"available": [d["id"] for d in pack["decision_points"]]},
        )
    labels = set(dp["labels"])
    if not {"passed", "failed"}.issubset(labels):
        raise ModelFlywheelExportError(
            "SPAWN_LABELS_UNSUPPORTED",
            f"spawn exporter expects passed/failed labels, got {sorted(labels)}",
        )
    if min_ability_count is None:
        min_ability_count = int(dp.get("min_ability_count") or 1)

    ability_ids = _pack_ability_ids(pack)
    traces: list[dict[str, Any]] = []
    seen_exec_ids: set[str] = set()
    stats = {
        "scanned": len(spawn_rows),
        "matched": 0,
        "skipped_unlabeled": 0,
        "skipped_not_domain": 0,
        "skipped_duplicate": 0,
        "skipped_below_min_ability_count": 0,
    }
    for row in spawn_rows:
        abilities = row.get("abilities") or []
        if not any(a.get("ability_id") in ability_ids for a in abilities):
            stats["skipped_not_domain"] += 1
            continue
        if int(row.get("ability_count") or len(abilities)) < min_ability_count:
            stats["skipped_below_min_ability_count"] += 1
            continue
        outcome = row.get("outcome") or {}
        execution_id = str(row.get("spawn_execution_id") or outcome.get("execution_id") or "")
        task = row.get("task") or {}
        task_id = str(row.get("task_id") or task.get("id") or "")
        if not execution_id:
            execution_id = f"{task_id}:{len(traces)}"
        if execution_id in seen_exec_ids:
            stats["skipped_duplicate"] += 1
            continue
        seen_exec_ids.add(execution_id)
        stats["matched"] += 1

        status = str(outcome.get("status") or "")
        if status not in ("passed", "failed"):
            stats["skipped_unlabeled"] += 1
            continue
        if not task_id:
            stats["skipped_unlabeled"] += 1
            continue

        signals = row.get("training_signals") or {}
        is_team = len(abilities) >= 2
        candidate_kind = "team_config" if is_team else "ability_config"
        action = "execute_team" if is_team else "execute_ability"
        context: dict[str, Any] = {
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
        }
        observed_runtime = _observed_runtime_context(row)
        if observed_runtime is not None:
            context["observed_runtime"] = observed_runtime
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
            "context": context,
            "candidates": [
                {
                    "candidate_id": "observed_config",
                    "kind": candidate_kind,
                    "abilities": abilities,
                    "ability_set_digest": row.get("ability_set_digest"),
                    "harness": row.get("harness"),
                    "model": row.get("model"),
                }
            ],
            "candidate_set_complete": False,
            "chosen": {
                "candidate_id": "observed_config",
                "action": action,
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
                "cost_usd": _number_or_none(signals.get("cost")),
                "latency_ms": _number_or_none(signals.get("latency_ms")),
                "human_override": None,
                "observed_at": outcome.get("done_at") or outcome.get("latest_at"),
            },
            "provenance": {
                "source_system": "bench-obs",
                "source_ref": f"{source_name}#{execution_id}",
                "dataset_tier": "observed",
                "training_eligibility": True,
                "eligibility_basis": "domain_spawn_outcome",
                "source_training_eligibility": row.get("training_eligibility"),
                "split_group": f"task:{task_id}",
            },
            "split": "unassigned",
        }
        validate_decision_trace(trace)
        traces.append(trace)
    return traces, stats


def export_spawn_pack(
    pack_path: Path,
    export_dir: Path | Sequence[Path],
    output_dir: Path,
    *,
    decision_point: str | None = None,
    seed: str = DEFAULT_SPLIT_SEED,
    version: str = "0.1.0",
) -> dict[str, Any]:
    """Export ability cards + observed spawn traces for any domain pack.

    ``export_dir`` may be a single directory or a sequence of export directories
    (e.g. observations from multiple dates). Snapshot versions are merged by
    latest ``published_at``; spawn rows are concatenated and deduplicated by
    ``spawn_execution_id`` in input order (first occurrence wins).
    """
    pack = load_domain_pack(pack_path)
    dp_obj = select_spawn_decision_point(pack, decision_point)
    dp = dp_obj["id"]
    export_dirs = _normalize_export_dirs(export_dir)

    snapshot_batches: list[list[dict[str, Any]]] = []
    spawn_batches: list[list[dict[str, Any]]] = []
    inputs: list[dict[str, Any]] = []
    source_files: list[dict[str, Any]] = []
    for directory in export_dirs:
        snapshots_path = directory / "ability_snapshots.jsonl"
        spawn_path = directory / "spawn_executions.jsonl"
        if not snapshots_path.exists():
            raise ModelFlywheelExportError("SOURCE_MISSING", f"missing {snapshots_path}")
        if not spawn_path.exists():
            raise ModelFlywheelExportError("SOURCE_MISSING", f"missing {spawn_path}")
        snap_batch = read_jsonl(snapshots_path)
        spawn_batch = read_jsonl(spawn_path)
        snapshot_batches.append(snap_batch)
        spawn_batches.append(spawn_batch)
        inputs.append(
            {
                "export_dir": str(directory),
                "ability_snapshots": len(snap_batch),
                "spawn_executions": len(spawn_batch),
            }
        )
        source_files.append({"path": str(spawn_path), "sha256": file_sha256(spawn_path), "rows": len(spawn_batch)})
        source_files.append({"path": str(snapshots_path), "sha256": file_sha256(snapshots_path), "rows": len(snap_batch)})

    snapshots = _merge_snapshots(snapshot_batches)
    spawn_rows = [row for batch in spawn_batches for row in batch]
    created_at = _now_iso()

    output_dir.mkdir(parents=True, exist_ok=True)
    cards, missing = build_ability_cards(pack, snapshots, spawn_rows)
    cards_path = output_dir / "ability_cards.jsonl"
    write_jsonl(cards_path, cards)

    traces, stats = build_spawn_traces(pack, spawn_rows, decision_point=dp)
    assign_splits(traces, seed)
    trace_path = output_dir / f"traces.{dp}.jsonl"
    write_jsonl(trace_path, traces)
    manifest = build_dataset_manifest(
        pack,
        dp,
        traces,
        [
            {"path": str(trace_path), "sha256": file_sha256(trace_path), "rows": len(traces)},
            *source_files,
        ],
        dataset_id=f"{pack['domain_id']}.{dp}",
        version=version,
        created_at=created_at,
        seed=seed,
    )
    manifest_path = output_dir / f"dataset_manifest.{dp}.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    datasets = [
        {
            "decision_point": dp,
            "manifest": str(manifest_path),
            "manifest_digest": manifest["digest"],
            "record_count": len(traces),
            "ready": manifest["ready"],
            "blocking_reasons": manifest["blocking_reasons"],
        }
    ]
    summary = exporter_summary(
        pack,
        output_dir=output_dir,
        ability_cards=cards,
        missing_abilities=missing,
        datasets=datasets,
        stats={dp: stats},
    )
    summary["inputs"] = inputs
    (output_dir / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return summary
