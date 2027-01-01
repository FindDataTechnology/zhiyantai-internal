"""Export expert-labeled examples for any ``labeled_examples`` decision point.

The scaffolded pattern decision points (e.g. education retrieval grounding or
ERP reconciliation verdicts) are not spawn-outcome labels: they come from
curated, evidence-backed labeled examples. This module provides one generic,
strict collector so domains do not each write a bespoke exporter.

Input is a JSONL file where each row carries pre-decision ``context`` plus the
label-side fields ``label``, ``label_source``, ``dataset_tier`` and
``evidence_refs``. The collector:

* fails closed on malformed rows, labels not declared by the pack, disallowed
  label sources, missing evidence, or outcome-like keys inside ``context``;
* refuses weak/analysis-only labels (``machine_self_eval`` or raw/bronze/
  synthetic tiers) so they cannot enter a training set;
* writes ``decision_trace.v1`` rows + ``dataset_manifest.v1`` using the same
  split and readiness gates as the other exporters. A ``planned`` decision
  point can be exported for data collection, but its manifest stays
  ``ready=false`` with ``instrumentation_not_active`` until the pack owner
  activates the verifier instrumentation.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .contracts import DATASET_TIERS, DECISION_TRACE_SCHEMA, validate_decision_trace
from .legal_exporter import (
    DEFAULT_SPLIT_SEED,
    ModelFlywheelExportError,
    assign_splits,
    build_dataset_manifest,
    file_sha256,
    load_domain_pack,
    write_jsonl,
)
from .verifiers import evaluate_semantic_verifiers, is_verifier_implemented

LABELED_EXPORT_SCHEMA = "model_flywheel_labeled_export.v1"
LABELED_SOURCE_SYSTEM = "model_flywheel.labeled_examples"
TRAINABLE_LABEL_SOURCES = {"human", "ai_reviewer"}
TRAINABLE_LABELED_TIERS = {"gold", "silver"}
# Contract forbids outcome/verdict/label/result at the context top level; the
# generic collector additionally rejects nested copies and ``reasoning`` so
# labels/reasoning cannot leak into model features.
FORBIDDEN_CONTEXT_KEYS = {"outcome", "verdict", "label", "result", "reasoning"}


def _now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _forbidden_context_paths(value: Any, path: str = "context") -> list[str]:
    paths: list[str] = []
    if isinstance(value, dict):
        for key in sorted(value, key=str):
            key_str = str(key)
            sub = f"{path}.{key_str}"
            if key_str.strip().lower() in FORBIDDEN_CONTEXT_KEYS:
                paths.append(sub)
            else:
                paths.extend(_forbidden_context_paths(value[key], sub))
    elif isinstance(value, list):
        for idx, item in enumerate(value):
            paths.extend(_forbidden_context_paths(item, f"{path}[{idx}]"))
    return paths


def select_labeled_decision_point(pack: dict[str, Any], decision_point: str | None = None) -> dict[str, Any]:
    """Select a declared ``labeled_examples`` binary decision point."""
    candidates = [dp for dp in pack["decision_points"] if dp.get("source_kind") == "labeled_examples"]
    if decision_point:
        dp = next((d for d in pack["decision_points"] if d["id"] == decision_point), None)
        if dp is None:
            raise ModelFlywheelExportError(
                "UNKNOWN_DECISION_POINT",
                f"pack does not declare decision point {decision_point!r}",
                {"available": [d["id"] for d in pack["decision_points"]]},
            )
        if dp.get("source_kind") != "labeled_examples":
            raise ModelFlywheelExportError(
                "WRONG_DECISION_POINT_KIND",
                f"decision point {decision_point!r} has source_kind={dp.get('source_kind')!r}; "
                "collect-labeled only handles 'labeled_examples' (use collect-spawn for spawn outcomes)",
                {"source_kind": dp.get("source_kind")},
            )
    else:
        if not candidates:
            raise ModelFlywheelExportError(
                "NO_LABELED_DECISION_POINT",
                "pack declares no labeled_examples decision point",
                {"available": [d["id"] for d in pack["decision_points"]]},
            )
        if len(candidates) > 1:
            raise ModelFlywheelExportError(
                "LABELED_DECISION_POINT_AMBIGUOUS",
                "pack declares multiple labeled_examples decision points; pass --decision-point",
                {"candidates": [d["id"] for d in candidates]},
            )
        dp = candidates[0]
    if len(dp["labels"]) != 2:
        raise ModelFlywheelExportError(
            "LABELED_REQUIRES_BINARY_DECISION_POINT",
            f"decision point {dp['id']!r} must declare exactly two labels, got {dp['labels']}",
        )
    return dp


def _read_labeled_rows(path: Path) -> list[tuple[int, dict[str, Any]]]:
    if not path.exists():
        raise ModelFlywheelExportError("SOURCE_MISSING", f"missing labeled examples file {path}")
    rows: list[tuple[int, dict[str, Any]]] = []
    with open(path, encoding="utf-8") as fh:
        for line_no, line in enumerate(fh, start=1):
            if not line.strip():
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ModelFlywheelExportError(
                    "INVALID_LABELED_EXAMPLE",
                    f"line {line_no}: invalid JSON: {exc}",
                    {"line": line_no},
                ) from exc
            if not isinstance(row, dict):
                raise ModelFlywheelExportError(
                    "INVALID_LABELED_EXAMPLE",
                    f"line {line_no}: each JSONL row must be an object",
                    {"line": line_no},
                )
            rows.append((line_no, row))
    if not rows:
        raise ModelFlywheelExportError("EMPTY_LABELED_INPUT", f"no non-empty rows in {path}")
    return rows


def build_labeled_traces(
    pack: dict[str, Any],
    rows: list[tuple[int, dict[str, Any]]],
    *,
    decision_point: str | None = None,
    source_name: str = "labeled_examples.jsonl",
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Convert strict labeled-example rows into ``decision_trace.v1`` traces."""
    dp = select_labeled_decision_point(pack, decision_point)
    labels = list(dp["labels"])
    lower_labels = {label.lower(): label for label in labels}
    positive_label = dp.get("positive_label") or labels[0]
    allowed_sources = set(dp["label_policy"]["sources"])
    requires_evidence = bool(dp["label_policy"]["requires_evidence"])
    stats = {"scanned": len(rows), "matched": 0, "skipped_duplicate": 0}
    seen_examples: set[str] = set()
    traces: list[dict[str, Any]] = []

    for line_no, row in rows:
        example_id = row.get("example_id") or row.get("task_id")
        if not isinstance(example_id, str) or not example_id.strip():
            raise ModelFlywheelExportError(
                "INVALID_LABELED_EXAMPLE",
                f"line {line_no}: example_id or task_id must be a non-empty string",
                {"line": line_no, "field": "example_id"},
            )
        example_id = example_id.strip()
        if example_id in seen_examples:
            stats["skipped_duplicate"] += 1
            continue

        context = row.get("context")
        if not isinstance(context, dict):
            raise ModelFlywheelExportError(
                "INVALID_LABELED_EXAMPLE",
                f"line {line_no}: context must be an object",
                {"line": line_no, "field": "context"},
            )
        leaked = _forbidden_context_paths(context)
        if leaked:
            raise ModelFlywheelExportError(
                "LABEL_LEAKAGE_IN_CONTEXT",
                f"line {line_no}: context contains outcome-like keys {leaked}",
                {"line": line_no, "paths": leaked},
            )

        raw_label = row.get("label")
        if not isinstance(raw_label, str) or not raw_label.strip():
            raise ModelFlywheelExportError(
                "INVALID_LABELED_EXAMPLE",
                f"line {line_no}: label must be a non-empty string",
                {"line": line_no, "field": "label", "allowed_labels": labels},
            )
        label_text = raw_label.strip()
        label = label_text if label_text in labels else lower_labels.get(label_text.lower())
        if label is None:
            raise ModelFlywheelExportError(
                "INVALID_LABELED_EXAMPLE",
                f"line {line_no}: label {label_text!r} is not declared by {dp['id']!r}",
                {"line": line_no, "field": "label", "allowed_labels": labels},
            )

        label_source = row.get("label_source")
        if not isinstance(label_source, str) or not label_source.strip():
            raise ModelFlywheelExportError(
                "INVALID_LABELED_EXAMPLE",
                f"line {line_no}: label_source must be a non-empty string",
                {"line": line_no, "field": "label_source", "allowed_sources": sorted(allowed_sources)},
            )
        label_source = label_source.strip()
        if label_source not in allowed_sources:
            raise ModelFlywheelExportError(
                "INVALID_LABELED_EXAMPLE",
                f"line {line_no}: label_source {label_source!r} is not allowed by pack policy",
                {"line": line_no, "field": "label_source", "allowed_sources": sorted(allowed_sources)},
            )
        if label_source not in TRAINABLE_LABEL_SOURCES:
            raise ModelFlywheelExportError(
                "LABEL_NOT_TRAINING_ELIGIBLE",
                f"line {line_no}: label_source {label_source!r} is analysis-only and cannot enter a training dataset",
                {"line": line_no, "label_source": label_source},
            )

        tier = row.get("dataset_tier")
        if not isinstance(tier, str) or tier not in DATASET_TIERS or tier == "synthetic":
            raise ModelFlywheelExportError(
                "INVALID_LABELED_EXAMPLE",
                f"line {line_no}: dataset_tier must be one of {sorted(DATASET_TIERS - {'synthetic'})}",
                {"line": line_no, "field": "dataset_tier", "value": tier},
            )
        if tier not in TRAINABLE_LABELED_TIERS:
            raise ModelFlywheelExportError(
                "LABEL_NOT_TRAINING_ELIGIBLE",
                f"line {line_no}: dataset_tier {tier!r} is not training-eligible; use gold or silver",
                {"line": line_no, "dataset_tier": tier},
            )

        evidence_refs = row.get("evidence_refs")
        if not isinstance(evidence_refs, list) or any(not isinstance(ref, str) or not ref.strip() for ref in evidence_refs):
            raise ModelFlywheelExportError(
                "INVALID_LABELED_EXAMPLE",
                f"line {line_no}: evidence_refs must be an array of non-empty strings",
                {"line": line_no, "field": "evidence_refs"},
            )
        if requires_evidence and not evidence_refs:
            raise ModelFlywheelExportError(
                "LABEL_EVIDENCE_REQUIRED",
                f"line {line_no}: decision point {dp['id']!r} requires non-empty evidence_refs",
                {"line": line_no, "field": "evidence_refs"},
            )

        task_id = str(row.get("task_id") or example_id)
        tenant_id = str(row.get("tenant_id") or "default")
        occurred_at = str(row.get("occurred_at") or _now_iso())
        split_group = str(row.get("split_group") or f"task:{task_id}")
        failure_class = row.get("failure_class")
        if failure_class is not None and not isinstance(failure_class, str):
            raise ModelFlywheelExportError(
                "INVALID_LABELED_EXAMPLE",
                f"line {line_no}: failure_class must be a string or null",
                {"line": line_no, "field": "failure_class"},
            )
        human_override = row.get("human_override")
        if human_override is not None and not isinstance(human_override, bool):
            raise ModelFlywheelExportError(
                "INVALID_LABELED_EXAMPLE",
                f"line {line_no}: human_override must be a boolean or null",
                {"line": line_no, "field": "human_override"},
            )

        semantic_eval = evaluate_semantic_verifiers(list(dp.get("verifier_refs") or []), context)

        trace = {
            "schema": DECISION_TRACE_SCHEMA,
            "decision_id": f"{dp['id']}:{example_id}",
            "trace_type": "labeled_example",
            "decision_point": dp["id"],
            "domain": pack["domain_id"],
            "task_id": task_id,
            "tenant_id": tenant_id,
            "occurred_at": occurred_at,
            "policy_version": str(row.get("policy_version") or "model-flywheel.labeled.v1"),
            "model_version": row.get("model_version") if isinstance(row.get("model_version"), str) else None,
            "context": context,
            "candidates": [{"candidate_id": label_value, "kind": "label"} for label_value in labels],
            "candidate_set_complete": True,
            "chosen": None,
            "outcome": {
                "status": "passed" if label == positive_label else "failed",
                "label": label,
                "label_source": label_source,
                "evidence_refs": evidence_refs,
                "failure_class": failure_class,
                "cost_usd": None,
                "latency_ms": None,
                "human_override": human_override,
                "observed_at": row.get("observed_at") or occurred_at,
            },
            "provenance": {
                "source_system": LABELED_SOURCE_SYSTEM,
                "source_ref": f"{source_name}#{line_no}",
                "dataset_tier": tier,
                "training_eligibility": True,
                "split_group": split_group,
                "semantic_verifier_verdict": semantic_eval["verdict"],
                "semantic_verifiers": semantic_eval["results"],
            },
            "split": "unassigned",
        }
        for extra_key in ("annotator", "reviewer", "annotator_id", "label_tier"):
            extra = row.get(extra_key)
            if isinstance(extra, str) and extra.strip():
                trace["provenance"][extra_key] = extra.strip()
        validate_decision_trace(trace)
        traces.append(trace)
        seen_examples.add(example_id)
        stats["matched"] += 1

    return traces, stats


def _summarize_semantic_verifiers(dp: dict[str, Any], traces: list[dict[str, Any]]) -> dict[str, Any]:
    refs = list(dp.get("verifier_refs") or [])
    agreement = {"agree": 0, "disagree": 0, "unknown": 0}
    by_verifier: dict[str, dict[str, Any]] = {
        vid: {"status": "passed" if is_verifier_implemented(vid) else "unimplemented", "passed": 0, "failed": 0, "failed_reason_codes": {}}
        for vid in refs
    }
    for trace in traces:
        verdict = trace.get("provenance", {}).get("semantic_verifier_verdict")
        label = trace.get("outcome", {}).get("label")
        if verdict == "passed" and label == "pass" or verdict == "failed" and label == "fail":
            agreement["agree"] += 1
        elif verdict == "unknown":
            agreement["unknown"] += 1
        else:
            agreement["disagree"] += 1
        for result in trace.get("provenance", {}).get("semantic_verifiers") or []:
            bucket = by_verifier.setdefault(
                result["verifier_id"],
                {"status": result["status"], "passed": 0, "failed": 0, "failed_reason_codes": {}},
            )
            if result["status"] == "passed":
                bucket["passed"] += 1
            elif result["status"] == "failed":
                bucket["status"] = "failed"
                bucket["failed"] += 1
                for code in result.get("reason_codes") or []:
                    bucket["failed_reason_codes"][code] = bucket["failed_reason_codes"].get(code, 0) + 1
            else:
                bucket["status"] = result["status"]
    return {
        "schema": "semantic_verifier_summary.v1",
        "implemented": bool(refs) and all(is_verifier_implemented(vid) for vid in refs),
        "refs": refs,
        "agreement": agreement,
        "by_verifier": by_verifier,
    }


def export_labeled_pack(
    pack_path: Path,
    input_path: Path,
    output_dir: Path,
    *,
    decision_point: str | None = None,
    seed: str = DEFAULT_SPLIT_SEED,
    version: str = "0.1.0",
) -> dict[str, Any]:
    """Export labeled-example traces + manifest for one decision point."""
    pack = load_domain_pack(pack_path)
    dp = select_labeled_decision_point(pack, decision_point)
    rows = _read_labeled_rows(input_path)
    traces, stats = build_labeled_traces(
        pack,
        rows,
        decision_point=dp["id"],
        source_name=input_path.name,
    )
    assign_splits(traces, seed)
    created_at = _now_iso()

    output_dir.mkdir(parents=True, exist_ok=True)
    trace_path = output_dir / f"traces.{dp['id']}.jsonl"
    write_jsonl(trace_path, traces)
    manifest = build_dataset_manifest(
        pack,
        dp["id"],
        traces,
        [
            {"path": str(trace_path), "sha256": file_sha256(trace_path), "rows": len(traces)},
            {"path": str(input_path), "sha256": file_sha256(input_path), "rows": len(rows)},
        ],
        dataset_id=f"{pack['domain_id']}.{dp['id']}",
        version=version,
        created_at=created_at,
        seed=seed,
    )
    manifest_path = output_dir / f"dataset_manifest.{dp['id']}.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    verifier_summary = _summarize_semantic_verifiers(dp, traces)
    summary = {
        "schema": LABELED_EXPORT_SCHEMA,
        "domain_id": pack["domain_id"],
        "decision_point": dp["id"],
        "output_dir": str(output_dir),
        "trace_file": str(trace_path),
        "record_count": len(traces),
        "stats": stats,
        "manifest": str(manifest_path),
        "manifest_digest": manifest["digest"],
        "ready": manifest["ready"],
        "blocking_reasons": manifest["blocking_reasons"],
        "semantic_verifiers": verifier_summary,
    }
    (output_dir / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return summary
