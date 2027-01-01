"""Deterministic synthetic fixtures for exercising the model flywheel.

These fixtures are **never real observations**: every trace carries
``provenance.dataset_tier="synthetic"`` and
``provenance.source_system="model_flywheel.synthetic_fixture"``. They exist to
test the contracts, split logic, training loop, calibration and abstain policy
without waiting for hundreds of real labeled decisions.

The trainer treats a synthetic-only dataset as ``experimental_only`` even when
its manifest reaches the sample-count gate, and rejects datasets that mix
synthetic and non-synthetic tiers.
"""

from __future__ import annotations

import hashlib
import json
import random
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .contracts import DECISION_TRACE_SCHEMA, validate_decision_trace
from .legal_exporter import (
    DEFAULT_SPLIT_SEED,
    ModelFlywheelExportError,
    assign_splits,
    build_dataset_manifest,
    file_sha256,
    load_domain_pack,
    write_jsonl,
)

SYNTHETIC_SOURCE_SYSTEM = "model_flywheel.synthetic_fixture"
SYNTHETIC_WARNING = "Synthetic fixtures only; never real observations or production evidence."
SYNTHETIC_SUMMARY_SCHEMA = "model_flywheel_synthetic_summary.v1"

_POSITIVE_SIGNAL = "clear verifiable evidence complete acceptance criteria reproducible"
_NEGATIVE_SIGNAL = "ambiguous missing evidence conflicting constraints unverifiable assumption"


def _now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _digest(*parts: str) -> str:
    return hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()


def select_binary_decision_point(pack: dict[str, Any], decision_point: str | None = None) -> dict[str, Any]:
    """Select a declared binary decision point for synthetic generation."""
    declared = pack["decision_points"]
    if decision_point:
        dp = next((d for d in declared if d["id"] == decision_point), None)
        if dp is None:
            raise ModelFlywheelExportError(
                "UNKNOWN_DECISION_POINT",
                f"pack does not declare decision point {decision_point!r}",
                {"available": [d["id"] for d in declared]},
            )
        if len(dp["labels"]) != 2:
            raise ModelFlywheelExportError(
                "SYNTHETIC_REQUIRES_BINARY_DECISION_POINT",
                f"decision point {decision_point!r} must declare exactly two labels, got {dp['labels']}",
            )
        return dp

    binary = [d for d in declared if len(d["labels"]) == 2]
    spawn = [d for d in binary if d.get("source_kind") == "spawn_execution"]
    if len(spawn) == 1:
        return spawn[0]
    active = [d for d in binary if d.get("instrumentation_status") == "active"]
    if len(active) == 1:
        return active[0]
    if len(binary) == 1:
        return binary[0]
    raise ModelFlywheelExportError(
        "SYNTHETIC_DECISION_POINT_AMBIGUOUS",
        "pass --decision-point to choose one binary decision point for the synthetic fixture",
        {"binary_candidates": [d["id"] for d in binary]},
    )


def build_synthetic_traces(
    pack: dict[str, Any],
    *,
    decision_point: str | None = None,
    records: int = 400,
    seed: str = "synthetic-v1",
    positive_ratio: float = 0.5,
    noise_rate: float = 0.08,
    split_seed: str = DEFAULT_SPLIT_SEED,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Build deterministic ``decision_trace.v1`` synthetic fixtures.

    Labels are a noisy function of pre-decision context (task wording and
    candidate profile), giving the baseline a learnable but imperfect signal.
    No outcome/label field is copied into ``context``.
    """
    if isinstance(records, bool) or not isinstance(records, int) or records < 2:
        raise ModelFlywheelExportError("INVALID_SYNTHETIC_RECORDS", "records must be an integer >= 2")
    if not (0.0 < positive_ratio < 1.0):
        raise ModelFlywheelExportError("INVALID_POSITIVE_RATIO", "positive_ratio must be between 0 and 1")
    if not (0.0 <= noise_rate < 0.5):
        raise ModelFlywheelExportError("INVALID_NOISE_RATE", "noise_rate must be in [0, 0.5)")

    dp = select_binary_decision_point(pack, decision_point)
    labels = list(dp["labels"])
    positive_label = dp["positive_label"] if dp.get("positive_label") in labels else labels[0]
    negative_label = next(label for label in labels if label != positive_label)

    rng = random.Random(int(hashlib.sha256(f"{seed}|{pack['domain_id']}|{dp['id']}".encode("utf-8")).hexdigest(), 16))
    n_positive = round(records * positive_ratio)
    n_positive = max(1, min(records - 1, n_positive))
    intended_labels = [positive_label] * n_positive + [negative_label] * (records - n_positive)
    rng.shuffle(intended_labels)

    candidate_profiles = [
        {
            "candidate_id": "candidate-verified",
            "kind": "synthetic_config",
            "profile": "verified_complete_evidence",
            "abilities": [{"ability_id": "synthetic-evidence-check", "version": "1.0.0", "digest": _digest("evidence-check")}],
        },
        {
            "candidate_id": "candidate-unverified",
            "kind": "synthetic_config",
            "profile": "unverified_missing_evidence",
            "abilities": [{"ability_id": "synthetic-unverified-step", "version": "1.0.0", "digest": _digest("unverified-step")}],
        },
    ]

    traces: list[dict[str, Any]] = []
    for idx, intended in enumerate(intended_labels):
        is_signal_positive = intended == positive_label
        observed = intended
        if noise_rate > 0 and rng.random() < noise_rate:
            observed = negative_label if intended == positive_label else positive_label
        case_id = f"{seed}-{idx:05d}"
        group = f"synthetic_group:{dp['id']}:{case_id}"
        signal_words = _POSITIVE_SIGNAL if is_signal_positive else _NEGATIVE_SIGNAL
        chosen_candidate = candidate_profiles[0] if is_signal_positive else candidate_profiles[1]
        task_title = f"synthetic {signal_words} case {idx}"
        context = {
            "fixture": {"kind": "synthetic_pipeline_test", "case_id": case_id},
            "task": {
                "id": f"synthetic-task-{case_id}",
                "title": task_title,
                "packRef": pack["domain_id"],
                "roleId": None,
            },
            "abilities": chosen_candidate["abilities"],
            "ability_count": len(chosen_candidate["abilities"]),
            "ability_set_digest": _digest(group, chosen_candidate["candidate_id"]),
            "harness": "synthetic-fixture",
            "mode": "synthetic_fixture",
            "agent_id": "synthetic-fixture-agent",
            "synthetic_signal": {
                "task_clarity": "clear_verifiable" if is_signal_positive else "ambiguous_unverifiable",
                "evidence_complete": is_signal_positive,
            },
        }
        trace = {
            "schema": DECISION_TRACE_SCHEMA,
            "decision_id": f"{dp['id']}:synthetic:{case_id}",
            "trace_type": "decision",
            "decision_point": dp["id"],
            "domain": pack["domain_id"],
            "task_id": f"synthetic-task-{case_id}",
            "tenant_id": "synthetic-fixture",
            "occurred_at": "2027-01-01T00:00:00Z",
            "policy_version": "synthetic_fixture.v1",
            "model_version": None,
            "context": context,
            "candidates": candidate_profiles,
            "candidate_set_complete": True,
            "chosen": {
                "candidate_id": chosen_candidate["candidate_id"],
                "action": "execute_synthetic_fixture",
                "score": 0.85 if is_signal_positive else 0.15,
                "confidence": 0.8,
                "abstain": False,
                "reason_codes": ["synthetic_fixture", chosen_candidate["profile"]],
            },
            "outcome": {
                "status": "passed" if observed in ("passed", "pass") else "failed",
                "label": observed,
                "label_source": "synthetic_fixture",
                "evidence_refs": [f"synthetic_fixture:{dp['id']}:{case_id}"],
                "failure_class": None if observed == positive_label else "synthetic_failure",
                "cost_usd": round(0.002 + (idx % 7) * 0.0005, 6),
                "latency_ms": 500 + (idx % 11) * 100,
                "human_override": None,
                "observed_at": "2027-01-01T00:00:00Z",
            },
            "provenance": {
                "source_system": SYNTHETIC_SOURCE_SYSTEM,
                "source_ref": f"synthetic_fixture.jsonl#{case_id}",
                "dataset_tier": "synthetic",
                "training_eligibility": True,
                "split_group": group,
                "synthetic_seed": seed,
            },
            "split": "unassigned",
        }
        validate_decision_trace(trace)
        traces.append(trace)

    assign_splits(traces, split_seed)
    return traces, dp


def generate_synthetic_dataset(
    pack_path: Path,
    output_dir: Path,
    *,
    decision_point: str | None = None,
    records: int = 400,
    seed: str = "synthetic-v1",
    positive_ratio: float = 0.5,
    noise_rate: float = 0.08,
    split_seed: str = DEFAULT_SPLIT_SEED,
    version: str = "0.1.0",
) -> dict[str, Any]:
    """Write synthetic traces + manifest + summary under ``output_dir``."""
    pack = load_domain_pack(pack_path)
    traces, dp = build_synthetic_traces(
        pack,
        decision_point=decision_point,
        records=records,
        seed=seed,
        positive_ratio=positive_ratio,
        noise_rate=noise_rate,
        split_seed=split_seed,
    )
    created_at = _now_iso()
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    trace_path = output_dir / f"traces.{dp['id']}.jsonl"
    write_jsonl(trace_path, traces)
    manifest = build_dataset_manifest(
        pack,
        dp["id"],
        traces,
        [{"path": trace_path.name, "sha256": file_sha256(trace_path), "rows": len(traces)}],
        dataset_id=f"{pack['domain_id']}.{dp['id']}.synthetic_fixture",
        version=version,
        created_at=created_at,
        seed=split_seed,
    )
    manifest_path = output_dir / f"dataset_manifest.{dp['id']}.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    summary = {
        "schema": SYNTHETIC_SUMMARY_SCHEMA,
        "synthetic": True,
        "warning": SYNTHETIC_WARNING,
        "domain_id": pack["domain_id"],
        "decision_point": dp["id"],
        "seed": seed,
        "records": len(traces),
        "label_counts": manifest["label_counts"],
        "split_counts": manifest["split_counts"],
        "ready": manifest["ready"],
        "blocking_reasons": manifest["blocking_reasons"],
        "manifest": str(manifest_path),
        "manifest_digest": manifest["digest"],
        "trace_file": str(trace_path),
        "output_dir": str(output_dir),
    }
    (output_dir / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return summary
