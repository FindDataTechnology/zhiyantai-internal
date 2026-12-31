"""Decision-model dataset builder, trainer and evaluator for bench_obs.

This module implements the first concrete layer of decision models (the
"Jev-style" fast, cheap, calibrated judgement models) on top of the existing
observation exports, without inventing labels:

* decision-point inventory exposed by ``scan_decision_points``;
* deterministic, leakage-aware dataset export from real observation records
  (``decisions.jsonl`` / ``spawn_executions.jsonl``);
* pure-CPU L2 logistic regression with validation Platt calibration;
* held-out evaluation with accuracy / calibration / selective-prediction
  coverage / latency metrics;
* single-example inference with an explicit fallback flag for low confidence.

Labels always come from observed records.  A point with too few labelled
samples is exported and marked ``readiness.ready=false``; training refuses it.
"""

from __future__ import annotations

import hashlib
import json
import math
import random
import re
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Iterable

DECISION_SAMPLE_SCHEMA = "bench-observation-decision-sample.v1"
DECISION_MANIFEST_SCHEMA = "bench-observation-decision-dataset.v1"
DECISION_MODEL_SCHEMA = "bench-observation-decision-model.v1"
DECISION_EVAL_SCHEMA = "bench-observation-decision-eval-report.v1"
DECISION_CATALOG_SCHEMA = "bench-observation-decision-point-catalog.v1"
DECISION_INPUT_SCHEMA = "bench-observation-decision-input.v1"
FEATURE_VERSION = "word+cjk-char+bigram+structured-v2"
DEFAULT_SPLIT_SEED = "decision-model-v1"
DEFAULT_THRESHOLDS = (0.5, 0.7, 0.8, 0.9, 0.95, 0.99)
DEFAULT_CONFIDENCE_THRESHOLD = 0.9
MAX_CALIBRATION_ROWS_PER_GROUP = 20
DEFAULT_TARGET_SELECTIVE_ACCURACY = 0.95

MIN_LABELED_SAMPLES = 200
MIN_PER_CLASS = 20

# Small-sample pilot mode: permits an explicitly-labelled pilot model trained
# and evaluated with grouped cross-validation when production thresholds are
# not met.  It never marks the result production-ready.
PILOT_MIN_LABELED_SAMPLES = 10
PILOT_MIN_PER_CLASS = 2
PILOT_CV_FOLDS = 5
PILOT_INNER_FOLDS = 3
# Synthetic end-to-end smoke tasks are retained in raw exports for audit but must
# never become training samples or inflate decision-point readiness.
NON_PRODUCTION_TASK_PREFIXES = ("spawn-obs-smoke-", "smoke-chat-obs-", "probe-acp-")

DECISION_POINTS: dict[str, dict[str, Any]] = {
    "execution.gate_review": {
        "decision_point": "execution.gate_review",
        "title": "执行阶段闸门复核（wave_review）",
        "question": "给定复核原因与轮次，本次 wave review 会判 pass 还是 block？",
        "category": "execution",
        "source_file": "decisions.jsonl",
        "source_kind": "decision",
        "source_filter": {"decision_type": "wave_review"},
        "labels": ["block", "pass"],
        "positive_label": "pass",
        "group_basis": "context.task_id|subject.id",
        "min_labeled_samples": MIN_LABELED_SAMPLES,
        "min_per_class": MIN_PER_CLASS,
    },
    "spawn.outcome_prediction": {
        "decision_point": "spawn.outcome_prediction",
        "title": "Spawn 智能体结果预测",
        "question": "给定任务与候选智能体配置，该次 spawn 是否通过验收？",
        "category": "spawn",
        "source_file": "spawn_executions.jsonl",
        "source_kind": "spawn_execution",
        "source_filter": {"outcome.status": ["passed", "failed"]},
        "labels": ["failed", "passed"],
        "positive_label": "passed",
        "group_basis": "task.id",
        "min_labeled_samples": MIN_LABELED_SAMPLES,
        "min_per_class": MIN_PER_CLASS,
    },
    "team.composition": {
        "decision_point": "team.composition",
        "title": "多能力团队组合结果预测",
        "question": "给定多能力团队配置，该团队是否通过验收？",
        "category": "team",
        "source_file": "spawn_executions.jsonl",
        "source_kind": "spawn_execution",
        "source_filter": {"outcome.status": ["passed", "failed"], "ability_count": ">=2"},
        "labels": ["failed", "passed"],
        "positive_label": "passed",
        "group_basis": "task.id",
        "min_labeled_samples": MIN_LABELED_SAMPLES,
        "min_per_class": MIN_PER_CLASS,
    },
    "work.run_outcome": {
        "decision_point": "work.run_outcome",
        "title": "FACET work 运行通过预测",
        "question": "给定 FACET work 任务卡片与执行配置，该次 work run 是否通过验收？",
        "category": "work",
        "source_file": "work_runs.jsonl",
        "source_kind": "work_run",
        "source_filter": {"verdict": ["pass", "fail"]},
        "labels": ["fail", "pass"],
        "positive_label": "pass",
        "group_basis": "task.id",
        "min_labeled_samples": MIN_LABELED_SAMPLES,
        "min_per_class": MIN_PER_CLASS,
    },
}


class DecisionModelError(Exception):
    """Structured decision-model error for CLI and API callers."""

    def __init__(self, code: str, message: str, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details or {}

    def as_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, "details": self.details}


# ---------------------------------------------------------------------------
# Basic I/O and deterministic utilities
# ---------------------------------------------------------------------------


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    if not path.exists():
        return rows
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                obj = json.loads(line)
                if isinstance(obj, dict):
                    rows.append(obj)
    return rows


def _write_jsonl(path: Path, rows: Iterable[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")


def _write_json(path: Path, obj: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, sort_keys=True, indent=2) + "\n", encoding="utf-8")


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_file(path: Path) -> str:
    return _sha256_bytes(path.read_bytes())


def _round(value: float, digits: int = 6) -> float:
    return round(float(value), digits)


def _clipped(value: float, lo: float = 1e-9, hi: float = 1.0 - 1e-9) -> float:
    return min(max(value, lo), hi)


def _sigmoid(z: float) -> float:
    if z >= 0:
        return 1.0 / (1.0 + math.exp(-min(z, 50.0)))
    e = math.exp(max(z, -50.0))
    return e / (1.0 + e)


def _normalize_text(text: Any) -> str:
    return re.sub(r"\s+", " ", str(text or "").lower()).strip()


def _text_features(text: str) -> list[str]:
    t = _normalize_text(text)
    out: list[str] = []
    out.extend("w:" + w for w in re.findall(r"[a-z0-9_]+", t))
    out.extend("c:" + c for c in t if (not c.isspace()) and not re.match(r"[a-z0-9_]", c))
    compact = "".join(re.findall(r"[a-z0-9\u4e00-\u9fff]+", t))
    out.extend("b:" + compact[i : i + 2] for i in range(max(0, len(compact) - 1)))
    return out


def _structured_token(key: str, value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool):
        rendered = "true" if value else "false"
    elif isinstance(value, (int, float)):
        rendered = f"{value:g}" if isinstance(value, float) else str(value)
    elif isinstance(value, (list, tuple)):
        rendered = ",".join(_normalize_text(v) for v in value if v is not None)
    elif isinstance(value, dict):
        rendered = json.dumps(value, ensure_ascii=False, sort_keys=True)
    else:
        rendered = _normalize_text(value)
    rendered = rendered[:120]
    return f"f:{key}={rendered}"


def sample_features(sample: dict[str, Any]) -> list[str]:
    """Deterministic feature list for a decision sample (text + structured)."""
    inp = sample.get("input") or {}
    feats = _text_features(str(inp.get("text") or ""))
    for key in sorted((inp.get("features") or {}).keys()):
        token = _structured_token(str(key), (inp.get("features") or {}).get(key))
        if token:
            feats.append(token)
    return feats


def _assign_split(group_key: str, seed: str) -> str:
    digest = hashlib.sha256(f"{seed}|{group_key}".encode("utf-8")).hexdigest()[:8]
    bucket = int(digest, 16) % 100
    if bucket < 70:
        return "train"
    if bucket < 85:
        return "validation"
    return "test"


# ---------------------------------------------------------------------------
# Dataset collection from real observation exports
# ---------------------------------------------------------------------------


def _gate_review_sample(record: dict[str, Any], point: dict[str, Any]) -> dict[str, Any] | None:
    decision = record.get("decision")
    if record.get("decision_type") != "wave_review":
        return None
    labels = point["labels"]
    if decision not in labels:
        return None
    context = record.get("context") or {}
    subject = record.get("subject") or {}
    reasons = [str(x) for x in (context.get("reasons") or []) if x is not None]
    text = "\n".join(reasons)
    group_key = f"task:{context.get('task_id') or ''}|subject:{subject.get('id') or record.get('decision_id')}"
    sample_key = f"decision:{record.get('decision_id') or ''}"
    return {
        "schema": DECISION_SAMPLE_SCHEMA,
        "sample_key": sample_key,
        "decision_point": point["decision_point"],
        "decision_type": record.get("decision_type"),
        "source": {
            "file": "decisions.jsonl",
            "record_kind": "decision",
            "record_id": record.get("decision_id"),
            "bucket": record.get("bucket"),
        },
        "group_key": group_key,
        "candidates": list(labels),
        "label": decision,
        "label_index": labels.index(decision),
        "positive_label": point["positive_label"],
        "input": {
            "text": text,
            "features": {
                "round": context.get("round"),
                "reason_count": len(reasons),
                "has_reasons": bool(reasons),
            },
        },
        "observed": {
            "decision": decision,
            "outcome": record.get("outcome"),
            "actor": record.get("actor"),
        },
    }


def _is_non_production_task(task_id: Any) -> bool:
    value = str(task_id or "")
    return any(value.startswith(prefix) for prefix in NON_PRODUCTION_TASK_PREFIXES)


def _spawn_text(record: dict[str, Any]) -> str:
    task = record.get("task") or {}
    runtime = record.get("runtime") or {}
    pack = runtime.get("pack") or {}
    abilities = record.get("abilities") or []
    ability_bits = []
    for ab in abilities:
        if isinstance(ab, dict):
            ability_bits.append(str(ab.get("ability_id") or ""))
    task_input = record.get("task_input") or {}
    parts = [
        str(task.get("title") or ""),
        str(task.get("id") or record.get("task_id") or ""),
        str(task.get("packRef") or ""),
        str(task.get("roleId") or ""),
        " ".join(ability_bits),
        " ".join(str(x) for x in (record.get("ability_domains") or [])),
        str(record.get("harness") or runtime.get("harness") or ""),
        str(record.get("model") or runtime.get("model") or ""),
        str(pack.get("name") or ""),
        str(pack.get("role") or ""),
        str(task_input.get("prompt") or ""),
    ]
    return "\n".join(p for p in parts if p)


def _sprint_packet_sample(record: dict[str, Any], point: dict[str, Any]) -> dict[str, Any] | None:
    """Decision sample for a Tide sprint packet dispatch (pre-dispatch fields only)."""
    outcome = record.get("outcome") or {}
    status = outcome.get("status")
    labels = point["labels"]
    if status not in labels:
        return None
    sprint_id = str(record.get("sprint_id") or "")
    packet_id = str(record.get("packet_id") or "")
    if not sprint_id or not packet_id:
        return None
    task_id = str(record.get("task_id") or f"sprint:{sprint_id}:{packet_id}")
    if _is_non_production_task(task_id):
        return None
    title = str(record.get("title") or "")
    objective = str(record.get("objective") or "")
    scope = [str(x) for x in (record.get("scope") or []) if x is not None]
    acceptance_ids = [str(x) for x in (record.get("acceptance_ids") or []) if x is not None]
    parts = [
        title,
        task_id,
        objective,
        str(record.get("group") or ""),
        str(record.get("story_id") or ""),
        str(record.get("change_id") or ""),
        str(record.get("blueprint") or ""),
        str(record.get("candidate_id") or ""),
        " ".join(scope),
        " ".join(acceptance_ids),
        str(record.get("packet_source") or ""),
        str(record.get("sprint_mode") or ""),
    ]
    sample_key = f"sprint_packet:{sprint_id}:{packet_id}"
    return {
        "schema": DECISION_SAMPLE_SCHEMA,
        "sample_key": sample_key,
        "decision_point": point["decision_point"],
        "decision_type": "tide_sprint_packet_spawn",
        "source": {
            "file": "tide_sprint_packets.jsonl",
            "record_kind": "tide_sprint_packet",
            "record_id": sample_key,
            "bucket": record.get("bucket"),
        },
        "group_key": f"task:{task_id}",
        "candidates": list(labels),
        "label": status,
        "label_index": labels.index(status),
        "positive_label": point["positive_label"],
        "input": {
            "text": "\n".join(p for p in parts if p),
            "features": {
                "source_kind": "tide_sprint_packet",
                "ability_count": 0,
                "ability_ids": [],
                "harness": "doubao",
                "model": None,
                "mode": record.get("sprint_mode"),
                "packet_source": record.get("packet_source"),
                "group": record.get("group"),
                "acceptance_count": len(acceptance_ids),
                "scope_count": len(scope),
                "has_change": bool(record.get("change_id")),
                "has_story": bool(record.get("story_id")),
                "has_blueprint": bool(record.get("blueprint")),
            },
        },
        "observed": {
            "decision": status,
            "outcome": outcome,
            "gate_verdict": "pass" if status == "passed" else "fail",
        },
    }


def _spawn_sample(record: dict[str, Any], point: dict[str, Any], team_only: bool = False) -> dict[str, Any] | None:
    if team_only and int(record.get("ability_count") or 0) < 2:
        return None
    outcome = record.get("outcome") or {}
    status = outcome.get("status")
    labels = point["labels"]
    if status not in labels:
        return None
    task = record.get("task") or {}
    task_id = task.get("id") or record.get("task_id") or record.get("spawn_execution_id")
    if _is_non_production_task(task_id):
        return None
    sample_key = f"spawn:{record.get('spawn_execution_id') or ''}"
    group_key = f"task:{task_id}"
    abilities = record.get("abilities") or []
    return {
        "schema": DECISION_SAMPLE_SCHEMA,
        "sample_key": sample_key,
        "decision_point": point["decision_point"],
        "decision_type": "spawn_execution",
        "source": {
            "file": "spawn_executions.jsonl",
            "record_kind": "spawn_execution",
            "record_id": record.get("spawn_execution_id"),
            "bucket": record.get("bucket"),
        },
        "group_key": group_key,
        "candidates": list(labels),
        "label": status,
        "label_index": labels.index(status),
        "positive_label": point["positive_label"],
        "input": {
            "text": _spawn_text(record),
            "features": {
                "ability_count": record.get("ability_count"),
                "ability_ids": [
                    str(a.get("ability_id") or "") for a in abilities if isinstance(a, dict)
                ],
                "harness": record.get("harness") or (record.get("runtime") or {}).get("harness"),
                "model": record.get("model") or (record.get("runtime") or {}).get("model"),
                "mode": record.get("mode"),
            },
        },
        "observed": {
            "decision": status,
            "outcome": outcome,
            "gate_verdict": outcome.get("gate_verdict"),
        },
    }


def _work_run_text(record: dict[str, Any]) -> str:
    card = record.get("task_card") or {}
    card_input = card.get("input") if isinstance(card.get("input"), dict) else {}
    acceptance = record.get("acceptance") or []
    requires = record.get("requires") or {}
    cadence = record.get("cadence") or {}
    parts = [
        str(record.get("title") or card.get("title") or ""),
        str(record.get("task_id") or ""),
        str(record.get("space") or card.get("space") or ""),
        str(record.get("harness") or card_input.get("harness") or ""),
        str(card_input.get("prompt") or ""),
        str(record.get("executor") or ""),
        str(record.get("executor_kind") or ""),
        " ".join(str(a.get("kind") or "") for a in acceptance if isinstance(a, dict)),
        " ".join(str(a.get("expect") or "") for a in acceptance if isinstance(a, dict)),
        " ".join(str(x) for x in (requires.get("kinds") or [])),
        " ".join(str(x) for x in (requires.get("capabilities") or [])),
        " ".join(str(x) for x in (record.get("allowed_harnesses") or [])),
        str(cadence.get("kind") or ""),
    ]
    return "\n".join(p for p in parts if p)


def _work_run_sample(record: dict[str, Any], point: dict[str, Any]) -> dict[str, Any] | None:
    labels = point["labels"]
    verdict = record.get("verdict")
    if verdict not in labels:
        return None
    task_id = record.get("task_id") or (record.get("record") or {}).get("taskId")
    run_id = record.get("run_id") or (record.get("record") or {}).get("id")
    if not task_id or not run_id:
        return None
    if _is_non_production_task(task_id):
        return None
    card = record.get("task_card") or {}
    card_input = card.get("input") if isinstance(card.get("input"), dict) else {}
    acceptance = record.get("acceptance") or []
    requires = record.get("requires") or {}
    cadence = record.get("cadence") or {}
    deadline = record.get("deadline") or {}
    acceptance_kinds = sorted(
        {str(a.get("kind")) for a in acceptance if isinstance(a, dict) and a.get("kind")}
    )
    acceptance_ids = sorted(
        {str(a.get("id")) for a in acceptance if isinstance(a, dict) and a.get("id")}
    )
    acceptance_expects = [
        str(a.get("expect")) for a in acceptance if isinstance(a, dict) and a.get("expect") is not None
    ]
    budget = card.get("budget") if isinstance(card.get("budget"), dict) else {}
    ability_refs = card.get("abilityRefs") if isinstance(card.get("abilityRefs"), list) else card_input.get("abilityRefs")
    ability_ids = []
    for ref in ability_refs or []:
        if isinstance(ref, dict):
            ability_ids.append(str(ref.get("id") or ref.get("abilityId") or ""))
        elif ref:
            ability_ids.append(str(ref))
    ability_ids = sorted({x for x in ability_ids if x})
    capability_set = card.get("capabilitySet") if isinstance(card.get("capabilitySet"), dict) else {}
    selected = capability_set.get("selected") if isinstance(capability_set.get("selected"), list) else []
    run_meta = record.get("record") if isinstance(record.get("record"), dict) else {}
    prompt = str(card_input.get("prompt") or "")
    workbench = card.get("workbench")
    workbench_name = workbench.get("kind") or workbench.get("name") if isinstance(workbench, dict) else workbench
    sample_key = f"work_run:{task_id}:{run_id}"
    group_key = f"task:{task_id}"
    return {
        "schema": DECISION_SAMPLE_SCHEMA,
        "sample_key": sample_key,
        "decision_point": point["decision_point"],
        "decision_type": "work_run",
        "source": {
            "file": "work_runs.jsonl",
            "record_kind": "work_run",
            "record_id": run_id,
            "bucket": record.get("bucket"),
            "fact_id": (record.get("source") or {}).get("fact_id"),
        },
        "group_key": group_key,
        "candidates": list(labels),
        "label": verdict,
        "label_index": labels.index(verdict),
        "positive_label": point["positive_label"],
        "input": {
            "text": _work_run_text(record),
            "features": {
                "harness": record.get("harness") or card_input.get("harness"),
                "executor": record.get("executor"),
                "executor_kind": record.get("executor_kind"),
                "space": record.get("space") or card.get("space"),
                "acceptance_count": len(acceptance),
                "acceptance_kinds": acceptance_kinds,
                "acceptance_ids": acceptance_ids,
                "acceptance_expects": acceptance_expects,
                "requires_kinds": list(requires.get("kinds") or []),
                "requires_capabilities": list(requires.get("capabilities") or []),
                "cadence_kind": cadence.get("kind"),
                "cadence_paused": cadence.get("paused"),
                "deadline_seconds_max": deadline.get("seconds_max"),
                "deadline_present": bool(deadline),
                "budget_present": bool(budget),
                "budget_keys": sorted(str(k) for k in budget.keys()),
                "manual": run_meta.get("manual"),
                "catch_up": run_meta.get("catchUp"),
                "missed": run_meta.get("missed"),
                "workbench": workbench_name,
                "ability_refs_count": len(ability_ids),
                "ability_ids": ability_ids,
                "capability_set_count": len(selected),
                "allowed_harnesses": record.get("allowed_harnesses") or [],
                "prompt_chars": len(prompt),
            },
        },
        "observed": {
            "decision": verdict,
            "state": record.get("state"),
            "executor": record.get("executor"),
            "task_id": task_id,
            "run_id": run_id,
        },
    }


def _collect_point(export_dir: Path, point_id: str) -> tuple[int, list[dict[str, Any]]]:
    """Return (raw record count matching source filter, labelled samples)."""
    if point_id not in DECISION_POINTS:
        raise DecisionModelError(
            "UNKNOWN_DECISION_POINT",
            f"unknown decision point: {point_id}",
            {"available": sorted(DECISION_POINTS)},
        )
    point = DECISION_POINTS[point_id]
    path = export_dir / point["source_file"]
    if not path.exists():
        # work_runs.jsonl was added after older exports were produced; keep
        # scanning those exports backward-compatible instead of failing.
        if point_id == "work.run_outcome":
            return 0, []
        raise DecisionModelError(
            "EXPORT_FILE_MISSING",
            f"source file not found: {path}",
            {"decision_point": point_id, "file": point["source_file"]},
        )
    records = _read_jsonl(path)
    samples: dict[str, dict[str, Any]] = {}
    raw = 0
    if point_id == "execution.gate_review":
        for record in records:
            if record.get("decision_type") != "wave_review":
                continue
            raw += 1
            sample = _gate_review_sample(record, point)
            if sample and sample["sample_key"] not in samples:
                samples[sample["sample_key"]] = sample
    elif point_id == "work.run_outcome":
        for record in records:
            raw += 1
            sample = _work_run_sample(record, point)
            if sample and sample["sample_key"] not in samples:
                samples[sample["sample_key"]] = sample
    else:
        team_only = point_id == "team.composition"
        for record in records:
            if team_only and int(record.get("ability_count") or 0) < 2:
                continue
            raw += 1
            sample = _spawn_sample(record, point, team_only=team_only)
            if sample and sample["sample_key"] not in samples:
                samples[sample["sample_key"]] = sample
        if point_id == "spawn.outcome_prediction":
            sprint_path = export_dir / "tide_sprint_packets.jsonl"
            if sprint_path.exists():
                for record in _read_jsonl(sprint_path):
                    raw += 1
                    sample = _sprint_packet_sample(record, point)
                    if sample and sample["sample_key"] not in samples:
                        samples[sample["sample_key"]] = sample
    ordered = [samples[k] for k in sorted(samples)]
    return raw, ordered


def _split_summary(samples: list[dict[str, Any]], labels: list[str], seed: str) -> dict[str, Any]:
    by_split: dict[str, dict[str, Any]] = {
        sp: {"total": 0, "by_label": {label: 0 for label in labels}} for sp in ("train", "validation", "test")
    }
    group_splits: dict[str, set[str]] = defaultdict(set)
    for sample in samples:
        split = sample["split"]
        by_split[split]["total"] += 1
        by_split[split]["by_label"][sample["label"]] += 1
        group_splits[sample["group_key"]].add(split)
    multi = sorted(k for k, v in group_splits.items() if len(v) > 1)
    return {
        "seed": seed,
        "ratios": {"train": 0.70, "validation": 0.15, "test": 0.15},
        "assignment": "sha256(seed|group_key) first 8 hex chars mod 100 -> train<70<validation<85<test",
        "by_split": by_split,
        "groups": len(group_splits),
        "groups_in_multiple_splits": len(multi),
        "group_leakage_examples": multi[:5],
    }


def _readiness(samples: list[dict[str, Any]], point: dict[str, Any], labels: list[str], seed: str) -> dict[str, Any]:
    counts = Counter(s["label"] for s in samples)
    split_summary = _split_summary(samples, labels, seed)
    reasons: list[str] = []
    if len(samples) < point["min_labeled_samples"]:
        reasons.append(
            f"labeled_samples_below_minimum: {len(samples)} < {point['min_labeled_samples']}"
        )
    for label in labels:
        if counts.get(label, 0) < point["min_per_class"]:
            reasons.append(
                f"class_below_minimum: {label}={counts.get(label, 0)} < {point['min_per_class']}"
            )
    for split in ("train", "validation", "test"):
        info = split_summary["by_split"][split]
        if info["total"] == 0:
            reasons.append(f"empty_split: {split}")
            continue
        for label in labels:
            if info["by_label"].get(label, 0) == 0:
                reasons.append(f"split_missing_class: {split}/{label}")
    if split_summary["groups_in_multiple_splits"]:
        reasons.append(
            f"group_leakage: {split_summary['groups_in_multiple_splits']} groups cross splits"
        )
    return {
        "ready": not reasons,
        "thresholds": {
            "min_labeled_samples": point["min_labeled_samples"],
            "min_per_class": point["min_per_class"],
            "requires_both_classes_each_split": True,
        },
        "reasons": reasons,
        "counts": {
            "labeled_samples": len(samples),
            "by_label": {label: counts.get(label, 0) for label in labels},
            "groups": split_summary["groups"],
        },
    }


def scan_decision_points(
    export_dir: str | Path,
    *,
    split_seed: str = DEFAULT_SPLIT_SEED,
    out: str | Path | None = None,
) -> dict[str, Any]:
    """Inventory the built-in decision points in an observation export."""
    export_path = Path(export_dir)
    if not export_path.exists():
        raise DecisionModelError("EXPORT_DIR_MISSING", f"export directory not found: {export_path}")
    points: list[dict[str, Any]] = []
    for point_id in sorted(DECISION_POINTS):
        point = DECISION_POINTS[point_id]
        raw, samples = _collect_point(export_path, point_id)
        for sample in samples:
            sample["split"] = _assign_split(sample["group_key"], split_seed)
        labels = point["labels"]
        readiness = _readiness(samples, point, labels, split_seed)
        points.append(
            {
                **point,
                "raw_source_records": raw,
                "labeled_samples": len(samples),
                "excluded_or_unlabeled": raw - len(samples),
                "label_distribution": readiness["counts"]["by_label"],
                "split_preview": _split_summary(samples, labels, split_seed)["by_split"],
                "readiness": readiness,
            }
        )
    catalog = {
        "schema": DECISION_CATALOG_SCHEMA,
        "source_export_dir": str(export_path),
        "split_seed": split_seed,
        "points": points,
        "summary": {
            "total_points": len(points),
            "ready_points": [p["decision_point"] for p in points if p["readiness"]["ready"]],
            "blocked_points": [p["decision_point"] for p in points if not p["readiness"]["ready"]],
        },
    }
    if out is not None:
        _write_json(Path(out), catalog)
    return catalog


def build_decision_dataset(
    export_dir: str | Path,
    point_id: str,
    out_dir: str | Path,
    *,
    split_seed: str = DEFAULT_SPLIT_SEED,
) -> dict[str, Any]:
    """Materialize a deterministic decision dataset for one decision point."""
    export_path = Path(export_dir)
    if not export_path.exists():
        raise DecisionModelError("EXPORT_DIR_MISSING", f"export directory not found: {export_path}")
    raw, samples = _collect_point(export_path, point_id)
    point = DECISION_POINTS[point_id]
    labels = point["labels"]
    for sample in samples:
        sample["split"] = _assign_split(sample["group_key"], split_seed)
    samples.sort(key=lambda s: s["sample_key"])
    out_path = Path(out_dir)
    out_path.mkdir(parents=True, exist_ok=True)
    samples_file = out_path / "decision_samples.jsonl"
    _write_jsonl(samples_file, samples)
    split_summary = _split_summary(samples, labels, split_seed)
    readiness = _readiness(samples, point, labels, split_seed)
    sample_sha = _sha256_file(samples_file)
    dataset_id = "obs-decset-" + _sha256_bytes(
        json.dumps(
            {
                "decision_point": point_id,
                "split_seed": split_seed,
                "samples_sha256": sample_sha,
                "count": len(samples),
            },
            ensure_ascii=False,
            sort_keys=True,
        ).encode("utf-8")
    )[:16]
    manifest = {
        "schema": DECISION_MANIFEST_SCHEMA,
        "dataset_id": dataset_id,
        "decision_point": point_id,
        "decision_point_spec": {
            "title": point["title"],
            "question": point["question"],
            "category": point["category"],
            "labels": list(labels),
            "positive_label": point["positive_label"],
            "group_basis": point["group_basis"],
            "source_file": point["source_file"],
            "source_kind": point["source_kind"],
        },
        "split": split_summary,
        "counts": {
            "samples": len(samples),
            "raw_source_records": raw,
            "excluded_or_unlabeled": raw - len(samples),
            "by_label": {label: sum(1 for s in samples if s["label"] == label) for label in labels},
            "by_split": split_summary["by_split"],
        },
        "readiness": readiness,
        "files": {
            "decision_samples.jsonl": {
                "sha256": sample_sha,
                "bytes": samples_file.stat().st_size,
                "rows": len(samples),
            }
        },
    }
    _write_json(out_path / "manifest.json", manifest)
    return manifest


def _load_dataset(dataset_dir: str | Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    path = Path(dataset_dir)
    manifest_path = path / "manifest.json"
    if not manifest_path.exists():
        raise DecisionModelError("DATASET_MANIFEST_MISSING", f"manifest not found: {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    samples_path = path / "decision_samples.jsonl"
    if not samples_path.exists():
        raise DecisionModelError("DATASET_SAMPLES_MISSING", f"samples file not found: {samples_path}")
    expected = ((manifest.get("files") or {}).get("decision_samples.jsonl") or {}).get("sha256")
    actual = _sha256_file(samples_path)
    if expected and expected != actual:
        raise DecisionModelError(
            "DATASET_DIGEST_MISMATCH",
            "decision_samples.jsonl sha256 does not match manifest",
            {"expected": expected, "actual": actual},
        )
    return manifest, _read_jsonl(samples_path)


# ---------------------------------------------------------------------------
# Training (pure CPU logistic regression + validation Platt calibration)
# ---------------------------------------------------------------------------


def _vectorize_sample(sample: dict[str, Any], vocab_index: dict[str, int]) -> dict[int, float]:
    counts: dict[int, float] = {}
    for feat in sample_features(sample):
        idx = vocab_index.get(feat)
        if idx is not None:
            counts[idx] = counts.get(idx, 0.0) + 1.0
    norm = math.sqrt(sum(v * v for v in counts.values()))
    if norm > 0:
        for idx in list(counts):
            counts[idx] /= norm
    return counts


def _label_to_index(sample: dict[str, Any], labels: list[str]) -> int:
    try:
        return labels.index(sample["label"])
    except ValueError as exc:
        raise DecisionModelError(
            "UNKNOWN_LABEL",
            f"sample {sample.get('sample_key')} has label {sample.get('label')!r} outside {labels}",
        ) from exc


def _predict_positive_from_vec(
    vec: dict[int, float],
    weights: list[float],
    bias: float,
    calibration: dict[str, Any] | None = None,
) -> tuple[float, float]:
    z = bias
    for idx, value in vec.items():
        z += weights[idx] * value
    a = float((calibration or {}).get("a", 1.0))
    b = float((calibration or {}).get("b", 0.0))
    calibrated = _sigmoid(a * z + b)
    return z, calibrated


def _binary_metrics(labels: list[str], positive_label: str, rows: list[tuple[str, float]]) -> dict[str, Any]:
    n = len(rows)
    if n == 0:
        return {"samples": 0}
    positive_index = labels.index(positive_label)
    tp = fp = tn = fn = 0
    correct = 0
    prob_sum = 0.0
    log_loss = 0.0
    brier = 0.0
    conf_bins: list[list[tuple[bool, float]]] = [[] for _ in range(10)]
    correct_by_label: Counter[str] = Counter()
    total_by_label: Counter[str] = Counter()
    for label, prob_pos in rows:
        y = 1 if labels.index(label) == positive_index else 0
        pred = 1 if prob_pos >= 0.5 else 0
        truth = 1 if y == 1 else 0
        tp += int(pred == 1 and truth == 1)
        fp += int(pred == 1 and truth == 0)
        tn += int(pred == 0 and truth == 0)
        fn += int(pred == 0 and truth == 1)
        is_correct = pred == truth
        correct += int(is_correct)
        prob_sum += prob_pos
        brier += (prob_pos - truth) ** 2
        cp = _clipped(prob_pos)
        log_loss += -(truth * math.log(cp) + (1 - truth) * math.log(1.0 - cp))
        conf = max(prob_pos, 1.0 - prob_pos)
        conf_bins[min(9, int(conf * 10))].append((is_correct, conf))
        total_by_label[label] += 1
        correct_by_label[label] += int(is_correct)
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) else 0.0
    ece = 0.0
    for bucket in conf_bins:
        if not bucket:
            continue
        avg_conf = sum(conf for _, conf in bucket) / len(bucket)
        avg_acc = sum(1 for ok, _ in bucket if ok) / len(bucket)
        ece += len(bucket) / n * abs(avg_acc - avg_conf)
    majority = max(total_by_label.values()) / n if total_by_label else 0.0
    return {
        "samples": n,
        "accuracy": _round(correct / n),
        "positive_label": positive_label,
        "precision": _round(precision),
        "recall": _round(recall),
        "f1": _round(f1),
        "confusion": {"tp": tp, "fp": fp, "tn": tn, "fn": fn},
        "mean_probability_positive": _round(prob_sum / n),
        "brier_score": _round(brier / n),
        "log_loss": _round(log_loss / n),
        "ece_confidence": _round(ece),
        "by_label": {
            label: {
                "samples": total_by_label[label],
                "accuracy": _round(correct_by_label[label] / total_by_label[label])
                if total_by_label[label]
                else None,
            }
            for label in labels
        },
        "majority_baseline_accuracy": _round(majority),
    }


def _fit_platt(logits: list[tuple[float, int]]) -> dict[str, Any]:
    """Fit 1-D logistic calibration on validation logits (pure Python)."""
    n = len(logits)
    if n == 0 or len({y for _, y in logits}) < 2:
        return {
            "method": "identity_insufficient_validation",
            "a": 1.0,
            "b": 0.0,
            "validation_samples": n,
            "raw_log_loss": None,
            "calibrated_log_loss": None,
        }

    def loss_of(a: float, b: float) -> float:
        total = 0.0
        for z, y in logits:
            p = _clipped(_sigmoid(a * z + b))
            total += -(y * math.log(p) + (1 - y) * math.log(1.0 - p))
        return total / n

    raw_loss = _round(loss_of(1.0, 0.0))
    a, b = 1.0, 0.0
    lr = 0.05
    l2 = 1e-4
    for _ in range(1000):
        ga = gb = 0.0
        for z, y in logits:
            q = _sigmoid(a * z + b)
            diff = q - y
            ga += diff * z
            gb += diff
        a -= lr * (ga / n + l2 * (a - 1.0))
        b -= lr * (gb / n + l2 * b)
    return {
        "method": "platt_validation",
        "a": _round(a, 10),
        "b": _round(b, 10),
        "validation_samples": n,
        "raw_log_loss": raw_loss,
        "calibrated_log_loss": _round(loss_of(a, b)),
        "iterations": 1000,
        "learning_rate": lr,
    }


def _train_logreg_params(
    train_rows: list[dict[str, Any]],
    labels: list[str],
    positive_index: int,
    *,
    epochs: int,
    lr: float,
    l2: float,
    seed: int,
) -> dict[str, Any]:
    vocab = sorted({f for s in train_rows for f in sample_features(s)})
    vocab_index = {f: i for i, f in enumerate(vocab)}
    train_vecs: list[tuple[dict[int, float], int]] = []
    for sample in train_rows:
        y = 1 if _label_to_index(sample, labels) == positive_index else 0
        train_vecs.append((_vectorize_sample(sample, vocab_index), y))
    n = len(train_vecs)
    rng = random.Random(seed)
    weights = [rng.uniform(-0.01, 0.01) for _ in range(len(vocab))]
    bias = 0.0
    initial_loss = None
    final_loss = None
    for _ in range(int(epochs)):
        grad = [0.0] * len(vocab)
        grad_bias = 0.0
        loss = 0.0
        for vec, y in train_vecs:
            z = bias
            for idx, value in vec.items():
                z += weights[idx] * value
            p = _sigmoid(z)
            cp = _clipped(p)
            loss += -(y * math.log(cp) + (1 - y) * math.log(1.0 - cp))
            diff = p - y
            grad_bias += diff
            for idx, value in vec.items():
                grad[idx] += diff * value
        for idx in range(len(vocab)):
            grad[idx] = grad[idx] / n + l2 * weights[idx]
            weights[idx] -= lr * grad[idx]
        bias -= lr * (grad_bias / n)
        if initial_loss is None:
            initial_loss = _round(loss / n)
        final_loss = _round(loss / n)
    return {
        "vocabulary": vocab,
        "vocab_index": vocab_index,
        "weights": weights,
        "bias": bias,
        "initial_loss": initial_loss,
        "final_loss": final_loss,
        "rows": len(train_rows),
    }


def _raw_logit_from_params(params: dict[str, Any], sample: dict[str, Any]) -> float:
    vec = _vectorize_sample(sample, params["vocab_index"])
    z = float(params["bias"])
    weights = params["weights"]
    for idx, value in vec.items():
        z += weights[idx] * value
    return z


def _calibrated_prob(z: float, calibration: dict[str, Any] | None) -> float:
    a = float((calibration or {}).get("a", 1.0))
    b = float((calibration or {}).get("b", 0.0))
    return _sigmoid(a * z + b)


def _grouped_folds(
    samples: list[dict[str, Any]], n_folds: int, seed: int
) -> list[list[dict[str, Any]]]:
    groups = sorted({str(s.get("group_key") or s.get("sample_key")) for s in samples})
    if not groups:
        return []
    count = max(1, min(int(n_folds), len(groups)))
    shuffled = list(groups)
    random.Random(seed).shuffle(shuffled)
    fold_of = {group: i % count for i, group in enumerate(shuffled)}
    folds: list[list[dict[str, Any]]] = [[] for _ in range(count)]
    for sample in samples:
        group = str(sample.get("group_key") or sample.get("sample_key"))
        folds[fold_of[group]].append(sample)
    return [fold for fold in folds if fold]


def _score_row(
    sample: dict[str, Any], labels: list[str], positive_label: str, prob_pos: float
) -> dict[str, Any]:
    positive_index = labels.index(positive_label)
    negative_label = labels[1 - positive_index]
    pred_index = positive_index if prob_pos >= 0.5 else 1 - positive_index
    prediction = labels[pred_index]
    confidence = max(prob_pos, 1.0 - prob_pos)
    probability_map = {positive_label: _round(prob_pos), negative_label: _round(1.0 - prob_pos)}
    return {
        "sample_key": sample.get("sample_key"),
        "label": sample.get("label"),
        "prediction": prediction,
        "probability_positive": _round(prob_pos),
        "probabilities": {label: probability_map[label] for label in labels},
        "confidence": _round(confidence),
        "correct": prediction == sample.get("label"),
        "group_key": sample.get("group_key"),
    }


def _threshold_curve(
    scored: list[dict[str, Any]],
    thresholds: Iterable[float] | None,
    target_selective_accuracy: float,
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    thresholds_list = [float(t) for t in (thresholds or DEFAULT_THRESHOLDS)]
    curve: list[dict[str, Any]] = []
    for threshold in thresholds_list:
        accepted = [row for row in scored if row["confidence"] >= threshold]
        accepted_n = len(accepted)
        accepted_correct = sum(1 for row in accepted if row["correct"])
        curve.append(
            {
                "confidence_threshold": threshold,
                "accepted": accepted_n,
                "coverage": _round(accepted_n / len(scored)) if scored else 0.0,
                "fallback": len(scored) - accepted_n,
                "fallback_rate": _round(1.0 - accepted_n / len(scored)) if scored else 0.0,
                "selective_accuracy": _round(accepted_correct / accepted_n) if accepted_n else None,
                "selective_error_rate": _round(1.0 - accepted_correct / accepted_n) if accepted_n else None,
            }
        )
    eligible = [
        p
        for p in curve
        if p["selective_accuracy"] is not None and p["selective_accuracy"] >= target_selective_accuracy
    ]
    recommended = max(eligible, key=lambda p: (p["coverage"], p["confidence_threshold"])) if eligible else None
    return curve, recommended


def _train_pilot_decision_model(
    manifest: dict[str, Any],
    samples: list[dict[str, Any]],
    out_dir: str | Path,
    *,
    epochs: int,
    lr: float,
    l2: float,
    seed: int,
    confidence_threshold: float,
) -> dict[str, Any]:
    labels = list(manifest["decision_point_spec"]["labels"])
    positive_label = manifest["decision_point_spec"]["positive_label"]
    positive_index = labels.index(positive_label)
    counts = Counter(s["label"] for s in samples)
    pilot_reasons: list[str] = []
    if len(samples) < PILOT_MIN_LABELED_SAMPLES:
        pilot_reasons.append(
            f"pilot_labeled_samples_below_minimum: {len(samples)} < {PILOT_MIN_LABELED_SAMPLES}"
        )
    for label in labels:
        if counts.get(label, 0) < PILOT_MIN_PER_CLASS:
            pilot_reasons.append(
                f"pilot_class_below_minimum: {label}={counts.get(label, 0)} < {PILOT_MIN_PER_CLASS}"
            )
    if pilot_reasons:
        raise DecisionModelError(
            "PILOT_DATA_INSUFFICIENT",
            "decision dataset is too small even for an explicit pilot model",
            {
                "decision_point": manifest.get("decision_point"),
                "reasons": pilot_reasons,
                "counts": {"labeled_samples": len(samples), "by_label": {l: counts.get(l, 0) for l in labels}},
                "pilot_thresholds": {
                    "min_labeled_samples": PILOT_MIN_LABELED_SAMPLES,
                    "min_per_class": PILOT_MIN_PER_CLASS,
                },
            },
        )

    outer_folds = _grouped_folds(samples, PILOT_CV_FOLDS, seed)
    if len(outer_folds) < 2:
        raise DecisionModelError(
            "PILOT_CV_TOO_FEW_FOLDS",
            "pilot cross-validation needs at least two groups/folds",
            {"folds": len(outer_folds)},
        )
    raw_oof: list[tuple[dict[str, Any], float]] = []
    scored: list[dict[str, Any]] = []
    for fold_idx, test_rows in enumerate(outer_folds):
        test_groups = {str(s.get("group_key") or s.get("sample_key")) for s in test_rows}
        train_rows = [
            s for s in samples if str(s.get("group_key") or s.get("sample_key")) not in test_groups
        ]
        if len(train_rows) < 2 or len({s["label"] for s in train_rows}) < 2:
            continue
        inner_folds = _grouped_folds(train_rows, PILOT_INNER_FOLDS, seed + 100 + fold_idx)
        inner_logits: list[tuple[float, int]] = []
        for inner_idx, inner_test_rows in enumerate(inner_folds):
            inner_groups = {str(s.get("group_key") or s.get("sample_key")) for s in inner_test_rows}
            inner_train = [
                s for s in train_rows if str(s.get("group_key") or s.get("sample_key")) not in inner_groups
            ]
            if len(inner_train) < 2 or len({s["label"] for s in inner_train}) < 2:
                continue
            inner_params = _train_logreg_params(
                inner_train,
                labels,
                positive_index,
                epochs=epochs,
                lr=lr,
                l2=l2,
                seed=seed + 1000 + fold_idx * 10 + inner_idx,
            )
            for sample in inner_test_rows:
                y = 1 if _label_to_index(sample, labels) == positive_index else 0
                inner_logits.append((_raw_logit_from_params(inner_params, sample), y))
        inner_cal = _fit_platt(inner_logits)
        fold_params = _train_logreg_params(
            train_rows,
            labels,
            positive_index,
            epochs=epochs,
            lr=lr,
            l2=l2,
            seed=seed + 2000 + fold_idx,
        )
        for sample in test_rows:
            z = _raw_logit_from_params(fold_params, sample)
            prob = _calibrated_prob(z, inner_cal)
            raw_oof.append((sample, z))
            row = _score_row(sample, labels, positive_label, prob)
            row["fold"] = fold_idx
            scored.append(row)

    if len(scored) != len(samples):
        # Extremely small/degenerate group layouts can drop rows; refuse to
        # report a misleading CV metric over a subset.
        raise DecisionModelError(
            "PILOT_CV_INCOMPLETE",
            "pilot cross-validation did not score every labelled sample",
            {"samples": len(samples), "scored": len(scored)},
        )

    metric_rows = [(str(row["label"]), float(row["probability_positive"])) for row in scored]
    base_metrics = _binary_metrics(labels, positive_label, metric_rows)
    curve, recommended = _threshold_curve(scored, None, DEFAULT_TARGET_SELECTIVE_ACCURACY)

    final_cal = _fit_platt(
        [
            (z, 1 if _label_to_index(sample, labels) == positive_index else 0)
            for sample, z in raw_oof
        ]
    )
    final_params = _train_logreg_params(
        samples,
        labels,
        positive_index,
        epochs=epochs,
        lr=lr,
        l2=l2,
        seed=seed,
    )

    # Final-model inference latency (warm-up excluded).
    _raw_logit_from_params(final_params, samples[0])
    latencies_ms: list[float] = []
    for sample in samples:
        start = time.perf_counter_ns()
        z = _raw_logit_from_params(final_params, sample)
        _calibrated_prob(z, final_cal)
        latencies_ms.append((time.perf_counter_ns() - start) / 1_000_000.0)

    out_path = Path(out_dir)
    out_path.mkdir(parents=True, exist_ok=True)
    model = {
        "schema": DECISION_MODEL_SCHEMA,
        "model_type": "tfidf_word_char_ngram_logistic_regression",
        "model_format": "decision-logreg-json-v1",
        "training_mode": "pilot",
        "pilot": True,
        "production_ready": False,
        "decision_point": manifest["decision_point"],
        "decision_point_spec": manifest["decision_point_spec"],
        "labels": labels,
        "positive_label": positive_label,
        "decision_threshold": 0.5,
        "default_confidence_threshold": confidence_threshold,
        "feature_version": FEATURE_VERSION,
        "vocabulary": final_params["vocabulary"],
        "weights": [_round(w, 10) for w in final_params["weights"]],
        "bias": _round(final_params["bias"], 10),
        "calibration": final_cal,
        "training": {
            "dataset_id": manifest.get("dataset_id"),
            "dataset_manifest_sha256": _sha256_file(Path(out_dir).parent / "dataset" / "manifest.json")
            if (Path(out_dir).parent / "dataset" / "manifest.json").exists()
            else None,
            "seed": seed,
            "hyperparameters": {"epochs": int(epochs), "lr": lr, "l2": l2},
            "rows": len(samples),
            "validation_rows": 0,
            "vocab_size": len(final_params["vocabulary"]),
            "initial_loss": final_params["initial_loss"],
            "final_loss": final_params["final_loss"],
            "nonzero_weights": sum(1 for w in final_params["weights"] if abs(w) > 1e-8),
            "weight_l2_norm": _round(math.sqrt(sum(w * w for w in final_params["weights"]))),
            "pilot_cv_folds": len(outer_folds),
            "pilot_inner_folds": PILOT_INNER_FOLDS,
            "calibration_fit_on": "outer_cv_oof_logits",
        },
        "caveats": [
            "PILOT MODEL: trained on a small historical sample below production readiness thresholds",
            "metrics come from grouped cross-validation OOF predictions, not a production acceptance test",
            "labels only cover historical dogfood/observed spawns; do not use as a replacement gate without enough real samples and drift monitoring",
            "probabilities for the final model use Platt calibration fit on outer OOF logits (in-sample for the full model); re-evaluate after new data arrives",
        ],
    }
    _write_json(out_path / "decision_model.json", model)
    model_sha = _sha256_file(out_path / "decision_model.json")

    report = {
        "schema": DECISION_EVAL_SCHEMA,
        "evaluation_mode": "grouped_cv_oof",
        "pilot": True,
        "production_ready": False,
        "decision_point": manifest["decision_point"],
        "labels": labels,
        "positive_label": positive_label,
        "dataset_id": manifest.get("dataset_id"),
        "model_sha256": model_sha,
        "split": "pilot_oof_cv",
        "sample_counts": {
            "total": len(scored),
            "by_label": {label: counts.get(label, 0) for label in labels},
        },
        "cv": {
            "grouped": True,
            "outer_folds": len(outer_folds),
            "inner_folds": PILOT_INNER_FOLDS,
            "groups": len({str(s.get("group_key") or s.get("sample_key")) for s in samples}),
            "oof_samples": len(scored),
            "leakage": 0,
            "calibration": "nested inner-fold Platt per outer fold; final model calibration fit on outer OOF logits",
            "pilot_thresholds": {
                "min_labeled_samples": PILOT_MIN_LABELED_SAMPLES,
                "min_per_class": PILOT_MIN_PER_CLASS,
            },
            "production_readiness_reasons": (manifest.get("readiness") or {}).get("reasons", []),
        },
        "metrics": base_metrics,
        "latency_ms": {
            **_latency_stats(latencies_ms),
            "measured": "per-sample CPU inference with the final model (feature extraction + probability calibration), warm-up excluded",
        },
        "model_size_bytes": (out_path / "decision_model.json").stat().st_size,
        "threshold_curve": curve,
        "selection": {
            "target_selective_accuracy": DEFAULT_TARGET_SELECTIVE_ACCURACY,
            "recommended": recommended,
            "note": "pilot OOF decisions; rows below confidence threshold require fallback",
        },
        "baselines": {
            "majority_class_accuracy": base_metrics.get("majority_baseline_accuracy"),
            "always_positive_accuracy": _round(counts.get(positive_label, 0) / len(samples)),
            "always_negative_accuracy": _round(
                sum(1 for s in samples if s["label"] != positive_label) / len(samples)
            ),
        },
    }
    _write_json(out_path / "pilot_cv_report.json", report)
    _write_jsonl(out_path / "pilot_oof_predictions.jsonl", scored)

    training_report = {
        "schema": "bench-observation-decision-model-training-report.v1",
        "decision_point": manifest["decision_point"],
        "dataset_id": manifest.get("dataset_id"),
        "training_mode": "pilot",
        "pilot": True,
        "production_ready": False,
        "model_sha256": model_sha,
        "model_size_bytes": (out_path / "decision_model.json").stat().st_size,
        "rows": {"train": len(samples), "validation": 0, "oof_cv": len(scored)},
        "labels": labels,
        "positive_label": positive_label,
        "hyperparameters": model["training"]["hyperparameters"],
        "seed": seed,
        "initial_loss": final_params["initial_loss"],
        "final_loss": final_params["final_loss"],
        "vocab_size": len(final_params["vocabulary"]),
        "nonzero_weights": model["training"]["nonzero_weights"],
        "calibration": final_cal,
        "trained_on_cpu": True,
        "pretrained_weights": False,
        "pilot_cv_report_path": str(out_path / "pilot_cv_report.json"),
        "pilot_cv_metrics": base_metrics,
    }
    _write_json(out_path / "training_report.json", training_report)

    card = f"""# Decision Model Card — {manifest['decision_point']} (PILOT)

> **PILOT MODEL — not production-ready.** Trained on {len(samples)} labelled samples
> (failed={counts.get('failed', 0)}, passed={counts.get('passed', 0)}), below the production
> readiness gate. Use only for shadow/diagnostic evaluation; keep the original verifier /
> LLM / human path as the source of truth.

## Decision

{manifest['decision_point_spec']['question']}

- candidates: `{', '.join(labels)}`
- positive label: `{positive_label}`
- decision point: `{manifest['decision_point']}`
- dataset: `{manifest.get('dataset_id')}`

## Training and cross-validation

- rows: {len(samples)} (all used by final model); grouped {len(outer_folds)}-fold OOF CV
- vocabulary: {len(final_params['vocabulary'])} features (`{FEATURE_VERSION}`)
- hyperparameters: epochs={epochs}, lr={lr}, l2={l2}, seed={seed}
- train loss: {final_params['initial_loss']} -> {final_params['final_loss']}
- final calibration: {final_cal.get('method')} (a={final_cal.get('a')}, b={final_cal.get('b')})
- OOF accuracy: {base_metrics.get('accuracy')} (majority baseline: {base_metrics.get('majority_baseline_accuracy')})
- OOF Brier: {base_metrics.get('brier_score')}; ECE: {base_metrics.get('ece_confidence')}

## Limits

Small historical sample; labels are observed dogfood spawn outcomes, not a guarantee of future
ground truth. Production readiness still requires >= {manifest['decision_point_spec'].get('min_labeled_samples', MIN_LABELED_SAMPLES)} labelled samples,
>= {MIN_PER_CLASS} per class, fresh time-separated evaluation, and drift monitoring.
"""
    (out_path / "model_card.md").write_text(card, encoding="utf-8")
    return {
        "decision_point": manifest["decision_point"],
        "dataset_id": manifest.get("dataset_id"),
        "training_mode": "pilot",
        "pilot": True,
        "production_ready": False,
        "model_path": str(out_path / "decision_model.json"),
        "model_sha256": model_sha,
        "training_report_path": str(out_path / "training_report.json"),
        "pilot_cv_report_path": str(out_path / "pilot_cv_report.json"),
        "pilot_cv_report": report,
        "training": training_report,
    }


def _cap_validation_for_calibration(
    val_rows: list[dict[str, Any]], max_per_group: int = MAX_CALIBRATION_ROWS_PER_GROUP
) -> list[dict[str, Any]]:
    """Prevent a single high-frequency task from dominating Platt calibration.

    Validation rows are grouped by decision group (task); each group contributes
    at most ``max_per_group`` evenly-spaced rows to calibration.  Model fitting
    still uses the full training split; calibration only uses this bounded
    validation subset so repeated identical recurring runs cannot drown out the
    rest of the validation distribution.
    """
    by_group: dict[str, list[dict[str, Any]]] = {}
    for row in val_rows:
        by_group.setdefault(str(row.get("group_key") or row.get("sample_key")), []).append(row)
    capped: list[dict[str, Any]] = []
    for group_rows in by_group.values():
        if len(group_rows) <= max_per_group:
            capped.extend(group_rows)
            continue
        n = len(group_rows)
        idxs = sorted({round(i * (n - 1) / (max_per_group - 1)) for i in range(max_per_group)})
        capped.extend(group_rows[i] for i in idxs)
    capped.sort(key=lambda r: str(r.get("sample_key") or ""))
    return capped


def train_decision_model(

    dataset_dir: str | Path,
    out_dir: str | Path,
    *,
    epochs: int = 600,
    lr: float = 0.8,
    l2: float = 0.001,
    seed: int = 42,
    confidence_threshold: float = DEFAULT_CONFIDENCE_THRESHOLD,
    pilot: bool = False,
) -> dict[str, Any]:
    """Train a pure-CPU binary decision model from a ready decision dataset.

    With ``pilot=True`` an explicitly-labelled small-sample pilot model may be
    trained using grouped cross-validation even when production thresholds are
    not met; it is never marked production-ready.
    """
    manifest, samples = _load_dataset(dataset_dir)
    if pilot:
        return _train_pilot_decision_model(
            manifest,
            samples,
            out_dir,
            epochs=epochs,
            lr=lr,
            l2=l2,
            seed=seed,
            confidence_threshold=confidence_threshold,
        )
    if not (manifest.get("readiness") or {}).get("ready"):
        raise DecisionModelError(
            "DATASET_NOT_READY",
            "decision dataset is not ready for training",
            {
                "decision_point": manifest.get("decision_point"),
                "reasons": (manifest.get("readiness") or {}).get("reasons", []),
            },
        )
    labels = list(manifest["decision_point_spec"]["labels"])
    positive_label = manifest["decision_point_spec"]["positive_label"]
    positive_index = labels.index(positive_label)
    train_rows = [s for s in samples if s.get("split") == "train"]
    val_rows = [s for s in samples if s.get("split") == "validation"]
    if len(train_rows) < 2:
        raise DecisionModelError("TRAIN_SPLIT_TOO_SMALL", "need at least 2 training samples", {"rows": len(train_rows)})
    train_labels = {s["label"] for s in train_rows}
    if len(train_labels) < 2:
        raise DecisionModelError("TRAIN_LABELS_SINGLE_CLASS", "training split must include all labels", {"labels": sorted(train_labels)})

    vocab = sorted({f for s in train_rows for f in sample_features(s)})
    vocab_index = {f: i for i, f in enumerate(vocab)}
    train_vecs: list[tuple[dict[int, float], int]] = []
    for sample in train_rows:
        y = 1 if _label_to_index(sample, labels) == positive_index else 0
        train_vecs.append((_vectorize_sample(sample, vocab_index), y))
    n = len(train_vecs)

    rng = random.Random(seed)
    weights = [rng.uniform(-0.01, 0.01) for _ in range(len(vocab))]
    bias = 0.0
    initial_loss = None
    final_loss = None
    for epoch in range(int(epochs)):
        grad = [0.0] * len(vocab)
        grad_bias = 0.0
        loss = 0.0
        for vec, y in train_vecs:
            z = bias
            for idx, value in vec.items():
                z += weights[idx] * value
            p = _sigmoid(z)
            cp = _clipped(p)
            loss += -(y * math.log(cp) + (1 - y) * math.log(1.0 - cp))
            diff = p - y
            grad_bias += diff
            for idx, value in vec.items():
                grad[idx] += diff * value
        for idx in range(len(vocab)):
            grad[idx] = grad[idx] / n + l2 * weights[idx]
            weights[idx] -= lr * grad[idx]
        bias -= lr * (grad_bias / n)
        if epoch == 0:
            initial_loss = _round(loss / n)
        final_loss = _round(loss / n)

    calibration_rows = _cap_validation_for_calibration(val_rows)
    val_logits: list[tuple[float, int]] = []
    for sample in calibration_rows:
        vec = _vectorize_sample(sample, vocab_index)
        z = bias + sum(weights[i] * v for i, v in vec.items())
        y = 1 if _label_to_index(sample, labels) == positive_index else 0
        val_logits.append((z, y))
    calibration = _fit_platt(val_logits)

    out_path = Path(out_dir)
    out_path.mkdir(parents=True, exist_ok=True)
    model = {
        "schema": DECISION_MODEL_SCHEMA,
        "model_type": "tfidf_word_char_ngram_logistic_regression",
        "model_format": "decision-logreg-json-v1",
        "decision_point": manifest["decision_point"],
        "decision_point_spec": manifest["decision_point_spec"],
        "labels": labels,
        "positive_label": positive_label,
        "decision_threshold": 0.5,
        "default_confidence_threshold": confidence_threshold,
        "feature_version": FEATURE_VERSION,
        "vocabulary": vocab,
        "weights": [_round(w, 10) for w in weights],
        "bias": _round(bias, 10),
        "calibration": calibration,
        "training": {
            "dataset_id": manifest.get("dataset_id"),
            "dataset_manifest_sha256": _sha256_file(Path(dataset_dir) / "manifest.json"),
            "seed": seed,
            "hyperparameters": {"epochs": int(epochs), "lr": lr, "l2": l2},
            "rows": len(train_rows),
            "validation_rows": len(val_rows),
            "calibration_rows": len(calibration_rows),
            "calibration_rows_per_group_cap": MAX_CALIBRATION_ROWS_PER_GROUP,
            "vocab_size": len(vocab),
            "initial_loss": initial_loss,
            "final_loss": final_loss,
            "nonzero_weights": sum(1 for w in weights if abs(w) > 1e-8),
            "weight_l2_norm": _round(math.sqrt(sum(w * w for w in weights))),
        },
        "caveats": [
            "pure-CPU baseline trained from observed decision records; no pretrained weights",
            "labels are observed historical decisions, not a guarantee of future ground truth",
            "probabilities are Platt-calibrated on the validation split; monitor drift before replacement",
        ],
    }
    _write_json(out_path / "decision_model.json", model)

    model_sha = _sha256_file(out_path / "decision_model.json")
    training_report = {
        "schema": "bench-observation-decision-model-training-report.v1",
        "decision_point": manifest["decision_point"],
        "dataset_id": manifest.get("dataset_id"),
        "model_sha256": model_sha,
        "model_size_bytes": (out_path / "decision_model.json").stat().st_size,
        "rows": {"train": len(train_rows), "validation": len(val_rows)},
        "labels": labels,
        "positive_label": positive_label,
        "hyperparameters": model["training"]["hyperparameters"],
        "seed": seed,
        "initial_loss": initial_loss,
        "final_loss": final_loss,
        "vocab_size": len(vocab),
        "nonzero_weights": model["training"]["nonzero_weights"],
        "calibration": calibration,
        "trained_on_cpu": True,
        "pretrained_weights": False,
    }
    _write_json(out_path / "training_report.json", training_report)
    card = f"""# Decision Model Card — {manifest['decision_point']}

## Decision

{manifest['decision_point_spec']['question']}

- candidates: `{', '.join(labels)}`
- positive label: `{positive_label}`
- decision point: `{manifest['decision_point']}`
- dataset: `{manifest.get('dataset_id')}`

## Training

- rows: train={len(train_rows)}, validation={len(val_rows)}
- vocabulary: {len(vocab)} features (`{FEATURE_VERSION}`)
- hyperparameters: epochs={epochs}, lr={lr}, l2={l2}, seed={seed}
- train loss: {initial_loss} -> {final_loss}
- calibration: {calibration.get('method')} (a={calibration.get('a')}, b={calibration.get('b')})

## Measured evaluation

Held-out test metrics, calibration, coverage and latency are recorded by
`evaluate-decision-model` in `decision_eval_report.json` (not in this card).

## Intended use and limits

The model is a cheap first-pass judge on a closed-set decision point. It must be
used with a confidence threshold: below the threshold the caller must fall back
to the full verifier / LLM / human path. It does not replace running deterministic
checks whose outputs are the inputs to the decision, and it must be re-evaluated
when the decision distribution or reason vocabulary drifts.
"""
    (out_path / "model_card.md").write_text(card, encoding="utf-8")
    return {
        "decision_point": manifest["decision_point"],
        "dataset_id": manifest.get("dataset_id"),
        "model_path": str(out_path / "decision_model.json"),
        "model_sha256": model_sha,
        "training_report_path": str(out_path / "training_report.json"),
        "training": training_report,
    }


# ---------------------------------------------------------------------------
# Evaluation and inference
# ---------------------------------------------------------------------------


def _load_model(model_dir: str | Path) -> tuple[dict[str, Any], Path]:
    path = Path(model_dir) / "decision_model.json"
    if not path.exists():
        raise DecisionModelError("MODEL_NOT_FOUND", f"decision model not found: {path}")
    model = json.loads(path.read_text(encoding="utf-8"))
    if model.get("schema") != DECISION_MODEL_SCHEMA:
        raise DecisionModelError(
            "MODEL_SCHEMA_INVALID",
            f"unexpected model schema: {model.get('schema')!r}",
            {"path": str(path)},
        )
    return model, path


def _predict_from_model(model: dict[str, Any], input_obj: dict[str, Any]) -> tuple[float, float, float]:
    vocab = model.get("vocabulary") or []
    vocab_index = {f: i for i, f in enumerate(vocab)}
    weights = [float(x) for x in (model.get("weights") or [])]
    bias = float(model.get("bias", 0.0))
    sample = {"input": input_obj}
    vec = _vectorize_sample(sample, vocab_index)
    z = bias
    for idx, value in vec.items():
        z += weights[idx] * value
    a = float((model.get("calibration") or {}).get("a", 1.0))
    b = float((model.get("calibration") or {}).get("b", 0.0))
    prob_pos = _sigmoid(a * z + b)
    return z, prob_pos, max(prob_pos, 1.0 - prob_pos)


def _latency_stats(values_ms: list[float]) -> dict[str, Any]:
    if not values_ms:
        return {"samples": 0, "mean_ms": None, "p50_ms": None, "p95_ms": None, "max_ms": None}
    ordered = sorted(values_ms)
    n = len(ordered)
    idx50 = min(n - 1, max(0, math.ceil(0.50 * n) - 1))
    idx95 = min(n - 1, max(0, math.ceil(0.95 * n) - 1))
    return {
        "samples": n,
        "mean_ms": _round(sum(ordered) / n),
        "p50_ms": _round(ordered[idx50]),
        "p95_ms": _round(ordered[idx95]),
        "max_ms": _round(ordered[-1]),
    }


def evaluate_decision_model(
    dataset_dir: str | Path,
    model_dir: str | Path,
    out_dir: str | Path,
    *,
    thresholds: Iterable[float] | None = None,
    target_selective_accuracy: float = DEFAULT_TARGET_SELECTIVE_ACCURACY,
) -> dict[str, Any]:
    """Evaluate a trained model on the frozen test split of a decision dataset."""
    manifest, samples = _load_dataset(dataset_dir)
    model, model_path = _load_model(model_dir)
    if model.get("decision_point") != manifest.get("decision_point"):
        raise DecisionModelError(
            "MODEL_DATASET_POINT_MISMATCH",
            "model decision_point does not match dataset decision_point",
            {"model": model.get("decision_point"), "dataset": manifest.get("decision_point")},
        )
    labels = list(model.get("labels") or manifest["decision_point_spec"]["labels"])
    positive_label = model.get("positive_label") or manifest["decision_point_spec"]["positive_label"]
    test_rows = [s for s in samples if s.get("split") == "test"]
    if not test_rows:
        raise DecisionModelError("TEST_SPLIT_EMPTY", "dataset has no test split samples")

    # Warm up once so reported per-sample latency does not include one-off setup.
    if test_rows:
        _predict_from_model(model, test_rows[0].get("input") or {})

    scored: list[dict[str, Any]] = []
    latencies_ms: list[float] = []
    metric_rows: list[tuple[str, float]] = []
    for sample in test_rows:
        inp = sample.get("input") or {}
        start = time.perf_counter_ns()
        _z, prob_pos, confidence = _predict_from_model(model, inp)
        elapsed_ms = (time.perf_counter_ns() - start) / 1_000_000.0
        latencies_ms.append(elapsed_ms)
        positive_index = labels.index(positive_label)
        negative_label = labels[1 - positive_index]
        pred_index = positive_index if prob_pos >= 0.5 else 1 - positive_index
        prediction = labels[pred_index]
        probability_map = {positive_label: _round(prob_pos), negative_label: _round(1.0 - prob_pos)}
        scored.append(
            {
                "sample_key": sample.get("sample_key"),
                "label": sample.get("label"),
                "prediction": prediction,
                "probability_positive": _round(prob_pos),
                "probabilities": {label: probability_map[label] for label in labels},
                "confidence": _round(confidence),
                "correct": prediction == sample.get("label"),
                "latency_ms": _round(elapsed_ms),
                "group_key": sample.get("group_key"),
            }
        )
        metric_rows.append((str(sample.get("label")), prob_pos))

    base_metrics = _binary_metrics(labels, positive_label, metric_rows)
    thresholds_list = [float(t) for t in (thresholds or DEFAULT_THRESHOLDS)]
    curve: list[dict[str, Any]] = []
    for threshold in thresholds_list:
        accepted = [row for row in scored if row["confidence"] >= threshold]
        accepted_n = len(accepted)
        accepted_correct = sum(1 for row in accepted if row["correct"])
        curve.append(
            {
                "confidence_threshold": threshold,
                "accepted": accepted_n,
                "coverage": _round(accepted_n / len(scored)),
                "fallback": len(scored) - accepted_n,
                "fallback_rate": _round(1.0 - accepted_n / len(scored)),
                "selective_accuracy": _round(accepted_correct / accepted_n) if accepted_n else None,
                "selective_error_rate": _round(1.0 - accepted_correct / accepted_n) if accepted_n else None,
            }
        )
    eligible = [p for p in curve if p["selective_accuracy"] is not None and p["selective_accuracy"] >= target_selective_accuracy]
    recommended = max(eligible, key=lambda p: (p["coverage"], p["confidence_threshold"])) if eligible else None

    report = {
        "schema": DECISION_EVAL_SCHEMA,
        "decision_point": manifest["decision_point"],
        "labels": labels,
        "positive_label": positive_label,
        "dataset_id": manifest.get("dataset_id"),
        "model_sha256": _sha256_file(model_path),
        "split": "test",
        "sample_counts": {
            "total": len(scored),
            "by_label": dict(Counter(row["label"] for row in scored)),
        },
        "metrics": base_metrics,
        "latency_ms": {
            **_latency_stats(latencies_ms),
            "measured": "per-sample CPU inference in Python, including feature extraction and probability calibration; warm-up excluded",
        },
        "model_size_bytes": model_path.stat().st_size,
        "threshold_curve": curve,
        "selection": {
            "target_selective_accuracy": target_selective_accuracy,
            "recommended": recommended,
            "note": "accepted decisions use the argmax label; rows below confidence threshold require fallback",
        },
        "baselines": {
            "majority_class_accuracy": base_metrics.get("majority_baseline_accuracy"),
            "always_positive_accuracy": _round(
                sum(1 for row, _ in metric_rows if row == positive_label) / len(metric_rows)
            ),
            "always_negative_accuracy": _round(
                sum(1 for row, _ in metric_rows if row != positive_label) / len(metric_rows)
            ),
        },
    }
    out_path = Path(out_dir)
    out_path.mkdir(parents=True, exist_ok=True)
    _write_json(out_path / "decision_eval_report.json", report)
    _write_jsonl(out_path / "predictions.jsonl", scored)
    return report


def predict_decision(model_dir: str | Path, input_obj: dict[str, Any]) -> dict[str, Any]:
    """Single-example inference returning calibrated probabilities and fallback flag."""
    model, model_path = _load_model(model_dir)
    inp = input_obj.get("input") if isinstance(input_obj, dict) and isinstance(input_obj.get("input"), dict) else input_obj
    if not isinstance(inp, dict):
        raise DecisionModelError("INPUT_INVALID", "input must be an object with text/features")
    if "text" not in inp and "features" not in inp:
        raise DecisionModelError("INPUT_INVALID", "input must contain at least one of text or features")
    labels = list(model["labels"])
    positive_label = model["positive_label"]
    start = time.perf_counter_ns()
    _z, prob_pos, confidence = _predict_from_model(model, inp)
    elapsed_ms = (time.perf_counter_ns() - start) / 1_000_000.0
    decision_threshold = float(model.get("decision_threshold", 0.5))
    confidence_threshold = float(model.get("default_confidence_threshold", DEFAULT_CONFIDENCE_THRESHOLD))
    positive_index = labels.index(positive_label)
    pred_index = positive_index if prob_pos >= decision_threshold else 1 - positive_index
    negative_label = labels[1 - positive_index]
    return {
        "schema": "bench-observation-decision-result.v1",
        "decision_point": model.get("decision_point"),
        "input_schema": DECISION_INPUT_SCHEMA,
        "labels": labels,
        "positive_label": positive_label,
        "label": labels[pred_index],
        "probability": {
            negative_label: _round(1.0 - prob_pos),
            positive_label: _round(prob_pos),
        },
        "positive_probability": _round(prob_pos),
        "confidence": _round(confidence),
        "decision_threshold": decision_threshold,
        "confidence_threshold": confidence_threshold,
        "accepted": confidence >= confidence_threshold,
        "fallback_required": confidence < confidence_threshold,
        "latency_ms": _round(elapsed_ms),
        "model_sha256": _sha256_file(model_path),
        "training_mode": model.get("training_mode", "standard"),
        "pilot": bool(model.get("pilot", False)),
        "production_ready": bool(model.get("production_ready", True)),
    }


def run_decision_pipeline(
    export_dir: str | Path,
    point_id: str,
    out_dir: str | Path,
    *,
    split_seed: str = DEFAULT_SPLIT_SEED,
    epochs: int = 600,
    lr: float = 0.8,
    l2: float = 0.001,
    seed: int = 42,
    target_selective_accuracy: float = DEFAULT_TARGET_SELECTIVE_ACCURACY,
    pilot: bool = False,
) -> dict[str, Any]:
    """Build -> train -> evaluate one decision point; refuses unready datasets
    unless ``pilot=True`` (explicit small-sample pilot with grouped CV)."""
    out_path = Path(out_dir)
    dataset_dir = out_path / "dataset"
    model_dir = out_path / "model"
    eval_dir = out_path / "eval"
    manifest = build_decision_dataset(export_dir, point_id, dataset_dir, split_seed=split_seed)
    if not manifest["readiness"]["ready"] and not pilot:
        raise DecisionModelError(
            "DATASET_NOT_READY",
            "decision point does not yet have enough real labelled data for training",
            {
                "decision_point": point_id,
                "reasons": manifest["readiness"]["reasons"],
                "counts": manifest["readiness"]["counts"],
                "dataset_dir": str(dataset_dir),
            },
        )
    if pilot:
        train_result = train_decision_model(
            dataset_dir,
            model_dir,
            epochs=epochs,
            lr=lr,
            l2=l2,
            seed=seed,
            pilot=True,
        )
        report = json.loads(Path(train_result["pilot_cv_report_path"]).read_text(encoding="utf-8"))
        eval_dir.mkdir(parents=True, exist_ok=True)
        eval_report_path = eval_dir / "decision_eval_report.json"
        _write_json(eval_report_path, report)
        oof_src = model_dir / "pilot_oof_predictions.jsonl"
        if oof_src.exists():
            (eval_dir / "predictions.jsonl").write_bytes(oof_src.read_bytes())
        summary = {
            "schema": "bench-observation-decision-pipeline.v1",
            "status": "completed_pilot",
            "pilot": True,
            "production_ready": False,
            "decision_point": point_id,
            "dataset_id": manifest.get("dataset_id"),
            "dataset_manifest": str(dataset_dir / "manifest.json"),
            "dataset_readiness": manifest.get("readiness"),
            "model_path": train_result["model_path"],
            "model_sha256": train_result["model_sha256"],
            "training_report_path": train_result["training_report_path"],
            "eval_report": str(eval_report_path),
            "evaluation_mode": report.get("evaluation_mode"),
            "eval_report_summary": {
                "metrics": report.get("metrics"),
                "latency_ms": report.get("latency_ms"),
                "selection": report.get("selection"),
                "baselines": report.get("baselines"),
                "cv": report.get("cv"),
            },
        }
        _write_json(out_path / "pipeline_summary.json", summary)
        return summary

    train_result = train_decision_model(
        dataset_dir,
        model_dir,
        epochs=epochs,
        lr=lr,
        l2=l2,
        seed=seed,
    )
    report = evaluate_decision_model(
        dataset_dir,
        model_dir,
        eval_dir,
        target_selective_accuracy=target_selective_accuracy,
    )
    summary = {
        "schema": "bench-observation-decision-pipeline.v1",
        "status": "completed",
        "pilot": False,
        "production_ready": True,
        "decision_point": point_id,
        "dataset_id": manifest.get("dataset_id"),
        "dataset_manifest": str(dataset_dir / "manifest.json"),
        "model_path": train_result["model_path"],
        "model_sha256": train_result["model_sha256"],
        "training_report_path": train_result["training_report_path"],
        "eval_report": str(eval_dir / "decision_eval_report.json"),
        "eval_report_summary": {
            "metrics": report.get("metrics"),
            "latency_ms": report.get("latency_ms"),
            "selection": report.get("selection"),
            "baselines": report.get("baselines"),
        },
    }
    _write_json(out_path / "pipeline_summary.json", summary)
    return summary