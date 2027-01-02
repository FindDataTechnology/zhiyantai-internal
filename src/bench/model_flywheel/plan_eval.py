"""Offline evaluation metrics for task-plan decision examples.

Metrics implemented:
- candidate recall@K (logged candidate order, or model-ranked when --model is given)
- calibration: Brier score / ECE / accuracy of the model's probability assigned to
  the *logged* plan outcome
- coverage vs accepted accuracy at thresholds (model P(pass | logged plan) >= t)
- failure recall (true fail examples with P(pass) < threshold)
- cost / latency percentiles from outcome ``measurements`` when present

Honest caveat: an outcome is observed only for the plan that actually ran.
Metrics on the logged plan measure decision quality / calibration; they are not
counterfactual success rates for alternative plans the selector might pick.
"""

from __future__ import annotations

import json
import math
import statistics
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.bench.model_flywheel.plan_shadow import FEATURE_DIM, _score, _vectorize

EVAL_SCHEMA = "facet.task_plan_eval/1"
DEFAULT_THRESHOLDS = (0.5, 0.6, 0.7, 0.8, 0.9)
DEFAULT_ECE_BINS = 10


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        obj = json.loads(line)
        if isinstance(obj, dict):
            rows.append(obj)
    return rows


def _percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (len(ordered) - 1) * pct
    lo = int(math.floor(rank))
    hi = int(math.ceil(rank))
    if lo == hi:
        return ordered[lo]
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (rank - lo)


def _measurement_stats(examples: list[dict[str, Any]]) -> dict[str, Any]:
    fields = ("latency_ms", "cost", "tokens", "tool_calls")
    out: dict[str, Any] = {}
    for field in fields:
        values = []
        for ex in examples:
            m = ex.get("measurements")
            if isinstance(m, dict) and isinstance(m.get(field), (int, float)):
                values.append(float(m[field]))
        if values:
            out[field] = {
                "count": len(values),
                "mean": round(statistics.fmean(values), 6),
                "p50": round(_percentile(values, 0.5), 6),
                "p95": round(_percentile(values, 0.95), 6),
            }
        else:
            out[field] = {"count": 0, "mean": None, "p50": None, "p95": None}
    return out


def _candidate_score(model: dict[str, Any] | None, example: dict[str, Any], candidate: dict[str, Any]) -> float | None:
    if not model:
        return None
    weights = model.get("weights")
    bias = model.get("bias")
    if not isinstance(weights, list) or len(weights) != FEATURE_DIM or not isinstance(bias, (int, float)):
        raise ValueError("model weights/bias do not match plan_shadow feature dimension")
    return _score(weights, float(bias), _vectorize(example, candidate))


def compute_eval(
    examples: list[dict[str, Any]],
    *,
    model: dict[str, Any] | None = None,
    k: int = 3,
    thresholds: tuple[float, ...] = DEFAULT_THRESHOLDS,
    ece_bins: int = DEFAULT_ECE_BINS,
) -> dict[str, Any]:
    """Compute the offline report from ``task_plan_example/1`` rows."""
    labeled = [e for e in examples if e.get("label") in ("pass", "fail")]
    labeled_pass = [e for e in labeled if e.get("label") == "pass"]
    policy_counts = Counter(e.get("label") or "unknown" for e in examples)

    # --- recall@K -----------------------------------------------------------
    recall_hits = 0
    recall_total = 0
    for ex in labeled_pass:
        selected_id = (ex.get("plan") or {}).get("plan_id")
        candidates = [c for c in (ex.get("candidates") or []) if isinstance(c, dict)]
        if model:
            scored = [(c.get("plan_id"), _candidate_score(model, ex, c) or 0.0) for c in candidates]
            scored.sort(key=lambda item: (-item[1], str(item[0])))
            ranked_ids = [pid for pid, _ in scored]
        else:
            ranked_ids = [c.get("plan_id") for c in candidates]
        recall_total += 1
        if selected_id in ranked_ids[: max(1, k)]:
            recall_hits += 1

    # --- calibration on logged plan ----------------------------------------
    probs: list[float] = []
    ys: list[int] = []
    for ex in labeled:
        if not model:
            continue
        selected_id = (ex.get("plan") or {}).get("plan_id")
        selected = next((c for c in (ex.get("candidates") or []) if c.get("plan_id") == selected_id), None)
        if selected is None:
            continue
        p = _candidate_score(model, ex, selected)
        if p is None:
            continue
        probs.append(float(p))
        ys.append(1 if ex.get("label") == "pass" else 0)

    accuracy = brier = ece = None
    if ys:
        accuracy = sum(1 for p, y in zip(probs, ys) if (1 if p >= 0.5 else 0) == y) / len(ys)
        brier = sum((p - y) ** 2 for p, y in zip(probs, ys)) / len(ys)
        ece = 0.0
        n = len(ys)
        for b in range(ece_bins):
            lo = b / ece_bins
            hi = (b + 1) / ece_bins
            idx = [i for i, p in enumerate(probs) if (p >= lo and (p < hi or (b == ece_bins - 1 and p <= hi)))]
            if not idx:
                continue
            avg_p = sum(probs[i] for i in idx) / len(idx)
            avg_y = sum(ys[i] for i in idx) / len(idx)
            ece += (len(idx) / n) * abs(avg_p - avg_y)

    # --- coverage / accepted accuracy -------------------------------------
    acceptance = []
    for t in thresholds:
        covered = [(p, y) for p, y in zip(probs, ys) if p >= t]
        if not covered:
            acceptance.append({"threshold": t, "coverage": 0.0, "accepted_count": 0, "accepted_accuracy": None})
            continue
        acc = sum(1 for _, y in covered if y == 1) / len(covered)
        acceptance.append({
            "threshold": t,
            "coverage": len(covered) / len(ys),
            "accepted_count": len(covered),
            "accepted_accuracy": acc,
        })

    # --- failure recall ----------------------------------------------------
    fail_recall = None
    if ys:
        true_fail = [i for i, y in enumerate(ys) if y == 0]
        if true_fail:
            detected = sum(1 for i in true_fail if probs[i] < 0.5)
            fail_recall = detected / len(true_fail)

    return {
        "schema": EVAL_SCHEMA,
        "generated_at": _now_iso(),
        "examples_total": len(examples),
        "labeled_total": len(labeled),
        "label_counts": dict(sorted(policy_counts.items())),
        "method": {
            "recall_at_k": "fraction of pass-labeled examples whose logged plan is in top-K (model-ranked when model supplied, else logged candidate order)",
            "calibration": "model probability assigned to the logged plan vs logged pass/fail outcome",
            "acceptance": "model P(pass | logged plan) >= threshold; accepted_accuracy uses logged outcome only",
            "caveat": "outcomes are observed only for the logged plan; not a counterfactual success estimate for other candidates",
        },
        "candidate_recall_at_k": {"k": k, "value": (recall_hits / recall_total) if recall_total else None, "n": recall_total},
        "selection_accuracy": accuracy,
        "calibration": {"brier": brier, "ece": ece, "bins": ece_bins, "n": len(ys)},
        "coverage_acceptance": acceptance,
        "failure_recall": fail_recall,
        "measurements": _measurement_stats(examples),
        "model_id": model.get("model_id") if model else None,
    }


def evaluate_plan_dataset(
    dataset_dir: str | Path,
    *,
    model_path: str | Path | None = None,
    k: int = 3,
    thresholds: tuple[float, ...] = DEFAULT_THRESHOLDS,
) -> dict[str, Any]:
    examples_path = Path(dataset_dir) / "plan_examples.jsonl"
    if not examples_path.exists():
        raise FileNotFoundError(f"plan_examples.jsonl not found under {dataset_dir}")
    examples = _read_jsonl(examples_path)
    model = None
    if model_path:
        model = json.loads(Path(model_path).read_text(encoding="utf-8"))
    return compute_eval(examples, model=model, k=k, thresholds=thresholds)


def render_eval_markdown(report: dict[str, Any]) -> str:
    lines = ["# Task-Plan Evaluation Report", ""]
    lines.append(f"- schema: `{report.get('schema')}`")
    lines.append(f"- generated_at: `{report.get('generated_at')}`")
    lines.append(f"- model_id: `{report.get('model_id') or 'logged-order-only'}`")
    lines.append(f"- examples: **{report.get('examples_total', 0)}** (labeled **{report.get('labeled_total', 0)}**)")
    lines.append("")
    recall = report.get("candidate_recall_at_k") or {}
    cal = report.get("calibration") or {}
    lines.append("## Metrics")
    lines.append("")
    lines.append(f"- candidate recall@{recall.get('k')}: **{recall.get('value')}** (n={recall.get('n')})")
    lines.append(f"- selection accuracy @0.5: **{report.get('selection_accuracy')}**")
    lines.append(f"- calibration Brier: **{cal.get('brier')}**, ECE: **{cal.get('ece')}** (n={cal.get('n')})")
    lines.append(f"- failure recall: **{report.get('failure_recall')}**")
    lines.append("")
    lines.append("### Coverage — accepted accuracy")
    lines.append("")
    lines.append("| threshold | coverage | accepted | accepted accuracy |")
    lines.append("|---:|---:|---:|---:|")
    for row in report.get("coverage_acceptance") or []:
        lines.append(f"| {row.get('threshold')} | {row.get('coverage')} | {row.get('accepted_count')} | {row.get('accepted_accuracy')} |")
    lines.append("")
    lines.append("### Cost / latency")
    lines.append("")
    lines.append("| field | count | mean | p50 | p95 |")
    lines.append("|---|---:|---:|---:|---:|")
    for field, row in (report.get("measurements") or {}).items():
        lines.append(f"| {field} | {row.get('count')} | {row.get('mean')} | {row.get('p50')} | {row.get('p95')} |")
    lines.append("")
    lines.append(f"> {report.get('method', {}).get('caveat', '')}")
    lines.append("")
    return "\n".join(lines) + "\n"
