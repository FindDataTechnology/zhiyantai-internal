"""CPU baseline selector (shadow-only) for ``task_plan_example/1`` datasets.

The model is a tiny pure-Python hashed-feature logistic regression.  It is
deliberately an offline *shadow* artifact: it never changes live selection and
its report only measures agreement with the logged plan plus descriptive
accuracy on the logged plan's known outcome.  A domain must still pass the
dataset gate in ``plan_exporter.build_plan_dataset`` before any non-shadow use.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections import Counter
from pathlib import Path
from typing import Any

PLAN_SELECTOR_MODEL_SCHEMA = "task_plan_cpu_selector/1"
PLAN_SHADOW_REPORT_SCHEMA = "task_plan_shadow_report/1"
FEATURE_DIM = 256
_LABELS = ["fail", "pass"]


class PlanShadowError(RuntimeError):
    def __init__(self, code: str, message: str, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details or {}

    def as_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, "details": self.details}


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    rows = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                rows.append(json.loads(line))
    return rows


def _write_json(path: Path, obj: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _sigmoid(z: float) -> float:
    if z >= 0:
        return 1.0 / (1.0 + math.exp(-min(z, 50.0)))
    e = math.exp(max(z, -50.0))
    return e / (1.0 + e)


def _tokens(example: dict[str, Any], candidate: dict[str, Any]) -> list[str]:
    text = str(example.get("goal") or "").lower()
    tokens = ["w:" + w for w in re.findall(r"[a-z0-9_]+", text)]
    compact = "".join(re.findall(r"[a-z0-9\u4e00-\u9fff]+", text))
    tokens.extend("b:" + compact[i : i + 2] for i in range(max(0, len(compact) - 1)))
    for ability in candidate.get("abilities") or []:
        # strip version suffix so the feature is about capability choice, not pin text
        name = str(ability).split("@", 1)[0]
        tokens.append("ab:" + name)
    tokens.append("gen:" + str(candidate.get("generation_source") or "unknown"))
    tokens.append("eligible:" + str(bool(candidate.get("eligible"))).lower())
    tokens.append("domain:" + str(example.get("domain") or "unknown"))
    tokens.append("n_ab=" + (str(len(candidate.get("abilities") or [])) if len(candidate.get("abilities") or []) <= 5 else "6+"))
    edges = int(candidate.get("edges_count") or 0)
    tokens.append("edges=" + (str(edges) if edges <= 4 else "5+"))
    acceptance = int(example.get("acceptance_count") or 0)
    tokens.append("acc=" + (str(acceptance) if acceptance <= 4 else "5+"))
    risk = (example.get("constraints") or {}).get("risk")
    if risk:
        tokens.append("risk:" + str(risk))
    return tokens


def _vectorize(example: dict[str, Any], candidate: dict[str, Any]) -> dict[int, float]:
    counts: Counter[int] = Counter()
    for token in _tokens(example, candidate):
        idx = int.from_bytes(hashlib.sha256(token.encode("utf-8")).digest()[:4], "big") % FEATURE_DIM
        counts[idx] += 1.0
    norm = math.sqrt(sum(v * v for v in counts.values()))
    if norm:
        for idx in list(counts):
            counts[idx] /= norm
    return dict(counts)


def _train_logreg(rows: list[tuple[dict[int, float], int]], *, epochs: int, lr: float, l2: float, seed: int) -> tuple[list[float], float]:
    import random

    rng = random.Random(seed)
    weights = [rng.uniform(-0.01, 0.01) for _ in range(FEATURE_DIM)]
    bias = 0.0
    for _ in range(epochs):
        grad = [0.0] * FEATURE_DIM
        grad_bias = 0.0
        for vec, y in rows:
            z = bias + sum(weights[i] * v for i, v in vec.items())
            p = _sigmoid(z)
            diff = p - y
            grad_bias += diff
            for i, v in vec.items():
                grad[i] += diff * v
        n = len(rows)
        for i in range(FEATURE_DIM):
            grad[i] = grad[i] / n + l2 * weights[i]
            weights[i] -= lr * grad[i]
        bias -= lr * (grad_bias / n)
    return weights, bias


def _score(weights: list[float], bias: float, vec: dict[int, float]) -> float:
    return _sigmoid(bias + sum(weights[i] * v for i, v in vec.items()))


def _predicted_candidate(weights: list[float], bias: float, example: dict[str, Any]) -> tuple[dict[str, Any] | None, float]:
    best = None
    best_score = -1.0
    for candidate in example.get("candidates") or []:
        if not isinstance(candidate, dict):
            continue
        score = _score(weights, bias, _vectorize(example, candidate))
        if score > best_score:
            best = candidate
            best_score = score
    return best, best_score


def _split_metrics(weights: list[float], bias: float, examples: list[dict[str, Any]]) -> dict[str, Any]:
    labeled = [e for e in examples if e.get("label") in ("pass", "fail")]
    if not labeled:
        return {"events": 0}
    agree = 0
    logged_correct = 0
    shadow_correct_on_agree = 0
    predicted_pass = 0
    logged_pass = 0
    for example in labeled:
        plan_id = (example.get("plan") or {}).get("plan_id")
        predicted, _ = _predicted_candidate(weights, bias, example)
        predicted_id = (predicted or {}).get("plan_id")
        if example.get("label") == "pass":
            logged_pass += 1
        if predicted_id == plan_id:
            agree += 1
            if example.get("label") == "pass":
                shadow_correct_on_agree += 1
        if predicted is not None and _score(weights, bias, _vectorize(example, predicted)) >= 0.5:
            predicted_pass += 1
        # on the logged plan, measure classifier accuracy directly
        for candidate in example.get("candidates") or []:
            if candidate.get("plan_id") == plan_id:
                p = _score(weights, bias, _vectorize(example, candidate))
                if (p >= 0.5) == (example.get("label") == "pass"):
                    logged_correct += 1
                break
    n = len(labeled)
    return {
        "events": n,
        "logged_plan_pass_rate": round(logged_pass / n, 6),
        "shadow_top1_pass_rate": round(predicted_pass / n, 6),
        "top1_agreement_with_logged_plan": round(agree / n, 6),
        "logged_plan_accuracy": round(logged_correct / n, 6),
        "shadow_precision_on_agree": round(shadow_correct_on_agree / agree, 6) if agree else None,
    }


def train_and_evaluate_shadow(
    dataset_dir: str | Path,
    out_dir: str | Path,
    *,
    epochs: int = 80,
    lr: float = 0.25,
    l2: float = 0.001,
    seed: int = 7,
) -> dict[str, Any]:
    root = Path(dataset_dir)
    examples_path = root / "plan_examples.jsonl"
    if not examples_path.exists():
        raise PlanShadowError("EXAMPLES_MISSING", f"plan_examples.jsonl not found under {root}")
    examples = _read_jsonl(examples_path)
    train_rows: list[tuple[dict[int, float], int]] = []
    for example in examples:
        if example.get("split") != "train" or example.get("label") not in ("pass", "fail"):
            continue
        plan_id = (example.get("plan") or {}).get("plan_id")
        selected = next((c for c in example.get("candidates") or [] if c.get("plan_id") == plan_id), None)
        if selected is None:
            continue
        y = 1 if example["label"] == "pass" else 0
        train_rows.append((_vectorize(example, selected), y))
    if len(train_rows) < 5:
        raise PlanShadowError("TRAIN_TOO_SMALL", f"not enough train examples for shadow baseline: {len(train_rows)}")
    if len({y for _, y in train_rows}) < 2:
        raise PlanShadowError("TRAIN_SINGLE_CLASS", "train split has only one label class; shadow baseline cannot be fit")

    weights, bias = _train_logreg(train_rows, epochs=epochs, lr=lr, l2=l2, seed=seed)
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    model = {
        "schema": PLAN_SELECTOR_MODEL_SCHEMA,
        "model_id": "plan-cpu-logreg-v0",
        "feature_dim": FEATURE_DIM,
        "weights": [round(w, 8) for w in weights],
        "bias": round(bias, 8),
        "train_rows": len(train_rows),
        "training": {"epochs": epochs, "lr": lr, "l2": l2, "seed": seed},
        "usage": "shadow-only; never gates or replaces live selection without separate acceptance",
        "created_at": __import__("datetime").datetime.now(__import__("datetime").timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
    }
    _write_json(out / "model.json", model)
    report = {
        "schema": PLAN_SHADOW_REPORT_SCHEMA,
        "model_id": model["model_id"],
        "mode": "shadow",
        "train_examples": len(train_rows),
        "splits": {
            "train": _split_metrics(weights, bias, [e for e in examples if e.get("split") == "train"]),
            "validation": _split_metrics(weights, bias, [e for e in examples if e.get("split") == "validation"]),
            "test": _split_metrics(weights, bias, [e for e in examples if e.get("split") == "test"]),
        },
        "caveat": "Outcome is observed only for the logged plan; agreement measures decision imitation, not counterfactual success of alternative plans.",
    }
    _write_json(out / "shadow_report.json", report)
    return report
