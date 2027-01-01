"""Pure-Python baseline trainer for decision_trace datasets.

This is intentionally a small, reproducible baseline — not a production model.
It consumes ``dataset_manifest.v1`` + ``decision_trace.v1`` traces, verifies
file hashes, enforces the data-readiness gate unless explicitly running an
experiment, trains an L2 logistic regression on pre-decision features, fits
optional Platt calibration on the calibration split, and reports grouped
held-out metrics.

Guardrails:
* unready datasets can only produce ``experimental_only`` artifacts;
* a model never becomes ``production_eligible`` here (shadow/manual review is
  still required);
* outcome/label fields never enter feature extraction;
* the training artifact records manifest digest, feature version and splits.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from .contracts import (
    canonical_sha256,
    validate_dataset_manifest,
    validate_decision_trace,
)

MODEL_ARTIFACT_SCHEMA = "decision_baseline.v1"
FEATURE_VERSION = "decision_trace_text_v2"
DEFAULT_MAX_VOCAB = 2000
DEFAULT_EPOCHS = 600
DEFAULT_LR = 0.15
DEFAULT_L2 = 0.01
DEFAULT_ABSTAIN_THRESHOLD = 0.60

_ASCII_WORD_RE = re.compile(r"[a-zA-Z0-9_]{2,}")
_CJK_RUN_RE = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff]+")
_TEXT_FORBIDDEN_CONTEXT_KEYS = {"outcome", "verdict", "label", "result"}


class ModelTrainingError(RuntimeError):
    """Structured training/gating error."""

    def __init__(self, code: str, message: str, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details or {}

    def as_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, "details": self.details}


def _now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                rows.append(json.loads(line))
    return rows


def _write_json(path: Path, obj: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _write_jsonl(path: Path, rows: Iterable[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")


def _count_values(values: Iterable[str]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for value in values:
        counts[value] = counts.get(value, 0) + 1
    return dict(sorted(counts.items()))


def _sorted_counts(mapping: dict[str, Any]) -> dict[str, int]:
    return {str(k): int(v) for k, v in sorted(mapping.items())}


def load_verified_dataset(manifest_path: Path) -> tuple[dict[str, Any], list[dict[str, Any]], Path]:
    """Load + validate manifest, verify source hashes, load decision traces."""
    manifest = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    validate_dataset_manifest(manifest)
    candidates: list[tuple[Path, dict[str, Any]]] = []
    for src in manifest["source_files"]:
        path = Path(src["path"])
        if not path.is_absolute():
            path = Path(manifest_path).parent / path
        if path.name.startswith("traces.") and path.suffix == ".jsonl":
            candidates.append((path, src))
    if not candidates:
        raise ModelTrainingError(
            "TRACE_FILE_NOT_FOUND",
            "manifest has no traces.<decision_point>.jsonl source file",
            {"source_files": [s["path"] for s in manifest["source_files"]]},
        )
    trace_path, src_meta = candidates[0]
    if not trace_path.exists():
        raise ModelTrainingError("TRACE_FILE_MISSING", f"trace file doesn't exist: {trace_path}")
    actual_sha = _file_sha256(trace_path)
    if actual_sha != src_meta["sha256"]:
        raise ModelTrainingError(
            "DATASET_HASH_MISMATCH",
            "trace file sha256 does not match dataset manifest",
            {"path": str(trace_path), "expected": src_meta["sha256"], "actual": actual_sha},
        )
    traces = _read_jsonl(trace_path)
    if len(traces) != manifest["record_count"]:
        raise ModelTrainingError(
            "DATASET_RECORD_COUNT_MISMATCH",
            f"manifest record_count={manifest['record_count']} != trace rows={len(traces)}",
        )
    for idx, trace in enumerate(traces):
        try:
            validate_decision_trace(trace)
        except Exception as exc:  # contract error already includes field details
            raise ModelTrainingError("INVALID_TRACE", f"trace[{idx}] failed validation: {exc}") from exc
        if trace["decision_point"] != manifest["decision_point"]:
            raise ModelTrainingError(
                "DECISION_POINT_MISMATCH",
                f"trace[{idx}] decision_point={trace['decision_point']!r} != manifest {manifest['decision_point']!r}",
            )
        if trace["domain"] != manifest["domain_id"]:
            raise ModelTrainingError(
                "DOMAIN_MISMATCH",
                f"trace[{idx}] domain={trace['domain']!r} != manifest {manifest['domain_id']!r}",
            )

    actual_tiers = _count_values(str(t["provenance"]["dataset_tier"]) for t in traces)
    actual_labels = _count_values(str(_label_of(t) or "unlabeled") for t in traces)
    actual_splits = _count_values(str(t["split"]) for t in traces)
    for name, actual, declared in (
        ("tier_counts", actual_tiers, manifest["tier_counts"]),
        ("label_counts", actual_labels, manifest["label_counts"]),
        ("split_counts", actual_splits, manifest["split_counts"]),
    ):
        if actual != _sorted_counts(declared):
            raise ModelTrainingError(
                f"DATASET_{name.upper()}_MISMATCH",
                f"trace rows disagree with manifest {name}: rows={actual} manifest={_sorted_counts(declared)}",
            )

    group_splits: dict[str, set[str]] = {}
    for trace in traces:
        group = str(trace["provenance"]["split_group"])
        group_splits.setdefault(group, set()).add(str(trace["split"]))
    leaked = {group: sorted(s) for group, s in group_splits.items() if len(s) > 1}
    if leaked:
        raise ModelTrainingError(
            "SPLIT_GROUP_LEAKAGE",
            "one or more provenance.split_group values appear in multiple splits",
            {"leaked_groups": leaked},
        )
    return manifest, traces, trace_path


def _label_of(trace: dict[str, Any]) -> str | None:
    label = (trace.get("outcome") or {}).get("label")
    return str(label) if label is not None else None


def _flatten_context(value: Any, path: str = "") -> Iterable[tuple[str, Any]]:
    if isinstance(value, dict):
        for key in sorted(value):
            if str(key).strip().lower() in _TEXT_FORBIDDEN_CONTEXT_KEYS:
                continue
            yield from _flatten_context(value[key], f"{path}.{key}" if path else str(key))
    elif isinstance(value, list):
        for idx, item in enumerate(value):
            yield from _flatten_context(item, f"{path}[{idx}]")
    else:
        yield path, value


def _is_technical_noise_token(token: str) -> bool:
    """Drop opaque numeric IDs and long hex digests that dilute text features."""
    if token.isdigit():
        return True
    return len(token) >= 8 and all(ch in "0123456789abcdef" for ch in token)


def _text_tokens(text: str) -> list[str]:
    lowered = text.lower()
    tokens = [tok for tok in _ASCII_WORD_RE.findall(lowered) if not _is_technical_noise_token(tok)]
    for run in _CJK_RUN_RE.findall(text):
        # Unigrams + bigrams carry enough signal for a tiny baseline while
        # keeping the vocabulary bounded for small legal datasets.
        chars = list(run)
        tokens.extend(chars)
        tokens.extend("".join(chars[i : i + 2]) for i in range(len(chars) - 1))
    return tokens


def trace_text(trace: dict[str, Any]) -> str:
    """Pre-decision text only: context + candidates/chosen action.

    Outcome, labels, provenance and split are deliberately excluded.
    """
    parts: list[str] = []
    context = trace.get("context") or {}
    for path, value in _flatten_context(context):
        if value is None:
            continue
        if isinstance(value, bool):
            parts.append(f"ctx:{path}={str(value).lower()}")
        elif isinstance(value, (int, float)):
            parts.append(f"ctx:{path}={value}")
        else:
            text = str(value).strip()
            if text:
                parts.append(text)
                if len(text) <= 80:
                    parts.append(f"ctx:{path}={text}")
    chosen = trace.get("chosen") or {}
    if chosen:
        parts.append(f"chosen_action={chosen.get('action', '')}")
    parts.append(f"candidate_count={len(trace.get('candidates') or [])}")
    parts.append(f"candidate_set_complete={str(bool(trace.get('candidate_set_complete'))).lower()}")
    parts.append(f"decision_point={trace.get('decision_point', '')}")
    parts.append(f"domain={trace.get('domain', '')}")
    return " ".join(parts)


def trace_features(trace: dict[str, Any]) -> list[str]:
    return _text_tokens(trace_text(trace))


def _build_vocab(traces: list[dict[str, Any]], max_vocab: int = DEFAULT_MAX_VOCAB) -> list[str]:
    counts: dict[str, int] = {}
    for trace in traces:
        for token in trace_features(trace):
            counts[token] = counts.get(token, 0) + 1
    ordered = sorted(counts, key=lambda t: (-counts[t], t))
    return sorted(ordered[:max_vocab])


def _vectorize(trace: dict[str, Any], vocab_index: dict[str, int]) -> dict[int, float]:
    vec: dict[int, float] = {}
    for token in trace_features(trace):
        idx = vocab_index.get(token)
        if idx is not None:
            vec[idx] = vec.get(idx, 0.0) + 1.0
    norm = math.sqrt(sum(v * v for v in vec.values()))
    if norm > 0:
        for idx in list(vec):
            vec[idx] /= norm
    return vec


def _sigmoid(z: float) -> float:
    if z >= 0:
        return 1.0 / (1.0 + math.exp(-min(z, 60.0)))
    ez = math.exp(max(z, -60.0))
    return ez / (1.0 + ez)


def _fit_logreg(
    vectors: list[dict[int, float]],
    labels: list[int],
    vocab_size: int,
    *,
    epochs: int = DEFAULT_EPOCHS,
    lr: float = DEFAULT_LR,
    l2: float = DEFAULT_L2,
) -> tuple[list[float], float]:
    weights = [0.0] * vocab_size
    bias = 0.0
    n = max(1, len(vectors))
    for _ in range(max(1, int(epochs))):
        grad_w: dict[int, float] = {}
        grad_b = 0.0
        for vec, y in zip(vectors, labels):
            z = bias + sum(weights[j] * v for j, v in vec.items())
            err = (_sigmoid(z) - y) / n
            grad_b += err
            for j, v in vec.items():
                grad_w[j] = grad_w.get(j, 0.0) + err * v
        for j in range(vocab_size):
            g = grad_w.get(j, 0.0) + l2 * weights[j]
            if g:
                weights[j] -= lr * g
        bias -= lr * grad_b
    return weights, bias


def _fit_platt(logits: list[float], labels: list[int], *, epochs: int = 2000, lr: float = 0.05) -> dict[str, Any]:
    if len(set(labels)) < 2 or len(logits) < 2:
        return {"a": 1.0, "b": 0.0, "status": "identity_insufficient_calibration_split", "n": len(logits)}
    a, b = 1.0, 0.0
    n = len(logits)
    for _ in range(epochs):
        ga = gb = 0.0
        for z, y in zip(logits, labels):
            p = _sigmoid(a * z + b)
            err = (p - y) / n
            ga += err * z
            gb += err
        a -= lr * (ga + 1e-4 * (a - 1.0))
        b -= lr * gb
        # Keep monotonic direction; extreme slopes are a red flag.
        a = max(0.05, min(10.0, a))
    return {"a": round(a, 6), "b": round(b, 6), "status": "fitted", "n": n}


def _calibrated_prob(logit: float, calibration: dict[str, Any]) -> float:
    a = float(calibration.get("a", 1.0))
    b = float(calibration.get("b", 0.0))
    return _sigmoid(a * logit + b)


def _ece(labels: list[int], probs: list[float], bins: int = 10) -> float:
    if not labels:
        return 0.0
    total = len(labels)
    ece = 0.0
    for i in range(bins):
        lo, hi = i / bins, (i + 1) / bins
        idx = [j for j, p in enumerate(probs) if (lo <= p < hi) or (i == bins - 1 and p == 1.0)]
        if not idx:
            continue
        avg_p = sum(probs[j] for j in idx) / len(idx)
        avg_y = sum(labels[j] for j in idx) / len(idx)
        ece += (len(idx) / total) * abs(avg_p - avg_y)
    return ece


def binary_metrics(labels: list[str], probs: list[float], positive_label: str, labels_order: list[str]) -> dict[str, Any]:
    """Binary classification metrics without sklearn."""
    if not labels:
        return {"status": "no_heldout_split"}
    negative_label = next((lab for lab in labels_order if lab != positive_label), "not_" + positive_label)
    y = [1 if lab == positive_label else 0 for lab in labels]
    pred = [1 if p >= 0.5 else 0 for p in probs]
    tp = sum(1 for yy, pp in zip(y, pred) if yy == 1 and pp == 1)
    fp = sum(1 for yy, pp in zip(y, pred) if yy == 0 and pp == 1)
    tn = sum(1 for yy, pp in zip(y, pred) if yy == 0 and pp == 0)
    fn = sum(1 for yy, pp in zip(y, pred) if yy == 1 and pp == 0)
    pos_recall = tp / (tp + fn) if tp + fn else None
    neg_recall = tn / (tn + fp) if tn + fp else None
    pos_precision = tp / (tp + fp) if tp + fp else None
    neg_precision = tn / (tn + fn) if tn + fn else None
    accuracy = (tp + tn) / len(y) if y else None
    majority = max(sum(y), len(y) - sum(y)) / len(y) if y else None
    brier = sum((p - yy) ** 2 for p, yy in zip(probs, y)) / len(y) if y else None
    ece = _ece(y, probs)
    # Abstain policy: covered = confidence >= t; report coverage + accuracy.
    coverage_rows = []
    for threshold in (0.5, 0.6, 0.7, 0.8, 0.9):
        covered = [i for i, p in enumerate(probs) if max(p, 1 - p) >= threshold]
        if covered:
            cov_acc = sum(1 for i in covered if pred[i] == y[i]) / len(covered)
        else:
            cov_acc = None
        coverage_rows.append(
            {
                "confidence_threshold": threshold,
                "coverage": round(len(covered) / len(probs), 6),
                "covered_accuracy": round(cov_acc, 6) if cov_acc is not None else None,
            }
        )
    safe_coverage = None
    for row in coverage_rows:
        if row["covered_accuracy"] is not None and row["covered_accuracy"] >= 0.9:
            safe_coverage = max(safe_coverage or 0.0, row["coverage"])
    return {
        "status": "evaluated",
        "n": len(labels),
        "positive_label": positive_label,
        "negative_label": negative_label,
        "confusion": {"tp": tp, "fp": fp, "tn": tn, "fn": fn},
        "accuracy": round(accuracy, 6) if accuracy is not None else None,
        "majority_baseline": round(majority, 6) if majority is not None else None,
        "positive_precision": round(pos_precision, 6) if pos_precision is not None else None,
        "positive_recall": round(pos_recall, 6) if pos_recall is not None else None,
        "negative_precision": round(neg_precision, 6) if neg_precision is not None else None,
        "negative_recall": round(neg_recall, 6) if neg_recall is not None else None,
        "brier": round(brier, 6) if brier is not None else None,
        "ece": round(ece, 6),
        "coverage_at_90pct_precision": round(safe_coverage, 6) if safe_coverage is not None else None,
        "confidence_coverage": coverage_rows,
    }


def _raw_logit(weights: list[float], bias: float, vec: dict[int, float]) -> float:
    return bias + sum(weights[j] * v for j, v in vec.items())


def train_baseline(
    manifest_path: Path,
    output_dir: Path,
    *,
    allow_unready: bool = False,
    max_vocab: int = DEFAULT_MAX_VOCAB,
    epochs: int = DEFAULT_EPOCHS,
    lr: float = DEFAULT_LR,
    l2: float = DEFAULT_L2,
    abstain_threshold: float = DEFAULT_ABSTAIN_THRESHOLD,
    version: str = "0.1.0",
) -> dict[str, Any]:
    manifest, traces, trace_path = load_verified_dataset(manifest_path)
    has_synthetic = manifest["tier_counts"].get("synthetic", 0) > 0
    synthetic_only = has_synthetic and set(manifest["tier_counts"]) == {"synthetic"}
    if has_synthetic and not synthetic_only:
        raise ModelTrainingError(
            "SYNTHETIC_DATA_MIXED",
            "synthetic fixture traces must not be mixed with non-synthetic training data",
            {"tier_counts": manifest["tier_counts"]},
        )
    if not manifest["ready"] and not allow_unready:
        raise ModelTrainingError(
            "DATASET_NOT_READY",
            "dataset manifest is not ready; pass --allow-unready for an explicitly experimental run",
            {"blocking_reasons": manifest["blocking_reasons"], "decision_point": manifest["decision_point"]},
        )
    # Binary dataset only for this baseline; use pack-agnostic label order from manifest.
    label_counts = manifest["label_counts"]
    labels_order = sorted(label_counts)
    if len(labels_order) != 2 or any(label_counts.get(l, 0) == 0 for l in labels_order):
        raise ModelTrainingError(
            "BINARY_LABELS_REQUIRED",
            f"binary baseline needs exactly two labels, got {label_counts}",
        )
    # Positive label: dataset manifest does not carry positive_label; infer the
    # conventional pass label, else the last sorted label.
    positive_label = "passed" if "passed" in labels_order else ("pass" if "pass" in labels_order else labels_order[-1])
    negative_label = next(l for l in labels_order if l != positive_label)

    splits = {"train": [], "calibration": [], "validation": [], "test": []}
    for trace in traces:
        split = trace.get("split")
        if split in splits and _label_of(trace) in (positive_label, negative_label):
            splits[split].append(trace)
    if not splits["train"]:
        raise ModelTrainingError(
            "TRAIN_SPLIT_EMPTY",
            "no labeled traces in train split; not enough data to fit a baseline",
            {"split_counts": manifest["split_counts"], "record_count": manifest["record_count"]},
        )
    train_labels = [_label_of(t) for t in splits["train"]]
    if set(train_labels) != {positive_label, negative_label}:
        raise ModelTrainingError(
            "TRAIN_SPLIT_NOT_BINARY",
            "train split must contain both labels",
            {"label_counts": {l: train_labels.count(l) for l in sorted(set(train_labels))}},
        )

    vocab = _build_vocab(splits["train"], max_vocab=max_vocab)
    vocab_index = {tok: idx for idx, tok in enumerate(vocab)}
    train_vectors = [_vectorize(t, vocab_index) for t in splits["train"]]
    y_train = [1 if _label_of(t) == positive_label else 0 for t in splits["train"]]
    weights, bias = _fit_logreg(train_vectors, y_train, len(vocab), epochs=epochs, lr=lr, l2=l2)

    cal_logits: list[float] = []
    cal_y: list[int] = []
    for trace in splits["calibration"]:
        label = _label_of(trace)
        if label not in (positive_label, negative_label):
            continue
        vec = _vectorize(trace, vocab_index)
        cal_logits.append(_raw_logit(weights, bias, vec))
        cal_y.append(1 if label == positive_label else 0)
    calibration = _fit_platt(cal_logits, cal_y)

    eval_split = "test" if splits["test"] else ("validation" if splits["validation"] else "none")
    eval_rows: list[dict[str, Any]] = []
    eval_labels: list[str] = []
    eval_probs: list[float] = []
    for trace in (splits.get(eval_split, []) if eval_split != "none" else []):
        label = _label_of(trace)
        if label not in (positive_label, negative_label):
            continue
        vec = _vectorize(trace, vocab_index)
        logit = _raw_logit(weights, bias, vec)
        prob = _calibrated_prob(logit, calibration)
        confidence = max(prob, 1.0 - prob)
        pred_label = positive_label if prob >= 0.5 else negative_label
        eval_rows.append(
            {
                "decision_id": trace["decision_id"],
                "task_id": trace["task_id"],
                "label": label,
                "prediction": pred_label,
                "probability_positive": round(prob, 6),
                "confidence": round(confidence, 6),
                "abstain": confidence < abstain_threshold,
            }
        )
        eval_labels.append(label)
        eval_probs.append(prob)
    eval_metrics = binary_metrics(eval_labels, eval_probs, positive_label, labels_order) if eval_labels else {"status": "no_heldout_split"}
    if eval_rows:
        eval_metrics["abstain_threshold"] = abstain_threshold
        eval_metrics["abstain_rate"] = round(sum(1 for r in eval_rows if r["abstain"]) / len(eval_rows), 6)
        caveats: list[str] = []
        missing_eval_labels = sorted(set(labels_order) - set(eval_labels))
        if missing_eval_labels:
            caveats.append(f"heldout_split_missing_label: {','.join(missing_eval_labels)}")
        if len(eval_labels) < 20:
            caveats.append(f"heldout_n_below_20: {len(eval_labels)}")
        if calibration.get("status") != "fitted":
            caveats.append("calibration_not_fitted: insufficient calibration split")
        eval_metrics["caveats"] = caveats

    feature_weights = {vocab[i]: round(w, 6) for i, w in enumerate(weights) if abs(w) >= 1e-6}
    created_at = _now_iso()
    blocking_reasons = list(manifest["blocking_reasons"])
    if synthetic_only:
        blocking_reasons.append("synthetic_fixture_only: not real evidence and never production-eligible")
    deployment_status = "experimental_only" if (not manifest["ready"] or synthetic_only) else "shadow_eligible"
    artifact: dict[str, Any] = {
        "schema": MODEL_ARTIFACT_SCHEMA,
        "model_id": f"{manifest['domain_id']}.{manifest['decision_point']}.baseline-logreg",
        "version": version,
        "created_at": created_at,
        "domain_id": manifest["domain_id"],
        "decision_point": manifest["decision_point"],
        "model_family": "logreg",
        "feature_version": FEATURE_VERSION,
        "positive_label": positive_label,
        "negative_label": negative_label,
        "labels": labels_order,
        "training_manifest_digest": manifest["digest"],
        "training_manifest_path": str(manifest_path),
        "trace_path": str(trace_path),
        "data_gate_ready": bool(manifest["ready"]),
        "deployment_status": deployment_status,
        "production_eligible": False,
        "blocking_reasons": blocking_reasons,
        "training_summary": {
            "record_count": manifest["record_count"],
            "split_counts": manifest["split_counts"],
            "train_n": len(splits["train"]),
            "train_label_counts": {l: train_labels.count(l) for l in sorted(set(train_labels))},
            "calibration_n": len(cal_y),
            "calibration": calibration,
            "heldout_split": eval_split,
            "epochs": epochs,
            "lr": lr,
            "l2": l2,
            "max_vocab": max_vocab,
            "vocab_size": len(vocab),
        },
        "vocab": vocab,
        "bias": round(bias, 6),
        "feature_weights": feature_weights,
        "eval": eval_metrics,
        "abstain_threshold": abstain_threshold,
    }
    if synthetic_only:
        artifact["synthetic_only"] = True
    artifact["digest"] = canonical_sha256(artifact)
    output_dir.mkdir(parents=True, exist_ok=True)
    _write_json(output_dir / "model.json", artifact)
    eval_report = {
        "schema": "decision_baseline_eval.v1",
        "model_digest": artifact["digest"],
        "eval": eval_metrics,
        "data_gate_ready": manifest["ready"],
        "blocking_reasons": blocking_reasons,
        "deployment_status": artifact["deployment_status"],
        "production_eligible": False,
    }
    if synthetic_only:
        eval_report["synthetic_only"] = True
    _write_json(output_dir / "eval_report.json", eval_report)
    if eval_rows:
        _write_jsonl(output_dir / "predictions.heldout.jsonl", eval_rows)
    return artifact


def predict_baseline(model: dict[str, Any], trace: dict[str, Any]) -> dict[str, Any]:
    """Deterministic inference for one decision trace."""
    validate_decision_trace(trace)
    vocab = list(model.get("vocab") or [])
    vocab_index = {tok: idx for idx, tok in enumerate(vocab)}
    vec = _vectorize(trace, vocab_index)
    bias = float(model.get("bias") or 0.0)
    weight_map = model.get("feature_weights") or {}
    logit = bias + sum(float(weight_map.get(vocab[j], 0.0)) * v for j, v in vec.items())
    calibration = (model.get("training_summary") or {}).get("calibration") or {"a": 1.0, "b": 0.0}
    prob = _calibrated_prob(logit, calibration)
    confidence = max(prob, 1.0 - prob)
    positive = model["positive_label"]
    negative = model["negative_label"]
    threshold = float(model.get("abstain_threshold") or DEFAULT_ABSTAIN_THRESHOLD)
    return {
        "decision_id": trace["decision_id"],
        "decision_point": trace["decision_point"],
        "prediction": positive if prob >= 0.5 else negative,
        "probability_positive": round(prob, 6),
        "confidence": round(confidence, 6),
        "abstain": confidence < threshold,
        "model_digest": model.get("digest"),
        "deployment_status": model.get("deployment_status"),
        "production_eligible": bool(model.get("production_eligible")),
        "synthetic_only": bool(model.get("synthetic_only", False)),
    }
