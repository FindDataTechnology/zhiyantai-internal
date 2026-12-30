#!/usr/bin/env python3
"""Real CPU trainer for the bench_obs training loop (tool-use routing decision model).

What it really does
-------------------
* Reads the admitted training package referenced by BENCH_OBS_JOB_FILE / BENCH_OBS_PACKAGE_DIR.
* Reads observed labels from splits/train.jsonl only: training_sample.has_tool_events
  (1 = the recorded observation actually contained tool events).
* Extracts deterministic word / CJK-character / bigram features from each prompt.
* Fits an L2-regularised logistic regression from scratch with full-batch gradient
  descent (pure Python + math, CPU only, no pretrained weights, no GPU, no fixture
  hash tricks), and stores the learned float weights in model.json.
* Records validation metrics (splits/validation.jsonl) as evidence, never trains on test.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import random
import re
from pathlib import Path

MODEL_SCHEMA = "bench-observation-cpu-logreg-model.v1"
EXPECTED_ADAPTER_FORMAT = "cpu-logreg-json-v1"
FEATURE_VERSION = "word+cjk-char+bigram-v1"


def read_jsonl(path: Path) -> list[dict]:
    rows = []
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def write_json(path: Path, obj: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, sort_keys=True, indent=2) + "\n", encoding="utf-8")


def normalize(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "").lower()).strip()


def features(text: str) -> list[str]:
    t = normalize(text)
    out: list[str] = []
    out.extend("w:" + w for w in re.findall(r"[a-z0-9_]+", t))
    out.extend("c:" + c for c in t if (not c.isspace()) and not re.match(r"[a-z0-9_]", c))
    compact = "".join(re.findall(r"[a-z0-9\u4e00-\u9fff]+", t))
    out.extend("b:" + compact[i : i + 2] for i in range(max(0, len(compact) - 1)))
    return out


def label_of(row: dict) -> int:
    return 1 if bool((row.get("training_sample") or {}).get("has_tool_events")) else 0


def vectorize(prompt: str, vocab_index: dict[str, int]) -> dict[int, float]:
    counts: dict[int, float] = {}
    for feat in features(prompt):
        idx = vocab_index.get(feat)
        if idx is not None:
            counts[idx] = counts.get(idx, 0.0) + 1.0
    norm = math.sqrt(sum(v * v for v in counts.values()))
    if norm > 0:
        for idx in list(counts):
            counts[idx] /= norm
    return counts


def sigmoid(z: float) -> float:
    if z >= 0:
        return 1.0 / (1.0 + math.exp(-min(z, 50.0)))
    e = math.exp(max(z, -50.0))
    return e / (1.0 + e)


def predict_prob(prompt: str, vocab_index: dict[str, int], weights: list[float], bias: float) -> float:
    z = bias
    for idx, value in vectorize(prompt, vocab_index).items():
        z += weights[idx] * value
    return sigmoid(z)


def evaluate_split(rows: list[dict], vocab_index: dict[str, int], weights: list[float], bias: float) -> dict:
    if not rows:
        return {"samples": 0, "accuracy": None, "mean_probability": None, "log_loss": None}
    correct = 0
    prob_sum = 0.0
    log_loss = 0.0
    labels = []
    for row in rows:
        y = label_of(row)
        p = predict_prob(row.get("prompt", ""), vocab_index, weights, bias)
        pred = 1 if p >= 0.5 else 0
        correct += 1 if pred == y else 0
        prob_sum += p
        clipped = min(max(p, 1e-9), 1.0 - 1e-9)
        log_loss += -(y * math.log(clipped) + (1 - y) * math.log(1.0 - clipped))
        labels.append({"sample_key": row.get("sample_key"), "label": y, "probability": round(p, 6), "correct": pred == y})
    return {
        "samples": len(rows),
        "accuracy": round(correct / len(rows), 6),
        "mean_probability": round(prob_sum / len(rows), 6),
        "log_loss": round(log_loss / len(rows), 6),
        "predictions": labels,
    }


def main() -> int:
    job_file = os.environ["BENCH_OBS_JOB_FILE"]
    package_dir = Path(os.environ["BENCH_OBS_PACKAGE_DIR"])
    adapter_dir = Path(os.environ["BENCH_OBS_ADAPTER_DIR"])
    job = json.loads(Path(job_file).read_text(encoding="utf-8"))
    config = job.get("config") or {}
    adapter_format = config.get("adapter_format")
    if adapter_format != EXPECTED_ADAPTER_FORMAT:
        raise SystemExit(f"trainer_cpu_logreg.py only supports adapter_format={EXPECTED_ADAPTER_FORMAT}, got {adapter_format!r}")
    hyper = config.get("hyperparameters") or {}
    epochs = int(hyper.get("epochs", 600))
    lr = float(hyper.get("lr", 0.8))
    l2 = float(hyper.get("l2", 0.001))
    seed = int(job.get("seed", config.get("seed", 42)))

    train_rows = read_jsonl(package_dir / "splits" / "train.jsonl")
    val_rows = read_jsonl(package_dir / "splits" / "validation.jsonl")
    train_labels = [label_of(r) for r in train_rows]
    if len(train_rows) < 2:
        raise SystemExit("need at least 2 training rows")
    if len(set(train_labels)) < 2:
        raise SystemExit("training labels must include both classes (has_tool_events true and false)")

    vocab = sorted({f for r in train_rows for f in features(r.get("prompt", ""))})
    vocab_index = {f: i for i, f in enumerate(vocab)}
    train_vecs = [(vectorize(r.get("prompt", ""), vocab_index), label_of(r)) for r in train_rows]

    rng = random.Random(seed)
    weights = [rng.uniform(-0.01, 0.01) for _ in range(len(vocab))]
    bias = 0.0
    initial_loss = None
    final_loss = None
    for epoch in range(epochs):
        grad = [0.0] * len(vocab)
        grad_bias = 0.0
        loss = 0.0
        for vec, y in train_vecs:
            z = bias
            for i, v in vec.items():
                z += weights[i] * v
            p = sigmoid(z)
            clipped = min(max(p, 1e-9), 1.0 - 1e-9)
            loss += -(y * math.log(clipped) + (1 - y) * math.log(1.0 - clipped))
            diff = p - y
            grad_bias += diff
            for i, v in vec.items():
                grad[i] += diff * v
        n = len(train_vecs)
        for i in range(len(vocab)):
            grad[i] = grad[i] / n + l2 * weights[i]
            weights[i] -= lr * grad[i]
        bias -= lr * (grad_bias / n)
        if epoch == 0:
            initial_loss = round(loss / n, 6)
        final_loss = round(loss / n, 6)

    train_metrics = evaluate_split(train_rows, vocab_index, weights, bias)
    val_metrics = evaluate_split(val_rows, vocab_index, weights, bias)

    model = {
        "schema": MODEL_SCHEMA,
        "model_type": "tfidf_word_char_ngram_logistic_regression",
        "model_format": EXPECTED_ADAPTER_FORMAT,
        "label": "training_sample.has_tool_events",
        "label_semantics": "1 = recorded observation contained tool events; the trained decision model predicts whether a prompt needs tool use",
        "feature_version": FEATURE_VERSION,
        "base_model": config.get("base_model"),
        "base_model_revision": config.get("base_model_revision"),
        "tokenizer": config.get("tokenizer"),
        "tokenizer_revision": config.get("tokenizer_revision"),
        "seed": seed,
        "hyperparameters": {"epochs": epochs, "lr": lr, "l2": l2},
        "decision_threshold": 0.5,
        "feature_vocabulary": vocab,
        "weights": [round(w, 10) for w in weights],
        "bias": round(bias, 10),
        "package_id": (job.get("evidence") or {}).get("package_id"),
        "dataset_id": (job.get("evidence") or {}).get("dataset_id"),
        "config_hash": job.get("config_hash"),
        "training": {
            "rows": len(train_rows),
            "sample_keys": [r.get("sample_key") for r in train_rows],
            "shuffle": False,
            "optimizer": "full-batch gradient descent",
            "initial_loss": initial_loss,
            "final_loss": final_loss,
            "nonzero_weights": sum(1 for w in weights if abs(w) > 1e-8),
            "weight_l2_norm": round(math.sqrt(sum(w * w for w in weights)), 6),
        },
        "train_metrics": train_metrics,
        "validation_metrics": val_metrics,
        "caveats": [
            "pilot CPU training on a tiny ready package (5 train / 1 validation / 3 held-out test rows)",
            "label proxy is observed tool-event presence, not a general-purpose capability score",
            "not a production-quality model; evaluate with larger data before promotion",
        ],
    }
    adapter_dir.mkdir(parents=True, exist_ok=True)
    write_json(adapter_dir / "model.json", model)

    manifest = {
        "schema": "bench-observation-adapter-manifest.v1",
        "base_model": config.get("base_model"),
        "base_model_revision": config.get("base_model_revision"),
        "adapter_format": adapter_format,
        "tokenizer": config.get("tokenizer"),
        "tokenizer_revision": config.get("tokenizer_revision"),
        "peft_config": None,
        "model_artifact": "model.json",
        "trainer": "scripts/trainer_cpu_logreg.py",
        "training_report": "training_report.json",
    }
    write_json(adapter_dir / "adapter_manifest.json", manifest)

    report = {
        "schema": "bench-observation-cpu-logreg-training-report.v1",
        "job_id": job.get("job_id"),
        "config_hash": job.get("config_hash"),
        "package_id": model["package_id"],
        "dataset_id": model["dataset_id"],
        "seed": seed,
        "hyperparameters": model["hyperparameters"],
        "epochs_completed": epochs,
        "initial_loss": initial_loss,
        "final_loss": final_loss,
        "train_metrics": {k: v for k, v in train_metrics.items() if k != "predictions"},
        "validation_metrics": {k: v for k, v in val_metrics.items() if k != "predictions"},
        "nonzero_weights": model["training"]["nonzero_weights"],
        "weight_l2_norm": model["training"]["weight_l2_norm"],
        "model_json_sha256": hashlib.sha256((adapter_dir / "model.json").read_bytes()).hexdigest(),
        "trained_on_cpu": True,
        "pretrained_weights": False,
    }
    write_json(adapter_dir / "training_report.json", report)

    card = f"""# Model Card — CPU Tool-Use Router (pilot)

## What this model is

A real logistic-regression decision model trained from scratch on CPU (pure Python,
full-batch gradient descent, no GPU, no pretrained weights) with the `model-training`
pack's training loop. It predicts whether a task prompt requires tool use, using the
label `training_sample.has_tool_events` from the admitted training package.

## Training data

- package: `{model['package_id']}`
- dataset: `{model['dataset_id']}`
- train rows: {len(train_rows)}, validation rows: {len(val_rows)}
- feature version: `{FEATURE_VERSION}` ({len(vocab)} features in vocabulary)
- hyperparameters: epochs={epochs}, lr={lr}, l2={l2}, seed={seed}
- training loss: {initial_loss} -> {final_loss}

## Measured metrics (not fixture outputs)

- train accuracy: {train_metrics['accuracy']} (n={train_metrics['samples']}, mean prob {train_metrics['mean_probability']})
- validation accuracy: {val_metrics['accuracy']} (n={val_metrics['samples']}, mean prob {val_metrics['mean_probability']})
- held-out test accuracy is produced by the evaluator on the frozen test split and recorded in the eval report

## Limitations

- Pilot run on a very small package; numbers are smoke-level evidence, not production claims.
- Label is a proxy (observed tool-event presence), and the model sees prompt text only.
- The `adapter_format` is `{adapter_format}` (portable JSON weights, not an LLM LoRA adapter).
"""
    (adapter_dir / "model_card.md").write_text(card, encoding="utf-8")
    print(json.dumps({"ok": True, "adapter_dir": str(adapter_dir), "vocab_size": len(vocab), "train_accuracy": train_metrics["accuracy"], "validation_accuracy": val_metrics["accuracy"], "final_loss": final_loss}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
