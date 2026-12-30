#!/usr/bin/env python3
"""Held-out evaluator for the CPU logistic-regression tool-use router.

Receives BENCH_OBS_RUN_DIR, BENCH_OBS_ADAPTER_DIR, BENCH_OBS_EVAL_SET_FILE,
BENCH_OBS_RESULTS_FILE, BENCH_OBS_RUN_ID and BENCH_OBS_ADAPTER_ID from run-eval.
Loads the learner trained by trainer_cpu_logreg.py, scores every frozen eval-set
sample against the package's held-out test labels, and writes per-sample results
JSONL with real accuracy values (1.0/0.0) plus confidence/probability.
"""
from __future__ import annotations

import json
import math
import os
from pathlib import Path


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
    import re
    return re.sub(r"\s+", " ", (text or "").lower()).strip()


def features(text: str) -> list[str]:
    import re
    t = normalize(text)
    out: list[str] = []
    out.extend("w:" + w for w in re.findall(r"[a-z0-9_]+", t))
    out.extend("c:" + c for c in t if (not c.isspace()) and not re.match(r"[a-z0-9_]", c))
    compact = "".join(re.findall(r"[a-z0-9\u4e00-\u9fff]+", t))
    out.extend("b:" + compact[i : i + 2] for i in range(max(0, len(compact) - 1)))
    return out


def sigmoid(z: float) -> float:
    if z >= 0:
        return 1.0 / (1.0 + math.exp(-min(z, 50.0)))
    e = math.exp(max(z, -50.0))
    return e / (1.0 + e)


def predict_prob(prompt: str, vocab_index: dict[str, int], weights: list[float], bias: float) -> float:
    counts: dict[int, float] = {}
    for feat in features(prompt):
        idx = vocab_index.get(feat)
        if idx is not None:
            counts[idx] = counts.get(idx, 0.0) + 1.0
    norm = math.sqrt(sum(v * v for v in counts.values()))
    if norm > 0:
        for idx in list(counts):
            counts[idx] /= norm
    z = bias + sum(weights[idx] * value for idx, value in counts.items())
    return sigmoid(z)


def main() -> int:
    run_dir = Path(os.environ["BENCH_OBS_RUN_DIR"])
    adapter_dir = Path(os.environ["BENCH_OBS_ADAPTER_DIR"])
    eval_set_file = Path(os.environ["BENCH_OBS_EVAL_SET_FILE"])
    results_file = Path(os.environ["BENCH_OBS_RESULTS_FILE"])
    run = json.loads((run_dir / "training_run.json").read_text(encoding="utf-8"))
    package_dir = Path(run["package_dir"])
    model = json.loads((adapter_dir / "model.json").read_text(encoding="utf-8"))
    if model.get("schema") != "bench-observation-cpu-logreg-model.v1":
        raise SystemExit(f"unexpected model schema: {model.get('schema')}")
    vocab = model["feature_vocabulary"]
    vocab_index = {f: i for i, f in enumerate(vocab)}
    weights = [float(x) for x in model["weights"]]
    bias = float(model["bias"])
    threshold = float(model.get("decision_threshold", 0.5))

    test_rows = {r["sample_key"]: r for r in read_jsonl(package_dir / "splits" / "test.jsonl")}
    eval_rows = read_jsonl(eval_set_file)
    result_rows = []
    predictions = []
    correct = 0
    for row in eval_rows:
        key = row["sample_key"]
        if key not in test_rows:
            raise SystemExit(f"eval sample {key} not found in package test split")
        sample = test_rows[key]
        y = 1 if bool((sample.get("training_sample") or {}).get("has_tool_events")) else 0
        prob = predict_prob(sample.get("prompt", ""), vocab_index, weights, bias)
        pred = 1 if prob >= threshold else 0
        acc = 1.0 if pred == y else 0.0
        correct += int(pred == y)
        metrics = {
            "accuracy": acc,
            "confidence": round(max(prob, 1.0 - prob), 6),
            "tool_use_probability": round(prob, 6),
            "tool_use_prediction": float(pred),
        }
        result_rows.append({"sample_key": key, "metrics": metrics})
        predictions.append(
            {
                "sample_key": key,
                "ability_id": row.get("ability_id") or (sample.get("ability") or {}).get("ability_id"),
                "label": y,
                "prediction": pred,
                "probability": round(prob, 6),
                "correct": pred == y,
                "prompt_excerpt": (sample.get("prompt") or "")[:80],
            }
        )

    results_file.parent.mkdir(parents=True, exist_ok=True)
    with results_file.open("w", encoding="utf-8") as fh:
        for row in result_rows:
            fh.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")
    write_json(results_file.parent / "predictions.json", {
        "schema": "bench-observation-cpu-logreg-eval-predictions.v1",
        "run_id": os.environ.get("BENCH_OBS_RUN_ID"),
        "adapter_id": os.environ.get("BENCH_OBS_ADAPTER_ID"),
        "adapter_format": model.get("model_format"),
        "samples": len(eval_rows),
        "correct": correct,
        "accuracy": round(correct / len(eval_rows), 6) if eval_rows else None,
        "predictions": predictions,
    })
    print(json.dumps({"ok": True, "samples": len(eval_rows), "correct": correct, "accuracy": round(correct / len(eval_rows), 6) if eval_rows else None}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
