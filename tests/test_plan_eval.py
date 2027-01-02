from __future__ import annotations

import json
from pathlib import Path

from src.bench.model_flywheel.plan_eval import compute_eval, evaluate_plan_dataset, render_eval_markdown
from src.bench.model_flywheel.plan_shadow import FEATURE_DIM


def _ex(label, selected_id, candidates, measurements=None, split="test"):
    return {
        "schema": "task_plan_example/1",
        "event_id": f"evt-{selected_id}-{label}",
        "task_id": "task-1",
        "domain": "law-workbench",
        "split": split,
        "split_group": "task:task-1",
        "goal": "完成一个任务",
        "label": label,
        "label_source": "human",
        "failure_class": None if label == "pass" else "selection_error",
        "plan": {"plan_id": selected_id, "plan_hash": "sha256:" + "a" * 64, "abilities": [], "generation_source": "card", "edges_count": 0},
        "candidates": [{"plan_id": c, "plan_hash": "sha256:" + "b" * 64, "abilities": [], "generation_source": "card", "edges_count": 0} for c in candidates],
        "measurements": measurements or {},
    }


def test_compute_eval_logged_order_and_empty_model():
    examples = [
        _ex("pass", "p1", ["p0", "p1", "p2"], {"latency_ms": 100, "cost": 0.01, "tokens": 1000}),
        _ex("pass", "p3", ["p0", "p1", "p2", "p3"], {"latency_ms": 300, "cost": 0.03, "tokens": 3000}),
        _ex("fail", "p0", ["p0", "p1"], {"latency_ms": 200, "cost": 0.02, "tokens": 2000}),
        _ex("unknown", "p0", ["p0"], {}),
    ]
    report = compute_eval(examples, k=2)
    assert report["examples_total"] == 4
    assert report["labeled_total"] == 3
    assert report["label_counts"] == {"fail": 1, "pass": 2, "unknown": 1}
    # first pass p1 is rank 2 (within k=2); second pass p3 is rank 4 (miss)
    assert report["candidate_recall_at_k"]["value"] == 0.5
    assert report["selection_accuracy"] is None
    assert report["calibration"]["brier"] is None
    assert report["measurements"]["latency_ms"]["p50"] == 200
    assert report["measurements"]["latency_ms"]["p95"] is not None
    md = render_eval_markdown(report)
    assert "candidate recall@2" in md and "Cost / latency" in md


def test_compute_eval_with_zero_model_has_calibration_and_acceptance():
    model = {"model_id": "m0", "weights": [0.0] * FEATURE_DIM, "bias": 0.0}
    examples = [
        _ex("pass", "p0", ["p0", "p1"]),
        _ex("fail", "p0", ["p0", "p1"]),
        _ex("pass", "p1", ["p0", "p1"]),
        _ex("fail", "p1", ["p0", "p1"]),
    ]
    report = compute_eval(examples, model=model, k=1, thresholds=(0.5, 0.9))
    assert report["model_id"] == "m0"
    assert report["calibration"]["brier"] == 0.25
    assert report["selection_accuracy"] == 0.5
    assert report["failure_recall"] == 0.0  # p=0.5 is not < 0.5
    assert report["coverage_acceptance"][0]["coverage"] == 1.0
    assert report["coverage_acceptance"][0]["accepted_accuracy"] == 0.5
    assert report["coverage_acceptance"][1]["coverage"] == 0.0


def test_evaluate_plan_dataset_reads_files(tmp_path: Path):
    (tmp_path / "plan_examples.jsonl").write_text(
        "\n".join(json.dumps(_ex("pass", "p0", ["p0"]), ensure_ascii=False) for _ in range(3)) + "\n",
        encoding="utf-8",
    )
    model_path = tmp_path / "model.json"
    model_path.write_text(json.dumps({"model_id": "m", "weights": [0.0] * FEATURE_DIM, "bias": 1.0}), encoding="utf-8")
    report = evaluate_plan_dataset(tmp_path, model_path=model_path, k=1)
    assert report["candidate_recall_at_k"]["value"] == 1.0
    assert report["calibration"]["brier"] is not None
