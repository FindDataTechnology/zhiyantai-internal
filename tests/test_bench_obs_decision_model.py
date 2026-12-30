from __future__ import annotations

import json
from pathlib import Path

import pytest

from src.bench.obs import decision_model as dm


def _write_jsonl(path: Path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")


def _make_export(root: Path) -> Path:
    """Hermetic contract fixture: 60 groups x 4 decisions = 240 labelled waves."""
    rows = []
    n = 0
    for g in range(60):
        for i in range(4):
            n += 1
            decision = "pass" if i < 2 else "block"
            reasons = [] if decision == "pass" else [
                "missing: file-whitelist, ci, lint",
                f"ci: unknown — no CI run for commit {g:04d}",
            ]
            rows.append(
                {
                    "schema": "bench-observation-decision-label.v1",
                    "decision_id": f"decision-{g:03d}-{i}",
                    "decision_type": "wave_review",
                    "decision": decision,
                    "outcome": decision,
                    "bucket": "2026-12-29",
                    "ability": "tide_delivery",
                    "subject": {"id": f"change-{g:03d}", "type": "change"},
                    "context": {
                        "task_id": f"task-{g:03d}",
                        "wave_id": f"wave-{g:03d}-{i}",
                        "round": i + 1,
                        "reasons": reasons,
                    },
                }
            )
    _write_jsonl(root / "decisions.jsonl", rows)
    spawn = []
    for i in range(6):
        spawn.append(
            {
                "spawn_execution_id": f"spawn-{i}",
                "task_id": f"task-spawn-{i}",
                "task": {"id": f"task-spawn-{i}", "title": "synthetic contract task", "roleId": "r"},
                "ability_count": 2 if i == 0 else 1,
                "abilities": [{"ability_id": "a"}, {"ability_id": "b"}][: 2 if i == 0 else 1],
                "ability_domains": ["demo"],
                "harness": "doubao",
                "model": "demo-model",
                "mode": "spawn",
                "outcome": {"status": "passed" if i % 2 == 0 else "failed", "gate_verdict": "pass" if i % 2 == 0 else "fail"},
                "bucket": "2026-12-29",
            }
        )
    _write_jsonl(root / "spawn_executions.jsonl", spawn)
    return root


def test_scan_reports_ready_and_blocked_points(tmp_path):
    export = _make_export(tmp_path / "export")
    catalog = dm.scan_decision_points(export)
    assert catalog["summary"]["ready_points"] == ["execution.gate_review"]
    by_id = {p["decision_point"]: p for p in catalog["points"]}
    gate = by_id["execution.gate_review"]
    assert gate["labeled_samples"] == 240
    assert gate["readiness"]["ready"] is True
    spawn = by_id["spawn.outcome_prediction"]
    assert spawn["labeled_samples"] == 6
    assert spawn["readiness"]["ready"] is False
    assert any("labeled_samples_below_minimum" in r for r in spawn["readiness"]["reasons"])
    team = by_id["team.composition"]
    assert team["labeled_samples"] == 1
    assert team["readiness"]["ready"] is False


def test_build_dataset_is_deterministic_and_group_leakage_free(tmp_path):
    export = _make_export(tmp_path / "export")
    out1 = tmp_path / "ds1"
    out2 = tmp_path / "ds2"
    m1 = dm.build_decision_dataset(export, "execution.gate_review", out1)
    m2 = dm.build_decision_dataset(export, "execution.gate_review", out2)
    assert m1["dataset_id"] == m2["dataset_id"]
    assert m1["readiness"]["ready"] is True
    assert m1["split"]["groups_in_multiple_splits"] == 0
    rows = [json.loads(l) for l in (out1 / "decision_samples.jsonl").read_text().splitlines() if l.strip()]
    groups = {}
    for row in rows:
        groups.setdefault(row["group_key"], set()).add(row["split"])
    assert all(len(v) == 1 for v in groups.values())


def test_train_eval_predict_and_unready_refusal(tmp_path):
    export = _make_export(tmp_path / "export")
    ds_dir = tmp_path / "gate"
    manifest = dm.build_decision_dataset(export, "execution.gate_review", ds_dir)
    assert manifest["readiness"]["ready"] is True

    model_dir = tmp_path / "model"
    train = dm.train_decision_model(ds_dir, model_dir, epochs=120)
    assert Path(train["model_path"]).exists()
    model = json.loads(Path(train["model_path"]).read_text())
    assert model["schema"] == dm.DECISION_MODEL_SCHEMA
    assert model["calibration"]["method"] == "platt_validation"

    eval_dir = tmp_path / "eval"
    report = dm.evaluate_decision_model(ds_dir, model_dir, eval_dir, target_selective_accuracy=0.9)
    assert report["split"] == "test"
    assert report["sample_counts"]["total"] == manifest["counts"]["by_split"]["test"]["total"]
    assert 0.0 <= report["metrics"]["accuracy"] <= 1.0
    assert 0.0 <= report["metrics"]["brier_score"] <= 1.0
    assert report["latency_ms"]["samples"] == report["sample_counts"]["total"]
    assert (eval_dir / "predictions.jsonl").exists()

    first = next(
        s for s in [json.loads(l) for l in (ds_dir / "decision_samples.jsonl").read_text().splitlines() if l.strip()]
        if s["split"] == "test"
    )
    result = dm.predict_decision(model_dir, {"input": first["input"]})
    assert result["label"] in result["labels"]
    assert result["fallback_required"] == (not result["accepted"])
    assert 0.5 <= result["confidence"] <= 1.0
    assert result["probability"][result["positive_label"]] == result["positive_probability"]

    spawn_dir = tmp_path / "spawn"
    spawn_manifest = dm.build_decision_dataset(export, "spawn.outcome_prediction", spawn_dir)
    assert spawn_manifest["readiness"]["ready"] is False
    with pytest.raises(dm.DecisionModelError) as exc:
        dm.train_decision_model(spawn_dir, tmp_path / "spawn-model", epochs=10)
    assert exc.value.code == "DATASET_NOT_READY"


def _make_pilot_spawn_export(root: Path, n: int = 16) -> Path:
    rows = []
    for i in range(n):
        status = "passed" if i % 2 == 0 else "failed"
        rows.append(
            {
                "spawn_execution_id": f"spawn-pilot-{i}",
                "task_id": f"task-pilot-{i}",
                "task": {"id": f"task-pilot-{i}", "title": f"pilot task {i % 4}", "roleId": "r"},
                "ability_count": 1,
                "abilities": [{"ability_id": "a"}],
                "ability_domains": ["demo"],
                "harness": "doubao" if i % 3 else "opensource",
                "model": "demo-model",
                "mode": "spawn",
                "outcome": {"status": status},
                "bucket": "2026-12-30",
            }
        )
    _write_jsonl(root / "spawn_executions.jsonl", rows)
    return root


def test_pilot_pipeline_is_explicitly_marked_and_cross_validated(tmp_path):
    export = _make_pilot_spawn_export(tmp_path / "export", n=16)
    out = tmp_path / "pilot"
    summary = dm.run_decision_pipeline(export, "spawn.outcome_prediction", out, epochs=60, pilot=True)
    assert summary["status"] == "completed_pilot"
    assert summary["pilot"] is True
    assert summary["production_ready"] is False
    assert summary["evaluation_mode"] == "grouped_cv_oof"
    report = json.loads((out / "eval" / "decision_eval_report.json").read_text())
    assert report["pilot"] is True
    assert report["production_ready"] is False
    assert report["cv"]["grouped"] is True
    assert report["cv"]["leakage"] == 0
    assert report["sample_counts"]["total"] == 16
    assert 0.0 <= report["metrics"]["accuracy"] <= 1.0
    assert len((out / "eval" / "predictions.jsonl").read_text().splitlines()) == 16
    model = json.loads((out / "model" / "decision_model.json").read_text())
    assert model["pilot"] is True
    assert model["production_ready"] is False
    assert "PILOT" in (out / "model" / "model_card.md").read_text()

    sample = json.loads((out / "dataset" / "decision_samples.jsonl").read_text().splitlines()[0])
    result = dm.predict_decision(out / "model", {"input": sample["input"]})
    assert result["pilot"] is True
    assert result["production_ready"] is False
    assert result["fallback_required"] == (not result["accepted"])


def test_pilot_refuses_even_smaller_dataset(tmp_path):
    export = _make_pilot_spawn_export(tmp_path / "export", n=6)
    with pytest.raises(dm.DecisionModelError) as exc:
        dm.run_decision_pipeline(export, "spawn.outcome_prediction", tmp_path / "pilot", epochs=10, pilot=True)
    assert exc.value.code == "PILOT_DATA_INSUFFICIENT"

def test_work_run_point_builds_from_observed_runs_without_label_leakage(tmp_path):
    export = _make_export(tmp_path / "export")
    work_runs = []
    specs = [
        ("task-a", "run-1", "pass", "committed"),
        ("task-a", "run-2", "fail", "predicate_failed"),
        ("task-b", "run-3", "pass", "committed"),
        ("task-b", "run-4", "fail", "predicate_failed"),
        ("task-b", "run-5", None, "working"),
    ]
    for task_id, run_id, verdict, state in specs:
        work_runs.append(
            {
                "schema": "bench-observation-work-run-record.v1",
                "task_id": task_id,
                "run_id": run_id,
                "bucket": "2026-12-30",
                "title": "task title",
                "space": "tide",
                "harness": "doubao",
                "executor": "harness",
                "executor_kind": "harness",
                "verdict": verdict,
                "state": state,
                "acceptance": [{"id": "ran", "kind": "command-succeeds"}],
                "requires": {"kinds": ["harness"], "capabilities": ["doubao"]},
                "cadence": {"kind": "at"},
                "deadline": {"seconds_max": 180},
                "allowed_harnesses": ["doubao"],
                "task_card": {
                    "id": task_id,
                    "title": "task title",
                    "space": "tide",
                    "input": {"prompt": "do work", "harness": "doubao"},
                    "acceptance": [{"id": "ran", "kind": "command-succeeds"}],
                    "requires": {"kinds": ["harness"], "capabilities": ["doubao"]},
                    "cadence": {"kind": "at"},
                    "deadline": {"seconds_max": 180},
                    "allowed_harnesses": ["doubao"],
                    # Latest task state must never be used as a feature.
                    "state": "predicate_failed",
                    "verdict": {"outcome": "fail"},
                },
                "record": {"id": run_id, "verdict": verdict, "state": state, "executor": "harness"},
            }
        )
    _write_jsonl(export / "work_runs.jsonl", work_runs)
    manifest = dm.build_decision_dataset(export, "work.run_outcome", tmp_path / "work_ds")
    assert manifest["counts"]["raw_source_records"] == 5
    assert manifest["counts"]["samples"] == 4
    assert manifest["counts"]["by_label"] == {"fail": 2, "pass": 2}
    samples = [json.loads(line) for line in (tmp_path / "work_ds" / "decision_samples.jsonl").read_text().splitlines() if line.strip()]
    for sample in samples:
        assert "verdict" not in sample["input"]["features"]
        assert "state" not in sample["input"]["features"]
        assert "predicate_failed" not in sample["input"]["text"]


def test_smoke_tasks_are_excluded_from_training_samples(tmp_path):
    export = tmp_path / "smoke_export"
    export.mkdir()
    _write_jsonl(export / "decisions.jsonl", [])
    _write_jsonl(export / "spawn_executions.jsonl", [
        {"spawn_execution_id": "s1", "task_id": "spawn-obs-smoke-x", "ability_count": 0,
         "abilities": [], "outcome": {"status": "passed"}, "task": {"id": "spawn-obs-smoke-x"}},
        {"spawn_execution_id": "s2", "task_id": "spawn-obs-smoke-y", "ability_count": 2,
         "abilities": [{"ability_id": "a"}, {"ability_id": "b"}], "outcome": {"status": "passed"},
         "task": {"id": "spawn-obs-smoke-y"}},
    ])
    cat = dm.scan_decision_points(export)
    by_id = {p["decision_point"]: p for p in cat["points"]}
    assert by_id["spawn.outcome_prediction"]["labeled_samples"] == 0
    assert by_id["team.composition"]["labeled_samples"] == 0


def test_work_features_include_schedule_and_manifest_without_outcome_fields(tmp_path):
    export = tmp_path / "work_export"
    export.mkdir()
    _write_jsonl(export / "work_runs.jsonl", [{
        "task_id": "t1", "run_id": "r1", "verdict": "pass", "state": "committed",
        "harness": "doubao", "executor": "harness", "executor_kind": "harness", "space": "tide",
        "acceptance": [{"id": "ran", "kind": "command-succeeds"}],
        "requires": {"kinds": ["harness"]},
        "cadence": {"kind": "at"}, "deadline": {"seconds_max": 120}, "allowed_harnesses": ["doubao"],
        "task_card": {"id": "t1", "title": "real-ish", "space": "tide", "workbench": {"kind": "shell"},
                      "budget": {"maxMinutes": 5}, "abilityRefs": [{"id": "a"}, {"id": "b"}],
                      "input": {"prompt": "do work", "harness": "doubao"}},
        "record": {"id": "r1", "manual": True, "catchUp": False, "missed": 2, "verdict": "pass", "state": "committed"},
    }])
    manifest = dm.build_decision_dataset(export, "work.run_outcome", tmp_path / "ds")
    samples = [json.loads(l) for l in (tmp_path / "ds" / "decision_samples.jsonl").read_text().splitlines() if l.strip()]
    assert len(samples) == 1
    features = samples[0]["input"]["features"]
    assert features["manual"] is True and features["catch_up"] is False and features["missed"] == 2
    assert features["budget_present"] is True and features["workbench"] == "shell"
    assert features["ability_refs_count"] == 2 and features["acceptance_ids"] == ["ran"]
    assert "verdict" not in features and "state" not in features


def test_sprint_packet_samples_feed_spawn_decision_point(tmp_path):
    export = tmp_path / "sprint_export"
    export.mkdir()
    _write_jsonl(export / "decisions.jsonl", [])
    _write_jsonl(export / "spawn_executions.jsonl", [])
    _write_jsonl(export / "tide_sprint_packets.jsonl", [
        {"sprint_id": "s1", "packet_id": "pkt-001", "task_id": "sprint:s1:pkt-001",
         "bucket": "2026-12-30", "title": "实现功能 A", "objective": "让功能 A 通过验收",
         "scope": ["src/a.js"], "acceptance_ids": ["A1"], "group": "g1", "story_id": "us-a",
         "change_id": None, "candidate_id": "story:g1:us-a", "blueprint": "g1",
         "packet_source": "blueprint_story", "sprint_mode": "sprint",
         "outcome": {"status": "passed", "source": "facet.sprint"}},
        {"sprint_id": "s1", "packet_id": "pkt-002", "task_id": "sprint:s1:pkt-002",
         "bucket": "2026-12-30", "title": "实现功能 B", "objective": "让功能 B 通过验收",
         "scope": ["src/b.js"], "acceptance_ids": ["A1"], "group": "g2", "story_id": "us-b",
         "change_id": None, "candidate_id": "story:g2:us-b", "blueprint": "g2",
         "packet_source": "blueprint_story", "sprint_mode": "sprint",
         "outcome": {"status": "failed", "source": "facet.sprint"}},
    ])
    cat = dm.scan_decision_points(export)
    by_id = {p["decision_point"]: p for p in cat["points"]}
    spawn = by_id["spawn.outcome_prediction"]
    assert spawn["raw_source_records"] == 2
    assert spawn["labeled_samples"] == 2
    assert spawn["label_distribution"] == {"failed": 1, "passed": 1}
    manifest = dm.build_decision_dataset(export, "spawn.outcome_prediction", tmp_path / "ds")
    samples = [json.loads(l) for l in (tmp_path / "ds" / "decision_samples.jsonl").read_text().splitlines() if l.strip()]
    assert len(samples) == 2
    for sample in samples:
        assert sample["source"]["file"] == "tide_sprint_packets.jsonl"
        assert "outcome" not in sample["input"]["features"]
        assert "passed" not in sample["input"]["text"].lower()
        assert "failed" not in sample["input"]["text"].lower()


def test_calibration_cap_prevents_repeated_task_dominating():
    rows = [{"sample_key": f"k{i:03d}", "group_key": "task:steward"} for i in range(50)]
    rows += [{"sample_key": "a1", "group_key": "task:a"}, {"sample_key": "b1", "group_key": "task:b"}]
    capped = dm._cap_validation_for_calibration(rows)
    assert sum(1 for row in capped if row["group_key"] == "task:steward") == 20
    assert any(row["group_key"] == "task:a" for row in capped)
    assert any(row["group_key"] == "task:b" for row in capped)
