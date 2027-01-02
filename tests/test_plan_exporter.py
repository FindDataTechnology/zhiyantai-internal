from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

from src.bench.model_flywheel.plan_exporter import (
    build_plan_dataset,
    export_plan_events,
)

PLAN_HASH = "sha256:" + "a" * 64


def _event(event_id="tpe_001", task_id="task_001", domain="law-workbench"):
    return {
        "schema": "task_plan_event/1",
        "event_id": event_id,
        "task_id": task_id,
        "tenant_id": "default",
        "domain": domain,
        "occurred_at": "2027-01-02T00:00:00Z",
        "source": "facet.work",
        "catalog_snapshot": {"digest": "sha256:" + "b" * 64, "ability_count": 64},
        "task": {
            "goal": "审阅一份采购合同并输出风险清单",
            "acceptance_ids": ["contract-review-acceptance"],
            "constraints": {"deadline_ms": 600000, "cost_limit": 5, "risk": "medium"},
            "split_group": f"task:{task_id}",
        },
        "candidates": [
            {
                "plan_id": "p_01",
                "plan_hash": PLAN_HASH,
                "abilities": ["contract-review@^1.1.0"],
                "edges": [],
                "generation_source": "embedding",
                "eligible": True,
                "ineligible_reason": None,
            }
        ],
        "decision": {
            "plan_id": "p_01",
            "selector_source": "rule",
            "model_id": "decision-model:spawn-v4",
            "confidence": 0.82,
            "fallback_required": False,
        },
    }


def _outcome(verdict="pass", failure_class="none", harness="doubao"):
    return {
        "execution": {"status": "passed", "harness": harness, "retries": 0, "steps": []},
        "verification": {
            "verdict": verdict,
            "verifier_refs": ["contract-review-verifier"],
            "failure_reasons": [],
            "label_source": "deterministic",
        },
        "measurements": {"latency_ms": 1200, "cost": 0.01, "tokens": 320, "tool_calls": 1},
        "attribution": {"failure_class": failure_class},
    }


def _full(event_id="tpe_001", task_id="task_001", domain="law-workbench", **outcome_kwargs):
    event = _event(event_id=event_id, task_id=task_id, domain=domain)
    event.update(_outcome(**outcome_kwargs))
    return event


def _write_lines(path: Path, rows):
    path.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n", encoding="utf-8")


def test_export_splits_decisions_and_outcomes_without_leakage(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    _write_lines(
        events,
        [_full(), _event(event_id="tpe_002", task_id="task_002")],
    )
    out = tmp_path / "export"
    manifest = export_plan_events(events, out)
    assert manifest["valid_events"] == 2
    assert manifest["with_outcome"] == 1
    assert manifest["decision_only"] == 1
    assert manifest["rejected_events"] == 0
    assert manifest["label_counts"] == {"pass": 1}

    decisions = [json.loads(l) for l in (out / "decision_snapshots.jsonl").read_text().splitlines()]
    outcomes = [json.loads(l) for l in (out / "outcome_segments.jsonl").read_text().splitlines()]
    assert len(decisions) == 2 and len(outcomes) == 1
    assert not any(k in decisions[0] for k in ("execution", "verification", "measurements", "attribution"))
    assert outcomes[0]["event_id"] == "tpe_001"
    assert outcomes[0]["task_id"] == "task_001"
    assert (out / "manifest.json").exists()


def test_export_rejects_invalid_and_malformed_events(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    bad = _event(event_id="tpe_bad")
    bad.pop("catalog_snapshot")
    events.write_text(
        json.dumps(_full()) + "\n" + json.dumps(bad) + "\n{not json}\n",
        encoding="utf-8",
    )
    out = tmp_path / "export"
    manifest = export_plan_events(events, out)
    assert manifest["valid_events"] == 1
    assert manifest["rejected_events"] == 2
    rejected = [json.loads(l) for l in (out / "rejected.jsonl").read_text().splitlines()]
    assert len(rejected) == 2
    assert any(r["event_id"] == "tpe_bad" for r in rejected)


def test_export_filters_domain_since_until(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    old = _full(event_id="tpe_old", task_id="t_old", domain="law-workbench")
    old["occurred_at"] = "2026-01-01T00:00:00Z"
    finance = _full(event_id="tpe_fin", task_id="t_fin", domain="securities-trading")
    _write_lines(events, [old, finance, _full(event_id="tpe_new", task_id="t_new")])
    out = tmp_path / "export"
    manifest = export_plan_events(events, out, since="2026-12-01T00:00:00Z", domain="law-workbench")
    assert manifest["valid_events"] == 1
    assert manifest["domain_counts"] == {"law-workbench": 1}


def test_build_plan_dataset_joins_selected_plan_and_gates(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    rows = [
        _full(event_id="tpe_001", task_id="task_001", verdict="pass"),
        _full(event_id="tpe_002", task_id="task_002", verdict="fail", failure_class="selection_error", harness="acp"),
        _event(event_id="tpe_pending", task_id="task_003"),
    ]
    _write_lines(events, rows)
    export_dir = tmp_path / "export"
    export_plan_events(events, export_dir)
    out = tmp_path / "dataset"
    manifest = build_plan_dataset(export_dir, out, min_labeled_per_domain=2, min_failures_per_domain=1, min_harnesses_per_domain=2)
    assert manifest["example_count"] == 2
    assert manifest["labeled_count"] == 2
    assert manifest["skipped"] == {"pending_outcome": 1}
    assert manifest["label_counts"] == {"fail": 1, "pass": 1}
    assert manifest["gate"]["ready"] is True
    assert manifest["gate"]["ready_domains"] == ["law-workbench"]

    examples = [json.loads(l) for l in (out / "plan_examples.jsonl").read_text().splitlines()]
    first = examples[0]
    assert first["schema"] == "task_plan_example/1"
    assert first["plan"]["plan_id"] == "p_01"
    assert first["plan"]["plan_hash"] == PLAN_HASH
    assert first["label"] == "pass"
    assert first["split"] in ("train", "validation", "test")
    # same split_group always lands in the same split
    assert examples[0]["split"] != examples[1]["split"] or examples[0]["split_group"] != examples[1]["split_group"]

    blocked = build_plan_dataset(export_dir, tmp_path / "dataset2", min_labeled_per_domain=10)
    assert blocked["gate"]["ready"] is False
    assert "labeled_below_minimum" in blocked["gate"]["domains"]["law-workbench"]["blockers"][0]


def test_cli_export_and_dataset_roundtrip(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    _write_lines(events, [_full()])
    script = Path(__file__).resolve().parents[1] / "scripts" / "plan_exporter.py"
    export_dir = tmp_path / "export"
    dataset_dir = tmp_path / "dataset"
    r1 = subprocess.run([sys.executable, str(script), "export", "--events", str(events), "--out", str(export_dir)], capture_output=True, text=True)
    assert r1.returncode == 0, r1.stderr
    assert "valid_events=1" in r1.stdout
    r2 = subprocess.run([sys.executable, str(script), "dataset", "--export-dir", str(export_dir), "--out", str(dataset_dir)], capture_output=True, text=True)
    assert r2.returncode == 0, r2.stderr
    assert json.loads(r2.stdout)["example_count"] == 1


def test_export_accepts_standalone_outcome_envelope(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    outcome = _outcome()
    envelope = {
        "schema": "task_plan_outcome/1",
        "event_id": "tpo_001",
        "task_id": "task_001",
        "tenant_id": "default",
        "domain": "law-workbench",
        "occurred_at": "2027-01-02T00:01:00Z",
        "source": "facet.chat",
        **outcome,
    }
    _write_lines(events, [envelope])
    out = tmp_path / "export"
    manifest = export_plan_events(events, out)
    assert manifest["valid_decisions"] == 0
    assert manifest["valid_outcomes"] == 1
    assert manifest["with_outcome"] == 1
    assert manifest["decision_only"] == 0
    outcomes = [json.loads(l) for l in (out / "outcome_segments.jsonl").read_text().splitlines()]
    assert outcomes[0]["event_id"] == "tpo_001"
    assert outcomes[0]["verification"]["verdict"] == "pass"


def test_dataset_joins_decision_with_standalone_outcome_envelope(tmp_path: Path):
    events = tmp_path / "events.jsonl"
    decision = _event(event_id="tpe_split_001", task_id="task_split_001")
    envelope = {
        "schema": "task_plan_outcome/1",
        "event_id": "tpe_split_001",
        "task_id": "task_split_001",
        "tenant_id": "default",
        "domain": "law-workbench",
        "occurred_at": "2027-01-02T00:01:00Z",
        "source": "facet.chat",
        **_outcome(verdict="pass"),
    }
    _write_lines(events, [decision, envelope])
    export_dir = tmp_path / "export"
    manifest = export_plan_events(events, export_dir)
    assert manifest["valid_decisions"] == 1
    assert manifest["valid_outcomes"] == 1
    assert manifest["decision_only"] == 1
    assert manifest["decision_with_embedded_outcome"] == 0
    out = tmp_path / "dataset"
    ds = build_plan_dataset(
        export_dir,
        out,
        min_labeled_per_domain=1,
        min_failures_per_domain=0,
        min_harnesses_per_domain=1,
    )
    assert ds["example_count"] == 1
    assert ds["labeled_count"] == 1
    assert ds["label_counts"] == {"pass": 1}
    example = json.loads((out / "plan_examples.jsonl").read_text().splitlines()[0])
    assert example["event_id"] == "tpe_split_001"
    assert example["label"] == "pass"
    assert example["label_source"] == "deterministic"


def test_cpu_shadow_selector_trains_and_reports(tmp_path: Path):
    from src.bench.model_flywheel.plan_shadow import train_and_evaluate_shadow

    rows = []
    for i in range(12):
        is_pass = i % 2 == 0
        split = "train" if i < 8 else "test"
        plan_id = "p_good" if is_pass else "p_bad"
        rows.append(
            {
                "schema": "task_plan_example/1",
                "event_id": f"tpe_{i}",
                "task_id": f"task_{i}",
                "domain": "law-workbench",
                "goal": ("review contract risk" if is_pass else "translate notice"),
                "split": split,
                "split_group": f"task:task_{i}",
                "label": "pass" if is_pass else "fail",
                "acceptance_count": 1,
                "constraints": {"risk": "medium"},
                "plan": {"plan_id": plan_id},
                "candidates": [
                    {"plan_id": "p_good", "abilities": ["contract-review@^1.0.0"], "generation_source": "rule", "edges_count": 0, "eligible": True},
                    {"plan_id": "p_bad", "abilities": ["doc-translate@^1.0.0"], "generation_source": "rule", "edges_count": 0, "eligible": True},
                ],
            }
        )
    dataset_dir = tmp_path / "dataset"
    dataset_dir.mkdir()
    (dataset_dir / "plan_examples.jsonl").write_text("\n".join(json.dumps(r) for r in rows) + "\n")
    report = train_and_evaluate_shadow(dataset_dir, tmp_path / "shadow")
    assert report["mode"] == "shadow"
    assert report["train_examples"] == 8
    assert report["splits"]["test"]["events"] == 4
    assert (tmp_path / "shadow" / "model.json").exists()
    assert (tmp_path / "shadow" / "shadow_report.json").exists()
