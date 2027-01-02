from __future__ import annotations

import copy
import json
import subprocess
import sys
from pathlib import Path

from src.bench.model_flywheel.task_plan import (
    split_decision_and_outcome,
    split_outcome_envelope,
    validate_decision_snapshot,
    validate_outcome_segment,
    validate_task_plan_event,
    validate_task_plan_outcome_envelope,
)

PLAN_HASH = "sha256:" + "a" * 64


def _event():
    return {
        "schema": "task_plan_event/1",
        "event_id": "tpe_001",
        "task_id": "task_001",
        "tenant_id": "default",
        "domain": "law-workbench",
        "occurred_at": "2027-01-02T00:00:00Z",
        "source": "facet.work",
        "catalog_snapshot": {"digest": "sha256:" + "b" * 64, "ability_count": 53},
        "task": {
            "goal": "审阅一份采购合同并输出风险清单",
            "acceptance_ids": ["contract-review-acceptance"],
            "constraints": {"deadline_ms": 600000, "cost_limit": 5, "risk": "medium"},
            "split_group": "task:task_001",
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


def _outcome():
    return {
        "execution": {
            "status": "passed",
            "harness": "doubao",
            "retries": 0,
            "steps": [
                {"ability_id": "contract-review", "status": "ok", "latency_ms": 1200, "cost": 0.01}
            ],
        },
        "verification": {
            "verdict": "pass",
            "verifier_refs": ["contract-review-verifier"],
            "failure_reasons": [],
            "label_source": "deterministic",
        },
        "measurements": {"latency_ms": 1200, "cost": 0.01, "tokens": 320, "tool_calls": 1},
        "attribution": {"failure_class": "none"},
    }


def test_valid_decision_snapshot_passes():
    assert validate_decision_snapshot(_event()) == []


def test_valid_full_event_passes_and_outcome_segment_passes():
    event = _event()
    event.update(_outcome())
    assert validate_task_plan_event(event) == []
    assert validate_outcome_segment(_outcome()) == []


def test_missing_required_fields_are_reported():
    event = _event()
    event.pop("catalog_snapshot")
    event["task"].pop("goal")
    errors = validate_decision_snapshot(event)
    assert any("catalog_snapshot" in e for e in errors)
    assert any("task.goal" in e for e in errors)


def test_invalid_enums_and_confidence_are_rejected():
    event = _event()
    event["source"] = "unknown.source"
    event["decision"]["confidence"] = 1.5
    event["decision"]["selector_source"] = "magic"
    errors = validate_decision_snapshot(event)
    assert any("source" in e for e in errors)
    assert any("decision.confidence" in e for e in errors)
    assert any("selector_source" in e for e in errors)


def test_selected_plan_must_exist_and_be_eligible():
    event = _event()
    event["decision"]["plan_id"] = "p_missing"
    assert any("not present in candidates" in e for e in validate_decision_snapshot(event))

    event = _event()
    event["candidates"][0]["eligible"] = False
    event["candidates"][0]["ineligible_reason"] = "missing permission"
    assert any("eligible=true" in e for e in validate_decision_snapshot(event))


def test_ineligible_candidate_requires_reason_and_duplicate_plan_ids_rejected():
    event = _event()
    event["candidates"][0]["eligible"] = False
    event["candidates"].append(copy.deepcopy(event["candidates"][0]))
    errors = validate_decision_snapshot(event)
    assert any("ineligible_reason" in e for e in errors)
    assert any("duplicate plan_id" in e for e in errors)


def test_empty_candidates_allows_fallback():
    event = _event()
    event["candidates"] = []
    event["decision"].update({"plan_id": None, "fallback_required": True})
    assert validate_decision_snapshot(event) == []


def test_decision_snapshot_forbids_outcome_fields():
    event = _event()
    event["execution"] = _outcome()["execution"]
    errors = validate_decision_snapshot(event)
    assert any("outcome field not allowed" in e for e in errors)


def test_full_event_requires_atomic_outcome_when_any_outcome_field_present():
    event = _event()
    event["execution"] = _outcome()["execution"]
    errors = validate_task_plan_event(event)
    assert any("verification" in e and "required in outcome segment" in e for e in errors)


def test_machine_self_eval_label_source_is_rejected():
    event = _event()
    event.update(_outcome())
    event["verification"]["label_source"] = "machine_self_eval"
    errors = validate_task_plan_event(event)
    assert any("label_source" in e for e in errors)


def test_standalone_outcome_envelope_validates_and_splits():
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
    assert validate_task_plan_outcome_envelope(envelope) == []
    extracted = split_outcome_envelope(envelope)
    assert extracted["event_id"] == "tpo_001"
    assert extracted["task_id"] == "task_001"
    assert extracted["domain"] == "law-workbench"
    assert extracted["verification"]["verdict"] == "pass"


def test_standalone_outcome_envelope_rejects_missing_segment():
    envelope = {
        "schema": "task_plan_outcome/1",
        "event_id": "tpo_001",
        "task_id": "task_001",
        "occurred_at": "2027-01-02T00:01:00Z",
        "execution": _outcome()["execution"],
    }
    errors = validate_task_plan_outcome_envelope(envelope)
    assert any("verification" in e and "missing required fields" in e for e in errors)


def test_split_decision_and_outcome_is_non_overlapping_and_does_not_mutate():
    event = _event()
    event.update(_outcome())
    original = copy.deepcopy(event)
    decision, outcome = split_decision_and_outcome(event)
    assert event == original
    assert not any(field in decision for field in ("execution", "verification", "measurements", "attribution"))
    assert outcome["event_id"] == "tpe_001"
    assert outcome["task_id"] == "task_001"
    assert outcome["execution"] == event["execution"]


def test_cli_validates_decision_only(tmp_path: Path):
    script = Path(__file__).resolve().parents[1] / "scripts" / "validate_task_plan_event.py"
    good = tmp_path / "good.json"
    good.write_text(json.dumps(_event(), ensure_ascii=False), encoding="utf-8")
    proc = subprocess.run(
        [sys.executable, str(script), "--input", str(good), "--decision-only", "--json"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0
    assert json.loads(proc.stdout)["valid"] is True

    bad = _event()
    bad["decision"]["confidence"] = -0.1
    bad_path = tmp_path / "bad.json"
    bad_path.write_text(json.dumps(bad, ensure_ascii=False), encoding="utf-8")
    proc = subprocess.run(
        [sys.executable, str(script), "--input", str(bad_path), "--decision-only"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 1
    assert "decision.confidence" in proc.stdout
