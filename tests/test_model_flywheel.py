"""Contract + legal exporter tests for the domain model flywheel foundation."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest
import yaml

from src.bench.model_flywheel.contracts import (
    ABILITY_CARD_SCHEMA,
    DATASET_MANIFEST_SCHEMA,
    DECISION_TRACE_SCHEMA,
    DOMAIN_PACK_SCHEMA,
    ModelFlywheelContractError,
    canonical_sha256,
    dataset_manifest_digest,
    validate_ability_card,
    validate_dataset_manifest,
    validate_decision_trace,
    validate_domain_pack,
)
from src.bench.model_flywheel.legal_exporter import (
    DEFAULT_SPLIT_SEED,
    build_ability_cards,
    build_judge_c_traces,
    build_legal_spawn_traces,
    export_legal,
    load_domain_pack,
    read_jsonl,
    split_for_group,
)


PACK_PATH = Path(__file__).resolve().parents[1] / "domains/law-workbench/model-pack.yaml"


def _card():
    return {
        "schema": ABILITY_CARD_SCHEMA,
        "ability_id": "contract-review",
        "version": "1.0.0",
        "digest": "7f34de03c87519f47e06b0fe62e636c21935f0d47bb939f78c5b2cb6299e1cf8",
        "domain": "law-workbench",
        "name": "合同审查",
        "description": "合同审查能力",
        "capabilities": ["contract-review"],
        "when_to_use": ["需要审查合同条款时"],
        "not_for": [],
        "input_schema": {},
        "output_schema": {},
        "artifacts": [],
        "preconditions": [],
        "dependencies": [],
        "side_effects": [],
        "risk_level": "unknown",
        "approval_required": None,
        "cost_model": {"latency_ms": None, "cost_usd": None, "unit": "unknown"},
        "verifiers": [],
        "runtime_stats": {
            "n": 0,
            "success_rate": None,
            "p50_latency_ms": None,
            "p95_latency_ms": None,
            "avg_cost_usd": None,
            "failure_modes": [],
            "updated_at": None,
        },
        "provenance": {"source": "test", "source_ref": None, "snapshot_at": "2027-01-01"},
    }


def _trace():
    return {
        "schema": DECISION_TRACE_SCHEMA,
        "decision_id": "legal.contract_review_spawn:exec-1",
        "trace_type": "decision",
        "decision_point": "legal.contract_review_spawn",
        "domain": "law-workbench",
        "task_id": "task-1",
        "tenant_id": "default",
        "occurred_at": "2027-01-01T00:00:00Z",
        "policy_version": "observed.v1",
        "model_version": None,
        "context": {"task": {"id": "task-1"}, "ability_count": 2},
        "candidates": [{"candidate_id": "observed_team_config", "kind": "team_config"}],
        "candidate_set_complete": False,
        "chosen": {
            "candidate_id": "observed_team_config",
            "action": "execute_team",
            "score": None,
            "confidence": None,
            "abstain": False,
            "reason_codes": ["observed_execution"],
        },
        "outcome": {
            "status": "passed",
            "label": "passed",
            "label_source": "facet.work_record.work_verdict",
            "evidence_refs": ["spawn_execution:exec-1"],
            "failure_class": None,
            "cost_usd": None,
            "latency_ms": 1000,
            "human_override": None,
            "observed_at": "2027-01-01T00:00:00Z",
        },
        "provenance": {
            "source_system": "bench-obs",
            "source_ref": "spawn_executions.jsonl#exec-1",
            "dataset_tier": "observed",
            "training_eligibility": True,
            "split_group": "task:task-1",
        },
        "split": "unassigned",
    }


def _snapshot(ability_id: str, version: str, digest: str, name: str, domain: str = "serious-text"):
    return {
        "ability_id": ability_id,
        "version": version,
        "digest": digest,
        "domain": domain,
        "name": name,
        "description": f"{name}描述",
        "contract": {"input": "自然语言请求", "output": "结构化审查结果", "verifiers": ["acceptance-gate"]},
        "published_at": "2026-12-30T00:00:00Z",
    }


def _spawn(execution_id: str, status: str, *, legal: bool = True, legal_abilities: list[dict[str, str]] | None = None):
    abilities = (
        legal_abilities
        or [
            {"ability_id": "legal-research", "version": "1.2.0", "digest": "f6eec2d1aa9cb9999b551c144dfdf9afe49548be32aef5979a87b186ab694c1d"},
            {"ability_id": "contract-review", "version": "1.0.0", "digest": "7f34de03c87519f47e06b0fe62e636c21935f0d47bb939f78c5b2cb6299e1cf8"},
        ]
        if legal
        else [{"ability_id": "commercial-analysis-store", "version": "1.0.0", "digest": "0" * 64}]
    )
    return {
        "spawn_execution_id": execution_id,
        "task_id": f"task-{execution_id}",
        "tenant_id": "default",
        "created_at": "2026-12-30T05:00:00Z",
        "abilities": abilities,
        "ability_count": len(abilities),
        "ability_domains": ["serious-text"] if legal else ["commercial-analysis"],
        "ability_lineage_families": [],
        "ability_set_digest": "a" * 64,
        "task": {"id": f"task-{execution_id}", "title": "法律团队组合观测", "packRef": None, "roleId": None},
        "outcome": {
            "status": status,
            "execution_id": execution_id,
            "work_verdict": "pass" if status == "passed" else "fail",
            "work_state": "committed" if status == "passed" else "predicate_failed",
            "done_at": "2026-12-30T05:01:00Z",
            "latest_at": "2026-12-30T05:01:00Z",
        },
        "training_signals": {"latency_ms": 1000 if status == "passed" else 2000, "cost": None},
        "training_sample": {"failure_class": None if status == "passed" else "acceptance_failed"},
        "training_eligibility": {"eligible": False, "exclusion_reasons": ["multi_ability_unattributed"]},
        "harness": "doubao",
        "mode": "ability",
        "agent_id": "test-agent",
        "model": "test-model",
    }


def test_legal_pack_validates_and_declares_first_decision_points():
    pack = load_domain_pack(PACK_PATH)
    assert pack["schema"] == DOMAIN_PACK_SCHEMA
    assert pack["domain_id"] == "law-workbench"
    dp_ids = [d["id"] for d in pack["decision_points"]]
    assert "legal.contract_clause_verdict" in dp_ids
    assert "legal.contract_review_spawn" in dp_ids
    assert {"legal-research", "contract-review"}.issubset({a["ability_id"] for a in pack["abilities"]})


def test_domain_pack_rejects_duplicate_decision_point():
    pack = yaml.safe_load(PACK_PATH.read_text(encoding="utf-8"))
    bad = copy.deepcopy(pack)
    bad["decision_points"].append(copy.deepcopy(bad["decision_points"][0]))
    with pytest.raises(ModelFlywheelContractError) as exc:
        validate_domain_pack(bad)
    assert "duplicate id" in str(exc.value)


def test_ability_card_validation_and_digest_stability():
    card = _card()
    validate_ability_card(card)
    card2 = copy.deepcopy(card)
    card2["risk_level"] = "certain"
    with pytest.raises(ModelFlywheelContractError) as exc:
        validate_ability_card(card2)
    assert exc.value.code == "INVALID_CONTRACT"
    assert canonical_sha256({"b": 1, "a": 2}) == canonical_sha256({"a": 2, "b": 1})


def test_decision_trace_validation_guards_leakage_and_chosen_candidate():
    trace = _trace()
    validate_decision_trace(trace)
    leak = copy.deepcopy(trace)
    leak["context"]["verdict"] = "passed"
    with pytest.raises(ModelFlywheelContractError) as exc:
        validate_decision_trace(leak)
    assert "outcome-like" in str(exc.value)
    missing_chosen = copy.deepcopy(trace)
    missing_chosen["chosen"] = None
    with pytest.raises(ModelFlywheelContractError):
        validate_decision_trace(missing_chosen)
    labeled = copy.deepcopy(trace)
    labeled["trace_type"] = "labeled_example"
    labeled["chosen"] = None
    validate_decision_trace(labeled)


def test_export_legal_from_obs_fixture(tmp_path):
    pack = load_domain_pack(PACK_PATH)
    # Keep only the two abilities for which the fixture has snapshots; still a
    # valid domain pack because the recipes target existing decision points.
    pack_abilities = {a["ability_id"]: a for a in pack["abilities"]}
    selected = [pack_abilities["legal-research"], pack_abilities["contract-review"]]
    pack["abilities"] = selected
    validate_domain_pack(pack)
    pack_path = tmp_path / "model-pack.yaml"
    pack_path.write_text(yaml.safe_dump(pack, allow_unicode=True, sort_keys=False), encoding="utf-8")
    fixture_abilities = [
        {"ability_id": a["ability_id"], "version": str(a["version"]), "digest": a["digest"]}
        for a in selected
    ]

    export_dir = tmp_path / "export"
    export_dir.mkdir()
    snapshots = [
        _snapshot("contract-review", str(pack_abilities["contract-review"]["version"]), pack_abilities["contract-review"]["digest"], "合同审查"),
        _snapshot("legal-research", str(pack_abilities["legal-research"]["version"]), pack_abilities["legal-research"]["digest"], "法律检索与效力核查"),
    ]
    spawn = [
        _spawn("exec-fail", "failed", legal_abilities=fixture_abilities),
        _spawn("exec-pass", "passed", legal_abilities=fixture_abilities),
        _spawn("exec-non-legal", "passed", legal=False),
    ]
    for name, rows in [("ability_snapshots.jsonl", snapshots), ("spawn_executions.jsonl", spawn)]:
        with open(export_dir / name, "w", encoding="utf-8") as fh:
            for row in rows:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")

    out = tmp_path / "out"
    summary = export_legal(pack_path, export_dir, out)
    assert summary["ability_cards"]["written"] == 2
    assert summary["ability_cards"]["missing"] == []
    assert summary["datasets"][0]["decision_point"] == "legal.contract_review_spawn"
    assert summary["datasets"][0]["record_count"] == 2
    assert summary["datasets"][0]["ready"] is False
    assert any("sample_count_below_minimum" in r for r in summary["datasets"][0]["blocking_reasons"])
    assert any("label_class_below_minimum" in r for r in summary["datasets"][0]["blocking_reasons"])

    cards = read_jsonl(out / "ability_cards.jsonl")
    assert len(cards) == 2
    for card in cards:
        validate_ability_card(card)
        assert card["runtime_stats"]["n"] == 2
        assert card["runtime_stats"]["success_rate"] == 0.5

    traces = read_jsonl(out / "traces.legal.contract_review_spawn.jsonl")
    assert len(traces) == 2
    assert {t["outcome"]["status"] for t in traces} == {"passed", "failed"}
    for trace in traces:
        validate_decision_trace(trace)
        assert trace["candidate_set_complete"] is False
        assert trace["split"] in {"train", "calibration", "validation", "test"}
        assert trace["context"]["ability_count"] == 2
        assert "verdict" not in trace["context"]
        assert trace["provenance"]["dataset_tier"] == "observed"
        assert trace["outcome"]["label_source"] == "facet.work_record.work_verdict"

    manifest = json.loads((out / "dataset_manifest.legal.contract_review_spawn.json").read_text(encoding="utf-8"))
    assert manifest["schema"] == DATASET_MANIFEST_SCHEMA
    validate_dataset_manifest(manifest)
    assert manifest["record_count"] == 2
    assert sum(manifest["split_counts"].values()) == 2
    assert manifest["digest"] == dataset_manifest_digest(manifest)


def test_build_judge_c_traces_keeps_label_out_of_context(tmp_path):
    pack = load_domain_pack(PACK_PATH)
    rows = [
        {
            "legal_base": {"source": "民法典 第509条", "text": "当事人应当按照约定全面履行自己的义务。"},
            "clause_text": {"body": "乙方应在约定期限内交付货物。", "section": "第3条"},
            "verdict": "pass",
            "reasoning": {"justification": "条款符合履行规则", "citation": ["民法典 第509条"]},
            "provenance": {"reviewer": "human", "annotated_by": "tester"},
            "tier": "gold",
            "contract_type": "sale",
        },
        {
            "legal_base": {"source": "民法典 第577条", "text": "当事人一方不履行合同义务的，应当承担违约责任。"},
            "clause_text": {"body": "任何一方不得追究违约责任。", "section": "第8条"},
            "verdict": "fail",
            "reasoning": {"justification": "排除违约责任违反强制性规定", "citation": ["民法典 第577条"]},
            "provenance": {"reviewer": "ai_reviewer", "annotated_by": "tester"},
            "tier": "gold",
            "contract_type": "sale",
        },
    ]
    traces, stats = build_judge_c_traces(pack, rows)
    assert stats["matched"] == 2
    assert len(traces) == 2
    for trace in traces:
        validate_decision_trace(trace)
        assert trace["trace_type"] == "labeled_example"
        assert trace["chosen"] is None
        assert "verdict" not in trace["context"]
        assert "reasoning" not in trace["context"]
        assert trace["outcome"]["label"] in {"pass", "fail"}
        assert trace["outcome"]["label_source"] in {"human", "ai_reviewer"}
        assert trace["provenance"]["dataset_tier"] == "gold"
        assert trace["provenance"]["training_eligibility"] is True
    assert traces[0]["outcome"]["label"] == "pass"
    assert traces[1]["outcome"]["label"] == "fail"


def test_split_for_group_is_deterministic_and_bounded():
    a = split_for_group("legal.contract_review_spawn", "task:t1", DEFAULT_SPLIT_SEED)
    b = split_for_group("legal.contract_review_spawn", "task:t1", DEFAULT_SPLIT_SEED)
    assert a == b
    assert a in {"train", "calibration", "validation", "test"}
    all_splits = {split_for_group("dp", f"task:{i}") for i in range(100)}
    assert all_splits == {"train", "calibration", "validation", "test"}
