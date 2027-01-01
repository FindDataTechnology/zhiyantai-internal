"""Tests for deterministic semantic verifiers on pattern-level decision points."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest
import yaml

from src.bench.model_flywheel.labeled_exporter import export_labeled_pack
from src.bench.model_flywheel.legal_exporter import load_domain_pack
from src.bench.model_flywheel.verifiers import (
    SEMANTIC_VERIFIER_SCHEMA,
    SEMANTIC_VERIFIERS,
    evaluate_semantic_verifiers,
    is_verifier_implemented,
    run_semantic_verifier,
)

REPO_ROOT = Path(__file__).resolve().parents[1]

BASE_CONTEXTS = {
    "analysis": {
        "analysis_object": "2026Q3 毛利率变化",
        "metrics_and_definitions": {"gross_margin": "毛利率 = (营收-成本)/营收"},
        "evidence_refs": ["report://2026Q3#gross-margin"],
        "calculation_refs": ["script://calc_gross_margin.py"],
        "conclusion": "毛利率同比提升 1.2pct",
        "risk_disclosure": "口径变更与一次性收益未调整",
        "reproduction_check": {"status": "passed"},
    },
    "retrieval": {
        "query": "查找高中数学导数授权讲义",
        "returned_items": [{"item_id": "item-1", "source_ref": "catalog://item-1", "license_tier": "allowed"}],
        "provenance": ["catalog://item-1#v3"],
        "license_tier": "allowed",
        "freshness": "2026-12-31",
        "coverage": "complete",
    },
    "transaction": {
        "entity_state": "invoice_issued",
        "event": {"type": "receipt_posted", "id": "evt-1"},
        "idempotency_key": "idem-20270102-001",
        "external_receipts": [{"receipt_id": "rcpt-1", "amount": 100.0}],
        "ledger_entries": [{"entry_id": "led-1", "amount": 100.0}],
        "reconciliation_diff": 0,
        "transition_valid": True,
        "reconciliation": {"status": "matched"},
    },
    "execution": {
        "task_spec": "渲染 30 秒竖屏宣传片",
        "artifact_manifest": [{"path": "out/final.mp4", "bytes": 1082000}],
        "execution_receipt": {"receipt_id": "rcpt-1", "status": "completed"},
        "permission_scope": "sandbox:video-render",
        "permission_check": {"status": "passed"},
        "quota": {"exceeded": False},
    },
    "surface": {
        "entry_url": "https://facet.example.test/pack/model-training",
        "link_status": "reachable",
        "capability_list": [{"id": "cap-1", "state": "delivered"}],
        "copy_claims": [
            {
                "capability_id": "cap-1",
                "state": "delivered",
                "claimed_state": "delivered",
                "evidence_refs": ["repo://manifest#cap-1"],
            }
        ],
        "as_of": "2027-01-02",
        "consistency_status": "passed",
    },
    "finance": {
        "ticker_or_industry": "600519.SH",
        "thesis": "高端白酒批价与渠道库存改善",
        "evidence_refs": ["report://2026Q3-600519#inventory"],
        "data_vintage": "2026Q3",
        "valuation_assumptions": {"discount_rate": 0.09},
        "risk_disclosure": "批价波动与政策风险",
        "point_in_time_check": {"status": "passed"},
    },
}


def _mutated(base: str, **changes) -> dict:
    context = copy.deepcopy(BASE_CONTEXTS[base])
    for key, value in changes.items():
        if value is _DELETE:
            context.pop(key, None)
        else:
            context[key] = value
    return context


_DELETE = object()


CASES = [
    (
        "analysis-evidence-completeness",
        "analysis",
        lambda: _mutated("analysis", evidence_refs=[]),
    ),
    (
        "analysis-reproducible-calculation",
        "analysis",
        lambda: _mutated("analysis", reproduction_check={"status": "failed"}),
    ),
    (
        "leakage-precheck-context",
        "analysis",
        lambda: _mutated("analysis", nested={"outcome": "passed"}),
    ),
    (
        "retrieval-grounding-check",
        "retrieval",
        lambda: _mutated("retrieval", returned_items=[]),
    ),
    (
        "catalog-license-policy",
        "retrieval",
        lambda: _mutated("retrieval", license_tier="unknown"),
    ),
    (
        "source-freshness-check",
        "retrieval",
        lambda: _mutated("retrieval", freshness_status="stale"),
    ),
    (
        "transaction-state-transition-check",
        "transaction",
        lambda: _mutated("transaction", skip_irreversible_point=True),
    ),
    (
        "ledger-reconciliation-check",
        "transaction",
        lambda: _mutated("transaction", reconciliation_diff=12.5),
    ),
    (
        "transaction-idempotency-evidence",
        "transaction",
        lambda: _mutated("transaction", idempotency_key=_DELETE),
    ),
    (
        "artifact-acceptance-check",
        "execution",
        lambda: _mutated("execution", artifact_manifest=[]),
    ),
    (
        "execution-receipt-evidence",
        "execution",
        lambda: _mutated("execution", execution_receipt={"receipt_id": "rcpt-1", "status": "failed"}),
    ),
    (
        "permission-quota-check",
        "execution",
        lambda: _mutated("execution", quota_exceeded=True),
    ),
    (
        "entry-link-reachability",
        "surface",
        lambda: _mutated("surface", link_status="unreachable"),
    ),
    (
        "copy-consistency-check",
        "surface",
        lambda: _mutated("surface", copy_claims=[{"capability_id": "cap-x", "state": "delivered"}]),
    ),
    (
        "public-claims-evidence",
        "surface",
        lambda: _mutated("surface", as_of=_DELETE),
    ),
    (
        "finance-evidence-completeness",
        "finance",
        lambda: _mutated("finance", thesis=""),
    ),
    (
        "finance-point-in-time-check",
        "finance",
        lambda: _mutated("finance", future_data_used=True),
    ),
    (
        "leakage-reground-check",
        "finance",
        lambda: _mutated("finance", reasoning="label leaked"),
    ),
]


@pytest.mark.parametrize(("verifier_id", "base", "make_failing"), CASES)
def test_semantic_verifier_passes_clean_context_and_flags_failing_context(verifier_id, base, make_failing):
    assert verifier_id in SEMANTIC_VERIFIERS
    passed = run_semantic_verifier(verifier_id, copy.deepcopy(BASE_CONTEXTS[base]))
    assert passed["schema"] == SEMANTIC_VERIFIER_SCHEMA
    assert passed["verifier_id"] == verifier_id
    assert passed["status"] == "passed"
    assert passed["reason_codes"] == []

    failed = run_semantic_verifier(verifier_id, make_failing())
    assert failed["status"] == "failed"
    assert failed["reason_codes"]


def test_all_18_semantic_verifiers_are_registered_unique():
    assert len(SEMANTIC_VERIFIERS) == 18
    assert len(set(SEMANTIC_VERIFIERS)) == 18
    assert all(is_verifier_implemented(vid) for vid in SEMANTIC_VERIFIERS)


def test_evaluate_semantic_verifiers_aggregates_and_marks_unknown():
    passed = evaluate_semantic_verifiers(
        ["retrieval-grounding-check", "catalog-license-policy", "source-freshness-check"],
        copy.deepcopy(BASE_CONTEXTS["retrieval"]),
    )
    assert passed["verdict"] == "passed"
    assert passed["failed_verifiers"] == []

    failed = evaluate_semantic_verifiers(
        ["retrieval-grounding-check", "catalog-license-policy"],
        _mutated("retrieval", returned_items=[]),
    )
    assert failed["verdict"] == "failed"
    assert failed["failed_verifiers"] == ["retrieval-grounding-check"]

    unknown = evaluate_semantic_verifiers(["not-implemented-verifier"], copy.deepcopy(BASE_CONTEXTS["retrieval"]))
    assert unknown["verdict"] == "unknown"
    assert unknown["results"][0]["status"] == "unimplemented"


def test_every_domain_pack_semantic_decision_point_is_active_and_backed_by_code():
    packs = sorted((REPO_ROOT / "domains").glob("*/model-pack.yaml"))
    assert len(packs) == 15  # law covers serious-text; finance covers investment-research/securities-trading
    active_domains = set()
    for pack_path in packs:
        pack = load_domain_pack(pack_path)
        for dp in pack["decision_points"]:
            if dp.get("source_kind") != "labeled_examples":
                continue
            if dp["id"] == "legal.contract_clause_verdict":
                # Legal has its own active quadruple exporter/verifiers (legal_exporter.py); not in the pattern registry.
                continue
            refs = dp.get("verifier_refs") or []
            assert refs, f"{dp['id']} has no verifier_refs"
            assert all(is_verifier_implemented(vid) for vid in refs), f"{dp['id']} has unimplemented verifiers {refs}"
            assert dp["instrumentation_status"] == "active", f"{dp['id']} should be active after verifier implementation"
            active_domains.add(pack["domain_id"])
    assert len(active_domains) == 14  # 13 pattern-scaffolded packs + finance-workbench; law is already active


def test_collect_labeled_records_verifier_disagreement_without_dropping_gold_row(tmp_path):
    education_pack = REPO_ROOT / "domains/education/model-pack.yaml"
    row = {
        "example_id": "edu-verifier-disagree-1",
        "task_id": "task-disagree-1",
        "context": _mutated("retrieval", coverage="none", source_unavailable=True),
        "label": "pass",
        "label_source": "human",
        "dataset_tier": "gold",
        "evidence_refs": ["catalog://item-1"],
    }
    input_path = tmp_path / "labels.jsonl"
    input_path.write_text(json.dumps(row, ensure_ascii=False) + "\n", encoding="utf-8")
    summary = export_labeled_pack(education_pack, input_path, tmp_path / "out")
    assert summary["record_count"] == 1
    semantic = summary["semantic_verifiers"]
    assert semantic["implemented"] is True
    assert semantic["agreement"] == {"agree": 0, "disagree": 1, "unknown": 0}
    assert "failed" in {v["status"] for v in semantic["by_verifier"].values()}
    trace = json.loads(Path(summary["trace_file"]).read_text(encoding="utf-8").strip())
    assert trace["outcome"]["label"] == "pass"
    assert trace["provenance"]["semantic_verifier_verdict"] == "failed"
    assert any(
        r["verifier_id"] == "retrieval-grounding-check" and r["status"] == "failed"
        for r in trace["provenance"]["semantic_verifiers"]
    )
