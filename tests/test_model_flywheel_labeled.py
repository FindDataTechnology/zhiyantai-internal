"""Tests for the generic labeled-examples collector (pattern semantic DPs)."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from src.bench.model_flywheel.contracts import validate_decision_trace
from src.bench.model_flywheel.labeled_exporter import (
    LABELED_EXPORT_SCHEMA,
    export_labeled_pack,
    select_labeled_decision_point,
)
from src.bench.model_flywheel.legal_exporter import (
    ModelFlywheelExportError,
    load_domain_pack,
)
from src.bench.model_flywheel.trainer import train_baseline

REPO_ROOT = Path(__file__).resolve().parents[1]
EDUCATION_PACK = REPO_ROOT / "domains/education/model-pack.yaml"


def _row(idx: int, label: str, **overrides) -> dict:
    row = {
        "example_id": f"edu-ground-{idx:03d}",
        "task_id": f"task-{idx:03d}",
        "tenant_id": "tenant-education",
        "occurred_at": "2027-01-01T00:00:00Z",
        "context": {
            "query": f"查找第 {idx} 个课程的授权资料",
            "returned_items": [{"item_id": f"item-{idx}", "title": "许可目录条目", "license_tier": "allowed"}],
            "provenance": [f"catalog://item-{idx}"],
            "license_tier": "allowed",
            "freshness": "2026-12-31",
            "coverage": "complete",
        },
        "label": label,
        "label_source": "human",
        "dataset_tier": "gold",
        "evidence_refs": [f"catalog://item-{idx}"],
    }
    row.update(overrides)
    return row


def _write_rows(path: Path, rows: list[dict]) -> None:
    path.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n", encoding="utf-8")


def _export_one(tmp_path: Path, row: dict, *, decision_point: str | None = None) -> dict:
    input_path = tmp_path / "labels.jsonl"
    _write_rows(input_path, [row])
    return export_labeled_pack(EDUCATION_PACK, input_path, tmp_path / "out", decision_point=decision_point)


def _education_active_pack(tmp_path: Path) -> Path:
    pack = yaml.safe_load(EDUCATION_PACK.read_text(encoding="utf-8"))
    target = next(dp for dp in pack["decision_points"] if dp["id"] == "education.retrieval_grounding_verdict")
    target["instrumentation_status"] = "active"
    pack_path = tmp_path / "education-active-pack.yaml"
    pack_path.write_text(yaml.safe_dump(pack, allow_unicode=True, sort_keys=False), encoding="utf-8")
    return pack_path


def _education_planned_pack(tmp_path: Path) -> Path:
    pack = yaml.safe_load(EDUCATION_PACK.read_text(encoding="utf-8"))
    target = next(dp for dp in pack["decision_points"] if dp["id"] == "education.retrieval_grounding_verdict")
    target["instrumentation_status"] = "planned"
    pack_path = tmp_path / "education-planned-pack.yaml"
    pack_path.write_text(yaml.safe_dump(pack, allow_unicode=True, sort_keys=False), encoding="utf-8")
    return pack_path


def test_collect_labeled_exports_planned_pattern_dp_honestly(tmp_path):
    rows = [_row(i, "pass" if i % 2 == 0 else "fail") for i in range(6)]
    input_path = tmp_path / "education-grounding.jsonl"
    out = tmp_path / "export"
    _write_rows(input_path, rows)

    summary = export_labeled_pack(_education_planned_pack(tmp_path), input_path, out)
    assert summary["schema"] == LABELED_EXPORT_SCHEMA
    assert summary["decision_point"] == "education.retrieval_grounding_verdict"
    assert summary["record_count"] == 6
    assert summary["stats"] == {"scanned": 6, "matched": 6, "skipped_duplicate": 0}
    assert summary["ready"] is False
    assert "instrumentation_not_active: planned" in summary["blocking_reasons"]
    assert any("sample_count_below_minimum: 6 < 200" in r for r in summary["blocking_reasons"])

    manifest = json.loads(Path(summary["manifest"]).read_text(encoding="utf-8"))
    assert manifest["decision_point"] == "education.retrieval_grounding_verdict"
    assert manifest["record_count"] == 6
    assert manifest["label_counts"] == {"fail": 3, "pass": 3}
    assert manifest["tier_counts"] == {"gold": 6}
    assert manifest["label_sources"] == {"human": 6}
    assert manifest["ready"] is False

    traces = [json.loads(line) for line in Path(summary["trace_file"]).read_text(encoding="utf-8").splitlines() if line]
    assert len(traces) == 6
    for trace in traces:
        validate_decision_trace(trace)
        assert trace["trace_type"] == "labeled_example"
        assert trace["decision_point"] == "education.retrieval_grounding_verdict"
        assert trace["chosen"] is None
        assert trace["outcome"]["label"] in ("pass", "fail")
        assert trace["provenance"]["dataset_tier"] == "gold"
        assert trace["provenance"]["training_eligibility"] is True
        assert "label" not in trace["context"]
        assert "verdict" not in trace["context"]


def test_collect_labeled_active_dp_reaches_ready_and_trains_shadow_only(tmp_path):
    pack_path = EDUCATION_PACK
    rows = []
    for i in range(200):
        label = "pass" if i % 2 == 0 else "fail"
        row = _row(i, label)
        if i % 3 == 0:
            row["label_source"] = "ai_reviewer"
            row["dataset_tier"] = "silver"
        rows.append(row)
    input_path = tmp_path / "education-active.jsonl"
    _write_rows(input_path, rows)

    summary = export_labeled_pack(pack_path, input_path, tmp_path / "export")
    assert summary["record_count"] == 200
    assert summary["ready"] is True
    assert summary["blocking_reasons"] == []
    manifest = json.loads(Path(summary["manifest"]).read_text(encoding="utf-8"))
    assert manifest["label_counts"] == {"fail": 100, "pass": 100}
    assert manifest["label_sources"] == {"ai_reviewer": 67, "human": 133}
    assert manifest["tier_counts"] == {"gold": 133, "silver": 67}

    semantic = summary["semantic_verifiers"]
    assert semantic["implemented"] is True
    assert semantic["agreement"]["agree"] == 100
    assert semantic["agreement"]["disagree"] == 100
    for result in semantic["by_verifier"].values():
        assert result["status"] == "passed"
        assert result["passed"] == 200
        assert result["failed"] == 0
    traces = [json.loads(line) for line in Path(summary["trace_file"]).read_text(encoding="utf-8").splitlines() if line]
    assert all(trace["provenance"]["semantic_verifier_verdict"] == "passed" for trace in traces)
    assert all(len(trace["provenance"]["semantic_verifiers"]) == 3 for trace in traces)
    assert all(trace["provenance"]["semantic_verifiers"][0]["schema"] == "semantic_verifier_result.v1" for trace in traces)

    artifact = train_baseline(Path(summary["manifest"]), tmp_path / "model")
    assert artifact["deployment_status"] == "shadow_eligible"
    assert artifact["production_eligible"] is False
    assert artifact["data_gate_ready"] is True
    assert artifact.get("synthetic_only") is not True


def test_collect_labeled_deduplicates_example_id(tmp_path):
    rows = [_row(1, "pass"), _row(1, "fail", task_id="task-other")]
    input_path = tmp_path / "dupes.jsonl"
    _write_rows(input_path, rows)
    summary = export_labeled_pack(EDUCATION_PACK, input_path, tmp_path / "out")
    assert summary["record_count"] == 1
    assert summary["stats"] == {"scanned": 2, "matched": 1, "skipped_duplicate": 1}


@pytest.mark.parametrize(
    ("mutate", "decision_point", "expected_code"),
    [
        (
            lambda r: r.update(context={"query": "x", "returned_items": [{"title": "y", "verdict": "pass"}]}),
            None,
            "LABEL_LEAKAGE_IN_CONTEXT",
        ),
        (lambda r: r.update(context={"query": "x", "reasoning": "should not leak"}), None, "LABEL_LEAKAGE_IN_CONTEXT"),
        (lambda r: r.update(label="maybe"), None, "INVALID_LABELED_EXAMPLE"),
        (lambda r: r.update(label_source="machine_self_eval"), None, "LABEL_NOT_TRAINING_ELIGIBLE"),
        (lambda r: r.update(dataset_tier="raw"), None, "LABEL_NOT_TRAINING_ELIGIBLE"),
        (lambda r: r.update(evidence_refs=[]), None, "LABEL_EVIDENCE_REQUIRED"),
        (lambda r: r.update(label_source="unlisted_source"), None, "INVALID_LABELED_EXAMPLE"),
        (lambda r: None, "education.spawn_outcome", "WRONG_DECISION_POINT_KIND"),
        (lambda r: None, "education.no_such_dp", "UNKNOWN_DECISION_POINT"),
    ],
)
def test_collect_labeled_rejects_invalid_or_leaky_rows(tmp_path, mutate, decision_point, expected_code):
    row = _row(1, "pass")
    assert mutate(row) is None
    with pytest.raises(ModelFlywheelExportError) as excinfo:
        _export_one(tmp_path, row, decision_point=decision_point)
    assert excinfo.value.code == expected_code


def test_select_labeled_decision_point_defaults_and_rejects_missing():
    pack = load_domain_pack(EDUCATION_PACK)
    dp = select_labeled_decision_point(pack)
    assert dp["id"] == "education.retrieval_grounding_verdict"

    law_pack = load_domain_pack(REPO_ROOT / "domains/law-workbench/model-pack.yaml")
    assert select_labeled_decision_point(law_pack)["id"] == "legal.contract_clause_verdict"

    no_labeled = {"decision_points": [d for d in pack["decision_points"] if d["id"] == "education.spawn_outcome"]}
    with pytest.raises(ModelFlywheelExportError) as excinfo:
        select_labeled_decision_point(no_labeled)
    assert excinfo.value.code == "NO_LABELED_DECISION_POINT"


def test_collect_labeled_cli_end_to_end(tmp_path):
    input_path = tmp_path / "labels.jsonl"
    _write_rows(input_path, [_row(i, "pass" if i % 2 == 0 else "fail") for i in range(3)])
    out = tmp_path / "export"
    completed = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts/model_flywheel.py"),
            "collect-labeled",
            "--pack",
            str(EDUCATION_PACK),
            "--decision-point",
            "education.retrieval_grounding_verdict",
            "--input",
            str(input_path),
            "--out",
            str(out),
        ],
        capture_output=True,
        text=True,
        cwd=str(REPO_ROOT),
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    payload = json.loads(completed.stdout)
    assert payload["record_count"] == 3
    assert payload["ready"] is False
    assert not any("instrumentation_not_active" in reason for reason in payload["blocking_reasons"])
    assert payload["semantic_verifiers"]["implemented"] is True
    assert payload["semantic_verifiers"]["refs"] == [
        "retrieval-grounding-check",
        "catalog-license-policy",
        "source-freshness-check",
    ]
    assert (out / "dataset_manifest.education.retrieval_grounding_verdict.json").exists()

    wrong = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts/model_flywheel.py"),
            "collect-labeled",
            "--pack",
            str(EDUCATION_PACK),
            "--decision-point",
            "education.spawn_outcome",
            "--input",
            str(input_path),
            "--out",
            str(tmp_path / "wrong-out"),
        ],
        capture_output=True,
        text=True,
        cwd=str(REPO_ROOT),
        check=False,
    )
    assert wrong.returncode == 1
    error = json.loads(wrong.stdout)
    assert error["ok"] is False
    assert error["error"]["code"] == "WRONG_DECISION_POINT_KIND"
