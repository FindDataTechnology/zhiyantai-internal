"""Tests for synthetic fixtures, integrity gates and end-to-end training."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from src.bench.model_flywheel.contracts import (
    DATASET_TIERS,
    dataset_manifest_digest,
    validate_dataset_manifest,
    validate_decision_trace,
)
from src.bench.model_flywheel.legal_exporter import file_sha256, load_domain_pack, read_jsonl
from src.bench.model_flywheel.synthetic import (
    SYNTHETIC_SOURCE_SYSTEM,
    SYNTHETIC_WARNING,
    build_synthetic_traces,
    generate_synthetic_dataset,
    select_binary_decision_point,
)
from src.bench.model_flywheel.trainer import (
    FEATURE_VERSION,
    ModelTrainingError,
    load_verified_dataset,
    predict_baseline,
    trace_text,
    train_baseline,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
FINANCE_PACK = REPO_ROOT / "domains/finance-workbench/model-pack.yaml"
LAW_PACK = REPO_ROOT / "domains/law-workbench/model-pack.yaml"


def _rewrite_dataset(manifest_path: Path, trace_path: Path, traces: list[dict], manifest: dict) -> None:
    trace_path.write_text(
        "\n".join(json.dumps(t, ensure_ascii=False, sort_keys=True) for t in traces) + "\n",
        encoding="utf-8",
    )
    manifest["source_files"] = [{"path": trace_path.name, "sha256": file_sha256(trace_path), "rows": len(traces)}]
    manifest["digest"] = dataset_manifest_digest(manifest)
    validate_dataset_manifest(manifest)
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def test_synthetic_fixture_contract_is_explicit_and_deterministic():
    assert "synthetic" in DATASET_TIERS
    pack = load_domain_pack(FINANCE_PACK)
    dp = select_binary_decision_point(pack)
    assert dp["id"] == "finance.analysis_spawn_outcome"

    traces, dp2 = build_synthetic_traces(pack, records=24, seed="contract-test", noise_rate=0.0)
    traces_again, _ = build_synthetic_traces(pack, records=24, seed="contract-test", noise_rate=0.0)
    assert dp2["id"] == dp["id"]
    assert traces == traces_again
    assert len(traces) == 24
    assert {t["outcome"]["label"] for t in traces} == {"passed", "failed"}
    groups = [t["provenance"]["split_group"] for t in traces]
    assert len(set(groups)) == len(groups)

    for trace in traces:
        validate_decision_trace(trace)
        assert trace["trace_type"] == "decision"
        assert trace["chosen"] is not None
        assert trace["candidate_set_complete"] is True
        assert trace["provenance"]["dataset_tier"] == "synthetic"
        assert trace["provenance"]["source_system"] == SYNTHETIC_SOURCE_SYSTEM
        assert trace["outcome"]["label_source"] == "synthetic_fixture"
        assert trace["outcome"]["evidence_refs"][0] not in trace_text(trace)
        assert trace["outcome"]["label"] not in trace_text(trace)
        assert all(key not in trace["context"] for key in ("outcome", "verdict", "label", "result"))


def test_synthetic_finance_dataset_trains_as_experimental_even_when_gate_ready(tmp_path):
    summary = generate_synthetic_dataset(FINANCE_PACK, tmp_path / "synthetic", records=600, seed="synthetic-v1")
    assert summary["synthetic"] is True
    assert summary["warning"] == SYNTHETIC_WARNING
    assert summary["schema"] == "model_flywheel_synthetic_summary.v1"
    assert summary["domain_id"] == "finance-workbench"
    assert summary["decision_point"] == "finance.analysis_spawn_outcome"
    assert summary["records"] == 600
    assert summary["ready"] is True
    assert summary["blocking_reasons"] == []
    assert set(summary["label_counts"]) == {"passed", "failed"}
    assert sum(summary["split_counts"].values()) == 600

    manifest_path = Path(summary["manifest"])
    trace_path = Path(summary["trace_file"])
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    validate_dataset_manifest(manifest)
    assert manifest["tier_counts"] == {"synthetic": 600}
    assert manifest["ready"] is True
    traces = read_jsonl(trace_path)
    assert len(traces) == 600
    assert all(t["provenance"]["dataset_tier"] == "synthetic" for t in traces)

    out = tmp_path / "model"
    artifact = train_baseline(manifest_path, out)
    assert artifact["data_gate_ready"] is True
    assert artifact["feature_version"] == FEATURE_VERSION
    assert all(not tok.isdigit() for tok in artifact["vocab"])
    assert all(
        not (len(tok) >= 8 and all(ch in "0123456789abcdef" for ch in tok))
        for tok in artifact["vocab"]
    )
    assert artifact["synthetic_only"] is True
    assert artifact["deployment_status"] == "experimental_only"
    assert artifact["production_eligible"] is False
    assert any("synthetic_fixture_only" in reason for reason in artifact["blocking_reasons"])
    assert artifact["training_summary"]["calibration"]["status"] == "fitted"
    assert artifact["training_summary"]["calibration_n"] >= 2
    assert artifact["eval"]["status"] == "evaluated"
    assert artifact["eval"]["caveats"] == []
    assert artifact["eval"]["n"] >= 20
    assert artifact["eval"]["confusion"]["tp"] > 0
    assert artifact["eval"]["confusion"]["tn"] > 0
    assert artifact["eval"]["accuracy"] > artifact["eval"]["majority_baseline"]
    assert artifact["eval"]["brier"] < 0.12
    assert artifact["eval"]["ece"] < 0.1

    report = json.loads((out / "eval_report.json").read_text(encoding="utf-8"))
    assert report["synthetic_only"] is True
    assert report["deployment_status"] == "experimental_only"
    assert report["production_eligible"] is False
    assert any("synthetic_fixture_only" in reason for reason in report["blocking_reasons"])

    test_trace = next(t for t in traces if t["split"] == "test")
    prediction = predict_baseline(artifact, test_trace)
    assert prediction["synthetic_only"] is True
    assert prediction["deployment_status"] == "experimental_only"
    assert prediction["production_eligible"] is False
    assert prediction["model_digest"] == artifact["digest"]
    assert 0.0 <= prediction["probability_positive"] <= 1.0


def test_synthetic_law_clause_verdict_uses_another_decision_point(tmp_path):
    summary = generate_synthetic_dataset(
        LAW_PACK,
        tmp_path / "law-synthetic",
        decision_point="legal.contract_clause_verdict",
        records=240,
        seed="law-synthetic-v1",
    )
    assert summary["domain_id"] == "law-workbench"
    assert summary["decision_point"] == "legal.contract_clause_verdict"
    assert summary["records"] == 240
    assert summary["ready"] is True
    manifest = json.loads(Path(summary["manifest"]).read_text(encoding="utf-8"))
    validate_dataset_manifest(manifest)
    traces = read_jsonl(Path(summary["trace_file"]))
    assert {t["outcome"]["label"] for t in traces} == {"pass", "fail"}
    assert {t["outcome"]["status"] for t in traces} == {"passed", "failed"}
    assert manifest["tier_counts"] == {"synthetic": 240}
    assert manifest["decision_point"] == "legal.contract_clause_verdict"
    for trace in traces:
        validate_decision_trace(trace)
        assert trace["provenance"]["dataset_tier"] == "synthetic"


def test_planned_finance_decision_point_stays_blocked_by_instrumentation_gate(tmp_path):
    pack = yaml.safe_load(FINANCE_PACK.read_text(encoding="utf-8"))
    target = next(dp for dp in pack["decision_points"] if dp["id"] == "finance.investment_claim_verdict")
    target["instrumentation_status"] = "planned"
    planned_pack = tmp_path / "finance-planned-pack.yaml"
    planned_pack.write_text(yaml.safe_dump(pack, allow_unicode=True, sort_keys=False), encoding="utf-8")
    summary = generate_synthetic_dataset(
        planned_pack,
        tmp_path / "planned",
        decision_point="finance.investment_claim_verdict",
        records=240,
        seed="planned-test",
    )
    assert summary["decision_point"] == "finance.investment_claim_verdict"
    assert summary["records"] == 240
    assert summary["ready"] is False
    assert any("instrumentation_not_active" in reason for reason in summary["blocking_reasons"])
    manifest = json.loads(Path(summary["manifest"]).read_text(encoding="utf-8"))
    validate_dataset_manifest(manifest)
    assert manifest["ready"] is False
    assert manifest["blocking_reasons"] == ["instrumentation_not_active: planned"]


def test_train_baseline_rejects_mixed_synthetic_and_observed_data(tmp_path):
    summary = generate_synthetic_dataset(FINANCE_PACK, tmp_path / "mixed", records=400, seed="mixed-test")
    manifest_path = Path(summary["manifest"])
    trace_path = Path(summary["trace_file"])
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    traces = read_jsonl(trace_path)
    traces[0]["provenance"]["dataset_tier"] = "observed"
    manifest["tier_counts"] = {"synthetic": 399, "observed": 1}
    _rewrite_dataset(manifest_path, trace_path, traces, manifest)

    with pytest.raises(ModelTrainingError) as exc:
        train_baseline(manifest_path, tmp_path / "mixed-out")
    assert exc.value.code == "SYNTHETIC_DATA_MIXED"


@pytest.mark.parametrize("field", ["tier_counts", "label_counts", "split_counts"])
def test_manifest_count_mismatch_is_rejected(tmp_path, field):
    summary = generate_synthetic_dataset(FINANCE_PACK, tmp_path / field, records=40, seed="count-test")
    manifest_path = Path(summary["manifest"])
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if field == "tier_counts":
        manifest[field] = {"observed": 40}
    elif field == "label_counts":
        manifest[field] = {"passed": 39, "failed": 1}
    else:
        manifest[field] = {"train": 35, "test": 5}
    manifest["digest"] = dataset_manifest_digest(manifest)
    validate_dataset_manifest(manifest)
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    with pytest.raises(ModelTrainingError) as exc:
        load_verified_dataset(manifest_path)
    assert exc.value.code == f"DATASET_{field.upper()}_MISMATCH"


def test_split_group_leakage_is_rejected(tmp_path):
    summary = generate_synthetic_dataset(FINANCE_PACK, tmp_path / "leak", records=120, seed="leak-test")
    manifest_path = Path(summary["manifest"])
    trace_path = Path(summary["trace_file"])
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    traces = read_jsonl(trace_path)
    test_trace = next(t for t in traces if t["split"] == "test")
    train_trace = next(t for t in traces if t["split"] == "train")
    train_trace["provenance"]["split_group"] = test_trace["provenance"]["split_group"]
    _rewrite_dataset(manifest_path, trace_path, traces, manifest)

    with pytest.raises(ModelTrainingError) as exc:
        load_verified_dataset(manifest_path)
    assert exc.value.code == "SPLIT_GROUP_LEAKAGE"
    assert exc.value.details["leaked_groups"]


def test_generate_synthetic_cli_end_to_end(tmp_path):
    out_dir = tmp_path / "cli-synthetic"
    gen = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts/model_flywheel.py"),
            "generate-synthetic",
            "--pack",
            str(FINANCE_PACK),
            "--out",
            str(out_dir),
            "--records",
            "240",
            "--seed",
            "cli-synthetic-v1",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert gen.returncode == 0, gen.stderr
    gen_payload = json.loads(gen.stdout)
    assert gen_payload["synthetic"] is True
    assert gen_payload["ready"] is True
    assert gen_payload["records"] == 240

    train = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts/model_flywheel.py"),
            "train-baseline",
            "--manifest",
            gen_payload["manifest"],
            "--out",
            str(tmp_path / "cli-model"),
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert train.returncode == 0, train.stderr
    train_payload = json.loads(train.stdout)
    assert train_payload["ok"] is True
    assert train_payload["synthetic_only"] is True
    assert train_payload["deployment_status"] == "experimental_only"
    assert train_payload["production_eligible"] is False
    assert train_payload["data_gate_ready"] is True
