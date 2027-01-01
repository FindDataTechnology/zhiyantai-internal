"""Tests for the pure-Python baseline decision trainer (model_flywheel)."""

from __future__ import annotations

import copy
import hashlib
import json
import subprocess
import sys
from pathlib import Path

import pytest

from src.bench.model_flywheel.contracts import (
    DATASET_MANIFEST_SCHEMA,
    DECISION_TRACE_SCHEMA,
    canonical_sha256,
    dataset_manifest_digest,
    validate_dataset_manifest,
    validate_decision_trace,
)
from src.bench.model_flywheel.trainer import (
    FEATURE_VERSION,
    MODEL_ARTIFACT_SCHEMA,
    ModelTrainingError,
    load_verified_dataset,
    predict_baseline,
    trace_features,
    trace_text,
    train_baseline,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
MANIFEST_PATH = REPO_ROOT / "domains/law-workbench/model-pack.yaml"


def _trace(idx: int, label: str, split: str, text: str) -> dict:
    return {
        "schema": DECISION_TRACE_SCHEMA,
        "decision_id": f"legal.contract_clause_verdict:sample-{idx}",
        "trace_type": "labeled_example",
        "decision_point": "legal.contract_clause_verdict",
        "domain": "law-workbench",
        "task_id": f"task-{idx}",
        "tenant_id": "default",
        "occurred_at": "2027-01-01T00:00:00Z",
        "policy_version": "judge_c.v1",
        "model_version": None,
        "context": {
            "legal_base": {"source": "民法典 第509条", "text": "当事人应当按照约定全面履行自己的义务。"},
            "clause_text": text,
            "contract_type": "sale",
        },
        "candidates": [{"candidate_id": "pass", "kind": "label"}, {"candidate_id": "fail", "kind": "label"}],
        "candidate_set_complete": True,
        "chosen": None,
        "outcome": {
            "status": "passed" if label == "pass" else "failed",
            "label": label,
            "label_source": "human",
            "evidence_refs": [f"judge_c:sample-{idx}"],
            "failure_class": None if label == "pass" else "clause_violation",
            "cost_usd": None,
            "latency_ms": None,
            "human_override": None,
            "observed_at": "2027-01-01T00:00:00Z",
        },
        "provenance": {
            "source_system": "judge_c",
            "source_ref": f"judge_c.jsonl#{idx}",
            "dataset_tier": "gold",
            "training_eligibility": True,
            "split_group": f"group:{idx}",
        },
        "split": split,
    }


def _dataset(tmp_path: Path, *, ready: bool = False) -> tuple[Path, Path]:
    rows = []
    pass_texts = [
        "乙方应在约定期限内交付符合国家标准的货物并开具发票。",
        "甲方按约定支付价款，逾期付款按日计收违约金。",
        "双方争议提交仲裁委员会仲裁，仲裁裁决为终局裁决。",
        "不可抗力情形下通知对方并提供证明后可部分免除责任。",
        "合同变更须经双方书面协商一致并签署补充协议。",
        "保密义务在合同终止后继续有效两年。",
        "质量异议期内买方有权要求修理、更换或者退货。",
        "本条不影响其他条款的继续履行。",
    ]
    fail_texts = [
        "任何一方不得追究对方的违约责任，排除全部赔偿责任。",
        "乙方免除因故意或者重大过失造成消费者人身损害的赔偿责任。",
        "格式条款排除对方主要权利，未作明显提示说明。",
        "无论何种原因造成的损失均由乙方承担无限责任。",
        "约定发生争议不得向人民法院起诉，剥夺诉讼权利。",
        "违反法律强制性规定的免责条款无效。",
        "甲方单方变更合同价款无需通知乙方，显失公平。",
        "排除对方依法主张违约金和解除合同的权利。",
    ]
    idx = 0
    for split, count in (("train", 6), ("calibration", 2), ("validation", 1), ("test", 2)):
        for j in range(count):
            rows.append(_trace(idx, "pass", split, pass_texts[(idx + j) % len(pass_texts)]))
            idx += 1
            rows.append(_trace(idx, "fail", split, fail_texts[(idx + j) % len(fail_texts)]))
            idx += 1
    trace_path = tmp_path / "traces.legal.contract_clause_verdict.jsonl"
    trace_path.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n", encoding="utf-8")
    sha = hashlib.sha256(trace_path.read_bytes()).hexdigest()
    label_counts: dict[str, int] = {}
    split_counts: dict[str, int] = {}
    for r in rows:
        lab = r["outcome"]["label"]
        label_counts[lab] = label_counts.get(lab, 0) + 1
        split_counts[r["split"]] = split_counts.get(r["split"], 0) + 1
    manifest = {
        "schema": DATASET_MANIFEST_SCHEMA,
        "dataset_id": "legal.contract_clause_verdict.test",
        "version": "0.1.0",
        "created_at": "2027-01-01T00:00:00Z",
        "domain_id": "law-workbench",
        "decision_point": "legal.contract_clause_verdict",
        "source_files": [{"path": trace_path.name, "sha256": sha, "rows": len(rows)}],
        "record_count": len(rows),
        "label_counts": label_counts,
        "tier_counts": {"gold": len(rows)},
        "split_counts": split_counts,
        "label_sources": {"human": len(rows)},
        "split_policy": {
            "seed": "test",
            "ratios": {"train": 0.6, "calibration": 0.2, "validation": 0.1, "test": 0.1},
        },
        "ready": ready,
        "blocking_reasons": [] if ready else ["sample_count_below_minimum: 22 < 200"],
        "provenance": {"generator": "test", "generated_at": "2027-01-01T00:00:00Z"},
    }
    manifest["digest"] = dataset_manifest_digest(manifest)
    validate_dataset_manifest(manifest)
    manifest_path = tmp_path / "dataset_manifest.legal.contract_clause_verdict.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    return manifest_path, trace_path


def test_unready_dataset_requires_explicit_allow_unready(tmp_path):
    manifest_path, _ = _dataset(tmp_path, ready=False)
    with pytest.raises(ModelTrainingError) as exc:
        train_baseline(manifest_path, tmp_path / "out")
    assert exc.value.code == "DATASET_NOT_READY"


def test_train_baseline_gates_and_artifacts_experimental_only(tmp_path):
    manifest_path, trace_path = _dataset(tmp_path, ready=False)
    out = tmp_path / "out"
    artifact = train_baseline(manifest_path, out, allow_unready=True)
    assert artifact["schema"] == MODEL_ARTIFACT_SCHEMA
    assert artifact["feature_version"] == FEATURE_VERSION
    assert artifact["data_gate_ready"] is False
    assert artifact["deployment_status"] == "experimental_only"
    assert artifact["production_eligible"] is False
    assert artifact["blocking_reasons"]
    assert artifact["digest"] == canonical_sha256({k: v for k, v in artifact.items() if k != "digest"})
    assert artifact["training_summary"]["train_n"] > 0
    assert artifact["training_summary"]["calibration_n"] > 0
    assert artifact["training_summary"]["heldout_split"] == "test"
    assert artifact["eval"]["status"] == "evaluated"
    assert artifact["eval"]["accuracy"] >= 0.5
    assert "heldout_n_below_20: 4" in artifact["eval"]["caveats"]
    assert not any(c.startswith("heldout_split_missing_label") for c in artifact["eval"]["caveats"])
    assert not any(c.startswith("calibration_not_fitted") for c in artifact["eval"]["caveats"])
    assert (out / "model.json").exists()
    assert (out / "eval_report.json").exists()
    assert (out / "predictions.heldout.jsonl").exists()
    report = json.loads((out / "eval_report.json").read_text(encoding="utf-8"))
    assert report["model_digest"] == artifact["digest"]
    assert report["production_eligible"] is False
    assert report["data_gate_ready"] is False


def test_ready_dataset_is_shadow_eligible_never_production(tmp_path):
    manifest_path, _ = _dataset(tmp_path, ready=True)
    artifact = train_baseline(manifest_path, tmp_path / "out-ready")
    assert artifact["deployment_status"] == "shadow_eligible"
    assert artifact["production_eligible"] is False
    assert artifact["blocking_reasons"] == []


def test_hash_mismatch_is_rejected(tmp_path):
    manifest_path, trace_path = _dataset(tmp_path)
    trace_path.write_text(trace_path.read_text(encoding="utf-8") + "\n", encoding="utf-8")
    with pytest.raises(ModelTrainingError) as exc:
        train_baseline(manifest_path, tmp_path / "out", allow_unready=True)
    assert exc.value.code == "DATASET_HASH_MISMATCH"


def test_trace_text_excludes_outcome_and_hidden_label_fields(tmp_path):
    manifest_path, _ = _dataset(tmp_path, ready=True)
    _, traces, _ = load_verified_dataset(manifest_path)
    text = trace_text(traces[0])
    assert "clause_violation" not in text
    assert "judge_c:sample-0" not in text
    assert "gold" not in text
    assert "split_group" not in text
    # Outcome-like keys are forbidden at top level; nested ones are also
    # scrubbed from trainer text features as defense in depth.
    leak = copy.deepcopy(traces[0])
    leak["context"]["label"] = "pass"
    with pytest.raises(Exception):
        validate_decision_trace(leak)
    nested = copy.deepcopy(traces[0])
    nested["context"]["meta"] = {"verdict": "SECRET_NESTED_VERDICT_VALUE"}
    assert "SECRET_NESTED_VERDICT_VALUE" not in trace_text(nested)


def test_feature_tokens_drop_numeric_ids_and_hex_digests(tmp_path):
    trace = _trace(0, "pass", "train", "合同条款明确")
    trace["context"]["task"] = {"id": "task-000123456"}
    trace["context"]["ability_set_digest"] = "a" * 64
    trace["context"]["note"] = "keep-me"
    tokens = trace_features(trace)
    assert "000123456" not in tokens
    assert "a" * 64 not in tokens
    assert "keep" in tokens


def test_predict_baseline_returns_probability_and_abstain(tmp_path):
    manifest_path, _ = _dataset(tmp_path, ready=True)
    out = tmp_path / "out-predict"
    artifact = train_baseline(manifest_path, out)
    _, traces, _ = load_verified_dataset(manifest_path)
    pred = predict_baseline(artifact, traces[0])
    assert pred["decision_point"] == "legal.contract_clause_verdict"
    assert pred["prediction"] in {"pass", "fail"}
    assert 0.0 <= pred["probability_positive"] <= 1.0
    assert 0.5 <= pred["confidence"] <= 1.0
    assert pred["abstain"] == (pred["confidence"] < artifact["abstain_threshold"])
    assert pred["model_digest"] == artifact["digest"]
    assert pred["production_eligible"] is False


def test_cli_train_baseline_json_output(tmp_path):
    manifest_path, _ = _dataset(tmp_path, ready=False)
    out = tmp_path / "cli-out"
    proc = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts/model_flywheel.py"),
            "train-baseline",
            "--manifest",
            str(manifest_path),
            "--out",
            str(out),
            "--allow-unready",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    payload = json.loads(proc.stdout)
    assert payload["ok"] is True
    assert payload["deployment_status"] == "experimental_only"
    assert payload["production_eligible"] is False
    assert (out / "model.json").exists()


def test_legal_exporter_output_feeds_baseline_trainer(tmp_path):
    """End-to-end wiring: bench-obs export -> decision traces -> baseline model."""
    import yaml

    from src.bench.model_flywheel.legal_exporter import export_legal, load_domain_pack

    pack = load_domain_pack(REPO_ROOT / "domains/law-workbench/model-pack.yaml")
    pack["abilities"] = [a for a in pack["abilities"] if a["ability_id"] in {"legal-research", "contract-review"}]
    pack_path = tmp_path / "model-pack.yaml"
    pack_path.write_text(yaml.safe_dump(pack, allow_unicode=True, sort_keys=False), encoding="utf-8")

    export_dir = tmp_path / "export"
    export_dir.mkdir()
    snapshots = [
        {
            "ability_id": "contract-review",
            "version": "1.0.0",
            "digest": "7f34de03c87519f47e06b0fe62e636c21935f0d47bb939f78c5b2cb6299e1cf8",
            "domain": "serious-text",
            "name": "合同审查",
            "description": "合同审查能力",
            "contract": {"input": "合同文本", "output": "审查结果", "verifiers": ["acceptance-gate"]},
            "published_at": "2026-12-30T00:00:00Z",
        },
        {
            "ability_id": "legal-research",
            "version": "1.2.0",
            "digest": "f6eec2d1aa9cb9999b551c144dfdf9afe49548be32aef5979a87b186ab694c1d",
            "domain": "serious-text",
            "name": "法律检索与效力核查",
            "description": "法律检索能力",
            "contract": {"input": "法律问题", "output": "检索结果", "verifiers": ["acceptance-gate"]},
            "published_at": "2026-12-30T00:00:00Z",
        },
    ]
    spawns = []
    for i in range(24):
        status = "passed" if i % 2 == 0 else "failed"
        spawns.append(
            {
                "spawn_execution_id": f"exec-{i}",
                "task_id": f"task-{i}",
                "tenant_id": "default",
                "created_at": "2026-12-30T05:00:00Z",
                "abilities": [
                    {"ability_id": "legal-research", "version": "1.2.0", "digest": snapshots[1]["digest"]},
                    {"ability_id": "contract-review", "version": "1.0.0", "digest": snapshots[0]["digest"]},
                ],
                "ability_count": 2,
                "ability_domains": ["serious-text"],
                "ability_lineage_families": [],
                "ability_set_digest": "a" * 64,
                "task": {"id": f"task-{i}", "title": "法律团队组合观测", "packRef": None, "roleId": None},
                "outcome": {
                    "status": status,
                    "execution_id": f"exec-{i}",
                    "work_verdict": "pass" if status == "passed" else "fail",
                    "work_state": "committed" if status == "passed" else "predicate_failed",
                    "done_at": "2026-12-30T05:01:00Z",
                    "latest_at": "2026-12-30T05:01:00Z",
                },
                "training_signals": {"latency_ms": 1000, "cost": None},
                "training_sample": {"failure_class": None if status == "passed" else "acceptance_failed"},
                "training_eligibility": {"eligible": False, "exclusion_reasons": ["multi_ability_unattributed"]},
                "harness": "doubao",
                "mode": "ability",
                "agent_id": "test-agent",
                "model": "test-model",
            }
        )
    for name, rows in [("ability_snapshots.jsonl", snapshots), ("spawn_executions.jsonl", spawns)]:
        (export_dir / name).write_text(
            "\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n", encoding="utf-8"
        )

    out = tmp_path / "exported"
    export_legal(pack_path, export_dir, out)
    manifest_path = out / "dataset_manifest.legal.contract_review_spawn.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["record_count"] == 24
    assert manifest["ready"] is False
    # Contract fixture only has 2 labeled rows per class gate; trainer gate still
    # accepts an explicit experimental run once the train split is populated.
    artifact = train_baseline(manifest_path, tmp_path / "trained", allow_unready=True)
    assert artifact["deployment_status"] == "experimental_only"
    assert artifact["production_eligible"] is False
    assert artifact["training_manifest_digest"] == manifest["digest"]
