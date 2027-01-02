"""Finance domain pack + generic spawn exporter tests."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from src.bench.model_flywheel.contracts import (
    DATASET_MANIFEST_SCHEMA,
    validate_ability_card,
    validate_dataset_manifest,
    validate_decision_trace,
)
from src.bench.model_flywheel.legal_exporter import load_domain_pack, read_jsonl
from src.bench.model_flywheel.spawn_exporter import (
    build_spawn_traces,
    export_spawn_pack,
    select_spawn_decision_point,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
FINANCE_PACK = REPO_ROOT / "domains/finance-workbench/model-pack.yaml"
RESEARCH = {
    "ability_id": "commercial-analysis-research",
    "version": "1.0.0",
    "digest": "ac8ae6c45c9abd9c314745e3df99f7166a39100d787189a2c575ef0dbe0f377b",
}
COMPANY = {
    "ability_id": "commercial-analysis-company",
    "version": "1.0.0",
    "digest": "9f713da41b7068a7b0fca6f874f7da752553c9d3a84d586292a6bb66f0292204",
}
LEGAL_OUTSIDE = {
    "ability_id": "legal-research",
    "version": "1.2.0",
    "digest": "f6eec2d1aa9cb9999b551c144dfdf9afe49548be32aef5979a87b186ab694c1d",
}


def _snapshot(ability: dict[str, str], name: str, domain: str = "commercial-analysis") -> dict:
    return {
        "ability_id": ability["ability_id"],
        "version": ability["version"],
        "digest": ability["digest"],
        "domain": domain,
        "name": name,
        "description": f"{name}描述",
        "contract": {"input": "自然语言请求", "output": "结构化研究结果", "verifiers": ["acceptance-gate"]},
        "published_at": "2026-12-30T00:00:00Z",
    }


def _spawn(
    execution_id: str,
    status: str,
    *,
    abilities: list[dict[str, str]],
    cost: object = None,
    latency_ms: int = 1000,
    task_id: str | None = None,
) -> dict:
    task_id = task_id or f"task-{execution_id}"
    return {
        "spawn_execution_id": execution_id,
        "task_id": task_id,
        "tenant_id": "default",
        "created_at": "2026-12-30T05:00:00Z",
        "abilities": abilities,
        "ability_count": len(abilities),
        "ability_domains": ["commercial-analysis"],
        "ability_lineage_families": [],
        "ability_set_digest": "b" * 64,
        "task": {"id": task_id, "title": "金融分析任务观测", "packRef": None, "roleId": None},
        "outcome": {
            "status": status,
            "execution_id": execution_id,
            "work_verdict": "pass" if status == "passed" else "fail",
            "work_state": "committed" if status == "passed" else "predicate_failed",
            "done_at": "2026-12-30T05:01:00Z",
            "latest_at": "2026-12-30T05:01:00Z",
        },
        "training_signals": {"latency_ms": latency_ms, "cost": cost},
        "training_sample": {"failure_class": None if status == "passed" else "acceptance_failed"},
        "training_eligibility": {"eligible": False, "exclusion_reasons": ["multi_ability_unattributed"]},
        "harness": "doubao",
        "mode": "ability",
        "agent_id": "test-agent",
        "model": "test-model",
    }


def test_finance_pack_is_valid_and_selects_spawn_decision_point():
    pack = load_domain_pack(FINANCE_PACK)
    assert pack["domain_id"] == "finance-workbench"
    assert len(pack["abilities"]) == 21
    dp = select_spawn_decision_point(pack)
    assert dp["id"] == "finance.analysis_spawn_outcome"
    assert dp["instrumentation_status"] == "active"
    assert dp["source_kind"] == "spawn_execution"
    assert dp["min_ability_count"] == 1
    planned = [d for d in pack["decision_points"] if d["id"] == "finance.investment_claim_verdict"]
    assert len(planned) == 1
    assert planned[0]["instrumentation_status"] == "active"
    assert [r["id"] for r in pack["model_recipes"]] == [
        "finance-spawn-outcome-logreg",
        "finance-investment-claim-qwen-lora",
    ]


def test_finance_pack_rejects_unknown_decision_point():
    pack = load_domain_pack(FINANCE_PACK)
    with pytest.raises(Exception) as exc:
        select_spawn_decision_point(pack, "finance.does_not_exist")
    assert getattr(exc.value, "code", "") == "UNKNOWN_DECISION_POINT"


def test_export_spawn_from_finance_fixture_normalizes_cost_and_skips_noise(tmp_path):
    export_dir = tmp_path / "export"
    export_dir.mkdir()
    snapshots = [
        _snapshot(RESEARCH, "行业与宏观研究"),
        _snapshot(COMPANY, "公司基本面与估值"),
    ]
    spawn = [
        _spawn(
            "exec-pass",
            "passed",
            abilities=[RESEARCH],
            cost={"amount": 0.0125, "currency": "USD"},
            latency_ms=1200,
            task_id="task-pass",
        ),
        _spawn(
            "exec-fail",
            "failed",
            abilities=[RESEARCH, COMPANY],
            cost=None,
            latency_ms=2400,
            task_id="task-fail",
        ),
        # Same execution id must not be counted twice even if a second export repeats it.
        _spawn(
            "exec-pass",
            "passed",
            abilities=[RESEARCH],
            cost={"amount": 0.0125, "currency": "USD"},
            task_id="task-pass",
        ),
        # Non-verdict status is observed but never becomes a labeled training trace.
        _spawn("exec-pending", "unavailable", abilities=[RESEARCH], latency_ms=500),
        # Ability outside the finance pack is ignored rather than guessed into the domain.
        _spawn("exec-legal", "passed", abilities=[LEGAL_OUTSIDE], latency_ms=600),
    ]
    for name, rows in [("ability_snapshots.jsonl", snapshots), ("spawn_executions.jsonl", spawn)]:
        with open(export_dir / name, "w", encoding="utf-8") as fh:
            for row in rows:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")

    out = tmp_path / "out"
    summary = export_spawn_pack(FINANCE_PACK, export_dir, out)

    assert summary["ability_cards"]["written"] == 2
    assert len(summary["ability_cards"]["missing"]) == 19
    dataset = summary["datasets"][0]
    assert dataset["decision_point"] == "finance.analysis_spawn_outcome"
    assert dataset["record_count"] == 2
    assert dataset["ready"] is False
    assert any("sample_count_below_minimum: 2 < 200" in r for r in dataset["blocking_reasons"])
    assert any("label_class_below_minimum: passed=1 < 20" in r for r in dataset["blocking_reasons"])
    assert any("label_class_below_minimum: failed=1 < 20" in r for r in dataset["blocking_reasons"])

    stats = summary["stats"]["finance.analysis_spawn_outcome"]
    assert stats == {
        "scanned": 5,
        "matched": 3,
        "skipped_unlabeled": 1,
        "skipped_not_domain": 1,
        "skipped_duplicate": 1,
        "skipped_below_min_ability_count": 0,
    }

    cards = read_jsonl(out / "ability_cards.jsonl")
    assert len(cards) == 2
    cards_by_id = {card["ability_id"]: card for card in cards}
    for card in cards:
        validate_ability_card(card)
    # Raw snapshot rows are counted as observed (research appears in 4 raw rows
    # including the duplicate and unavailable one; company appears in 1).
    assert cards_by_id["commercial-analysis-research"]["runtime_stats"]["n"] == 4
    assert cards_by_id["commercial-analysis-company"]["runtime_stats"]["n"] == 1

    traces = read_jsonl(out / "traces.finance.analysis_spawn_outcome.jsonl")
    assert len(traces) == 2
    by_id = {t["decision_id"]: t for t in traces}
    pass_trace = by_id["finance.analysis_spawn_outcome:exec-pass"]
    fail_trace = by_id["finance.analysis_spawn_outcome:exec-fail"]
    for trace in traces:
        validate_decision_trace(trace)
        assert trace["candidate_set_complete"] is False
        assert trace["provenance"]["dataset_tier"] == "observed"
        assert trace["outcome"]["label_source"] == "facet.work_record.work_verdict"
        assert "verdict" not in trace["context"]
        assert trace["split"] in {"train", "calibration", "validation", "test"}
    assert pass_trace["outcome"]["cost_usd"] == 0.0125
    assert pass_trace["outcome"]["latency_ms"] == 1200
    assert pass_trace["chosen"]["action"] == "execute_ability"
    assert fail_trace["outcome"]["cost_usd"] is None
    assert fail_trace["chosen"]["action"] == "execute_team"
    assert fail_trace["outcome"]["status"] == "failed"

    manifest = json.loads((out / "dataset_manifest.finance.analysis_spawn_outcome.json").read_text(encoding="utf-8"))
    assert manifest["schema"] == DATASET_MANIFEST_SCHEMA
    validate_dataset_manifest(manifest)
    assert manifest["record_count"] == 2
    assert manifest["label_counts"] == {"failed": 1, "passed": 1}
    assert manifest["ready"] is False


def test_collect_spawn_merges_multiple_exports_with_latest_snapshot_and_cross_dir_dedup(tmp_path):
    old_export = tmp_path / "old-export"
    new_export = tmp_path / "new-export"
    old_export.mkdir()
    new_export.mkdir()

    old_research = _snapshot(RESEARCH, "旧研究名称")
    old_research["published_at"] = "2026-12-29T00:00:00Z"
    new_research = _snapshot(RESEARCH, "新研究名称")
    new_research["published_at"] = "2026-12-30T00:00:00Z"
    company = _snapshot(COMPANY, "公司基本面与估值")

    old_rows = {
        "ability_snapshots.jsonl": [old_research],
        "spawn_executions.jsonl": [
            _spawn("exec-pass", "passed", abilities=[RESEARCH], cost={"amount": 0.01, "currency": "USD"}),
            _spawn("exec-pending", "unavailable", abilities=[RESEARCH]),
        ],
    }
    new_rows = {
        "ability_snapshots.jsonl": [new_research, company],
        "spawn_executions.jsonl": [
            _spawn("exec-pass", "passed", abilities=[RESEARCH], cost={"amount": 0.01, "currency": "USD"}),
            _spawn("exec-fail", "failed", abilities=[RESEARCH, COMPANY], cost=None),
        ],
    }
    for directory, rows in ((old_export, old_rows), (new_export, new_rows)):
        for name, items in rows.items():
            with open(directory / name, "w", encoding="utf-8") as fh:
                for row in items:
                    fh.write(json.dumps(row, ensure_ascii=False) + "\n")

    out = tmp_path / "merged-out"
    # Pass newer export first: latest published_at must still win for the duplicate
    # research snapshot regardless of directory order.
    summary = export_spawn_pack(FINANCE_PACK, [new_export, old_export], out)

    assert summary["ability_cards"]["written"] == 2
    assert len(summary["inputs"]) == 2
    assert summary["inputs"][0]["export_dir"] == str(new_export)
    assert summary["inputs"][1]["export_dir"] == str(old_export)
    dataset = summary["datasets"][0]
    assert dataset["record_count"] == 2
    assert dataset["ready"] is False
    stats = summary["stats"]["finance.analysis_spawn_outcome"]
    assert stats == {
        "scanned": 4,
        "matched": 3,
        "skipped_unlabeled": 1,
        "skipped_not_domain": 0,
        "skipped_duplicate": 1,
        "skipped_below_min_ability_count": 0,
    }

    cards = {card["ability_id"]: card for card in read_jsonl(out / "ability_cards.jsonl")}
    assert cards["commercial-analysis-research"]["name"] == "新研究名称"
    assert cards["commercial-analysis-company"]["name"] == "公司基本面与估值"

    manifest = json.loads((out / "dataset_manifest.finance.analysis_spawn_outcome.json").read_text(encoding="utf-8"))
    validate_dataset_manifest(manifest)
    source_paths = {Path(src["path"]).resolve() for src in manifest["source_files"]}
    assert (new_export / "spawn_executions.jsonl").resolve() in source_paths
    assert (old_export / "spawn_executions.jsonl").resolve() in source_paths
    assert (new_export / "ability_snapshots.jsonl").resolve() in source_paths
    assert (old_export / "ability_snapshots.jsonl").resolve() in source_paths

    cli_out = tmp_path / "merged-cli"
    result = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts/model_flywheel.py"),
            "collect-spawn",
            "--pack",
            str(FINANCE_PACK),
            "--export-dir",
            str(new_export),
            "--export-dir",
            str(old_export),
            "--out",
            str(cli_out),
        ],
        capture_output=True,
        text=True,
        cwd=str(REPO_ROOT),
        check=False,
    )
    assert result.returncode == 0, result.stderr
    payload = json.loads(result.stdout)
    assert payload["datasets"][0]["record_count"] == 2
    assert len(payload["inputs"]) == 2


def test_collect_spawn_cli_end_to_end(tmp_path):
    export_dir = tmp_path / "export"
    export_dir.mkdir()
    snapshots = [_snapshot(RESEARCH, "行业与宏观研究")]
    spawn = [_spawn("cli-pass", "passed", abilities=[RESEARCH], cost={"amount": 0.5, "currency": "USD"})]
    for name, rows in [("ability_snapshots.jsonl", snapshots), ("spawn_executions.jsonl", spawn)]:
        with open(export_dir / name, "w", encoding="utf-8") as fh:
            for row in rows:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    out = tmp_path / "out"
    result = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts/model_flywheel.py"),
            "collect-spawn",
            "--pack",
            str(FINANCE_PACK),
            "--export-dir",
            str(export_dir),
            "--out",
            str(out),
        ],
        capture_output=True,
        text=True,
        cwd=str(REPO_ROOT),
        check=False,
    )
    assert result.returncode == 0, result.stderr
    payload = json.loads(result.stdout)
    assert payload["schema"] == "model_flywheel_export_summary.v1"
    assert payload["domain_id"] == "finance-workbench"
    assert payload["datasets"][0]["decision_point"] == "finance.analysis_spawn_outcome"
    assert payload["datasets"][0]["record_count"] == 1
    assert payload["datasets"][0]["ready"] is False
    assert payload["ability_cards"]["written"] == 1
    assert len(payload["ability_cards"]["missing"]) == 20

def test_spawn_trace_carries_bounded_runtime_context():
    pack = load_domain_pack(FINANCE_PACK)
    row = _spawn("exec-runtime-ctx", "passed", abilities=[RESEARCH])
    row["task_input"] = {
        "status": "available",
        "prompt": "分析某公司 2026Q3 收入质量",
        "acceptance": [{"id": "out", "kind": "output-contains", "expect": "fake acp ok"}],
    }
    row["runtime"] = {
        "pack": {"id": "commercial-analysis", "name": "商业分析", "role": "analyst", "version": "0.1.0"}
    }
    row["execution_evidence"] = {
        "status": "available",
        "evidence": [
            {
                "kind": "harness",
                "executor": "acp",
                "success": True,
                "verdict_outcome": "pass",
                "output": "fake acp ok",
                "source_fact_id": "work:record:1",
            }
        ],
    }
    row["execution_transcript"] = {
        "status": "available",
        "entries": [
            {
                "turn_index": 1,
                "prompt": "分析某公司 2026Q3 收入质量",
                "response": "fake acp ok",
                "stop_reason": "end_turn",
                "tool_event_count": 2,
                "tool_events": [
                    {"type": "tool_call", "tool_name": "读取文件内容"},
                    {
                        "type": "tool_result",
                        "tool_name": "读取文件内容",
                        "is_error": False,
                        "result_text": "ABILITY-TOOL-OK-TOKEN-8421",
                    },
                ],
            }
        ],
    }
    traces, _ = build_spawn_traces(pack, [row], decision_point="finance.analysis_spawn_outcome")
    assert len(traces) == 1
    validate_decision_trace(traces[0])
    observed = traces[0]["context"]["observed_runtime"]
    assert observed["prompt"] == "分析某公司 2026Q3 收入质量"
    assert observed["pack"]["id"] == "commercial-analysis"
    assert observed["evidence"][0]["output"] == "fake acp ok"
    assert observed["turns"][0]["response"] == "fake acp ok"
    assert observed["turns"][0]["tool_events"][1]["result_text"] == "ABILITY-TOOL-OK-TOKEN-8421"
    assert "truncated" not in observed

    long_row = _spawn("exec-runtime-long", "passed", abilities=[RESEARCH])
    long_row["execution_evidence"] = {
        "status": "available",
        "evidence": [{"kind": "harness", "output": "x" * 5000}],
    }
    long_traces, _ = build_spawn_traces(pack, [long_row], decision_point="finance.analysis_spawn_outcome")
    long_observed = long_traces[0]["context"]["observed_runtime"]
    assert len(long_observed["evidence"][0]["output"]) == 4000
    assert long_observed["truncated"] is True

