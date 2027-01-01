"""Catalog-driven domain coverage and pattern-template scaffolding tests."""

from __future__ import annotations

import hashlib
import json
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from src.bench.model_flywheel.domain_scaffold import (
    CATALOG_SCHEMA,
    audit_coverage,
    load_flywheel_catalog,
    scaffold_catalog,
)
from src.bench.model_flywheel.legal_exporter import (
    ModelFlywheelExportError,
    load_domain_pack,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
CATALOG_PATH = REPO_ROOT / "domains/flywheel-catalog.yaml"


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _snapshot(ability_id: str, domain: str, name: str, *, version: str = "1.0.0") -> dict:
    return {
        "ability_id": ability_id,
        "version": version,
        "digest": _digest(f"{ability_id}@{version}"),
        "domain": domain,
        "name": name,
        "description": f"{name}的真实描述",
        "published_at": "2026-12-30T00:00:00Z",
        "published_at_ms": 1798588800000,
    }


def _spawn(execution_id: str, status: str, ability: dict) -> dict:
    task_id = f"task-{execution_id}"
    return {
        "spawn_execution_id": execution_id,
        "task_id": task_id,
        "tenant_id": "default",
        "created_at": "2026-12-30T05:00:00Z",
        "abilities": [ability],
        "ability_count": 1,
        "ability_domains": ["demo"],
        "ability_lineage_families": [],
        "ability_set_digest": "b" * 64,
        "task": {"id": task_id, "title": "领域任务观测", "packRef": None, "roleId": None},
        "outcome": {
            "status": status,
            "execution_id": execution_id,
            "work_verdict": "pass" if status == "passed" else "fail",
            "latest_at": "2026-12-30T05:01:00Z",
            "done_at": "2026-12-30T05:01:00Z",
        },
        "training_signals": {"cost": None, "latency_ms": 1000},
        "training_sample": {},
    }


def _make_catalog_repo(tmp_path: Path) -> tuple[Path, Path, Path, dict]:
    """Create a tiny temp repo with catalog + snapshot for demo/blank domains."""
    repo = tmp_path / "repo"
    domains_dir = repo / "domains"
    domains_dir.mkdir(parents=True)
    demo_ability = _snapshot("demo-ability", "demo", "演示能力")
    blank_ability = _snapshot("blank-ability", "blank", "空白能力")
    snapshot_path = domains_dir / "ability_snapshots.jsonl"
    with snapshot_path.open("w", encoding="utf-8") as fh:
        for row in (demo_ability, blank_ability):
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    catalog = {
        "schema": CATALOG_SCHEMA,
        "version": "0.1.0",
        "updated_at": "2027-01-01",
        "pattern_map_version": "test",
        "domains": [
            {
                "domain_id": "demo",
                "title": "演示领域",
                "line": "wire",
                "pattern": "retrieval-catalog@0.4.0",
                "priority": "high",
                "solution_pack": "domains/demo/model-pack.yaml",
                "snapshot_domains": ["demo"],
                "primary_decision_point": "demo.spawn_outcome",
            },
            {
                "domain_id": "blank",
                "title": "空白领域",
                "line": "erp",
                "pattern": "transaction-fulfillment@0.4.0",
                "priority": "normal",
                "solution_pack": "domains/blank/model-pack.yaml",
                "snapshot_domains": ["blank"],
                "primary_decision_point": "blank.spawn_outcome",
            },
        ],
    }
    catalog_path = domains_dir / "flywheel-catalog.yaml"
    catalog_path.write_text(yaml.safe_dump(catalog, allow_unicode=True, sort_keys=False), encoding="utf-8")
    export_dir = repo / "export"
    export_dir.mkdir()
    (export_dir / "ability_snapshots.jsonl").write_text(snapshot_path.read_text(encoding="utf-8"), encoding="utf-8")
    with (export_dir / "spawn_executions.jsonl").open("w", encoding="utf-8") as fh:
        for idx, status in enumerate(["passed", "passed", "failed"]):
            fh.write(json.dumps(_spawn(f"demo-{idx}", status, demo_ability), ensure_ascii=False) + "\n")
    return catalog_path, snapshot_path, export_dir, {"demo": demo_ability, "blank": blank_ability}


def test_catalog_covers_17_canonical_domains_and_all_packs_validate():
    catalog = load_flywheel_catalog(CATALOG_PATH)
    entries = catalog["domains"]
    assert len(entries) == 17
    assert len({entry["domain_id"] for entry in entries}) == 17
    assert {entry["domain_id"] for entry in entries if entry["priority"] == "high"} == {"marketing", "education", "erp"}

    expected_patterns = {
        "analysis-workbench": 5,
        "retrieval-catalog": 3,
        "transaction-fulfillment": 4,
        "surface-entry": 4,
        "execution-tooling": 1,
    }
    actual_patterns: dict[str, int] = {}
    for entry in entries:
        pattern_name = entry["pattern"].split("@", 1)[0]
        actual_patterns[pattern_name] = actual_patterns.get(pattern_name, 0) + 1
        pack_path = REPO_ROOT / entry["solution_pack"]
        assert pack_path.exists(), f"missing pack for {entry['domain_id']}: {pack_path}"
        pack = load_domain_pack(pack_path)
        dp_ids = {dp["id"] for dp in pack["decision_points"]}
        assert entry["primary_decision_point"] in dp_ids
        primary = next(dp for dp in pack["decision_points"] if dp["id"] == entry["primary_decision_point"])
        assert primary["labels"] == ["passed", "failed"]
        assert primary["instrumentation_status"] == "active"
        ability_ids = {a["ability_id"] for a in pack["abilities"]}
        assert ability_ids  # non-empty; generated packs only contain real snapshot abilities
    assert actual_patterns == expected_patterns


def test_priority_domain_packs_have_expected_abilities_and_pattern_decision_points():
    cases = {
        "education": (
            {"edu-catalog-watch", "lesson-preparation", "learning-coach"},
            "education.retrieval_grounding_verdict",
            "retrieval-catalog@0.4.0",
        ),
        "erp": (
            {"erp-ledger-core"},
            "erp.transaction_reconciliation_verdict",
            "transaction-fulfillment@0.4.0",
        ),
        "marketing": (
            {"marketing-landing-catalog", "marketing-signal-watch", "marketing-collateral"},
            "marketing.analysis_claim_verdict",
            "analysis-workbench@0.4.0",
        ),
    }
    for domain_id, (expected_abilities, secondary_id, pattern_ref) in cases.items():
        pack = load_domain_pack(REPO_ROOT / f"domains/{domain_id}/model-pack.yaml")
        assert pack["domain_id"] == domain_id
        assert pack["status"] == "pilot"
        assert {a["ability_id"] for a in pack["abilities"]} == expected_abilities
        assert pattern_ref in pack["description"] or domain_id in pack["description"]
        primary = next(dp for dp in pack["decision_points"] if dp["id"] == f"{domain_id}.spawn_outcome")
        secondary = next(dp for dp in pack["decision_points"] if dp["id"] == secondary_id)
        assert primary["source_kind"] == "spawn_execution"
        assert primary["instrumentation_status"] == "active"
        assert secondary["source_kind"] == "labeled_examples"
        assert secondary["instrumentation_status"] == "planned"
        assert secondary["verifier_refs"]
        if domain_id == "erp":
            assert secondary["evaluation"]["release_gate"].get("require_point_in_time_split") is True
        if domain_id == "education":
            assert "许可" in pack["data_policy"]["license_policy"]


def test_scaffold_catalog_preview_write_and_idempotent(tmp_path):
    catalog_path, snapshot_path, _, snapshots = _make_catalog_repo(tmp_path)
    out_root = tmp_path / "repo"
    pack_path = out_root / "domains/demo/model-pack.yaml"

    preview = scaffold_catalog(catalog_path, snapshot_path, out_root, domains=["demo"], write=False)
    assert preview["previewed"] == 1
    assert preview["written"] == 0
    assert preview["domains"][0]["action"] == "preview"
    assert preview["domains"][0]["abilities"] == ["demo-ability"]
    assert not pack_path.exists()

    written = scaffold_catalog(catalog_path, snapshot_path, out_root, domains=["demo"], write=True)
    assert written["written"] == 1
    assert written["domains"][0]["readme_written"] is True
    assert pack_path.exists()
    assert (pack_path.parent / "README.md").exists()
    pack = load_domain_pack(pack_path)
    assert pack["domain_id"] == "demo"
    assert pack["status"] == "pilot"
    assert [a["ability_id"] for a in pack["abilities"]] == ["demo-ability"]
    assert pack["abilities"][0]["digest"] == snapshots["demo"]["digest"]
    assert [dp["id"] for dp in pack["decision_points"]] == [
        "demo.spawn_outcome",
        "demo.retrieval_grounding_verdict",
    ]

    first_text = pack_path.read_text(encoding="utf-8")
    again = scaffold_catalog(catalog_path, snapshot_path, out_root, domains=["demo"], write=True)
    assert again["written"] == 0
    assert again["existing"] == 1
    assert pack_path.read_text(encoding="utf-8") == first_text

    with pytest.raises(ModelFlywheelExportError) as excinfo:
        scaffold_catalog(catalog_path, snapshot_path, out_root, domains=["no-such-domain"], write=False)
    assert excinfo.value.code == "UNKNOWN_DOMAIN"


def test_audit_coverage_reports_scaffolded_and_observed_unready_states(tmp_path):
    catalog_path, snapshot_path, export_dir, _ = _make_catalog_repo(tmp_path)
    out_root = tmp_path / "repo"
    scaffold_catalog(catalog_path, snapshot_path, out_root, write=True)

    report_path = tmp_path / "coverage.json"
    md_path = tmp_path / "coverage.md"
    report = audit_coverage(catalog_path, [export_dir], out=report_path, md_out=md_path)
    assert report["summary"]["domains_total"] == 2
    assert report["summary"]["pack_valid_domains"] == 2
    assert report["summary"]["observed_domains"] == 1
    assert report["summary"]["ready_domains"] == 0
    assert report["summary"]["by_state"] == {"observed_unready": 1, "scaffolded": 1}
    by_domain = {row["domain_id"]: row for row in report["domains"]}
    demo = by_domain["demo"]
    assert demo["state"] == "observed_unready"
    assert demo["observed"]["record_count"] == 3
    assert demo["observed"]["label_counts"] == {"failed": 1, "passed": 2}
    assert demo["observed"]["ready"] is False
    assert any("sample_count_below_minimum" in reason for reason in demo["observed"]["blocking_reasons"])
    blank = by_domain["blank"]
    assert blank["state"] == "scaffolded"
    assert blank["observed"]["record_count"] == 0
    assert "no_labeled_observations" in blank["gaps"]
    assert report_path.exists()
    assert "FACET 领域模型飞轮覆盖报告" in md_path.read_text(encoding="utf-8")
    assert "`demo`" in md_path.read_text(encoding="utf-8")


def test_scaffold_and_audit_cli_end_to_end(tmp_path):
    catalog_path, snapshot_path, export_dir, _ = _make_catalog_repo(tmp_path)
    out_root = tmp_path / "repo"
    scaffold = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts/model_flywheel.py"),
            "scaffold-catalog",
            "--catalog",
            str(catalog_path),
            "--snapshot",
            str(snapshot_path),
            "--out-root",
            str(out_root),
            "--domain",
            "demo",
            "--write",
        ],
        capture_output=True,
        text=True,
        cwd=str(REPO_ROOT),
        check=False,
    )
    assert scaffold.returncode == 0, scaffold.stderr
    payload = json.loads(scaffold.stdout)
    assert payload["written"] == 1
    assert (out_root / "domains/demo/model-pack.yaml").exists()

    audit = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts/model_flywheel.py"),
            "audit-coverage",
            "--catalog",
            str(catalog_path),
            "--export-dir",
            str(export_dir),
            "--out",
            str(tmp_path / "cli-coverage.json"),
        ],
        capture_output=True,
        text=True,
        cwd=str(REPO_ROOT),
        check=False,
    )
    assert audit.returncode == 0, audit.stderr
    report = json.loads(audit.stdout)
    assert report["schema"] == "domain_flywheel_coverage.v1"
    # blank pack was not scaffolded by the restricted CLI call -> explicit missing_pack, not a fake pass
    by_domain = {row["domain_id"]: row for row in report["domains"]}
    assert by_domain["demo"]["state"] == "observed_unready"
    assert by_domain["blank"]["state"] == "missing_pack"
