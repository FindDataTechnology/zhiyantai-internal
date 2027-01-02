from __future__ import annotations

import json
from pathlib import Path

from src.bench.model_flywheel.ability_inventory import (
    build_report,
    normalize_ability,
    render_markdown,
    scan_abilities,
    scan_ability_refs,
    write_outputs,
)


def _write(path: Path, doc: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")


def _complete_doc(**overrides):
    doc = {
        "schema": "ability/1",
        "id": "contract-review",
        "name": "合同审查",
        "domain": "serious-text",
        "version": "1.1.0",
        "description": "按行业审查卡审查合同",
        "owner": "finddata/serious-text",
        "permissions": ["read:contract"],
        "contract": {
            "input": "合同文本",
            "output": "风险清单与修订对比表",
            "boundary": "仅中国法",
            "verifiers": ["contract-review-verifier"],
        },
    }
    doc.update(overrides)
    return doc


def test_normalize_complete_ability_is_published_candidate():
    record = normalize_ability(_complete_doc(), "contract-review/ability.json")
    assert record["status"] == "published_candidate"
    assert record["status_reasons"] == []
    assert record["completeness"]["has_verifier"] is True
    assert record["completeness"]["has_permissions"] is True
    assert record["verifier_refs"] == ["contract-review-verifier"]


def test_incomplete_ability_is_draft_with_reasons():
    doc = _complete_doc()
    doc.pop("permissions")
    doc["contract"] = {"input": "合同文本", "output": "风险清单"}
    record = normalize_ability(doc, "draft/ability.json")
    assert record["status"] == "draft"
    assert "missing_permissions" in record["status_reasons"]
    assert "missing_verifier" in record["status_reasons"]


def test_deprecated_and_superseded_are_status_deprecated():
    doc = _complete_doc(deprecated=True, supersededBy="contract-review-v2")
    record = normalize_ability(doc, "old/ability.json")
    assert record["status"] == "deprecated"
    assert record["superseded_by"] == "contract-review-v2"


def test_scan_ignores_non_ability_json_and_reports_duplicates(tmp_path: Path):
    _write(tmp_path / "abilities/a/ability.json", _complete_doc())
    _write(tmp_path / "abilities/a/notes.json", {"schema": "other", "id": "ignored"})
    _write(tmp_path / "abilities/b/ability.json", _complete_doc(domain="other"))
    draft = _complete_doc(id="draft-only")
    draft.pop("owner")
    draft["contract"] = {"input": "输入", "output": "输出"}
    _write(tmp_path / "abilities/c/ability.json", draft)
    report = scan_abilities(tmp_path)
    assert report["summary"]["total"] == 2
    assert report["summary"]["statuses"] == {"draft": 1, "published_candidate": 1}
    assert any("duplicate_id" in err["error"] for err in report["errors"])


def test_digest_is_deterministic_and_changes_with_version(tmp_path: Path):
    _write(tmp_path / "abilities/a/ability.json", _complete_doc())
    first = scan_abilities(tmp_path)
    second = scan_abilities(tmp_path)
    assert first["catalog_digest"] == second["catalog_digest"]

    _write(tmp_path / "abilities/a/ability.json", _complete_doc(version="1.2.0"))
    changed = scan_abilities(tmp_path)
    assert changed["catalog_digest"] != first["catalog_digest"]


def test_scan_ability_refs_reports_unresolved_without_inventing(tmp_path: Path):
    _write(
        tmp_path / "packs/a/manifest.json",
        {"abilityRefs": [{"id": "contract-review", "range": "^1"}, "missing-ability"]},
    )
    _write(tmp_path / "packs/b/manifest.json", {"name": "no refs"})
    audit = scan_ability_refs(tmp_path, {"contract-review"})
    assert audit["total_distinct_refs"] == 2
    assert audit["resolved_count"] == 1
    assert audit["unresolved_ids"] == ["missing-ability"]
    unresolved = [r for r in audit["refs"] if not r["resolved"]]
    assert unresolved[0]["packs"] == ["packs/a/manifest.json"]


def test_catalog_entries_and_extra_manifests_resolve_consumer_refs(tmp_path: Path):
    _write(tmp_path / "abilities/a/ability.json", _complete_doc())
    _write(
        tmp_path / "portfolio/artifact-building.ability.json",
        _complete_doc(id="artifact-building", domain="investment-research"),
    )
    _write(
        tmp_path / "web/domains.json",
        {
            "abilityCatalog": [
                {"id": "content-studio-artifacts", "label": "内容创作与视觉产物", "packId": "p1", "skills": ["a", "b"]},
                {"id": "contract-review", "label": "合同审查", "packId": "p2", "skills": []},
            ]
        },
    )
    _write(
        tmp_path / "packs/x/manifest.json",
        {"abilityRefs": ["contract-review", "artifact-building", "content-studio-artifacts"]},
    )
    report = build_report(
        tmp_path,
        extra_dirs=[tmp_path / "portfolio"],
        catalog_json=tmp_path / "web/domains.json",
        packs_src=tmp_path / "packs",
    )
    assert report["summary"]["known_abilities"] == 3
    assert report["summary"]["catalog_entries"] == 2
    assert report["summary"]["catalog_only"] == 1
    assert report["consumer_refs"]["unresolved_ids"] == []
    assert report["catalog_only_entries"][0]["id"] == "content-studio-artifacts"
    md = render_markdown(report)
    assert "Catalog-only ability entries" in md
    assert "unresolved **0**" in md


def test_build_report_and_markdown_and_write_outputs(tmp_path: Path):
    _write(tmp_path / "abilities/a/ability.json", _complete_doc())
    report = build_report(
        tmp_path,
        catalog_version="v0.1-draft",
        source_repo="FindDataTechnology/platform",
        source_commit="abc123",
        generated_at="2027-01-02T00:00:00Z",
    )
    md = render_markdown(report)
    assert "Ability Inventory & Catalog v0.1-draft" in md
    assert "contract-review" in md
    assert "published_candidate" in md

    out_json = tmp_path / "out" / "inventory.json"
    out_md = tmp_path / "out" / "inventory.md"
    write_outputs(report, out_json=out_json, out_md=out_md)
    assert json.loads(out_json.read_text(encoding="utf-8"))["catalog_digest"] == report["catalog_digest"]
    assert out_md.read_text(encoding="utf-8") == md
