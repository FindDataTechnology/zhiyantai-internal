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


def test_explicit_empty_permissions_are_complete_not_missing():
    record = normalize_ability(_complete_doc(permissions=[], owner=None, domain="serious-text"), "empty/ability.json")
    assert record["permissions_present"] is True
    assert record["permissions_explicit_empty"] is True
    assert record["completeness"]["has_permissions"] is True
    assert "missing_permissions" not in record["status_reasons"]


def test_domain_owner_registry_fills_owner_and_tracks_effective_owner():
    registry = {"serious-text": "finddata/serious-text"}
    doc = _complete_doc()
    doc.pop("owner")
    record = normalize_ability(doc, "fallback/ability.json", domain_owner=registry.get("serious-text"))
    assert record["owner"] is None
    assert record["effective_owner"] == "finddata/serious-text"
    assert record["owner_source"] == "domain_registry"
    assert record["completeness"]["has_owner"] is True
    assert "missing_domain_owner" not in record["status_reasons"]

    missing = normalize_ability(doc, "none/ability.json", domain_owner=None)
    assert missing["effective_owner"] is None
    assert "missing_domain_owner" in missing["status_reasons"]


def test_verification_policy_manual_and_high_risk_review():
    doc = _complete_doc(id="model-training-job", domain="model-training", owner=None, permissions=[])
    doc["contract"]["verifiers"] = []
    doc["verification_policy"] = {
        "tier": "manual",
        "allowed_label_sources": ["human", "ai_reviewer"],
        "deterministic_gold": False,
    }
    record = normalize_ability(
        doc,
        "mt/ability.json",
        domain_owner="finddata/model-training",
        high_risk={"model-training-job": {"reason": "external trainer", "review_status": "required"}},
    )
    assert record["verification_tier"] == "manual"
    assert record["allowed_label_sources"] == ["ai_reviewer", "human"]
    assert record["deterministic_gold"] is False
    assert record["completeness"]["has_verifier"] is True
    assert record["requires_owner_review"] is True
    assert "owner_review_required" in record["status_reasons"]
    assert "missing_verifier" not in record["status_reasons"]


def test_unknown_verification_policy_produces_verification_unknown():
    doc = _complete_doc()
    doc["contract"]["verifiers"] = []
    doc["verification_policy"] = {"tier": "unknown"}
    record = normalize_ability(doc, "unknown/ability.json")
    assert record["verification_tier"] == "unknown"
    assert record["allowed_label_sources"] == []
    assert "verification_unknown" in record["status_reasons"]


def test_scan_summarizes_owner_permission_and_verification_policy(tmp_path: Path):
    _write(tmp_path / "abilities/a/ability.json", _complete_doc())
    no_owner = _complete_doc(id="no-owner", owner=None, permissions=[])
    no_owner.pop("owner", None)
    no_owner["contract"]["verifiers"] = []
    no_owner["verification_policy"] = {"tier": "manual"}
    _write(tmp_path / "abilities/b/ability.json", no_owner)
    report = scan_abilities(tmp_path, domain_owners={"serious-text": "finddata/serious-text"})
    summary = report["summary"]
    assert summary["missing_reasons"].get("missing_domain_owner", 0) == 0
    assert summary["permissions_policy"] == {"explicit_nonempty": 1, "explicit_empty": 1, "missing": 0}
    assert summary["verification"]["tiers"] == {"deterministic": 1, "manual": 1, "unknown": 0}
    assert summary["owner_policy"]["domain_owner_fallback"] == 1
    assert summary["owner_policy"]["manifest_owner"] == 1


def test_approved_high_risk_review_clears_gate_and_counts_in_summary(tmp_path: Path):
    doc = _complete_doc(id="meeting", domain="serious-social")
    _write(tmp_path / "abilities/meeting/ability.json", doc)
    policy = {
        "high_risk_abilities": {
            "meeting": {"reason": "recording + send", "review_status": "approved"}
        }
    }
    report = scan_abilities(tmp_path, domain_owners={"serious-social": "finddata/serious-social"}, contract_policy=policy)
    record = report["abilities"][0]
    assert record["requires_owner_review"] is False
    assert record["owner_review_status"] == "approved"
    assert record["status"] == "published_candidate"
    assert report["summary"]["owner_review"]["required_count"] == 0
    assert report["summary"]["owner_review"]["approved_count"] == 1
