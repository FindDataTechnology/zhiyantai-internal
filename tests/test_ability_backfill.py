from __future__ import annotations

import io
import json

from src.bench.model_flywheel.ability_backfill import (
    build_pack_manifest,
    build_ui_manifest,
    fetch_live_manifest,
    normalize_existing_manifest,
    restore_live_manifest,
    run_backfill,
)


class _Resp:
    def __init__(self, payload):
        self.status = 200
        self._data = json.dumps(payload).encode("utf-8")

    def read(self):
        return self._data

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def test_restore_live_manifest_adds_policy_and_bumps_patch():
    live = {
        "schema": "ability/1",
        "id": "live-one",
        "name": "Live",
        "description": "live ability",
        "version": "1.0.0",
        "contract": {"input": "in", "output": "out", "boundary": "b", "verifiers": []},
        "skills": [],
        "permissions": [],
    }
    doc, changed = restore_live_manifest(live)
    assert changed is True
    assert doc["version"] == "1.0.1"
    assert doc["verification_policy"]["tier"] == "manual"
    assert doc["verification_policy"]["deterministic_gold"] is False
    again, changed_again = restore_live_manifest(doc)
    assert changed_again is False
    assert again["version"] == "1.0.1"


def test_build_pack_manifest_embeds_real_skills_only():
    entry = {
        "id": "pack-ability",
        "label": "Pack Ability",
        "description": "does pack things",
        "packId": "p1",
        "skills": ["s-one", "s-two"],
        "explain": {"boundaries": ["no fake output"]},
    }
    pack = {"skills": [{"name": "s-one", "content": "real one"}, {"name": "s-two", "content": "real two"}]}
    manifest = build_pack_manifest(entry, "marketing", pack)
    assert manifest["schema"] == "ability/1"
    assert manifest["id"] == "pack-ability"
    assert manifest["owner"] == "finddata/marketing"
    assert [s["name"] for s in manifest["skills"]] == ["s-one", "s-two"]
    assert manifest["permissions"] == []
    assert manifest["verification_policy"]["tier"] == "manual"
    assert manifest["contract"]["boundary"] == "no fake output"
    try:
        build_pack_manifest(entry, "marketing", {"skills": [{"name": "s-one", "content": "real one"}]})
    except ValueError as exc:
        assert "s-two" in str(exc)
    else:
        raise AssertionError("missing skill must raise")


def test_build_ui_manifest_preserves_interface_declaration():
    entry = {
        "id": "dash-ability",
        "label": "Dashboard",
        "description": "reads dashboard",
        "ops": ["a.read", "b.read"],
        "surfaces": ["dashboard", "workbench"],
        "widgets": [{"op": "a.read", "type": "metric", "gate": "dashboard.read"}],
        "actions": [],
        "explain": {"boundaries": ["read only"]},
    }
    manifest = build_ui_manifest(entry, "facet")
    assert manifest["ops"] == ["a.read", "b.read"]
    assert manifest["surfaces"] == ["dashboard", "workbench"]
    assert manifest["widgets"][0]["op"] == "a.read"
    assert manifest["skills"] == []
    assert manifest["contract"]["input"].startswith("通过 /api/ability-ops/dash-ability/")


def test_fetch_live_manifest_and_normalize():
    payload = {
        "ok": True,
        "ability": {
            "version": "2.0.0",
            "manifest": {
                "schema": "ability/1",
                "id": "x",
                "name": "X",
                "description": "d",
                "version": "2.0.0",
            },
        },
    }
    out = fetch_live_manifest("x", api_base="https://facet.example", urlopen=lambda url, timeout=0: _Resp(payload))
    assert out["manifest"]["id"] == "x"
    assert out["live_version"] == "2.0.0"

    unknown = {
        "schema": "ability/1",
        "id": "u",
        "name": "U",
        "description": "d",
        "version": "1.0.0",
        "contract": {"input": "i", "output": "o", "boundary": "b"},
        "permissions": [],
    }
    normalized, changed = normalize_existing_manifest(unknown, "u.json")
    assert changed and normalized["version"] == "1.0.1"
    assert normalized["verification_policy"]["tier"] == "manual"

    deterministic = {
        "schema": "ability/1",
        "id": "det",
        "name": "D",
        "description": "d",
        "version": "1.0.0",
        "contract": {"input": "i", "output": "o", "boundary": "b", "verifiers": ["abilities/det.test.mjs"]},
        "permissions": [],
    }
    same, changed2 = normalize_existing_manifest(deterministic, "det.json")
    assert not changed2 and "verification_policy" not in same


def test_run_backfill_end_to_end_dry_run_and_apply(tmp_path):
    platform = tmp_path / "platform"
    (platform / "web" / "public").mkdir(parents=True)
    out_dir = platform / "docs" / "ability-portfolio" / "ability-manifests"
    out_dir.mkdir(parents=True)
    (out_dir / "existing.ability.json").write_text(
        json.dumps(
            {
                "schema": "ability/1",
                "id": "existing",
                "name": "Existing",
                "description": "d",
                "version": "1.0.0",
                "contract": {"input": "i", "output": "o", "boundary": "b"},
                "permissions": [],
            }
        ),
        encoding="utf-8",
    )
    domains = {
        "domainBindings": [
            {"domainId": "marketing", "abilityId": "live-one"},
            {"domainId": "marketing", "abilityId": "pack-one"},
            {"domainId": "facet", "abilityId": "ui-one"},
        ],
        "abilityCatalog": [
            {"id": "live-one", "label": "Live", "description": "live", "skills": []},
            {"id": "pack-one", "label": "Pack", "description": "pack", "packId": "p1", "skills": ["s1"]},
            {"id": "ui-one", "label": "UI", "description": "ui", "ops": ["x.read"], "surfaces": ["dashboard"]},
        ],
    }
    (platform / "web" / "public" / "domains.json").write_text(json.dumps(domains), encoding="utf-8")
    reconcile = {
        "entries": [
            {"id": "live-one", "classification": "live_published_missing_manifest"},
            {"id": "pack-one", "classification": "catalog_only_with_pack_no_manifest"},
            {"id": "ui-one", "classification": "stale_or_candidate_entry"},
        ]
    }

    def fake_urlopen(url, timeout=0):
        if "/api/abilities/live-one" in url:
            return _Resp(
                {
                    "ability": {
                        "version": "1.0.0",
                        "manifest": {
                            "schema": "ability/1",
                            "id": "live-one",
                            "name": "Live",
                            "description": "live",
                            "version": "1.0.0",
                            "contract": {"input": "i", "output": "o", "boundary": "b"},
                            "skills": [],
                            "permissions": [],
                        },
                    }
                }
            )
        if "/api/packs/p1" in url:
            return _Resp({"manifest": {"skills": [{"name": "s1", "content": "content"}]}})
        raise AssertionError(url)

    dry = run_backfill(
        platform_root=platform,
        reconcile_report=reconcile,
        api_base="https://facet.example",
        apply=False,
        normalize_existing=True,
        urlopen=fake_urlopen,
    )
    assert dry["summary"]["backfilled"] == 3
    assert dry["summary"]["normalized_existing"] == 1
    assert not (out_dir / "live-one.ability.json").exists()

    applied = run_backfill(
        platform_root=platform,
        reconcile_report=reconcile,
        api_base="https://facet.example",
        apply=True,
        normalize_existing=True,
        urlopen=fake_urlopen,
    )
    assert applied["summary"]["backfilled"] == 3
    for aid in ("live-one", "pack-one", "ui-one"):
        path = out_dir / f"{aid}.ability.json"
        assert path.exists()
        doc = json.loads(path.read_text(encoding="utf-8"))
        assert doc["schema"] == "ability/1"
        assert doc["verification_policy"]["tier"] == "manual"
    existing = json.loads((out_dir / "existing.ability.json").read_text(encoding="utf-8"))
    assert existing["version"] == "1.0.1"
    assert existing["verification_policy"]["tier"] == "manual"
