"""Domain pack ability pin synchronization tests."""

from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import sys
from pathlib import Path

from src.bench.model_flywheel.domain_scaffold import sync_pack_abilities
from src.bench.model_flywheel.legal_exporter import load_domain_pack

REPO_ROOT = Path(__file__).resolve().parents[1]
CATALOG_PATH = REPO_ROOT / "domains/flywheel-catalog.yaml"


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _snapshot(ability_id: str, domain: str, name: str, version: str) -> dict:
    return {
        "ability_id": ability_id,
        "version": version,
        "digest": _digest(f"{ability_id}@{version}"),
        "domain": domain,
        "name": name,
        "description": f"{name}的真实描述",
        "published_at": "2027-01-02T00:00:00Z",
        "published_at_ms": 1798848000000,
    }


def _prepare(tmp_path: Path) -> tuple[Path, Path]:
    root = tmp_path / "repo"
    pack_src = REPO_ROOT / "domains/law-workbench/model-pack.yaml"
    pack_dst = root / "domains/law-workbench/model-pack.yaml"
    pack_dst.parent.mkdir(parents=True)
    shutil.copyfile(pack_src, pack_dst)
    snapshot_path = root / "ability_snapshots.jsonl"
    rows = [
        _snapshot("legal-research", "law-workbench", "法律检索与效力核查", "9.9.9"),
        _snapshot("new-law-ability", "law-workbench", "新增法律能力", "1.0.0"),
        _snapshot("other-domain", "finance-workbench", "其他领域能力", "1.0.0"),
    ]
    snapshot_path.write_text(
        "\n".join(json.dumps(row, ensure_ascii=False) for row in rows) + "\n",
        encoding="utf-8",
    )
    return root, snapshot_path


def test_sync_pack_abilities_preview_then_write_is_idempotent(tmp_path: Path):
    root, snapshot_path = _prepare(tmp_path)
    pack_path = root / "domains/law-workbench/model-pack.yaml"
    original = pack_path.read_text(encoding="utf-8")
    before = {a["ability_id"]: a for a in load_domain_pack(pack_path)["abilities"]}

    preview = sync_pack_abilities(CATALOG_PATH, snapshot_path, root, domains=["law-workbench"])
    assert preview["write"] is False
    assert preview["changed"] == 1
    result = preview["domains"][0]
    assert result["action"] == "would_update"
    assert [u["ability_id"] for u in result["updated"]] == ["legal-research"]
    assert result["updated"][0]["from_version"] != "9.9.9"
    assert result["updated"][0]["to_version"] == "9.9.9"
    assert result["added"] == [{"ability_id": "new-law-ability", "version": "1.0.0"}]
    assert pack_path.read_text(encoding="utf-8") == original

    applied = sync_pack_abilities(
        CATALOG_PATH, snapshot_path, root, domains=["law-workbench"], write=True
    )
    assert applied["changed"] == 1
    assert applied["updated"] == 1
    assert applied["domains"][0]["action"] == "updated"
    pack = load_domain_pack(pack_path)
    abilities = {a["ability_id"]: a for a in pack["abilities"]}
    assert abilities["legal-research"]["version"] == "9.9.9"
    assert abilities["legal-research"]["digest"] == _digest("legal-research@9.9.9")
    assert abilities["new-law-ability"]["version"] == "1.0.0"
    assert abilities["new-law-ability"]["role"] == "新增法律能力"
    # Existing abilities absent from this snapshot are preserved untouched.
    assert abilities["contract-review"]["version"] == before["contract-review"]["version"]
    assert abilities["contract-review"]["digest"] == before["contract-review"]["digest"]
    assert "legal-research" not in {a["ability_id"] for a in applied["domains"][0]["added"]}
    new_text = pack_path.read_text(encoding="utf-8")
    assert "\n\ntask_taxonomy:\n" in new_text

    again = sync_pack_abilities(
        CATALOG_PATH, snapshot_path, root, domains=["law-workbench"], write=True
    )
    assert again["changed"] == 0
    assert again["domains"][0]["action"] == "unchanged"


def test_sync_pack_abilities_handles_zero_indent_yaml_lists(tmp_path: Path):
    root = tmp_path / "repo"
    pack_dst = root / "domains/education/model-pack.yaml"
    pack_dst.parent.mkdir(parents=True)
    shutil.copyfile(REPO_ROOT / "domains/education/model-pack.yaml", pack_dst)
    snapshot_path = root / "ability_snapshots.jsonl"
    rows = [
        _snapshot("learning-coach", "education", "学习伙伴与辅导", "2.0.0"),
        _snapshot("new-edu-ability", "education", "新增教育能力", "1.0.0"),
    ]
    snapshot_path.write_text(
        "\n".join(json.dumps(row, ensure_ascii=False) for row in rows) + "\n",
        encoding="utf-8",
    )
    applied = sync_pack_abilities(
        CATALOG_PATH, snapshot_path, root, domains=["education"], write=True
    )
    assert applied["domains"][0]["action"] == "updated"
    pack = load_domain_pack(pack_dst)
    abilities = {a["ability_id"]: a for a in pack["abilities"]}
    assert abilities["learning-coach"]["version"] == "2.0.0"
    assert abilities["new-edu-ability"]["version"] == "1.0.0"
    text = pack_dst.read_text(encoding="utf-8")
    assert "\n- ability_id: new-edu-ability\n  version: 1.0.0\n" in text


def test_sync_pack_abilities_cli_preview(tmp_path: Path):
    root, snapshot_path = _prepare(tmp_path)
    proc = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts/model_flywheel.py"),
            "sync-pack-abilities",
            "--catalog",
            str(CATALOG_PATH),
            "--snapshot",
            str(snapshot_path),
            "--out-root",
            str(root),
            "--domain",
            "law-workbench",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    payload = json.loads(proc.stdout)
    assert payload["schema"] == "model_flywheel_pack_sync.v1"
    assert payload["write"] is False
    assert payload["domains"][0]["action"] == "would_update"
