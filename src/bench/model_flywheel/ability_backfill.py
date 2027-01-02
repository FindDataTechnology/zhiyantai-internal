"""Backfill ability/1 manifests from the live registry and catalog declarations.

The catalog reconciliation report (``facet.ability-catalog-reconciliation/1``)
classifies catalog-only entries.  This module turns that report into a
reviewable backfill plan:

* ``live_published_missing_manifest``: restore the exact live ``manifest``
  payload from ``GET /api/abilities/<id>`` and attach an explicit manual
  verification policy (no deterministic verifier is declared in those
  manifests).
* entries backed by a public pack: build an ``ability/1`` manifest from the
  catalog declaration and the skill contents returned by
  ``GET /api/packs/<packId>`` (never placeholder skills).
* dashboard/interface-only entries: build an ``ability/1`` manifest from the
  catalog declaration (``ops``/``surfaces``/``widgets``/``actions``); these are
  backed by ``lib/board-ops.js`` and declare no skills.

It also optionally normalizes existing non-deterministic manifests that lack
an explicit ``verification_policy`` by adding ``tier=manual`` and bumping the
patch version.  It never invents deterministic verifiers and never marks
high-risk owner review as approved.
"""

from __future__ import annotations

import json
import re
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from src.bench.model_flywheel.ability_inventory import (
    ABILITY_SCHEMA,
    normalize_ability,
)

BACKFILL_SCHEMA = "facet.ability-manifest-backfill/1"
SEMVER_RE = re.compile(r"^(\d+)\.(\d+)\.(\d+)$")

LIVE_POLICY_NOTE = (
    "Restored from the live FACET registry manifest; the source manifest declares no "
    "deterministic verifier. Labels require human or ai_reviewer review, not deterministic gold."
)
CATALOG_POLICY_NOTE = (
    "Generated from the domains.json catalog declaration and public pack skill contents; "
    "no deterministic verifier is declared. Labels require human or ai_reviewer review."
)
UI_POLICY_NOTE = (
    "Declared UI/dashboard ability backed by lib/board-ops.js; no deterministic verifier is "
    "referenced. Labels require human or ai_reviewer review."
)
EXISTING_POLICY_NOTE = (
    "Explicit manual policy added during the 2027-01-02 contract rollout; no deterministic "
    "verifier is declared. Labels require human or ai_reviewer review."
)
LEGACY_CRITERIA_NOTE = (
    "Explicit manual policy for legacy criteria verifier_refs; the refs are acceptance "
    "criteria strings, not an executable deterministic verifier."
)


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def bump_patch(version: str) -> str:
    m = SEMVER_RE.match(str(version or "").strip())
    if not m:
        raise ValueError(f"version is not plain semver x.y.z: {version!r}")
    return f"{m.group(1)}.{m.group(2)}.{int(m.group(3)) + 1}"


def manual_policy(note: str) -> dict[str, Any]:
    return {
        "tier": "manual",
        "allowed_label_sources": ["human", "ai_reviewer"],
        "deterministic_gold": False,
        "note": note,
    }


def _get_json(url: str, *, timeout: float, urlopen: Callable[..., Any] | None = None) -> dict[str, Any]:
    fetch = urlopen or urllib.request.urlopen
    with fetch(url, timeout=timeout) as resp:
        status = int(getattr(resp, "status", 200) or 200)
        body = resp.read()
    if status != 200:
        raise RuntimeError(f"HTTP {status} for {url}")
    data = json.loads(body.decode("utf-8") if isinstance(body, (bytes, bytearray)) else body)
    if not isinstance(data, dict):
        raise RuntimeError(f"non-object JSON for {url}")
    return data


def fetch_live_manifest(
    ability_id: str,
    *,
    api_base: str,
    timeout: float = 10.0,
    urlopen: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    url = f"{api_base.rstrip('/')}/api/abilities/{urllib.parse.quote(ability_id, safe='')}"
    data = _get_json(url, timeout=timeout, urlopen=urlopen)
    ability = data.get("ability")
    manifest = ability.get("manifest") if isinstance(ability, dict) else None
    if not isinstance(manifest, dict):
        raise RuntimeError(f"live response for {ability_id} has no ability.manifest")
    if manifest.get("schema") != ABILITY_SCHEMA or manifest.get("id") != ability_id:
        raise RuntimeError(f"live manifest identity/schema mismatch for {ability_id}")
    if not manifest.get("name") or not manifest.get("description") or not manifest.get("version"):
        raise RuntimeError(f"live manifest missing name/description/version for {ability_id}")
    return {"manifest": manifest, "live_version": ability.get("version") or manifest.get("version")}


def fetch_pack_manifest(
    pack_id: str,
    *,
    api_base: str,
    timeout: float = 15.0,
    urlopen: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    url = f"{api_base.rstrip('/')}/api/packs/{urllib.parse.quote(pack_id, safe='')}"
    data = _get_json(url, timeout=timeout, urlopen=urlopen)
    manifest = data.get("manifest")
    if not isinstance(manifest, dict):
        raise RuntimeError(f"pack {pack_id} has no manifest object")
    return manifest


def domain_map_from_catalog(domains_doc: dict[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for binding in domains_doc.get("domainBindings") or []:
        if not isinstance(binding, dict):
            continue
        aid = str(binding.get("abilityId") or "").strip()
        did = str(binding.get("domainId") or "").strip()
        if aid and did and aid not in out:
            out[aid] = did
    return out


def catalog_entry_map(domains_doc: dict[str, Any]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for entry in domains_doc.get("abilityCatalog") or []:
        if isinstance(entry, dict) and entry.get("id"):
            out[str(entry["id"])] = entry
    return out


def _boundary_from_explain(entry: dict[str, Any], fallback: str) -> str:
    explain = entry.get("explain") if isinstance(entry.get("explain"), dict) else {}
    boundaries = explain.get("boundaries")
    if isinstance(boundaries, list):
        parts = [str(x).strip() for x in boundaries if str(x).strip()]
        if parts:
            return "；".join(parts)
    return fallback


def build_pack_manifest(
    entry: dict[str, Any],
    domain_id: str,
    pack_manifest: dict[str, Any],
) -> dict[str, Any]:
    """Build an ability manifest from catalog declaration + real pack skills."""
    skill_entries = {
        str(s.get("name")).strip(): s
        for s in (pack_manifest.get("skills") or [])
        if isinstance(s, dict) and s.get("name")
    }
    skills: list[dict[str, str]] = []
    missing: list[str] = []
    for raw_name in entry.get("skills") or []:
        name = str(raw_name).strip()
        if not name:
            continue
        item = skill_entries.get(name)
        content = item.get("content") if isinstance(item, dict) else ""
        if isinstance(content, str) and content.strip():
            skills.append({"name": name, "content": content})
        else:
            missing.append(name)
    if missing:
        raise ValueError(f"missing skill contents for {entry.get('id')}: {', '.join(missing)}")
    if not skills:
        raise ValueError(f"catalog entry {entry.get('id')} has no skills to embed")
    description = str(entry.get("description") or entry.get("label") or "").strip()
    boundary = _boundary_from_explain(
        entry,
        f"迁移自 web/public/domains.json（domain={domain_id}, packId={entry.get('packId')}）；"
        "仅嵌入公开 pack 中已存在的 SKILL.md 原文，不生成占位技能，不声明未登记权限。",
    )
    manifest: dict[str, Any] = {
        "schema": ABILITY_SCHEMA,
        "id": str(entry["id"]),
        "name": str(entry.get("label") or entry.get("label_en") or entry["id"]).strip(),
        "description": description,
        "owner": f"finddata/{domain_id}",
        "domain": domain_id,
        "version": "1.0.0",
        "contract": {
            "input": "用户自然语言请求；domains.json 未声明更细的输入结构，由纳入的 skills 指引处理。",
            "output": description,
            "boundary": boundary,
            "verifiers": [],
        },
        "skills": skills,
        "permissions": [],
        "verification_policy": manual_policy(CATALOG_POLICY_NOTE),
    }
    for key in ("surfaces", "widgets", "actions", "ops"):
        if entry.get(key) is not None:
            manifest[key] = entry[key]
    return manifest


def build_ui_manifest(entry: dict[str, Any], domain_id: str) -> dict[str, Any]:
    """Build an ability manifest for an ops/dashboard-only catalog declaration."""
    ops = [str(x).strip() for x in (entry.get("ops") or []) if str(x).strip()]
    if not ops:
        raise ValueError(f"catalog entry {entry.get('id')} has no ops to declare")
    description = str(entry.get("description") or entry.get("label") or "").strip()
    boundary = _boundary_from_explain(
        entry,
        "只读查询，不修改平台数据；数据不可用时如实返回错误/空态，不补 0、不伪造读数。",
    )
    manifest: dict[str, Any] = {
        "schema": ABILITY_SCHEMA,
        "id": str(entry["id"]),
        "name": str(entry.get("label") or entry.get("label_en") or entry["id"]).strip(),
        "description": description,
        "owner": f"finddata/{domain_id}",
        "domain": domain_id,
        "version": "1.0.0",
        "contract": {
            "input": f"通过 /api/ability-ops/{entry['id']}/<op> 读取；ops: {', '.join(ops)}",
            "output": description,
            "boundary": boundary,
            "verifiers": [],
        },
        "skills": [],
        "permissions": [],
        "verification_policy": manual_policy(UI_POLICY_NOTE),
    }
    for key in ("surfaces", "widgets", "actions", "ops"):
        if entry.get(key) is not None:
            manifest[key] = entry[key]
    return manifest


def restore_live_manifest(manifest: dict[str, Any]) -> tuple[dict[str, Any], bool]:
    """Return a copy with an explicit manual policy, bumping patch if changed."""
    doc = json.loads(json.dumps(manifest))
    if isinstance(doc.get("verification_policy"), dict):
        return doc, False
    doc["verification_policy"] = manual_policy(LIVE_POLICY_NOTE)
    doc["version"] = bump_patch(str(doc.get("version") or "0.0.0"))
    return doc, True


def normalize_existing_manifest(doc: dict[str, Any], source_file: str) -> tuple[dict[str, Any], bool]:
    """Add explicit manual policy to non-deterministic, non-deprecated manifests."""
    if not isinstance(doc, dict) or doc.get("schema") != ABILITY_SCHEMA:
        return doc, False
    if doc.get("deprecated") or doc.get("supersededBy") or doc.get("superseded_by"):
        return doc, False
    if isinstance(doc.get("verification_policy"), dict):
        return doc, False
    record = normalize_ability(doc, source_file)
    tier = record.get("verification_tier")
    if tier == "deterministic":
        return doc, False
    note = LEGACY_CRITERIA_NOTE if record.get("verifier_refs") else EXISTING_POLICY_NOTE
    out = json.loads(json.dumps(doc))
    out["verification_policy"] = manual_policy(note)
    out["version"] = bump_patch(str(out.get("version") or "0.0.0"))
    return out, True


def _write_manifest(path: Path, manifest: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def run_backfill(
    *,
    platform_root: str | Path,
    reconcile_report: dict[str, Any],
    api_base: str,
    timeout: float = 15.0,
    apply: bool = False,
    normalize_existing: bool = True,
    urlopen: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """Plan/apply manifest backfill for catalog-only entries and normalize policies."""
    root = Path(platform_root)
    domains_path = root / "web" / "public" / "domains.json"
    domains_doc = json.loads(domains_path.read_text(encoding="utf-8"))
    domain_of = domain_map_from_catalog(domains_doc)
    entries = catalog_entry_map(domains_doc)
    out_dir = root / "docs" / "ability-portfolio" / "ability-manifests"
    pack_cache: dict[str, dict[str, Any]] = {}
    written: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    for row in reconcile_report.get("entries") or []:
        if not isinstance(row, dict) or not row.get("id"):
            continue
        aid = str(row["id"])
        entry = entries.get(aid)
        if not entry:
            skipped.append({"id": aid, "reason": "not_in_catalog"})
            continue
        domain_id = domain_of.get(aid)
        if not domain_id:
            errors.append({"id": aid, "error": "no_domain_binding"})
            continue
        target = out_dir / f"{aid}.ability.json"
        try:
            if row.get("classification") == "live_published_missing_manifest":
                live = fetch_live_manifest(aid, api_base=api_base, timeout=timeout, urlopen=urlopen)
                manifest, changed = restore_live_manifest(live["manifest"])
                source = "live_registry_manifest"
                live_version = live.get("live_version")
            elif entry.get("packId") and entry.get("skills"):
                pid = str(entry["packId"])
                if pid not in pack_cache:
                    pack_cache[pid] = fetch_pack_manifest(pid, api_base=api_base, timeout=timeout, urlopen=urlopen)
                manifest = build_pack_manifest(entry, domain_id, pack_cache[pid])
                changed = False
                source = "catalog_plus_pack_skills"
                live_version = None
            elif entry.get("ops"):
                manifest = build_ui_manifest(entry, domain_id)
                changed = False
                source = "catalog_plus_board_ops"
                live_version = None
            else:
                skipped.append({"id": aid, "reason": "no_supported_source", "classification": row.get("classification")})
                continue
            if target.exists():
                # Never overwrite an existing manifest during a backfill run.
                skipped.append({"id": aid, "reason": "target_exists", "file": str(target.relative_to(root))})
                continue
            if apply:
                _write_manifest(target, manifest)
            written.append(
                {
                    "id": aid,
                    "classification": row.get("classification"),
                    "source": source,
                    "domain": domain_id,
                    "version": manifest.get("version"),
                    "live_version": live_version,
                    "policy_bumped": changed,
                    "skills": len(manifest.get("skills") or []),
                    "ops": len(manifest.get("ops") or []),
                    "file": str(target.relative_to(root)),
                }
            )
            seen_ids.add(aid)
        except Exception as exc:  # noqa: BLE001 - report per-entry failure, keep going
            errors.append({"id": aid, "error": str(exc)[:300]})

    normalized: list[dict[str, Any]] = []
    if normalize_existing:
        # Mirror ability_inventory.scan_abilities precedence: the primary
        # abilities/ tree wins over duplicate snapshots in the extra portfolio
        # directory; never rewrite an ignored duplicate.
        primary_ids: set[str] = set()
        roots = [root / "abilities", out_dir]
        candidates: list[Path] = []
        for scan_root in roots:
            if not scan_root.exists():
                continue
            for path in sorted(scan_root.rglob("*.json")):
                try:
                    doc = json.loads(path.read_text(encoding="utf-8"))
                except Exception:
                    continue
                if not isinstance(doc, dict) or doc.get("schema") != ABILITY_SCHEMA:
                    continue
                aid = str(doc.get("id") or "").strip()
                if not aid:
                    continue
                if scan_root == out_dir and aid in primary_ids:
                    continue
                if scan_root == root / "abilities":
                    primary_ids.add(aid)
                candidates.append(path)
        for path in candidates:
            doc = json.loads(path.read_text(encoding="utf-8"))
            rel = str(path.relative_to(root))
            try:
                new_doc, changed = normalize_existing_manifest(doc, rel)
            except Exception as exc:  # noqa: BLE001
                errors.append({"id": doc.get("id"), "error": f"normalize {rel}: {exc}"})
                continue
            if not changed:
                continue
            if apply:
                _write_manifest(path, new_doc)
            normalized.append(
                {
                    "id": new_doc.get("id"),
                    "file": rel,
                    "from_version": doc.get("version"),
                    "to_version": new_doc.get("version"),
                }
            )

    return {
        "schema": BACKFILL_SCHEMA,
        "generated_at": _now_iso(),
        "api_base": api_base,
        "applied": bool(apply),
        "summary": {
            "reconciliation_entries": len(reconcile_report.get("entries") or []),
            "backfilled": len(written),
            "normalized_existing": len(normalized),
            "skipped": len(skipped),
            "errors": len(errors),
        },
        "backfilled": written,
        "normalized": normalized,
        "skipped": skipped,
        "errors": errors,
    }


def render_backfill_markdown(report: dict[str, Any]) -> str:
    lines = ["# Ability Manifest Backfill", ""]
    lines.append(f"- schema: `{report.get('schema')}`")
    lines.append(f"- generated_at: `{report.get('generated_at')}`")
    lines.append(f"- api_base: `{report.get('api_base')}`")
    lines.append(f"- applied: `{report.get('applied')}`")
    lines.append("")
    summary = report.get("summary") or {}
    lines.append("## Summary")
    lines.append("")
    for key in ("reconciliation_entries", "backfilled", "normalized_existing", "skipped", "errors"):
        lines.append(f"- {key}: **{summary.get(key, 0)}**")
    lines.append("")
    lines.append("## Backfilled manifests")
    lines.append("")
    lines.append("| id | classification | source | domain | version | live version | skills | ops | policy bumped |")
    lines.append("|---|---|---|---|---|---|---:|---:|---|")
    for row in report.get("backfilled") or []:
        lines.append(
            f"| {row.get('id')} | `{row.get('classification')}` | {row.get('source')} | {row.get('domain')} | "
            f"{row.get('version')} | {row.get('live_version') or '—'} | {row.get('skills', 0)} | {row.get('ops', 0)} | "
            f"{'yes' if row.get('policy_bumped') else 'no'} |"
        )
    lines.append("")
    lines.append("## Normalized existing manifests")
    lines.append("")
    lines.append("| id | file | from | to |")
    lines.append("|---|---|---|---|")
    for row in report.get("normalized") or []:
        lines.append(f"| {row.get('id')} | {row.get('file')} | {row.get('from_version')} | {row.get('to_version')} |")
    lines.append("")
    if report.get("skipped"):
        lines.append("## Skipped")
        lines.append("")
        for row in report["skipped"]:
            lines.append(f"- `{row.get('id')}`: {row.get('reason')}")
        lines.append("")
    if report.get("errors"):
        lines.append("## Errors")
        lines.append("")
        for row in report["errors"]:
            lines.append(f"- `{row.get('id')}`: {row.get('error')}")
        lines.append("")
    return "\n".join(lines) + "\n"
