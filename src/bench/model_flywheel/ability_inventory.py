"""Ability inventory and catalog-snapshot audit for the model flywheel.

This module is intentionally dependency-free (stdlib only) and read-only: it
scans ``abilities/**/*.json`` files that carry ``schema == "ability/1"``, emits
an auditable inventory with completeness flags, and computes a deterministic
snapshot digest. It does not invent, merge, rename, or execute abilities.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

ABILITY_SCHEMA = "ability/1"
INVENTORY_SCHEMA = "facet.ability-inventory/1"
CATALOG_SCHEMA = "facet.ability-catalog/1"
SEMVER_RE = re.compile(r"^\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?$")


def _nonempty(value: Any) -> bool:
    if value is None:
        return False
    if isinstance(value, str):
        return bool(value.strip())
    if isinstance(value, (list, tuple, dict, set)):
        return bool(value)
    return True


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _manifest_sha256(doc: dict[str, Any]) -> str:
    return _sha256_text(_canonical_json(doc))


def _short_description(doc: dict[str, Any]) -> str:
    raw = doc.get("summary") or doc.get("description")
    if not _nonempty(raw) and isinstance(doc.get("presentation"), dict):
        raw = doc["presentation"].get("tagline")
    if not isinstance(raw, str):
        return ""
    text = " ".join(raw.split())
    return text[:240]


def _verifier_refs(doc: dict[str, Any]) -> list[str]:
    contract = doc.get("contract") if isinstance(doc.get("contract"), dict) else {}
    out: list[str] = []
    for source in (doc.get("verifiers"), contract.get("verifiers")):
        if not isinstance(source, list):
            continue
        for item in source:
            if isinstance(item, str):
                if item.strip():
                    out.append(item.strip())
            elif isinstance(item, dict):
                value = item.get("id") or item.get("ref") or item.get("name")
                if _nonempty(value):
                    out.append(str(value).strip())
            elif item is not None:
                out.append(str(item))
    return sorted(set(out))


def _permissions_present(doc: dict[str, Any]) -> bool:
    contract = doc.get("contract") if isinstance(doc.get("contract"), dict) else {}
    return _nonempty(doc.get("permissions")) or _nonempty(contract.get("permissions"))


def _contract_io(doc: dict[str, Any]) -> tuple[bool, bool]:
    contract = doc.get("contract") if isinstance(doc.get("contract"), dict) else {}
    return _nonempty(contract.get("input")), _nonempty(contract.get("output"))


def _status_for(record: dict[str, Any]) -> tuple[str, list[str]]:
    if record["deprecated"] or record["superseded_by"]:
        return "deprecated", ["deprecated"]
    reasons: list[str] = []
    if not record["completeness"]["has_version"]:
        reasons.append("missing_semver")
    if not record["completeness"]["has_description"]:
        reasons.append("missing_description")
    if not record["completeness"]["has_input_contract"]:
        reasons.append("missing_input_contract")
    if not record["completeness"]["has_output_contract"]:
        reasons.append("missing_output_contract")
    if not record["completeness"]["has_verifier"]:
        reasons.append("missing_verifier")
    if not record["completeness"]["has_permissions"]:
        reasons.append("missing_permissions")
    if not record["completeness"]["has_owner"]:
        reasons.append("missing_owner")
    if reasons:
        return "draft", reasons
    return "published_candidate", []


def normalize_ability(doc: dict[str, Any], source_file: str) -> dict[str, Any]:
    contract = doc.get("contract") if isinstance(doc.get("contract"), dict) else {}
    has_input, has_output = _contract_io(doc)
    verifier_refs = _verifier_refs(doc)
    description = _short_description(doc)
    version = doc.get("version") if isinstance(doc.get("version"), str) else ""
    record: dict[str, Any] = {
        "id": str(doc.get("id")).strip() if _nonempty(doc.get("id")) else None,
        "version": version,
        "name": str(doc.get("name")).strip() if _nonempty(doc.get("name")) else "",
        "domain": str(doc.get("domain")).strip() if _nonempty(doc.get("domain")) else "",
        "owner": str(doc.get("owner")).strip() if _nonempty(doc.get("owner")) else None,
        "description": description,
        "deprecated": bool(doc.get("deprecated")),
        "superseded_by": doc.get("supersededBy") or doc.get("superseded_by"),
        "source_file": source_file,
        "manifest_sha256": _manifest_sha256(doc),
        "contract": {
            "has_input": has_input,
            "has_output": has_output,
            "has_boundary": _nonempty(contract.get("boundary")),
            "boundary": str(contract.get("boundary") or "").strip()[:400],
        },
        "verifier_refs": verifier_refs,
        "permissions_present": _permissions_present(doc),
        "skills_count": len(doc.get("skills") or []),
        "skill_refs_count": len(doc.get("skillRefs") or []),
        "mcp_servers_count": len(doc.get("mcpServers") or []),
        "completeness": {
            "has_id": bool(_nonempty(doc.get("id"))),
            "has_name": bool(_nonempty(doc.get("name"))),
            "has_domain": bool(_nonempty(doc.get("domain"))),
            "has_version": bool(SEMVER_RE.match(version)),
            "has_description": bool(description),
            "has_owner": bool(_nonempty(doc.get("owner"))),
            "has_input_contract": has_input,
            "has_output_contract": has_output,
            "has_verifier": bool(verifier_refs),
            "has_permissions": _permissions_present(doc),
        },
    }
    status, reasons = _status_for(record)
    record["status"] = status
    record["status_reasons"] = reasons
    return record


def scan_catalog_entries(catalog_json: str | Path) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Read ``web/public/domains.json#abilityCatalog`` entries.

    Catalog entries are lighter than ``ability/1`` manifests (label, pack,
    skills, explain); they count as known ability IDs for consumer-reference
    resolution, but are not treated as validated manifests.
    """
    path = Path(catalog_json)
    errors: list[dict[str, Any]] = []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001 - surface unreadable catalog
        return [], [{"file": str(path), "error": f"invalid_json: {exc}"}]
    entries = data.get("abilityCatalog") if isinstance(data, dict) else None
    if not isinstance(entries, list):
        return [], [{"file": str(path), "error": "abilityCatalog: required list"}]
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    for index, entry in enumerate(entries):
        if not isinstance(entry, dict) or not _nonempty(entry.get("id")):
            errors.append({"file": str(path), "error": f"abilityCatalog[{index}]: missing id"})
            continue
        ability_id = str(entry["id"]).strip()
        if ability_id in seen:
            errors.append({"file": str(path), "error": f"duplicate_id: {ability_id}"})
            continue
        seen.add(ability_id)
        rows.append(
            {
                "id": ability_id,
                "label": str(entry.get("label") or entry.get("label_en") or "").strip(),
                "description": str(entry.get("description") or "").strip()[:240],
                "pack_id": entry.get("packId") or entry.get("pack"),
                "skills_count": len(entry.get("skills") or []),
                "toolkits_present": _nonempty(entry.get("toolkits")),
                "source_kind": "catalog_entry",
            }
        )
    rows.sort(key=lambda r: r["id"])
    return rows, errors


def scan_abilities(
    src_dir: str | Path,
    *,
    catalog_version: str = "v0.1-draft",
    extra_dirs: Sequence[str | Path] | None = None,
    catalog_json: str | Path | None = None,
) -> dict[str, Any]:
    """Scan all ``ability/1`` manifests plus catalog-only ability entries.

    The returned report is deterministic for a given source tree + catalog
    version except for the ``generated_at`` field added by ``build_report``.
    """
    root = Path(src_dir)
    if not root.exists():
        raise FileNotFoundError(f"ability source directory not found: {root}")

    errors: list[dict[str, Any]] = []
    warnings: list[dict[str, Any]] = []
    abilities: list[dict[str, Any]] = []
    seen_ids: dict[str, str] = {}

    roots: list[Path] = [root]
    for extra in extra_dirs or []:
        extra_root = Path(extra)
        if not extra_root.exists():
            raise FileNotFoundError(f"extra ability source directory not found: {extra_root}")
        roots.append(extra_root)

    for root_index, source_root in enumerate(roots):
        for path in sorted(source_root.rglob("*.json")):
            rel = path.relative_to(source_root).as_posix()
            try:
                doc = json.loads(path.read_text(encoding="utf-8"))
            except Exception as exc:  # noqa: BLE001 - surface bad files in audit
                errors.append({"file": rel, "error": f"invalid_json: {exc}"})
                continue
            if not isinstance(doc, dict) or doc.get("schema") != ABILITY_SCHEMA:
                continue
            record = normalize_ability(doc, rel)
            ability_id = record.get("id")
            if not ability_id:
                errors.append({"file": rel, "error": "missing_id"})
                continue
            if ability_id in seen_ids:
                entry = {
                    "file": rel,
                    "ability_id": ability_id,
                    "kept": seen_ids[ability_id],
                }
                if root_index == 0:
                    errors.append(
                        {
                            "file": rel,
                            "error": f"duplicate_id: {ability_id} (first in {seen_ids[ability_id]})",
                        }
                    )
                else:
                    entry["note"] = "duplicate manifest in extra source ignored; primary manifest kept"
                    warnings.append(entry)
                continue
            seen_ids[ability_id] = rel
            abilities.append(record)

    catalog_entries: list[dict[str, Any]] = []
    if catalog_json is not None:
        catalog_entries, catalog_errors = scan_catalog_entries(catalog_json)
        errors.extend(catalog_errors)
    catalog_only = [entry for entry in catalog_entries if entry["id"] not in seen_ids]
    known_ids = set(seen_ids) | {entry["id"] for entry in catalog_entries}

    abilities.sort(key=lambda r: (r["domain"] or "", r["id"] or "", r["version"] or ""))
    domain_counts = Counter(r["domain"] or "(missing)" for r in abilities)
    status_counts = Counter(r["status"] for r in abilities)
    missing_counts: Counter[str] = Counter()
    for record in abilities:
        for reason in record["status_reasons"]:
            if reason != "deprecated":
                missing_counts[reason] += 1

    identity_rows = [
        {
            "id": r["id"],
            "version": r["version"],
            "domain": r["domain"],
            "status": r["status"],
            "manifest_sha256": r["manifest_sha256"],
        }
        for r in abilities
    ]
    catalog_identity_rows = [
        {
            "id": entry["id"],
            "pack_id": entry.get("pack_id"),
            "skills_count": entry.get("skills_count", 0),
        }
        for entry in catalog_entries
    ]
    catalog_digest = _sha256_text(
        _canonical_json(
            {
                "catalog_version": catalog_version,
                "abilities": identity_rows,
                "catalog_entries": catalog_identity_rows,
            }
        )
    )

    return {
        "schema": INVENTORY_SCHEMA,
        "catalog_version": catalog_version,
        "catalog_digest": catalog_digest,
        "summary": {
            "total": len(abilities),
            "manifests": len(abilities),
            "catalog_entries": len(catalog_entries),
            "catalog_only": len(catalog_only),
            "catalog_overlap": len(catalog_entries) - len(catalog_only),
            "known_abilities": len(known_ids),
            "statuses": dict(sorted(status_counts.items())),
            "domains": dict(sorted(domain_counts.items())),
            "missing_reasons": dict(sorted(missing_counts.items())),
        },
        "abilities": abilities,
        "catalog_entries": catalog_entries,
        "catalog_only_entries": catalog_only,
        "errors": errors,
        "warnings": warnings,
    }


def scan_ability_refs(packs_dir: str | Path, known_ids: set[str]) -> dict[str, Any]:
    """Collect ``abilityRefs`` from pack manifests and compare to *known_ids*.

    This is a consumer-side audit: unresolved IDs are not auto-created. They
    are reported as coverage gaps for the catalog review checklist.
    """
    root = Path(packs_dir)
    if not root.exists():
        raise FileNotFoundError(f"packs directory not found: {root}")
    refs: dict[str, dict[str, Any]] = {}
    for path in sorted(root.rglob("manifest.json")):
        try:
            doc = json.loads(path.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001 - malformed manifests belong to other gates
            continue
        if not isinstance(doc, dict):
            continue
        entries = doc.get("abilityRefs")
        if not isinstance(entries, list):
            continue
        rel = path.relative_to(root).as_posix()
        for entry in entries:
            ability_id = entry.get("id") if isinstance(entry, dict) else entry
            if not isinstance(ability_id, str) or not ability_id.strip():
                continue
            ability_id = ability_id.strip()
            row = refs.setdefault(ability_id, {"id": ability_id, "count": 0, "packs": []})
            row["count"] += 1
            if len(row["packs"]) < 20:
                row["packs"].append(rel)
    rows = []
    for ability_id in sorted(refs):
        row = refs[ability_id]
        row["resolved"] = ability_id in known_ids
        rows.append(row)
    unresolved = [r["id"] for r in rows if not r["resolved"]]
    return {
        "schema": "facet.ability-consumer-refs/1",
        "total_distinct_refs": len(rows),
        "resolved_count": len(rows) - len(unresolved),
        "unresolved_count": len(unresolved),
        "unresolved_ids": unresolved,
        "refs": rows,
    }


def build_report(
    src_dir: str | Path,
    *,
    catalog_version: str = "v0.1-draft",
    source_repo: str | None = None,
    source_commit: str | None = None,
    generated_at: str | None = None,
    packs_src: str | Path | None = None,
    packs_commit: str | None = None,
    extra_dirs: Sequence[str | Path] | None = None,
    catalog_json: str | Path | None = None,
) -> dict[str, Any]:
    report = scan_abilities(
        src_dir,
        catalog_version=catalog_version,
        extra_dirs=extra_dirs,
        catalog_json=catalog_json,
    )
    report["generated_at"] = generated_at or datetime.now(timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    report["source"] = {
        "path": str(src_dir),
        "extra_dirs": [str(p) for p in (extra_dirs or [])],
        "catalog_json": str(catalog_json) if catalog_json is not None else None,
        "repo": source_repo,
        "commit": source_commit,
    }
    if packs_src is not None:
        known_ids = {r["id"] for r in report["abilities"] if r.get("id")}
        known_ids |= {e["id"] for e in report.get("catalog_entries", []) if e.get("id")}
        report["consumer_refs"] = scan_ability_refs(packs_src, known_ids)
        report["consumer_refs"]["packs_source"] = str(packs_src)
        report["consumer_refs"]["packs_commit"] = packs_commit
    return report


def render_markdown(report: dict[str, Any]) -> str:
    summary = report.get("summary") or {}
    lines: list[str] = []
    lines.append(f"# Ability Inventory & Catalog {report.get('catalog_version')}")
    lines.append("")
    lines.append(f"- schema: `{report.get('schema')}`")
    lines.append(f"- catalog_digest: `{report.get('catalog_digest')}`")
    lines.append(f"- generated_at: `{report.get('generated_at')}`")
    source = report.get("source") or {}
    if source.get("commit") or source.get("repo"):
        lines.append(f"- source: `{source.get('repo') or ''}` @ `{source.get('commit') or ''}`")
    lines.append("")
    lines.append("## Summary")
    lines.append("")
    lines.append(f"- manifests: **{summary.get('manifests', summary.get('total', 0))}**")
    if "catalog_entries" in summary:
        lines.append(f"- domains.json abilityCatalog entries: **{summary.get('catalog_entries', 0)}**")
        lines.append(f"- catalog-only (no manifest): **{summary.get('catalog_only', 0)}**")
        lines.append(f"- known abilities (manifest ∪ catalog): **{summary.get('known_abilities', 0)}**")
    for status, count in (summary.get("statuses") or {}).items():
        lines.append(f"- {status}: **{count}**")
    lines.append("")
    lines.append("### Domains")
    lines.append("")
    lines.append("| domain | abilities |")
    lines.append("|---|---:|")
    for domain, count in (summary.get("domains") or {}).items():
        lines.append(f"| {domain} | {count} |")
    lines.append("")
    lines.append("### Missing reasons")
    lines.append("")
    if summary.get("missing_reasons"):
        lines.append("| reason | count |")
        lines.append("|---|---:|")
        for reason, count in summary["missing_reasons"].items():
            lines.append(f"| {reason} | {count} |")
    else:
        lines.append("None.")
    lines.append("")
    lines.append("## Abilities")
    lines.append("")
    lines.append("| id | domain | version | status | missing / notes |")
    lines.append("|---|---|---|---|---|")
    for record in report.get("abilities") or []:
        reasons = ", ".join(record.get("status_reasons") or []) or "—"
        lines.append(
            f"| {record.get('id')} | {record.get('domain')} | {record.get('version')} | "
            f"{record.get('status')} | {reasons} |"
        )
    lines.append("")
    catalog_only = report.get("catalog_only_entries") or []
    if catalog_only:
        lines.append("## Catalog-only ability entries (no ability/1 manifest)")
        lines.append("")
        lines.append("| id | label | pack_id | skills |")
        lines.append("|---|---|---|---:|")
        for entry in catalog_only:
            lines.append(
                f"| {entry.get('id')} | {entry.get('label')} | "
                f"{entry.get('pack_id') or '—'} | {entry.get('skills_count', 0)} |"
            )
        lines.append("")
    consumer = report.get("consumer_refs")
    if consumer:
        lines.append("## Consumer references")
        lines.append("")
        lines.append(
            f"- distinct referenced abilities: **{consumer.get('total_distinct_refs', 0)}** "
            f"(resolved **{consumer.get('resolved_count', 0)}**, "
            f"unresolved **{consumer.get('unresolved_count', 0)}**)"
        )
        if consumer.get("unresolved_ids"):
            lines.append(
                "- unresolved IDs: "
                + ", ".join(f"`{ability_id}`" for ability_id in consumer["unresolved_ids"])
            )
        lines.append("")
        lines.append("| ability | refs | resolved | packs (sample) |")
        lines.append("|---|---:|---|---|")
        for row in consumer.get("refs") or []:
            packs = ", ".join(row.get("packs") or [])
            lines.append(
                f"| {row.get('id')} | {row.get('count', 0)} | "
                f"{'yes' if row.get('resolved') else 'NO'} | {packs} |"
            )
        lines.append("")
    if report.get("warnings"):
        lines.append("## Warnings")
        lines.append("")
        for warn in report["warnings"]:
            lines.append(
                f"- `{warn.get('file')}`: duplicate id `{warn.get('ability_id')}` ignored; kept `{warn.get('kept')}`"
            )
        lines.append("")
    if report.get("errors"):
        lines.append("## Errors")
        lines.append("")
        for err in report["errors"]:
            lines.append(f"- `{err.get('file')}`: {err.get('error')}")
        lines.append("")
    return "\n".join(lines) + "\n"


def write_outputs(report: dict[str, Any], *, out_json: str | Path, out_md: str | Path | None = None) -> None:
    json_path = Path(out_json)
    json_path.parent.mkdir(parents=True, exist_ok=True)
    json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if out_md is not None:
        md_path = Path(out_md)
        md_path.parent.mkdir(parents=True, exist_ok=True)
        md_path.write_text(render_markdown(report), encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Scan ability/1 manifests into an inventory report.")
    parser.add_argument("--src", required=True, help="directory containing abilities/**/*.json")
    parser.add_argument("--extra-dir", action="append", default=[], help="extra directory of ability/1 manifests (e.g. docs/ability-portfolio/ability-manifests)")
    parser.add_argument("--catalog-json", help="domains.json containing abilityCatalog entries")
    parser.add_argument("--out-json", required=True)
    parser.add_argument("--out-md")
    parser.add_argument("--catalog-version", default="v0.1-draft")
    parser.add_argument("--source-repo")
    parser.add_argument("--source-commit")
    parser.add_argument("--packs-src", help="optional directory to scan pack manifest abilityRefs")
    parser.add_argument("--packs-commit")
    parser.add_argument("--generated-at")
    args = parser.parse_args(argv)

    report = build_report(
        args.src,
        catalog_version=args.catalog_version,
        source_repo=args.source_repo,
        source_commit=args.source_commit,
        generated_at=args.generated_at,
        packs_src=args.packs_src,
        packs_commit=args.packs_commit,
        extra_dirs=args.extra_dir,
        catalog_json=args.catalog_json,
    )
    write_outputs(report, out_json=args.out_json, out_md=args.out_md)
    print(
        f"abilities={report['summary']['total']} catalog_entries={report['summary'].get('catalog_entries', 0)} "
        f"known={report['summary'].get('known_abilities', report['summary']['total'])} "
        f"statuses={report['summary']['statuses']} "
        f"digest={report['catalog_digest']} errors={len(report['errors'])}"
    )
    return 0 if not report["errors"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
