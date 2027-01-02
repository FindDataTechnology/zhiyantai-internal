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
DOMAIN_OWNER_SCHEMA = "ability-domain-owners/1"
CONTRACT_POLICY_SCHEMA = "facet.ability-contract-policy/1"
VERIFICATION_TIERS = ("deterministic", "manual", "unknown")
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


def _permissions_value(doc: dict[str, Any]) -> tuple[bool, list[Any]]:
    """Return (declared, permissions) for the explicit permissions contract.

    ``permissions: []`` is a deliberate declaration ("this ability needs no
    permissions"), not a missing field. Missing means neither the manifest nor
    its ``contract`` carries a list-valued ``permissions`` key.
    """
    contract = doc.get("contract") if isinstance(doc.get("contract"), dict) else {}
    for source in (doc, contract):
        if "permissions" in source and isinstance(source.get("permissions"), list):
            return True, list(source["permissions"])
    return False, []


def _permissions_present(doc: dict[str, Any]) -> bool:
    return _permissions_value(doc)[0]


def _looks_executable_ref(ref: str) -> bool:
    """Conservative: an executable verifier ref is an ASCII path/identifier, not a criteria sentence."""
    text = str(ref or "").strip()
    if not text or any(ch.isspace() for ch in text):
        return False
    if not all(33 <= ord(ch) < 127 for ch in text):
        return False
    return True


def _verification_policy(doc: dict[str, Any]) -> dict[str, Any]:
    """Normalize the explicit verification policy contract."""
    raw = doc.get("verification_policy")
    refs = _verifier_refs(doc)
    if isinstance(raw, str):
        raw = {"tier": raw}
    if isinstance(raw, dict):
        tier = str(raw.get("tier") or raw.get("mode") or "unknown").strip().lower()
        if tier not in VERIFICATION_TIERS:
            tier = "unknown"
        allowed = raw.get("allowed_label_sources")
        if not isinstance(allowed, list) or not allowed:
            allowed = (
                ["deterministic_verifier"] if tier == "deterministic"
                else ["human", "ai_reviewer"] if tier == "manual"
                else []
            )
        return {
            "explicit": True,
            "tier": tier,
            "allowed_label_sources": sorted(set(str(x) for x in allowed if _nonempty(x))),
            "deterministic_gold": bool(raw.get("deterministic_gold")) if "deterministic_gold" in raw else tier == "deterministic",
            "note": str(raw.get("note") or "").strip() or None,
        }
    if refs:
        executable = all(_looks_executable_ref(ref) for ref in refs)
        if executable:
            return {
                "explicit": False,
                "tier": "deterministic",
                "allowed_label_sources": ["deterministic_verifier"],
                "deterministic_gold": True,
                "note": "legacy executable verifier_refs without explicit verification_policy",
            }
        return {
            "explicit": False,
            "tier": "manual",
            "allowed_label_sources": ["human", "ai_reviewer"],
            "deterministic_gold": False,
            "note": "legacy verifier_refs are criteria strings, not a deterministic executable verifier",
        }
    return {
        "explicit": False,
        "tier": "unknown",
        "allowed_label_sources": [],
        "deterministic_gold": False,
        "note": None,
    }


def _contract_io(doc: dict[str, Any]) -> tuple[bool, bool]:
    contract = doc.get("contract") if isinstance(doc.get("contract"), dict) else {}
    return _nonempty(contract.get("input")), _nonempty(contract.get("output"))


def load_domain_owner_registry(path: str | Path) -> dict[str, str]:
    """Load ``ability-domain-owners/1`` -> {domain: owner}."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, dict) or data.get("schema") != DOMAIN_OWNER_SCHEMA:
        raise ValueError(f"domain owner registry must use schema {DOMAIN_OWNER_SCHEMA}")
    domains = data.get("domains")
    if not isinstance(domains, dict) or not domains:
        raise ValueError("domain owner registry requires non-empty 'domains' object")
    out: dict[str, str] = {}
    for domain, entry in domains.items():
        owner = entry.get("owner") if isinstance(entry, dict) else entry
        if not _nonempty(domain) or not isinstance(owner, str) or not owner.strip():
            raise ValueError(f"domain owner entry invalid: {domain!r}")
        out[str(domain).strip()] = owner.strip()
    return out


def load_contract_policy(path: str | Path) -> dict[str, Any]:
    """Load ``facet.ability-contract-policy/1`` (high-risk review list)."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, dict) or data.get("schema") != CONTRACT_POLICY_SCHEMA:
        raise ValueError(f"contract policy must use schema {CONTRACT_POLICY_SCHEMA}")
    high = data.get("high_risk_abilities") or {}
    if isinstance(high, list):
        high = {str(item): {"reason": "listed high-risk", "review_status": "required"} for item in high if _nonempty(item)}
    if not isinstance(high, dict):
        raise ValueError("contract policy high_risk_abilities must be object or list")
    normalized: dict[str, dict[str, Any]] = {}
    for ability_id, entry in high.items():
        if isinstance(entry, str):
            entry = {"reason": entry, "review_status": "required"}
        elif not isinstance(entry, dict):
            entry = {}
        normalized[str(ability_id)] = {
            "reason": str(entry.get("reason") or "high-risk ability requires owner review"),
            "review_status": str(entry.get("review_status") or "required"),
        }
    return {"high_risk_abilities": normalized}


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
        if record.get("verification_policy", {}).get("explicit"):
            reasons.append("verification_unknown")
        else:
            reasons.append("missing_verifier")
    if not record["completeness"]["has_permissions"]:
        reasons.append("missing_permissions")
    if not record["completeness"]["has_owner"]:
        reasons.append("missing_domain_owner")
    if record.get("requires_owner_review") and record.get("owner_review_status") != "approved":
        reasons.append("owner_review_required")
    if reasons:
        return "draft", reasons
    return "published_candidate", []


def normalize_ability(
    doc: dict[str, Any],
    source_file: str,
    *,
    domain_owner: str | None = None,
    high_risk: dict[str, Any] | None = None,
) -> dict[str, Any]:
    contract = doc.get("contract") if isinstance(doc.get("contract"), dict) else {}
    has_input, has_output = _contract_io(doc)
    verifier_refs = _verifier_refs(doc)
    permissions_declared, permissions = _permissions_value(doc)
    verification = _verification_policy(doc)
    description = _short_description(doc)
    version = doc.get("version") if isinstance(doc.get("version"), str) else ""
    ability_id = str(doc.get("id")).strip() if _nonempty(doc.get("id")) else None
    manifest_owner = str(doc.get("owner")).strip() if _nonempty(doc.get("owner")) else None
    domain = str(doc.get("domain")).strip() if _nonempty(doc.get("domain")) else ""
    effective_owner = manifest_owner or (str(domain_owner).strip() if _nonempty(domain_owner) else None)
    owner_source = "manifest" if manifest_owner else ("domain_registry" if effective_owner else None)
    risk = (high_risk or {}).get(ability_id) if ability_id else None
    requires_review = bool(risk and risk.get("review_status") != "approved")
    record: dict[str, Any] = {
        "id": ability_id,
        "version": version,
        "name": str(doc.get("name")).strip() if _nonempty(doc.get("name")) else "",
        "domain": domain,
        "owner": manifest_owner,
        "domain_owner": str(domain_owner).strip() if _nonempty(domain_owner) else None,
        "effective_owner": effective_owner,
        "owner_source": owner_source,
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
        "verification_policy": verification,
        "verification_tier": verification["tier"],
        "allowed_label_sources": verification["allowed_label_sources"],
        "deterministic_gold": verification["deterministic_gold"],
        "requires_owner_review": requires_review,
        "owner_review_status": (risk or {}).get("review_status") if risk else None,
        "owner_review_reason": (risk or {}).get("reason") if risk else None,
        "permissions_present": permissions_declared,
        "permissions_count": len(permissions),
        "permissions_explicit_empty": permissions_declared and len(permissions) == 0,
        "skills_count": len(doc.get("skills") or []),
        "skill_refs_count": len(doc.get("skillRefs") or []),
        "mcp_servers_count": len(doc.get("mcpServers") or []),
        "completeness": {
            "has_id": bool(_nonempty(doc.get("id"))),
            "has_name": bool(_nonempty(doc.get("name"))),
            "has_domain": bool(_nonempty(doc.get("domain"))),
            "has_version": bool(SEMVER_RE.match(version)),
            "has_description": bool(description),
            "has_owner": bool(effective_owner),
            "has_explicit_owner": bool(manifest_owner),
            "has_domain_owner": bool(domain_owner),
            "has_input_contract": has_input,
            "has_output_contract": has_output,
            "has_verifier": bool(verifier_refs) or verification["tier"] in ("deterministic", "manual"),
            "has_permissions": permissions_declared,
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
    domain_owners: dict[str, str] | None = None,
    contract_policy: dict[str, Any] | None = None,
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
            raw_domain = str(doc.get("domain") or "").strip()
            domain_owner = (domain_owners or {}).get(raw_domain)
            high_risk = (contract_policy or {}).get("high_risk_abilities") or {}
            record = normalize_ability(doc, rel, domain_owner=domain_owner, high_risk=high_risk)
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

    owner_manifest = sum(1 for r in abilities if r["owner_source"] == "manifest")
    owner_domain = sum(1 for r in abilities if r["owner_source"] == "domain_registry")
    owner_missing = sum(1 for r in abilities if not r["effective_owner"])
    all_domains = sorted({r["domain"] or "(missing)" for r in abilities})
    unowned_domains = sorted(
        d for d in all_domains
        if d != "(missing)" and not (domain_owners or {}).get(d)
        and any(r["domain"] == d and not r["effective_owner"] for r in abilities)
    )
    verification_counts = Counter(r["verification_tier"] for r in abilities)
    review_rows = [
        {
            "id": r["id"], "domain": r["domain"], "effective_owner": r["effective_owner"],
            "reason": r["owner_review_reason"], "owner_review_status": r["owner_review_status"],
        }
        for r in abilities if r["owner_review_status"] is not None
    ]
    permissions_counts = {
        "explicit_nonempty": sum(1 for r in abilities if r["permissions_present"] and r["permissions_count"] > 0),
        "explicit_empty": sum(1 for r in abilities if r["permissions_explicit_empty"]),
        "missing": sum(1 for r in abilities if not r["permissions_present"]),
    }
    verification_sources = {
        "explicit_policy": sum(1 for r in abilities if (r.get("verification_policy") or {}).get("explicit")),
        "legacy_verifier_refs": sum(
            1 for r in abilities
            if not (r.get("verification_policy") or {}).get("explicit") and r.get("verifier_refs")
        ),
        "unknown": sum(1 for r in abilities if not (r.get("verification_policy") or {}).get("explicit") and not r.get("verifier_refs")),
    }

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
            "owner_policy": {
                "domain_registry_provided": bool(domain_owners),
                "manifest_owner": owner_manifest,
                "domain_owner_fallback": owner_domain,
                "missing_owner": owner_missing,
                "unowned_domains": unowned_domains,
                "domain_owners": dict(sorted((domain_owners or {}).items())),
            },
            "permissions_policy": permissions_counts,
            "verification": {
                "tiers": {tier: verification_counts.get(tier, 0) for tier in VERIFICATION_TIERS},
                "sources": verification_sources,
            },
            "owner_review": {
                "required_count": sum(1 for r in review_rows if r.get("owner_review_status") != "approved"),
                "approved_count": sum(1 for r in review_rows if r.get("owner_review_status") == "approved"),
                "required": review_rows,
            },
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
    domain_owners_file: str | Path | None = None,
    contract_policy_file: str | Path | None = None,
) -> dict[str, Any]:
    domain_owners = load_domain_owner_registry(domain_owners_file) if domain_owners_file is not None else None
    contract_policy = load_contract_policy(contract_policy_file) if contract_policy_file is not None else None
    report = scan_abilities(
        src_dir,
        catalog_version=catalog_version,
        extra_dirs=extra_dirs,
        catalog_json=catalog_json,
        domain_owners=domain_owners,
        contract_policy=contract_policy,
    )
    report["generated_at"] = generated_at or datetime.now(timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    report["source"] = {
        "path": str(src_dir),
        "extra_dirs": [str(p) for p in (extra_dirs or [])],
        "catalog_json": str(catalog_json) if catalog_json is not None else None,
        "domain_owners_file": str(domain_owners_file) if domain_owners_file is not None else None,
        "contract_policy_file": str(contract_policy_file) if contract_policy_file is not None else None,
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
    owner_policy = summary.get("owner_policy") or {}
    permissions_policy = summary.get("permissions_policy") or {}
    verification = summary.get("verification") or {}
    review = summary.get("owner_review") or {}
    if owner_policy or permissions_policy or verification:
        lines.append("### Contract policy")
        lines.append("")
        if owner_policy:
            lines.append(
                f"- owner: manifest **{owner_policy.get('manifest_owner', 0)}**, "
                f"domain-registry fallback **{owner_policy.get('domain_owner_fallback', 0)}**, "
                f"missing **{owner_policy.get('missing_owner', 0)}**"
                + (f"; unowned domains: {', '.join(owner_policy.get('unowned_domains') or [])}" if owner_policy.get("unowned_domains") else "")
            )
        if permissions_policy:
            lines.append(
                f"- permissions: explicit non-empty **{permissions_policy.get('explicit_nonempty', 0)}**, "
                f"explicit empty `[]` **{permissions_policy.get('explicit_empty', 0)}**, "
                f"missing **{permissions_policy.get('missing', 0)}**"
            )
        if verification:
            tiers = verification.get("tiers") or {}
            lines.append(
                "- verification tiers: "
                + ", ".join(f"{tier} **{tiers.get(tier, 0)}**" for tier in VERIFICATION_TIERS)
            )
        if review:
            lines.append(
                f"- owner review: required **{review.get('required_count', 0)}** "
                f"(approved **{review.get('approved_count', 0)}**)"
            )
        lines.append("")
    lines.append("### Domains")
    lines.append("")
    lines.append("| domain | abilities | domain owner |")
    lines.append("|---|---:|---|")
    domain_owners = owner_policy.get("domain_owners") or {}
    for domain, count in (summary.get("domains") or {}).items():
        lines.append(f"| {domain} | {count} | {domain_owners.get(domain) or '—'} |")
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
    lines.append("| id | domain | version | effective owner | verification | status | missing / notes |")
    lines.append("|---|---|---|---|---|---|---|")
    for record in report.get("abilities") or []:
        reasons = ", ".join(record.get("status_reasons") or []) or "—"
        lines.append(
            f"| {record.get('id')} | {record.get('domain')} | {record.get('version')} | "
            f"{record.get('effective_owner') or '—'} | {record.get('verification_tier')} | "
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
    parser.add_argument("--domain-owners", help="ability-domain-owners/1 registry JSON")
    parser.add_argument("--contract-policy", help="facet.ability-contract-policy/1 JSON (high-risk review list)")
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
        domain_owners_file=args.domain_owners,
        contract_policy_file=args.contract_policy,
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
