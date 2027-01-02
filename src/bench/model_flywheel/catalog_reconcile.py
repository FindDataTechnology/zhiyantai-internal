"""Three-way ability catalog reconciliation.

Compares the three catalogs that can disagree about an ability:

1. ``ability/1`` manifests (inventory ``abilities``),
2. ``web/public/domains.json#abilityCatalog`` entries (inventory ``catalog_only_entries``),
3. the live FACET registry (``GET /api/abilities/<id>``).

The output classifies every catalog-only entry and suggests an owner action. It
never creates manifests or edits the catalog; a human/owner still decides
whether an entry should be backfilled, renamed, or retired.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

RECONCILE_SCHEMA = "facet.ability-catalog-reconciliation/1"


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def probe_live_abilities(
    ability_ids: list[str],
    *,
    api_base: str = "https://facet.finddatatech.cloud",
    timeout: float = 8.0,
    urlopen: Callable[..., Any] | None = None,
) -> dict[str, dict[str, Any]]:
    """Probe ``GET <api_base>/api/abilities/<id>`` for each id.

    Status ``200`` means the live registry serves the ability; ``404`` means it
    does not (or is not public). Other failures are recorded honestly as
    ``unknown`` rather than coerced into 404.
    """
    fetch = urlopen or urllib.request.urlopen
    out: dict[str, dict[str, Any]] = {}
    for ability_id in ability_ids:
        url = f"{api_base.rstrip('/')}/api/abilities/{urllib.parse.quote(ability_id, safe='')}"
        try:
            with fetch(url, timeout=timeout) as resp:
                status = int(getattr(resp, "status", 0) or 0)
            out[ability_id] = {"http_status": status, "registered": status == 200}
        except urllib.error.HTTPError as exc:
            status = int(exc.code)
            out[ability_id] = {"http_status": status, "registered": status == 200}
        except Exception as exc:  # noqa: BLE001 - network failure is recorded, not hidden
            out[ability_id] = {"http_status": None, "registered": None, "error": str(exc)[:160]}
    return out


def classify_catalog_only(entry: dict[str, Any], *, consumer_referenced: bool, live: dict[str, Any] | None) -> tuple[str, str]:
    """Return ``(classification, suggested_action)`` for one catalog-only entry."""
    live = live or {}
    if live.get("registered") is True:
        return (
            "live_published_missing_manifest",
            "backfill ability/1 manifest from live registry/source; until then mark coverage_gap",
        )
    if consumer_referenced:
        return (
            "consumer_referenced_missing_manifest",
            "owner supplies ability/1 manifest or consumer removes the abilityRef; do not fabricate a shell",
        )
    if entry.get("pack_id") and int(entry.get("skills_count") or 0) > 0:
        return (
            "catalog_only_with_pack_no_manifest",
            "confirm the pack binding and backfill an owner-reviewed manifest if the ability is real",
        )
    return (
        "stale_or_candidate_entry",
        "after owner confirmation mark as candidate/stale or remove from domains.json catalog",
    )


def reconcile_catalog_only(
    inventory: dict[str, Any],
    *,
    live: dict[str, dict[str, Any]] | None = None,
    api_base: str | None = None,
) -> dict[str, Any]:
    """Classify catalog-only entries using consumer refs and optional live probes."""
    consumer = inventory.get("consumer_refs") or {}
    referenced = {
        row.get("id")
        for row in (consumer.get("refs") or [])
        if isinstance(row, dict) and row.get("id")
    }
    live = live or {}
    rows: list[dict[str, Any]] = []
    for entry in inventory.get("catalog_only_entries") or []:
        if not isinstance(entry, dict) or not entry.get("id"):
            continue
        ability_id = entry["id"]
        live_row = live.get(ability_id) or {}
        classification, action = classify_catalog_only(
            entry,
            consumer_referenced=ability_id in referenced,
            live=live_row,
        )
        rows.append(
            {
                "id": ability_id,
                "label": entry.get("label") or "",
                "pack_id": entry.get("pack_id"),
                "skills_count": int(entry.get("skills_count") or 0),
                "consumer_referenced": ability_id in referenced,
                "live_http_status": live_row.get("http_status"),
                "live_registered": live_row.get("registered"),
                "classification": classification,
                "suggested_action": action,
            }
        )
    rows.sort(key=lambda r: (r["classification"], r["id"]))
    counts = Counter(r["classification"] for r in rows)
    return {
        "schema": RECONCILE_SCHEMA,
        "generated_at": _now_iso(),
        "api_base": api_base,
        "live_probe_performed": bool(live),
        "summary": {
            "catalog_only_total": len(rows),
            "classifications": dict(sorted(counts.items())),
            "consumer_referenced_count": sum(1 for r in rows if r["consumer_referenced"]),
            "live_registered_count": sum(1 for r in rows if r["live_registered"] is True),
        },
        "entries": rows,
    }


def render_reconciliation_markdown(report: dict[str, Any]) -> str:
    lines = ["# Ability Catalog-Only Reconciliation", ""]
    lines.append(f"- schema: `{report.get('schema')}`")
    lines.append(f"- generated_at: `{report.get('generated_at')}`")
    lines.append(f"- api_base: `{report.get('api_base') or '—'}`")
    lines.append(f"- live_probe_performed: `{report.get('live_probe_performed')}`")
    lines.append("")
    summary = report.get("summary") or {}
    lines.append("## Summary")
    lines.append("")
    lines.append(f"- catalog-only entries: **{summary.get('catalog_only_total', 0)}**")
    lines.append(f"- consumer referenced: **{summary.get('consumer_referenced_count', 0)}**")
    lines.append(f"- live registered: **{summary.get('live_registered_count', 0)}**")
    for key, count in (summary.get("classifications") or {}).items():
        lines.append(f"- `{key}`: **{count}**")
    lines.append("")
    lines.append("## Entries")
    lines.append("")
    lines.append("| id | pack | skills | consumer ref | live HTTP | classification | suggested action |")
    lines.append("|---|---|---:|---|---:|---|---|")
    for row in report.get("entries") or []:
        lines.append(
            f"| {row.get('id')} | {row.get('pack_id') or '—'} | {row.get('skills_count', 0)} | "
            f"{'yes' if row.get('consumer_referenced') else 'no'} | {row.get('live_http_status') if row.get('live_http_status') is not None else '—'} | "
            f"`{row.get('classification')}` | {row.get('suggested_action')} |"
        )
    lines.append("")
    return "\n".join(lines) + "\n"


def write_reconciliation(report: dict[str, Any], *, out_json: str | Path, out_md: str | Path | None = None) -> None:
    jp = Path(out_json)
    jp.parent.mkdir(parents=True, exist_ok=True)
    jp.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if out_md is not None:
        mp = Path(out_md)
        mp.parent.mkdir(parents=True, exist_ok=True)
        mp.write_text(render_reconciliation_markdown(report), encoding="utf-8")
