"""Read-side queries for bench-observation (used by kernel API and CLI)."""

from __future__ import annotations

from typing import Any, Optional

from . import store
from .catalog import release_summary
from .contracts import API_SCHEMA, iso_utc, parse_ts

_SNAPSHOT_COLUMNS = (
    "snapshot_id, revision, definition_id, definition_version, catalog_digest, tenant_id, "
    "window_start, window_end, bucket, cohort_key, value, numerator, denominator, "
    "sample_count, quality, source_reconciliation, dimensions, computed_at, payload, "
    "invalidated_at, invalidation_reason"
)


def _serialize_row(row: dict[str, Any]) -> dict[str, Any]:
    out = dict(row)
    for key in ("window_start", "window_end", "computed_at", "invalidated_at", "published_at"):
        if out.get(key) is not None:
            out[key] = iso_utc(out[key])
    for key in ("value", "numerator", "denominator"):
        if out.get(key) is not None:
            out[key] = float(out[key])
    # Contract read-surface fields: window / source alongside definition_version,
    # sample_count and quality (kept in the row for every snapshot consumer).
    out["window"] = {"start": out.get("window_start"), "end": out.get("window_end")}
    out["source"] = {
        "system": "bench_obs",
        "catalog_digest": out.get("catalog_digest"),
        "reconciliation": out.get("source_reconciliation", {}),
    }
    return out


def _definition_in_domain(definition: dict[str, Any], domain: str) -> bool:
    return (
        definition.get("owner", {}).get("domain_id") == domain
        or str(definition.get("id", "")).startswith(domain + ".")
    )


def list_definitions(
    conn,
    *,
    domain: Optional[str] = None,
    release_id: Optional[str] = None,
) -> dict[str, Any]:
    if release_id:
        row = store.get_catalog_release(conn, release_id)
        rows = [row] if row is not None else []
    else:
        rows = store.latest_catalogs(conn)
    if not rows:
        return {
            "schema": API_SCHEMA,
            "catalog_release_id": None,
            "digest": None,
            "definitions": [],
        }

    summaries = [release_summary(row) for row in rows]
    per_catalog: list[dict[str, Any]] = []
    merged_defs: list[dict[str, Any]] = []
    matched: list[dict[str, Any]] = []
    for summary in summaries:
        defs = summary["definitions"]
        if domain:
            defs = [d for d in defs if _definition_in_domain(d, domain)]
        if domain and not defs:
            continue
        matched.append(summary)
        per_catalog.append(
            {
                "catalog_id": summary["catalog_id"],
                "catalog_release_id": summary["catalog_release_id"],
                "version": summary["version"],
                "digest": summary["digest"],
                "published_at": summary["published_at"],
                "definition_count": len(defs),
            }
        )
        merged_defs.extend(defs)

    if not matched:
        return {
            "schema": API_SCHEMA,
            "catalog_release_id": None,
            "catalog_id": None,
            "digest": None,
            "definition_count": 0,
            "definitions": [],
            "catalogs": [],
        }

    primary = matched[0]
    summary = dict(primary)
    summary["definitions"] = [
        {**d, "definition_version": d.get("version")} for d in merged_defs
    ]
    summary["definition_count"] = len(merged_defs)
    if len(matched) > 1 or domain:
        summary["catalogs"] = per_catalog
    if len(matched) > 1:
        summary["catalog_id"] = "combined"
        summary["catalog_release_id"] = "combined:" + ",".join(
            p["catalog_release_id"] for p in per_catalog
        )
        summary["version"] = "+".join(p["version"] for p in per_catalog)
        summary["digest"] = None
    summary["schema"] = API_SCHEMA
    return summary


def get_catalog_release(conn, release_id: Optional[str] = None) -> Optional[dict[str, Any]]:
    row = store.get_catalog_release(conn, release_id) if release_id else store.latest_catalog(conn)
    if row is None:
        return None
    summary = release_summary(row)
    summary["schema"] = API_SCHEMA
    return summary


def list_snapshots(
    conn,
    *,
    definition_id: Optional[str] = None,
    from_date: Optional[str] = None,
    to_date: Optional[str] = None,
    tenant_id: Optional[str] = None,
    as_of: Optional[str] = None,
) -> list[dict[str, Any]]:
    if tenant_id:
        store.set_tenant(conn, tenant_id)
    conditions = ["invalidated_at IS NULL"]
    params: list[Any] = []
    if tenant_id:
        conditions.append("tenant_id = %s")
        params.append(tenant_id)
    if definition_id:
        conditions.append("definition_id = %s")
        params.append(definition_id)
    if from_date:
        conditions.append("bucket >= %s")
        params.append(from_date)
    if to_date:
        conditions.append("bucket <= %s")
        params.append(to_date)
    if as_of:
        conditions.append("computed_at <= %s")
        params.append(parse_ts(as_of))
    sql = f"""
        SELECT DISTINCT ON (tenant_id, snapshot_id) {_SNAPSHOT_COLUMNS}
        FROM obs_metric_snapshots
        WHERE {' AND '.join(conditions)}
        ORDER BY tenant_id, snapshot_id, revision DESC
    """
    with conn.cursor() as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()
    rows.sort(key=lambda r: (r["bucket"], r["definition_id"], r["definition_version"]))
    return [_serialize_row(r) for r in rows]


def timeline(
    conn,
    *,
    definition_id: str,
    from_date: Optional[str] = None,
    to_date: Optional[str] = None,
    tenant_id: Optional[str] = None,
) -> dict[str, Any]:
    snapshots = list_snapshots(
        conn,
        definition_id=definition_id,
        from_date=from_date,
        to_date=to_date,
        tenant_id=tenant_id,
    )
    points = []
    for s in snapshots:
        points.append(
            {
                "bucket": s["bucket"],
                "window": s.get("window"),
                "snapshot_id": s["snapshot_id"],
                "revision": s["revision"],
                "definition_version": s.get("definition_version"),
                "value": s["value"],
                "numerator": s["numerator"],
                "denominator": s["denominator"],
                "sample_count": s["sample_count"],
                "quality": s["quality"],
                "source": s.get("source"),
                "catalog_digest": s["catalog_digest"],
                "computed_at": s["computed_at"],
            }
        )
    return {
        "schema": API_SCHEMA,
        "definition_id": definition_id,
        "tenant_id": tenant_id or store.current_tenant(conn),
        "from_date": from_date,
        "to_date": to_date,
        "points": points,
        "snapshots": snapshots,
    }


def health(conn, *, tenant_id: Optional[str] = None) -> dict[str, Any]:
    rows = store.latest_health(conn, tenant_id)
    collectors = []
    for row in rows:
        collectors.append(
            {
                "collector_id": row["collector_id"],
                "tenant_id": row["tenant_id"],
                "status": row["status"],
                "facts_written": row["facts_written"],
                "declared_dimensions": row["declared_dimensions"],
                "produced_dimensions": row["produced_dimensions"],
                "gaps": row["gaps"],
                "source_reconciliation": row["source_reconciliation"],
                "catalog_digest": row.get("catalog_digest"),
                "collector_version": row.get("collector_version"),
                "late_arrival_detected": row.get("late_arrival_detected"),
                "started_at": row["started_at"],
                "finished_at": row["finished_at"],
                "run_id": row["run_id"],
            }
        )
    if not collectors:
        overall = "unavailable"
    elif all(c["status"] == "ok" for c in collectors):
        overall = "ok"
    else:
        worst = [c["status"] for c in collectors if c["status"] != "ok"]
        overall = worst[0] if worst else "ok"
    return {
        "schema": API_SCHEMA,
        "tenant_id": tenant_id or store.current_tenant(conn),
        "status": overall,
        "collectors": collectors,
    }


def compare(
    conn,
    *,
    definition_id: str,
    current_from: str,
    current_to: str,
    baseline_from: str,
    baseline_to: str,
    tenant_id: Optional[str] = None,
) -> dict[str, Any]:
    current = list_snapshots(
        conn,
        definition_id=definition_id,
        from_date=current_from,
        to_date=current_to,
        tenant_id=tenant_id,
    )
    baseline = list_snapshots(
        conn,
        definition_id=definition_id,
        from_date=baseline_from,
        to_date=baseline_to,
        tenant_id=tenant_id,
    )
    return {
        "schema": API_SCHEMA,
        "definition_id": definition_id,
        "tenant_id": tenant_id or store.current_tenant(conn),
        "current": {"from_date": current_from, "to_date": current_to, "snapshots": current},
        "baseline": {"from_date": baseline_from, "to_date": baseline_to, "snapshots": baseline},
    }


__all__ = [
    "list_definitions",
    "get_catalog_release",
    "list_snapshots",
    "timeline",
    "health",
    "compare",
]