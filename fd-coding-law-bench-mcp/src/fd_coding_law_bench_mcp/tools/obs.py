"""Unified bench observation read tools (same query layer as /api/v1/obs/*).

All five tools are read-only and open the separate ``bench_obs`` database via
``src.bench.obs.store.connect`` (``BENCH_OBS_DATABASE_URL``). They reuse the
kernel read-query functions, so Agent MCP and the kernel HTTP API return the
same catalog definitions and snapshot values.
"""

from __future__ import annotations

from typing import Optional

from ..annotations import annotations_for
from ..server import mcp


@mcp.tool(tags={"observation"}, annotations=annotations_for("obs_definitions"))
async def obs_definitions(
    domain: Optional[str] = None,
    release_id: Optional[str] = None,
) -> dict:
    """List observation metric definitions from the active catalog release.

    Parameters:
        domain: optional domain filter (e.g. ``tide``).
        release_id: optional explicit catalog release id.
    """
    from src.bench.obs import query as obs_query
    from src.bench.obs import store

    with store.connect() as conn:
        return obs_query.list_definitions(conn, domain=domain, release_id=release_id)


@mcp.tool(tags={"observation"}, annotations=annotations_for("obs_snapshot"))
async def obs_snapshot(
    definition: Optional[str] = None,
    from_date: Optional[str] = None,
    to_date: Optional[str] = None,
    tenant: str = "finddata",
    as_of: Optional[str] = None,
) -> dict:
    """Read metric snapshots for one definition and date range.

    Parameters:
        definition: metric id such as ``tide.done_cards`` (omit for all).
        from_date / to_date: inclusive bucket dates ``YYYY-MM-DD``.
        tenant: operator tenant id (default ``finddata``).
        as_of: optional ISO timestamp to read snapshots computed at or before it.
    """
    from src.bench.obs import query as obs_query
    from src.bench.obs import store
    from src.bench.obs.contracts import API_SCHEMA

    with store.connect() as conn:
        snapshots = obs_query.list_snapshots(
            conn,
            definition_id=definition,
            from_date=from_date,
            to_date=to_date,
            tenant_id=tenant,
            as_of=as_of,
        )
    return {
        "schema": API_SCHEMA,
        "tenant_id": tenant,
        "definition_id": definition,
        "from_date": from_date,
        "to_date": to_date,
        "snapshots": snapshots,
    }


@mcp.tool(tags={"observation"}, annotations=annotations_for("obs_health"))
async def obs_health(tenant: Optional[str] = "finddata") -> dict:
    """Show latest collector health for bench_obs.

    Parameters:
        tenant: operator tenant id (default ``finddata``; omit for all).
    """
    from src.bench.obs import query as obs_query
    from src.bench.obs import store

    with store.connect() as conn:
        return obs_query.health(conn, tenant_id=tenant)


@mcp.tool(tags={"observation"}, annotations=annotations_for("obs_compare"))
async def obs_compare(
    definition: str,
    current_from: str,
    current_to: str,
    baseline_from: str,
    baseline_to: str,
    tenant: str = "finddata",
) -> dict:
    """Compare snapshot series of one metric across two date windows.

    Parameters:
        definition: metric id such as ``retro.gate_pass_code``.
        current_from / current_to: inclusive current window bucket dates.
        baseline_from / baseline_to: inclusive baseline window bucket dates.
        tenant: operator tenant id (default ``finddata``).
    """
    from src.bench.obs import query as obs_query
    from src.bench.obs import store

    with store.connect() as conn:
        return obs_query.compare(
            conn,
            definition_id=definition,
            current_from=current_from,
            current_to=current_to,
            baseline_from=baseline_from,
            baseline_to=baseline_to,
            tenant_id=tenant,
        )


@mcp.tool(tags={"observation"}, annotations=annotations_for("obs_catalog"))
async def obs_catalog(release_id: Optional[str] = None) -> dict:
    """Read the active (or a specified) observation catalog release payload.

    Parameters:
        release_id: optional explicit catalog release id; default latest.
    """
    from src.bench.obs import query as obs_query
    from src.bench.obs import store

    with store.connect() as conn:
        result = obs_query.get_catalog_release(conn, release_id=release_id)
    if result is None:
        raise ValueError(f"catalog release not found: {release_id or 'latest'}")
    return result