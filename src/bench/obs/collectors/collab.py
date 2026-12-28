"""Collab source collector: ingest the authoritative Collab metric snapshot layer.

Source: ``facet.collab_metric_snapshots`` (PostgreSQL role/chengsishi DB facet),
written by ``facet collab-metrics snapshot`` in paas-tide. Only the latest
catalog version is ingested; for each (metric, window_size, Shanghai day) the
latest computed snapshot is selected so repeated same-day runs collapse to one
logical cell and newer values supersede earlier ones in bench_obs.
"""

from __future__ import annotations

import time
import uuid
from datetime import date, datetime, timedelta, timezone
from typing import Any

from .. import store
from ..contracts import iso_utc
from ..evaluators.collab import compute_collab_snapshots

COLLECTOR_ID = "collab"
COLLECTOR_VERSION = "0.1.0"
CATALOG_ID = "collab-observation"
OWNER = {"domain_id": "collab", "workspace_id": "collaboration-metrics", "owner": "collab-team"}
SOURCE_COLLECTOR_ID = "collab.collector"


def _table_exists(conn, table: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) AS reg", (f"public.{table}",))
        return cur.fetchone()["reg"] is not None


def _base_fact(*, tenant_id, schema_name, fact_id, event_id, occurred_ms, payload, subject_kind, subject_key, source_table, record_key):
    occurred = datetime.fromtimestamp(occurred_ms / 1000.0, tz=timezone.utc)
    return {
        "fact_id": fact_id,
        "tenant_id": tenant_id,
        "event_id": event_id,
        "schema_name": schema_name,
        "schema_version": 1,
        "occurred_at": occurred,
        "recorded_at": occurred,
        "owner": dict(OWNER),
        "source": {
            "system": "facet",
            "table_or_endpoint": source_table,
            "collector_id": SOURCE_COLLECTOR_ID,
            "collector_version": COLLECTOR_VERSION,
            "record_key": record_key,
        },
        "subject": {"kind": subject_kind, "key": subject_key},
        "dimensions": {},
        "payload": payload,
        "evidence_refs": [],
    }


def _jsonable(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    return str(value)


def collect_collab(
    obs_conn,
    source_conn,
    *,
    tenant_id: str = "finddata",
    days: int = 30,
    end_date: str | None = None,
    metric_ids: list[str] | None = None,
    now_ms: int | None = None,
) -> dict[str, Any]:
    store.set_tenant(obs_conn, tenant_id)
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    now_dt = datetime.fromtimestamp(now_ms / 1000.0, tz=timezone.utc)
    from zoneinfo import ZoneInfo

    now_sh = now_dt.astimezone(ZoneInfo("Asia/Shanghai"))
    started_iso = iso_utc(now_dt)
    end_day = date.fromisoformat(end_date) if end_date else now_sh.date()
    days = max(1, min(90, int(days)))
    start_day = end_day - timedelta(days=days - 1)
    start_ms = int(datetime(start_day.year, start_day.month, start_day.day, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000)
    end_exclusive_ms = int(
        datetime(end_day.year, end_day.month, end_day.day, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000
    ) + 86_400_000
    until_ms = min(end_exclusive_ms, now_ms + 1) if end_day >= now_sh.date() else end_exclusive_ms

    catalog = store.latest_catalog(obs_conn, CATALOG_ID)
    if catalog is None:
        raise RuntimeError("no catalog release published for collab-observation; publish catalog first")
    catalog_version = str(catalog["payload"].get("version") or "")
    source_rows: list[dict[str, Any]] = []
    gaps: list[dict[str, str]] = []
    source_version = None
    if _table_exists(source_conn, "collab_metric_snapshots"):
        with source_conn.cursor() as cur:
            cur.execute("SELECT max(catalog_version) AS v FROM collab_metric_snapshots")
            row = cur.fetchone()
            source_version = int(row["v"]) if row and row.get("v") is not None else None
        q_version = int(source_version) if source_version is not None else int(catalog_version or 0)
        if source_version is not None and str(source_version) != str(catalog_version):
            gaps.append(
                {
                    "code": "catalog_version_mismatch",
                    "dimension": "collab_metric_snapshots",
                    "detail": f"source max catalog_version={source_version} but bench_obs catalog release version={catalog_version}",
                }
            )
        with source_conn.cursor() as cur:
            cur.execute(
                """
                SELECT DISTINCT ON (metric_id, window_size, ws_bucket)
                       metric_id, cohort_key, metric_schema_version, catalog_version,
                       definition_version, generation, blueprint_version, git_sha,
                       profile_id, profile_version, tenant_id, harness, role,
                       window_start, window_end, window_size, value, numerator,
                       denominator, source_counts, data_quality, metric_meta,
                       computed_at, ws_bucket
                FROM (
                    SELECT *,
                           to_char(to_timestamp(window_end / 1000.0) AT TIME ZONE 'Asia/Shanghai', 'YYYY-MM-DD') AS ws_bucket
                    FROM collab_metric_snapshots
                    WHERE catalog_version = %s
                      AND window_end >= %s
                      AND window_end < %s
                ) s
                ORDER BY metric_id, window_size, ws_bucket, computed_at DESC, window_end DESC
                """,
                (q_version, start_ms, until_ms),
            )
            source_rows = cur.fetchall()
    else:
        gaps.append(
            {
                "code": "source_table_missing",
                "dimension": "collab_metric_snapshots",
                "detail": "public.collab_metric_snapshots not found in collab source DB",
            }
        )

    produced: list[dict[str, Any]] = []
    for row in source_rows:
        metric_id = str(row["metric_id"])
        if metric_ids and f"collab.{metric_id}" not in metric_ids and metric_id not in metric_ids:
            continue
        bucket = str(row["ws_bucket"])
        window_size = str(row["window_size"])
        computed_ms = int(row["computed_at"])
        window_end_ms = int(row["window_end"])
        occurred_ms = computed_ms if computed_ms > 0 else window_end_ms
        meta = row.get("metric_meta") or {}
        produced.append(
            _base_fact(
                tenant_id=tenant_id,
                schema_name="collab.metric_snapshot",
                fact_id=f"collab.metric_snapshot:{row['catalog_version']}:{bucket}:{window_size}:{metric_id}:{computed_ms}",
                event_id=f"collab_metric_snapshots:{row['catalog_version']}:{bucket}:{window_size}:{metric_id}:{computed_ms}",
                occurred_ms=occurred_ms,
                payload={
                    "metric_id": metric_id,
                    "cohort_key": str(row["cohort_key"]),
                    "metric_schema_version": int(row["metric_schema_version"]),
                    "catalog_version": int(row["catalog_version"]),
                    "definition_version": str(row["definition_version"] or ""),
                    "generation": str(row["generation"] or ""),
                    "blueprint_version": str(row["blueprint_version"] or ""),
                    "git_sha": str(row["git_sha"] or ""),
                    "profile_id": str(row["profile_id"] or ""),
                    "profile_version": str(row["profile_version"] or ""),
                    "source_tenant": str(row["tenant_id"] or ""),
                    "harness": str(row["harness"] or ""),
                    "role": str(row["role"] or ""),
                    "window_start_ms": int(row["window_start"]),
                    "window_end_ms": window_end_ms,
                    "window_size": window_size,
                    "bucket": bucket,
                    "value": _jsonable(row["value"]),
                    "numerator": _jsonable(row["numerator"]),
                    "denominator": _jsonable(row["denominator"]),
                    "source_counts": _jsonable(row["source_counts"] or {}),
                    "data_quality": _jsonable(row["data_quality"] or {}),
                    "metric_meta": _jsonable(meta),
                    "computed_at_ms": computed_ms,
                    "family": meta.get("family") if isinstance(meta, dict) else None,
                    "source_kind": meta.get("kind") if isinstance(meta, dict) else None,
                    "source_direction": meta.get("direction") if isinstance(meta, dict) else None,
                },
                subject_kind="collab_metric",
                subject_key=f"collab:{metric_id}:{window_size}:{bucket}",
                source_table="public.collab_metric_snapshots",
                record_key=f"{metric_id}:{window_size}:{bucket}:{computed_ms}",
            )
        )

    if produced:
        store.insert_facts(obs_conn, produced)
    facts_total_after = store.count_facts(obs_conn, tenant_id)
    snapshots = compute_collab_snapshots(
        obs_conn,
        tenant_id=tenant_id,
        catalog_release=catalog,
        start_date=start_day.isoformat(),
        end_date=end_day.isoformat(),
        metric_ids=metric_ids,
        now_ms=now_ms,
    )
    results = [store.insert_snapshot_if_changed(obs_conn, snap) for snap in snapshots]
    inserted = sum(1 for r in results if r["inserted"])
    canonical_cells: dict[tuple[str, str], str] = {}
    for snap in snapshots:
        canonical_cells[(snap["definition_id"], snap["bucket"])] = snap["snapshot_id"]
    superseded = 0
    for (definition_id, bucket), snapshot_id in sorted(canonical_cells.items()):
        superseded += store.invalidate_other_cell_snapshots(
            obs_conn,
            tenant_id=tenant_id,
            definition_id=definition_id,
            bucket=bucket,
            keep_snapshot_ids=[snapshot_id],
            reason="superseded_by_canonical_window_snapshot",
        )
    if not source_rows and not gaps:
        gaps.append(
            {
                "code": "empty_source",
                "dimension": "collab_metric_snapshots",
                "detail": f"no collab v{q_version} snapshots in {start_day.isoformat()}..{end_day.isoformat()}",
            }
        )
    health = {
        "run_id": str(uuid.uuid4()),
        "collector_id": COLLECTOR_ID,
        "tenant_id": tenant_id,
        "started_at": started_iso,
        "finished_at": iso_utc(datetime.now(timezone.utc)),
        "status": "ok",
        "facts_written": len(produced),
        "declared_dimensions": ["collab_metric_snapshots"],
        "produced_dimensions": ["collab_metric_snapshots"] if source_rows else [],
        "gaps": gaps,
        "source_reconciliation": {
            "source_rows_seen": len(source_rows),
            "source_catalog_version": source_version,
            "bench_obs_catalog_version": catalog_version,
            "range_from": start_day.isoformat(),
            "range_to": end_day.isoformat(),
            "facts_total_after": facts_total_after,
        },
        "catalog_digest": catalog["digest"],
        "collector_version": COLLECTOR_VERSION,
        "late_arrival_detected": False,
    }
    store.write_health(obs_conn, health)
    return {
        "tenant_id": tenant_id,
        "range": {"from_date": start_day.isoformat(), "to_date": end_day.isoformat()},
        "catalog": {"catalog_release_id": catalog["catalog_release_id"], "digest": catalog["digest"]},
        "facts": {"produced": len(produced), "source_rows_seen": len(source_rows), "facts_total_after": facts_total_after},
        "snapshots": {
            "total": len(results),
            "inserted": inserted,
            "unchanged": len(results) - inserted,
            "superseded": superseded,
        },
        "gaps": gaps,
        "health_run_id": health["run_id"],
    }


__all__ = ["COLLECTOR_ID", "COLLECTOR_VERSION", "CATALOG_ID", "collect_collab"]