"""Pack/Agent observation evaluator over bench_obs `pack.metric_snapshot` facts.

Values are dereferenced from FACET's `/api/solution/pack-monitoring/ops` report
and stored as one fact per metric per snapshot. Null stays null: the source's
`no_denominator` / `unavailable` status and `gap_code` are preserved instead of
coercing missing data to zero.
"""

from __future__ import annotations

import hashlib
import math
from datetime import date, datetime, timedelta, timezone
from typing import Any, Iterable
from zoneinfo import ZoneInfo

from .. import store
from ..contracts import SNAPSHOT_SCHEMA, canonical_json, iso_utc

SH_TZ = ZoneInfo("Asia/Shanghai")
DAY_MS = 86_400_000


def _day_start_ms(day: date) -> int:
    return int(datetime(day.year, day.month, day.day, tzinfo=SH_TZ).timestamp() * 1000)


def _as_num(value: Any) -> float | int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        n = float(value)
    elif isinstance(value, str):
        try:
            n = float(value)
        except ValueError:
            return None
    else:
        return None
    if not math.isfinite(n):
        return None
    return int(n) if n.is_integer() and abs(n) < 1e15 else n


def _snapshot_id(def_id: str, def_version: int, window_start_ms: int, window_end_ms: int, cohort: str, digest: str) -> str:
    return hashlib.sha256(
        canonical_json(
            {
                "definition_id": def_id,
                "definition_version": def_version,
                "window_start": window_start_ms,
                "window_end": window_end_ms,
                "cohort_key": cohort,
                "catalog_digest": digest,
            }
        ).encode("utf-8")
    ).hexdigest()[:24]


def _cohort(tenant_id: str, bucket: str, definition_id: str) -> str:
    return hashlib.sha256(
        canonical_json(
            {"tenant_id": tenant_id, "bucket": bucket, "definition_id": definition_id, "kind": "pack_metric_snapshot"}
        ).encode("utf-8")
    ).hexdigest()[:16]


def _quality_from_payload(payload: dict[str, Any], value: Any, fallback_code: str = "source_null") -> dict[str, Any]:
    status_raw = str(payload.get("status") or "").strip().lower()
    gap_code = str(payload.get("gap_code") or "").strip()
    detail = str(payload.get("detail") or "").strip()
    if value is not None:
        return {"status": "ok", "gaps": []}
    if status_raw == "no_denominator":
        return {
            "status": "no_denominator",
            "gaps": [
                {
                    "code": gap_code or "no_denominator",
                    "detail": detail or "pack/agent metric has no denominator or samples",
                }
            ],
        }
    return {
        "status": "unavailable",
        "gaps": [
            {
                "code": gap_code or fallback_code,
                "detail": detail or f"pack/agent metric unavailable (source status={status_raw or 'missing'})",
            }
        ],
    }


def compute_pack_agent_snapshots(
    conn,
    *,
    tenant_id: str,
    catalog_release: dict[str, Any],
    start_date: str | date,
    end_date: str | date,
    metric_ids: Iterable[str] | None = None,
    now_ms: int | None = None,
) -> list[dict[str, Any]]:
    store.set_tenant(conn, tenant_id)
    start = date.fromisoformat(start_date) if isinstance(start_date, str) else start_date
    end = date.fromisoformat(end_date) if isinstance(end_date, str) else end_date
    if end < start:
        return []
    all_defs = {
        d["id"]: d
        for d in catalog_release["payload"]["definitions"]
        if str(d.get("id", "")).startswith("pack.")
    }
    if metric_ids:
        selected = set(metric_ids)
        all_defs = {k: v for k, v in all_defs.items() if k in selected}
    if not all_defs:
        return []

    now_ms = now_ms if now_ms is not None else int(datetime.now(timezone.utc).timestamp() * 1000)
    now_iso = iso_utc(datetime.fromtimestamp(now_ms / 1000, tz=timezone.utc))
    digest = catalog_release["digest"]

    buckets = []
    cur = start
    while cur <= end:
        buckets.append(cur.isoformat())
        cur += timedelta(days=1)

    with conn.cursor() as source_cur:
        source_cur.execute(
            """
            SELECT schema_name, occurred_at, payload
            FROM obs_fact_events
            WHERE tenant_id = %s
              AND schema_name = 'pack.metric_snapshot'
              AND payload->>'bucket' = ANY(%s)
            ORDER BY COALESCE((payload->>'taken_at_ms')::bigint, 0), fact_id
            """,
            (tenant_id, buckets),
        )
        rows = source_cur.fetchall()

    markers: dict[str, dict[str, Any]] = {}
    facts_by_bucket_metric: dict[tuple[str, str], dict[str, Any]] = {}
    for row in rows:
        payload = row["payload"] or {}
        bucket = str(payload.get("bucket") or "")
        if not bucket:
            continue
        taken_at_ms = int(payload.get("taken_at_ms") or 0)
        metric_id = str(payload.get("metric_id") or "")
        if metric_id == "__report__":
            prev = markers.get(bucket)
            if prev is None or taken_at_ms >= int(prev.get("taken_at_ms") or 0):
                markers[bucket] = payload
            continue
        key = (bucket, metric_id)
        prev = facts_by_bucket_metric.get(key)
        if prev is None or taken_at_ms >= int(prev.get("taken_at_ms") or 0):
            facts_by_bucket_metric[key] = payload

    snapshots: list[dict[str, Any]] = []
    for bucket in buckets:
        day_start_ms = _day_start_ms(date.fromisoformat(bucket))
        marker = markers.get(bucket)
        marker_ms = int(marker.get("taken_at_ms") or 0) if marker else 0
        bucket_has_facts = any((bucket, def_id) in facts_by_bucket_metric for def_id in all_defs)
        if marker is None and not bucket_has_facts:
            continue
        for def_id, definition in sorted(all_defs.items()):
            metric_fact = facts_by_bucket_metric.get((bucket, def_id))
            if marker is None and metric_fact is None:
                continue
            fact_ms = int(metric_fact.get("taken_at_ms") or 0) if metric_fact else 0
            use_marker = marker is not None and (metric_fact is None or marker_ms >= fact_ms)
            taken_at_ms = marker_ms if use_marker else (fact_ms or day_start_ms)
            window_start_ms = day_start_ms
            window_end_ms = max(window_start_ms + 1, taken_at_ms or window_start_ms + 1)
            cohort = _cohort(tenant_id, bucket, def_id)
            computed_at_iso = iso_utc(datetime.fromtimestamp((taken_at_ms or day_start_ms) / 1000, tz=timezone.utc))

            if use_marker:
                error_code = str(marker.get("error_code") or "upstream_unavailable")
                error_detail = str(marker.get("error_detail") or "pack-monitoring report unavailable")
                value = None
                quality = {
                    "status": "unavailable",
                    "gaps": [{"code": error_code, "detail": error_detail}],
                }
                metric_meta = None
                metric_status = "unavailable"
                gap_code = error_code
                source = "facet:/api/solution/pack-monitoring/ops"
            else:
                payload = metric_fact or {}
                metric_meta = payload.get("metric") if isinstance(payload.get("metric"), dict) else None
                parsed = _as_num(payload.get("value")) if metric_fact is not None else None
                value = parsed
                quality = _quality_from_payload(payload, value, fallback_code="report_metric_missing")
                metric_status = str(payload.get("status") or ("ok" if value is not None else "unavailable"))
                gap_code = str(payload.get("gap_code") or "")
                source = str(payload.get("source") or "facet:pack-agent-monitoring")

            dimensions = {
                "window_date": bucket,
                "timezone": "Asia/Shanghai",
                "metric_status": metric_status,
                "generated_at": computed_at_iso,
                "source": source,
            }
            snapshots.append(
                {
                    "schema": SNAPSHOT_SCHEMA,
                    "snapshot_id": _snapshot_id(
                        def_id, definition["version"], window_start_ms, window_end_ms, cohort, digest
                    ),
                    "revision": 1,
                    "definition_id": def_id,
                    "definition_version": definition["version"],
                    "catalog_digest": digest,
                    "tenant_id": tenant_id,
                    "window_start": iso_utc(datetime.fromtimestamp(window_start_ms / 1000, tz=timezone.utc)),
                    "window_end": iso_utc(datetime.fromtimestamp(window_end_ms / 1000, tz=timezone.utc)),
                    "bucket": bucket,
                    "cohort_key": cohort,
                    "value": value,
                    "numerator": None,
                    "denominator": None,
                    "sample_count": 1 if value is not None else 0,
                    "quality": quality,
                    "source_reconciliation": {
                        "source": "pack.metric_snapshot",
                        "available": not use_marker,
                        "error_code": gap_code if use_marker else "",
                        "generated_at_ms": taken_at_ms or None,
                    },
                    "dimensions": dimensions,
                    "computed_at": now_iso,
                    "payload": {
                        "metric_id": def_id,
                        "metric_status": metric_status,
                        "gap_code": gap_code or None,
                        "detail": (metric_fact or marker or {}).get("detail") if not use_marker else (marker or {}).get("error_detail"),
                        "metric": metric_meta,
                        "report": {
                            "source": source,
                            "taken_at_ms": taken_at_ms or None,
                            "marker_unavailable": use_marker,
                        },
                    },
                }
            )
    snapshots.sort(key=lambda s: (s["bucket"], s["definition_id"]))
    return snapshots


__all__ = ["compute_pack_agent_snapshots"]