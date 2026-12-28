"""Adapter collector: reuse FACET's existing metrics snapshots as bench_obs data.

Source: ``~/.facet/metrics/snapshots.json`` (schema ``facet-metrics-store/v1``)
produced by paas-tide ``lib/facet-metrics.js`` collectors. This module does NOT
recompute host/facet metrics; it normalizes the existing daily snapshot values
into ``obs.fact_events`` + revisioned ``obs_metric_snapshots`` using the
``platform-observation`` catalog.
"""

from __future__ import annotations

import hashlib
import json
import time
import uuid
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo

from .. import store
from ..contracts import SNAPSHOT_SCHEMA, canonical_json, iso_utc

SH_TZ = ZoneInfo("Asia/Shanghai")
DAY_MS = 86_400_000
COLLECTOR_ID = "facet-metrics"
COLLECTOR_VERSION = "1"
CATALOG_ID = "platform-observation"
DEFAULT_SNAPSHOT_PATH = Path.home() / ".facet" / "metrics" / "snapshots.json"
SOURCE_SYSTEM = "facet-metrics-store"
SOURCE_ENDPOINT = "~/.facet/metrics/snapshots.json"
OWNER = {"domain_id": "platform", "workspace_id": "facet-ops", "owner": "facet-team"}

_COLLECTOR_BY_PREFIX = (("host.", "host"), ("facet.", "facet-platform"))


def _collector_for(definition_id: str) -> Optional[str]:
    for prefix, collector_id in _COLLECTOR_BY_PREFIX:
        if definition_id.startswith(prefix):
            return collector_id
    return None


def _numeric_value(value: Any) -> tuple[Optional[float], Optional[str]]:
    if isinstance(value, bool):
        return (1.0 if value else 0.0), None
    if isinstance(value, (int, float)):
        return float(value), None
    if value is None:
        return None, "value_missing"
    return None, "non_numeric_value"




def _snapshot_id(
    definition_id: str,
    definition_version: int,
    window_start: int,
    window_end: int,
    cohort_key: str,
    catalog_digest: str,
) -> str:
    blob = canonical_json(
        {
            "definition_id": definition_id,
            "definition_version": definition_version,
            "window_start": window_start,
            "window_end": window_end,
            "cohort_key": cohort_key,
            "catalog_digest": catalog_digest,
        }
    )
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:24]


def _day_bounds_ms(day: date) -> tuple[int, int]:
    start = int(datetime(day.year, day.month, day.day, tzinfo=SH_TZ).timestamp() * 1000)
    return start, start + DAY_MS


def collect_facet_metrics(
    obs_conn,
    *,
    snapshot_path: str | Path | None = None,
    tenant_id: str = "finddata",
    include_partial: bool = False,
    now_ms: int | None = None,
) -> dict[str, Any]:
    """Ingest complete-day FACET metrics snapshots into bench_obs.

    Snapshots for today's Asia/Shanghai bucket are skipped by default because
    FACET overwrites the same bucket on each collection; pass
    ``include_partial=True`` only for manual inspection.
    """
    store.set_tenant(obs_conn, tenant_id)
    started_at = iso_utc(datetime.now(timezone.utc))
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    now_dt = datetime.fromtimestamp(now_ms / 1000, tz=timezone.utc)
    now_iso = iso_utc(now_dt)
    path = Path(snapshot_path) if snapshot_path else DEFAULT_SNAPSHOT_PATH
    if not path.exists():
        raise RuntimeError(f"FACET metrics snapshot not found: {path}")

    catalog = store.latest_catalog(obs_conn, CATALOG_ID)
    if catalog is None:
        raise RuntimeError(
            f"no catalog release published for {CATALOG_ID}; run publish-catalog first"
        )
    definitions = {
        d["id"]: d for d in catalog["payload"].get("definitions", [])
    }
    catalog_digest = catalog["digest"]

    raw = json.loads(path.read_text(encoding="utf-8"))
    snapshots = sorted(
        raw.get("snapshots", []),
        key=lambda s: str(s.get("bucket", "")),
    )
    today_sh = datetime.fromtimestamp(now_ms / 1000, tz=SH_TZ).date()
    processed_buckets: list[str] = []
    skipped_buckets: list[str] = []
    facts: list[dict[str, Any]] = []
    snapshot_rows: list[dict[str, Any]] = []
    coverage_by_bucket: dict[str, Any] = {}
    missing_collectors: set[str] = set()
    unavailable_count = 0

    for source_snap in snapshots:
        bucket = str(source_snap.get("bucket") or "")
        try:
            day = date.fromisoformat(bucket)
        except ValueError:
            skipped_buckets.append(bucket or "<invalid>")
            continue
        if day > today_sh or (day == today_sh and not include_partial):
            skipped_buckets.append(bucket)
            continue
        taken_ms = source_snap.get("takenAt")
        if not isinstance(taken_ms, (int, float)):
            skipped_buckets.append(bucket)
            continue
        taken_ms = int(taken_ms)
        taken_dt = datetime.fromtimestamp(taken_ms / 1000, tz=timezone.utc)
        collectors = {
            c.get("id"): c
            for c in source_snap.get("collectors", [])
            if isinstance(c, dict) and c.get("id")
        }
        day_start_ms, day_end_ms = _day_bounds_ms(day)
        dimensions = {"window_date": bucket, "timezone": "Asia/Shanghai"}
        cohort_key = hashlib.sha256(
            canonical_json({"tenant_id": tenant_id, "dimensions": dimensions}).encode("utf-8")
        ).hexdigest()[:16]
        coverage_by_bucket[bucket] = source_snap.get("coverage")
        processed_buckets.append(bucket)

        for definition_id, definition in definitions.items():
            source_collector = _collector_for(definition_id)
            collector = collectors.get(source_collector) if source_collector else None
            if collector is None and source_collector:
                missing_collectors.add(source_collector)
            metrics = collector.get("metrics") if isinstance(collector, dict) else None
            metric = metrics.get(definition_id) if isinstance(metrics, dict) else None
            raw_value = metric.get("value") if isinstance(metric, dict) else None
            collector_layer = collector.get("layer") if isinstance(collector, dict) else None
            value, value_gap = _numeric_value(raw_value)

            gaps: list[dict[str, Any]] = []
            collector_status = collector.get("status") if isinstance(collector, dict) else None
            if collector is None:
                gaps.append(
                    {
                        "code": "collector_missing",
                        "detail": f"collector {source_collector} missing in FACET snapshot {bucket}",
                    }
                )
            elif collector_status != "ok":
                gaps.append(
                    {
                        "code": "collector_not_ok",
                        "detail": f"collector {source_collector} status={collector_status} in {bucket}",
                    }
                )
            elif value is None:
                gaps.append(
                    {
                        "code": value_gap or "value_missing",
                        "detail": f"{definition_id} value={raw_value!r} in {bucket}",
                    }
                )
            if gaps:
                quality = {"status": "unavailable", "gaps": gaps}
                stored_value = None
                unavailable_count += 1
            else:
                quality = {"status": "ok", "gaps": []}
                stored_value = value

            event_id = f"facet.metrics:{taken_ms}:{definition_id}"
            facts.append(
                {
                    "fact_id": f"facet.metric_snapshot:{event_id}",
                    "tenant_id": tenant_id,
                    "event_id": event_id,
                    "schema_name": "facet.metric_snapshot",
                    "schema_version": 1,
                    "occurred_at": iso_utc(taken_dt),
                    "recorded_at": now_iso,
                    "owner": OWNER,
                    "source": {
                        "system": SOURCE_SYSTEM,
                        "table_or_endpoint": SOURCE_ENDPOINT,
                        "collector_id": COLLECTOR_ID,
                    },
                    "subject": {"kind": "metric", "key": definition_id},
                    "dimensions": dimensions,
                    "payload": {
                        "metric_id": definition_id,
                        "bucket": bucket,
                        "collector_id": source_collector,
                        "taken_at_ms": taken_ms,
                        "layer": collector_layer,
                        "unit": definition.get("unit"),
                        "direction": metric.get("direction") if isinstance(metric, dict) else None,
                        "label": metric.get("label") if isinstance(metric, dict) else None,
                        "value": stored_value,
                        "raw_value": raw_value if isinstance(raw_value, (str, int, float, bool)) or raw_value is None else str(raw_value),
                        "collector_status": collector_status,
                    },
                    "evidence_refs": [],
                }
            )

            snapshot_rows.append(
                {
                    "schema": SNAPSHOT_SCHEMA,
                    "snapshot_id": _snapshot_id(
                        definition_id,
                        int(definition.get("version", 1)),
                        day_start_ms,
                        day_end_ms,
                        cohort_key,
                        catalog_digest,
                    ),
                    "revision": 1,
                    "definition_id": definition_id,
                    "definition_version": int(definition.get("version", 1)),
                    "catalog_digest": catalog_digest,
                    "tenant_id": tenant_id,
                    "window_start": iso_utc(
                        datetime.fromtimestamp(day_start_ms / 1000, tz=timezone.utc)
                    ),
                    "window_end": iso_utc(
                        datetime.fromtimestamp(day_end_ms / 1000, tz=timezone.utc)
                    ),
                    "bucket": bucket,
                    "cohort_key": cohort_key,
                    "value": stored_value,
                    "numerator": stored_value,
                    "denominator": None,
                    "sample_count": 1 if stored_value is not None else 0,
                    "quality": quality,
                    "source_reconciliation": {
                        "source_schema": raw.get("schema"),
                        "source_collector": source_collector,
                        "collector_status": collector_status,
                        "taken_at_ms": taken_ms,
                        "coverage": source_snap.get("coverage"),
                    },
                    "dimensions": dimensions,
                    "computed_at": now_iso,
                    "payload": {
                        "taken_at_ms": taken_ms,
                        "source_collector": source_collector,
                        "layer": collector_layer,
                        "raw_value": raw_value if isinstance(raw_value, (str, int, float, bool)) or raw_value is None else str(raw_value),
                    },
                }
            )

    for chunk_start in range(0, len(facts), 500):
        store.insert_facts(obs_conn, facts[chunk_start : chunk_start + 500])
    snapshot_results = [
        store.insert_snapshot_if_changed(obs_conn, s) for s in snapshot_rows
    ]
    inserted = sum(1 for r in snapshot_results if r["inserted"])
    unavailable_snapshots = sum(
        1 for s in snapshot_rows if s["quality"]["status"] != "ok"
    )
    facts_total_after = store.count_facts(obs_conn, tenant_id)
    gaps = []
    if not processed_buckets:
        gaps.append(
            {
                "code": "no_complete_buckets",
                "detail": "no complete-day FACET metrics snapshots available",
            }
        )
    for collector_id in sorted(missing_collectors):
        gaps.append(
            {
                "code": "collector_missing",
                "dimension": collector_id,
                "detail": f"collector {collector_id} missing in one or more processed buckets",
            }
        )

    health = {
        "run_id": str(uuid.uuid4()),
        "collector_id": COLLECTOR_ID,
        "tenant_id": tenant_id,
        "started_at": started_at,
        "finished_at": iso_utc(datetime.now(timezone.utc)),
        "status": "ok",
        "facts_written": len(facts),
        "declared_dimensions": ["facet_metrics_snapshots"],
        "produced_dimensions": ["facet_metrics_snapshots"] if processed_buckets else [],
        "gaps": gaps,
        "source_reconciliation": {
            "source": SOURCE_ENDPOINT,
            "source_schema": raw.get("schema"),
            "source_snapshots_seen": len(snapshots),
            "buckets_processed": processed_buckets,
            "buckets_skipped": skipped_buckets,
            "facts_produced": len(facts),
            "facts_total_after": facts_total_after,
            "unavailable_snapshots": unavailable_snapshots,
            "coverage_by_bucket": coverage_by_bucket,
        },
        "catalog_digest": catalog_digest,
        "collector_version": COLLECTOR_VERSION,
        "late_arrival_detected": False,
    }
    store.write_health(obs_conn, health)

    return {
        "tenant_id": tenant_id,
        "buckets": {"processed": processed_buckets, "skipped": skipped_buckets},
        "catalog": {
            "catalog_release_id": catalog["catalog_release_id"],
            "digest": catalog_digest,
        },
        "facts": {"produced": len(facts), "facts_total_after": facts_total_after},
        "snapshots": {
            "total": len(snapshot_results),
            "inserted": inserted,
            "unchanged": len(snapshot_results) - inserted,
            "unavailable": unavailable_snapshots,
        },
        "health_run_id": health["run_id"],
    }


__all__ = [
    "COLLECTOR_ID",
    "COLLECTOR_VERSION",
    "CATALOG_ID",
    "DEFAULT_SNAPSHOT_PATH",
    "collect_facet_metrics",
]