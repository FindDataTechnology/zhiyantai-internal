"""Collab (long-term collaboration) snapshot evaluator over bench_obs facts.

The authoritative metric computation stays in paas-tide's Collab metric layer
(``collab_metric_snapshots`` / ``facet collab-metrics``). bench_obs ingests one
fact per selected source snapshot row and exposes it under definition ids
``collab.<metric_id>`` with the source window, cohort dimensions and quality
(ok / partial / unavailable) preserved.
"""

from __future__ import annotations

import hashlib
import math
import re
from datetime import date, datetime, timezone
from typing import Any, Iterable

from .. import store
from ..contracts import SNAPSHOT_SCHEMA, canonical_json, iso_utc


def _snapshot_id(
    definition_id: str,
    definition_version: int,
    window_start_ms: int,
    window_end_ms: int,
    cohort_key: str,
    catalog_digest: str,
) -> str:
    blob = canonical_json(
        {
            "definition_id": definition_id,
            "definition_version": definition_version,
            "window_start": window_start_ms,
            "window_end": window_end_ms,
            "cohort_key": cohort_key,
            "catalog_digest": catalog_digest,
        }
    )
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:24]


def _as_num(value: Any) -> float | int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        n = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(n):
        return None
    return int(n) if n.is_integer() and abs(n) < 1e15 else n


def _quality(value: Any, dq: dict[str, Any]) -> dict[str, Any]:
    """Map Collab data_quality into bench_obs snapshot quality.

    Allowed statuses: ok, partial, unavailable, no_denominator. Never coerces
    missing source data into zero; null values are reported as unavailable
    (or no_denominator when the source explicitly says so).
    """
    status = str(dq.get("status") or "").strip().lower()
    reason = str(dq.get("reason") or "").strip()
    note = str(dq.get("note") or "").strip()
    gap = {"code": reason or f"source_{status or 'unknown'}", "detail": note or f"collab data_quality.status={status or 'unknown'}"}
    if value is None:
        if status == "no_denominator":
            return {"status": "no_denominator", "gaps": [gap]}
        return {"status": "unavailable", "gaps": [{"code": reason or "source_null", "detail": note or "collab snapshot value is null"}]}
    if status in ("ok", "available", ""):
        if status == "":
            return {"status": "partial", "gaps": [{"code": "source_quality_unknown", "detail": "collab data_quality.status is missing"}]}
        return {"status": "ok", "gaps": []}
    if status == "partial":
        return {"status": "partial", "gaps": [gap]}
    if status in ("missing", "unavailable", "error", "failed"):
        # Source flagged missing but unexpectedly has a value: keep the value
        # but make the quality gap visible instead of silently trusting it.
        return {"status": "partial", "gaps": [gap]}
    if status == "no_denominator":
        return {"status": "no_denominator", "gaps": [gap]}
    return {"status": "partial", "gaps": [{"code": reason or f"source_{status}", "detail": note or f"collab data_quality.status={status}"}]}


_ROLLING_WINDOW_RE = re.compile(r"rolling_(\d+d)")
_FALLBACK_WINDOW_PRIORITY = ("14d", "24h", "7d", "30d")


def declared_source_window(definition: dict[str, Any]) -> str | None:
    """Return the source snapshot window required by a collab definition.

    Collab catalog definitions carry their semantic window in ``population``
    (for example ``... / rolling_14d`` or ``... / window_end``).  A source CLI
    snapshot computes every metric over the requested global window, so the
    collector must pick the source window that matches each definition; using
    both 14d and 24h snapshots for the same metric/day would create two
    conflicting active values for one logical cell.  ``window_end`` state
    metrics are taken from the canonical 24h snapshot.
    """
    text = str(definition.get("population") or "")
    match = _ROLLING_WINDOW_RE.search(text)
    if match:
        return match.group(1)
    if "window_end" in text or "point_in_time" in text:
        return "24h"
    return None


def _select_canonical_source_rows(
    candidates: dict[tuple[str, str], list[tuple[dict[str, Any], dict[str, Any]]]],
    defs: dict[str, dict[str, Any]],
) -> list[tuple[dict[str, Any], dict[str, Any], bool, str | None]]:
    """Pick exactly one source row per (definition_id, bucket).

    Exact declared-window source wins.  If it is absent for a historical
    bucket (for example rolling_7d before 7d snapshots existed), the newest
    nearest fallback window is selected and marked as a window fallback so the
    snapshot quality carries an explicit gap instead of silently exposing two
    conflicting values for the same metric/day.
    """
    selected: list[tuple[dict[str, Any], dict[str, Any], bool, str | None]] = []
    for (definition_id, _bucket), items in sorted(candidates.items()):
        definition = defs.get(definition_id)
        if definition is None:
            continue
        declared = declared_source_window(definition)
        by_window: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {}
        # Source rows are ordered by computed_at ascending; later rows win.
        for row, payload in items:
            window = str(payload.get("window_size") or "")
            by_window[window] = (row, payload)
        chosen = by_window.get(declared) if declared else None
        exact = chosen is not None
        if chosen is None:
            for fallback in _FALLBACK_WINDOW_PRIORITY:
                if fallback in by_window:
                    chosen = by_window[fallback]
                    break
        if chosen is None:
            chosen = next(iter(by_window.values()))
        row, payload = chosen
        actual = str(payload.get("window_size") or "")
        exact = exact or declared is None or actual == declared
        selected.append((row, payload, exact, declared))
    return selected


def _cohort_key(tenant_id: str, payload: dict[str, Any]) -> str:
    stable = {
        "tenant_id": tenant_id,
        "metric_id": payload.get("metric_id"),
        "window_size": payload.get("window_size"),
        "bucket": payload.get("bucket"),
        "source_tenant": payload.get("source_tenant"),
        "generation": payload.get("generation"),
        "blueprint_version": payload.get("blueprint_version"),
        "git_sha": payload.get("git_sha"),
        "profile_id": payload.get("profile_id"),
        "profile_version": payload.get("profile_version"),
        "harness": payload.get("harness"),
        "role": payload.get("role"),
        "kind": "collab_metric_snapshot",
    }
    return hashlib.sha256(canonical_json(stable).encode("utf-8")).hexdigest()[:16]


def compute_collab_snapshots(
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
    defs = {
        d["id"]: d
        for d in catalog_release["payload"]["definitions"]
        if str(d.get("id", "")).startswith("collab.")
    }
    selected = set(metric_ids) if metric_ids else None
    if selected is not None:
        defs = {k: v for k, v in defs.items() if k in selected}
    if not defs:
        return []
    now_ms = now_ms if now_ms is not None else int(datetime.now(timezone.utc).timestamp() * 1000)
    now_iso = iso_utc(datetime.fromtimestamp(now_ms / 1000, tz=timezone.utc))
    catalog_digest = catalog_release["digest"]
    buckets = []
    cur = start
    from datetime import timedelta

    while cur <= end:
        buckets.append(cur.isoformat())
        cur += timedelta(days=1)

    with conn.cursor() as source_cur:
        source_cur.execute(
            """
            SELECT schema_name, occurred_at, payload
            FROM obs_fact_events
            WHERE tenant_id = %s
              AND schema_name = 'collab.metric_snapshot'
              AND payload->>'bucket' = ANY(%s)
            ORDER BY COALESCE((payload->>'computed_at_ms')::bigint, 0), fact_id
            """,
            (tenant_id, buckets),
        )
        rows = source_cur.fetchall()

    candidates: dict[tuple[str, str], list[tuple[dict[str, Any], dict[str, Any]]]] = {}
    for row in rows:
        payload = row["payload"] or {}
        metric_id = str(payload.get("metric_id") or "")
        definition_id = f"collab.{metric_id}"
        if definition_id not in defs:
            continue
        bucket = str(payload.get("bucket") or "")
        candidates.setdefault((definition_id, bucket), []).append((row, payload))

    snapshots: list[dict[str, Any]] = []
    for row, payload, window_exact, declared_window in _select_canonical_source_rows(candidates, defs):
        metric_id = str(payload.get("metric_id") or "")
        definition_id = f"collab.{metric_id}"
        definition = defs.get(definition_id)
        if definition is None:
            continue
        bucket = str(payload.get("bucket") or "")
        window_start_ms = int(payload.get("window_start_ms"))
        window_end_ms = int(payload.get("window_end_ms"))
        computed_at_ms = int(payload.get("computed_at_ms") or window_end_ms)
        source_cohort = str(payload.get("cohort_key") or "")
        value = _as_num(payload.get("value"))
        numerator = _as_num(payload.get("numerator"))
        denominator = _as_num(payload.get("denominator"))
        dq = payload.get("data_quality") if isinstance(payload.get("data_quality"), dict) else {}
        quality = _quality(value, dq)
        if not window_exact:
            actual_window = str(payload.get("window_size") or "")
            detail = (
                f"source window_size={actual_window or 'unknown'} does not match "
                f"declared window={declared_window}; nearest available source window used"
            )
            quality = {
                "status": "partial" if quality["status"] == "ok" else quality["status"],
                "gaps": list(quality.get("gaps") or [])
                + [{"code": "declared_window_fallback", "detail": detail}],
            }
        if quality["status"] == "no_denominator":
            value = None
        dimensions = {
            "bucket": bucket,
            "tenant": tenant_id,
            "window_date": bucket,
            "timezone": "Asia/Shanghai",
            "window_size": payload.get("window_size"),
            "declared_window": declared_window,
            "window_alignment": "exact" if window_exact else "fallback",
            "source_tenant": payload.get("source_tenant"),
            "harness": payload.get("harness"),
            "role": payload.get("role"),
            "profile_id": payload.get("profile_id"),
            "profile_version": payload.get("profile_version"),
            "generation": payload.get("generation"),
            "git_sha": payload.get("git_sha"),
            "blueprint_version": payload.get("blueprint_version"),
            "source_cohort_key": source_cohort,
            "catalog_version": payload.get("catalog_version"),
            "definition_version": payload.get("definition_version"),
            "metric_schema_version": payload.get("metric_schema_version"),
            "window_start": iso_utc(datetime.fromtimestamp(window_start_ms / 1000, tz=timezone.utc)),
            "window_end": iso_utc(datetime.fromtimestamp(window_end_ms / 1000, tz=timezone.utc)),
            "source_computed_at": iso_utc(datetime.fromtimestamp(computed_at_ms / 1000, tz=timezone.utc)),
            "family": payload.get("family"),
            "source_kind": payload.get("source_kind"),
            "source_direction": payload.get("source_direction"),
        }
        cohort_key = _cohort_key(tenant_id, payload)
        if denominator is not None and denominator > 0:
            sample_count = int(denominator)
        else:
            sample_count = 1 if value is not None else 0
        snapshots.append(
            {
                "schema": SNAPSHOT_SCHEMA,
                "snapshot_id": _snapshot_id(
                    definition["id"], definition["version"], window_start_ms, window_end_ms, cohort_key, catalog_digest
                ),
                "revision": 1,
                "definition_id": definition["id"],
                "definition_version": definition["version"],
                "catalog_digest": catalog_digest,
                "tenant_id": tenant_id,
                "window_start": iso_utc(datetime.fromtimestamp(window_start_ms / 1000, tz=timezone.utc)),
                "window_end": iso_utc(datetime.fromtimestamp(window_end_ms / 1000, tz=timezone.utc)),
                "bucket": bucket,
                "cohort_key": cohort_key,
                "value": value,
                "numerator": numerator,
                "denominator": denominator,
                "sample_count": sample_count,
                "quality": quality,
                "source_reconciliation": {
                    "source": "facet.collab_metric_snapshots",
                    "metric_id": metric_id,
                    "cohort_key": source_cohort,
                    "window_size": payload.get("window_size"),
                    "catalog_version": payload.get("catalog_version"),
                    "computed_at_ms": computed_at_ms,
                    "data_quality": dq,
                },
                "dimensions": dimensions,
                "computed_at": now_iso,
                "payload": {
                    "metric_id": metric_id,
                    "window_size": payload.get("window_size"),
                    "source_counts": payload.get("source_counts") or {},
                    "data_quality": dq,
                    "metric_meta": payload.get("metric_meta") or {},
                    "source_cohort_key": source_cohort,
                    "computed_at_ms": computed_at_ms,
                },
            }
        )
    snapshots.sort(key=lambda s: (s["bucket"], s["definition_id"], s["cohort_key"], s["window_end"]))
    return snapshots


__all__ = ["compute_collab_snapshots", "declared_source_window"]