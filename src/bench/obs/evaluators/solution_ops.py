"""Solution-ops evaluator: turn existing solution-ops/v1 reports into snapshots.

No business thresholds or metric formulas are re-implemented here: values are
read verbatim from the existing FACET self-ops / platform domain-ops builders
(via the local HTTP read faces). Unreachable/503 endpoints produce unavailable
snapshots with explicit gaps, never fabricated zeroes.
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


def _domain_of(definition_id: str, domains: set[str]) -> str | None:
    # Longest domain first so hyphenated names match deterministically.
    for domain in sorted(domains, key=len, reverse=True):
        if definition_id.startswith(f"solution_ops.{domain}."):
            return domain
    return None


def compute_solution_ops_snapshots(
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
        if str(d.get("id", "")).startswith("solution_ops.")
    }
    if metric_ids:
        selected = set(metric_ids)
        all_defs = {k: v for k, v in all_defs.items() if k in selected}
    if not all_defs:
        return []
    domains = {k.split(".", 2)[1] for k in all_defs if len(k.split(".", 2)) >= 3}
    defs_by_domain: dict[str, list[dict[str, Any]]] = {d: [] for d in domains}
    for definition in all_defs.values():
        domain = _domain_of(definition["id"], domains)
        if domain:
            defs_by_domain[domain].append(definition)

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
              AND schema_name = 'solution_ops.ops_snapshot'
              AND payload->>'bucket' = ANY(%s)
            ORDER BY COALESCE((payload->>'generated_at_ms')::bigint, 0), fact_id
            """,
            (tenant_id, buckets),
        )
        rows = source_cur.fetchall()

    snapshots: list[dict[str, Any]] = []
    for row in rows:
        payload = row["payload"] or {}
        domain = str(payload.get("domain") or "")
        defs = defs_by_domain.get(domain)
        if not defs:
            continue
        bucket = str(payload.get("bucket") or "")
        if not bucket:
            continue
        generated_at_ms = int(payload.get("generated_at_ms") or _day_start_ms(date.fromisoformat(bucket)))
        window_start_ms = _day_start_ms(date.fromisoformat(bucket))
        window_end_ms = max(window_start_ms + 1, generated_at_ms)
        available = bool(payload.get("available"))
        stale = bool(payload.get("stale")) and isinstance(payload.get("report"), dict)
        use_cached_report = available or stale
        error_code = str(payload.get("error_code") or ("upstream_unavailable" if not available else ""))
        error_detail = str(payload.get("error_detail") or "")
        stale_of_generated_at_ms = payload.get("stale_of_generated_at_ms")
        stale_of_generated_at = payload.get("stale_of_generated_at") or ""
        stale_gap = {
            "code": "stale_last_known_snapshot",
            "detail": (
                f"upstream {error_code or 'unavailable'}; serving cached report as of "
                f"{stale_of_generated_at or 'unknown'}"
            ),
        }
        stale_gaps = [stale_gap, {"code": error_code or "upstream_unavailable", "detail": error_detail}] if stale else []
        report = payload.get("report") if isinstance(payload.get("report"), dict) else {}
        evaluation = report.get("evaluation") if isinstance(report.get("evaluation"), dict) else {}
        monitoring = report.get("monitoring") if isinstance(report.get("monitoring"), dict) else {}
        eval_counts = evaluation.get("counts") if isinstance(evaluation.get("counts"), dict) else {}
        mon_counts = monitoring.get("counts") if isinstance(monitoring.get("counts"), dict) else {}
        raw_metrics = report.get("metrics") if isinstance(report.get("metrics"), list) else payload.get("metrics") or []
        metric_by_id = {str(m.get("id")): m for m in raw_metrics if isinstance(m, dict) and m.get("id") is not None}
        evaluation_status = str(evaluation.get("status") or report.get("evaluation_status") or ("unavailable" if not available else ""))
        monitoring_status = str(monitoring.get("status") or report.get("monitoring_status") or ("unavailable" if not available else ""))
        source = str(report.get("source") or payload.get("source") or "")
        eval_summary = str(evaluation.get("summary") or "")
        mon_summary = str(monitoring.get("summary") or "")
        cohort = hashlib.sha256(
            canonical_json({"tenant_id": tenant_id, "domain": domain, "bucket": bucket, "kind": "solution_ops"}).encode("utf-8")
        ).hexdigest()[:16]
        computed_at_iso = iso_utc(datetime.fromtimestamp(generated_at_ms / 1000, tz=timezone.utc))
        generated_at_iso = computed_at_iso

        for definition in defs:
            def_id = definition["id"]
            suffix = def_id[len(f"solution_ops.{domain}."):]
            value = None
            quality = None
            sample_count = 0
            metric_meta = None
            if not use_cached_report:
                quality = {
                    "status": "unavailable",
                    "gaps": [
                        {
                            "code": error_code or "upstream_unavailable",
                            "detail": error_detail or f"solution-ops {domain} endpoint unavailable",
                        }
                    ],
                }
            elif suffix.startswith("checks_") or suffix.startswith("signals_"):
                kind, status_name = suffix.split("_", 1)
                counts = eval_counts if kind == "checks" else mon_counts
                raw = counts.get(status_name)
                if raw is None:
                    quality = {
                        "status": "unavailable",
                        "gaps": [{"code": "report_count_missing", "detail": f"report counts.{status_name} missing for {domain}"}],
                    }
                else:
                    value = _as_num(raw)
                    quality = {"status": "ok", "gaps": []}
                    sample_count = 1
                    metric_meta = {"status": evaluation_status if kind == "checks" else monitoring_status}
            else:
                metric = metric_by_id.get(suffix)
                if metric is None:
                    quality = {
                        "status": "unavailable",
                        "gaps": [{"code": "report_metric_missing", "detail": f"metric {suffix} missing from {domain} solution-ops report"}],
                    }
                else:
                    metric_meta = metric
                    parsed = _as_num(metric.get("value"))
                    if parsed is None:
                        quality = {
                            "status": "unavailable",
                            "gaps": [
                                {
                                    "code": "non_numeric_metric",
                                    "detail": f"{suffix} value is not numeric: {metric.get('value')!r}",
                                }
                            ],
                        }
                    else:
                        value = parsed
                        quality = {"status": "ok", "gaps": []}
                        sample_count = 1
            if stale:
                if quality is not None and quality.get("status") == "ok":
                    quality = {"status": "stale", "gaps": stale_gaps}
                elif quality is not None:
                    quality = {
                        "status": quality.get("status") or "stale",
                        "gaps": stale_gaps + list(quality.get("gaps") or []),
                    }
            dimensions = {
                "window_date": bucket,
                "timezone": "Asia/Shanghai",
                "domain": domain,
                "evaluation_status": evaluation_status,
                "monitoring_status": monitoring_status,
                "generated_at": computed_at_iso,
                "as_of": stale_of_generated_at or generated_at_iso,
                "stale": stale,
                "source": source,
            }
            snapshots.append(
                {
                    "schema": SNAPSHOT_SCHEMA,
                    "snapshot_id": _snapshot_id(def_id, definition["version"], window_start_ms, window_end_ms, cohort, digest),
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
                    "sample_count": sample_count,
                    "quality": quality or {"status": "ok", "gaps": []},
                    "source_reconciliation": {
                        "source": "solution_ops.ops_snapshot",
                        "domain": domain,
                        "available": available,
                        "stale": stale,
                        "stale_of_generated_at_ms": stale_of_generated_at_ms,
                        "stale_of_generated_at": stale_of_generated_at or None,
                        "error_code": error_code,
                        "generated_at_ms": generated_at_ms,
                    },
                    "dimensions": dimensions,
                    "computed_at": now_iso,
                    "payload": {
                        "domain": domain,
                        "available": available,
                        "stale": stale,
                        "stale_of_generated_at_ms": stale_of_generated_at_ms,
                        "stale_of_generated_at": stale_of_generated_at or None,
                        "as_of": stale_of_generated_at or generated_at_iso,
                        "evaluation_status": evaluation_status,
                        "monitoring_status": monitoring_status,
                        "evaluation_summary": eval_summary,
                        "monitoring_summary": mon_summary,
                        "evaluation_counts": eval_counts,
                        "monitoring_counts": mon_counts,
                        "metric": metric_meta,
                        "error_code": error_code,
                        "error_detail": error_detail,
                    },
                }
            )
    snapshots.sort(key=lambda s: (s["bucket"], s["definition_id"]))
    return snapshots


__all__ = ["compute_solution_ops_snapshots"]