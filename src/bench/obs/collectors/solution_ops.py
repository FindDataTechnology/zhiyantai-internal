"""Solution-ops collector: read existing facet + platform domain-ops endpoints.

All metric values and statuses come verbatim from the existing solution-ops/v1
builders exposed on facet's HTTP service. Endpoints that are unreachable/503
are recorded as facts with available=false and explicit gaps; evaluator turns
them into unavailable snapshots (never zeros).
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from .. import store
from ..contracts import iso_utc
from ..evaluators.solution_ops import compute_solution_ops_snapshots

COLLECTOR_ID = "solution_ops"
COLLECTOR_VERSION = "0.1.0"
CATALOG_ID = "solution-ops-observation"
OWNER = {"domain_id": "solution_ops", "workspace_id": "solution-ops", "owner": "platform-team"}
SOURCE_COLLECTOR_ID = "solution_ops.http"
SH_TZ = ZoneInfo("Asia/Shanghai")

ENDPOINTS = [
    ("facet", "/api/solution/facet/ops"),
    ("serious-social", "/api/solution/serious-social/ops"),
    ("yizuo-platform", "/api/solution/yizuo-platform/ops"),
    ("marketing", "/api/solution/marketing/ops"),
    ("wanxing", "/api/solution/wanxing/ops"),
    ("investment-research", "/api/solution/investment-research/ops"),
]

DEFAULT_HTTP_TIMEOUT_S = 30.0
DEFAULT_HTTP_MAX_WORKERS = 3
TIMEOUT_ENV = "BENCH_OBS_SOLUTION_OPS_TIMEOUT_S"
MAX_WORKERS_ENV = "BENCH_OBS_SOLUTION_OPS_MAX_WORKERS"


def _http_timeout_s() -> float:
    raw = os.environ.get(TIMEOUT_ENV, "").strip()
    if raw:
        try:
            return max(0.5, float(raw))
        except ValueError:
            pass
    return DEFAULT_HTTP_TIMEOUT_S


def _http_max_workers() -> int:
    raw = os.environ.get(MAX_WORKERS_ENV, "").strip()
    if raw:
        try:
            return max(1, min(len(ENDPOINTS), int(raw)))
        except ValueError:
            pass
    return DEFAULT_HTTP_MAX_WORKERS


def _fetch(url: str, timeout_s: float | None = None) -> tuple[int, Any | None, str | None]:
    if timeout_s is None:
        timeout_s = _http_timeout_s()
    try:
        req = urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": "bench-obs-solution-ops/0.1"})
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            try:
                return resp.status, json.loads(raw), None
            except json.JSONDecodeError as exc:
                return resp.status, None, f"invalid JSON: {exc}"
    except urllib.error.HTTPError as exc:
        body = ""
        try:
            body = exc.read().decode("utf-8", errors="replace")[:300]
        except Exception:
            pass
        return exc.code, None, f"HTTP {exc.code}: {body}".strip()
    except Exception as exc:
        return 0, None, f"{type(exc).__name__}: {exc}"


def _parse_iso_ms(value: Any) -> int | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    except ValueError:
        return None


def _latest_available_snapshot(obs_conn, tenant_id: str, domain: str) -> dict[str, Any] | None:
    """Return the latest successful solution-ops fact for one domain.

    Used only as an explicitly-marked stale fallback when the upstream endpoint
    is currently unavailable. It never masquerades as a live reading: callers
    set ``available=false`` and ``stale=true`` on the emitted fact.
    """
    with obs_conn.cursor() as cur:
        cur.execute(
            """
            SELECT payload
            FROM obs_fact_events
            WHERE tenant_id = %s
              AND schema_name = 'solution_ops.ops_snapshot'
              AND payload->>'domain' = %s
              AND (payload->>'available')::boolean IS TRUE
            ORDER BY COALESCE((payload->>'generated_at_ms')::bigint, 0) DESC, fact_id DESC
            LIMIT 1
            """,
            (tenant_id, domain),
        )
        row = cur.fetchone()
    if not row:
        return None
    payload = row.get("payload") if isinstance(row, dict) else row[0]
    return payload if isinstance(payload, dict) else None


def _base_fact(*, tenant_id, fact_id, event_id, occurred_ms, payload, domain, source_url):
    ts = iso_utc(datetime.fromtimestamp(occurred_ms / 1000, tz=timezone.utc))
    return {
        "fact_id": fact_id,
        "tenant_id": tenant_id,
        "event_id": event_id,
        "schema_name": "solution_ops.ops_snapshot",
        "schema_version": 1,
        "occurred_at": ts,
        "recorded_at": ts,
        "owner": dict(OWNER),
        "source": {
            "system": "facet",
            "table_or_endpoint": "/api/solution/*/ops",
            "collector_id": SOURCE_COLLECTOR_ID,
            "collector_version": COLLECTOR_VERSION,
            "record_key": f"{domain}:{occurred_ms}",
        },
        "subject": {"kind": "solution_domain", "key": domain},
        "dimensions": {},
        "payload": payload,
        "evidence_refs": [source_url],
    }


def collect_solution_ops(
    obs_conn,
    *,
    tenant_id: str = "finddata",
    base_url: str | None = None,
    days: int = 30,
    end_date: str | None = None,
    metric_ids: list[str] | None = None,
    now_ms: int | None = None,
    http_workers: int | None = None,
) -> dict[str, Any]:
    store.set_tenant(obs_conn, tenant_id)
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    now_dt = datetime.fromtimestamp(now_ms / 1000, tz=timezone.utc)
    now_sh = now_dt.astimezone(SH_TZ)
    started_iso = iso_utc(now_dt)
    end_day = date.fromisoformat(end_date) if end_date else now_sh.date()
    days = max(1, min(90, int(days)))
    start_day = end_day - timedelta(days=days - 1)
    base = (base_url or os.environ.get("FACET_OPS_BASE_URL") or "http://127.0.0.1:3155").rstrip("/")
    timeout_s = _http_timeout_s()
    max_workers = _http_max_workers() if http_workers is None else max(1, min(len(ENDPOINTS), int(http_workers)))

    catalog = store.latest_catalog(obs_conn, CATALOG_ID)
    if catalog is None:
        raise RuntimeError("no catalog release published for solution-ops-observation; publish catalog first")
    catalog_digest = catalog["digest"]

    # Fetch all six domain reports concurrently (bounded workers), then do the
    # DB fallback/evaluator work sequentially on the shared connection. This
    # keeps a slow upstream from stretching one collector run to many minutes.
    fetched: dict[str, tuple[int, Any | None, str | None]] = {}
    if max_workers <= 1 or len(ENDPOINTS) <= 1:
        for domain, path in ENDPOINTS:
            fetched[domain] = _fetch(f"{base}{path}")
    else:
        with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="bench-obs-solution") as pool:
            futures = {pool.submit(_fetch, f"{base}{path}"): domain for domain, path in ENDPOINTS}
            for fut in as_completed(futures):
                domain = futures[fut]
                try:
                    fetched[domain] = fut.result()
                except Exception as exc:  # defensive: keep other domains' results
                    fetched[domain] = (0, None, f"{type(exc).__name__}: {exc}")

    facts: list[dict[str, Any]] = []
    gaps: list[dict[str, str]] = []
    produced_domains: list[str] = []
    stale_fallbacks: list[dict[str, Any]] = []
    reached = 0
    for domain, path in ENDPOINTS:
        url = f"{base}{path}"
        http_status, body, error = fetched[domain]
        generated_at_ms = now_ms
        available = False
        stale = False
        stale_of_generated_at_ms: int | None = None
        stale_of_generated_at: str | None = None
        error_code = ""
        error_detail = ""
        report: dict[str, Any] | None = None
        cached: dict[str, Any] | None = None
        if http_status == 200 and isinstance(body, dict) and body.get("available") is True and body.get("schema") == "solution-ops/v1":
            report = body
            available = True
            reached += 1
            produced_domains.append(domain)
            parsed_ms = _parse_iso_ms(body.get("generated_at"))
            if parsed_ms is not None:
                generated_at_ms = parsed_ms
        else:
            if http_status == 0:
                error_code = "endpoint_unreachable"
            elif http_status != 200:
                error_code = f"upstream_http_{http_status}"
            elif not isinstance(body, dict):
                error_code = "invalid_response"
            elif body.get("schema") != "solution-ops/v1":
                error_code = "schema_mismatch"
            elif body.get("available") is not True:
                error_code = "upstream_unavailable"
            else:
                error_code = "invalid_response"
            error_detail = error or str(body)[:300] if isinstance(body, dict) else (error or "invalid response")
            cached = _latest_available_snapshot(obs_conn, tenant_id, domain)
            if cached and isinstance(cached.get("report"), dict):
                stale = True
                report = cached.get("report")
                stale_of_generated_at_ms = int(cached.get("generated_at_ms") or 0) or None
                if stale_of_generated_at_ms:
                    stale_of_generated_at = iso_utc(
                        datetime.fromtimestamp(stale_of_generated_at_ms / 1000, tz=timezone.utc)
                    )
                stale_fallbacks.append(
                    {
                        "domain": domain,
                        "error_code": error_code,
                        "stale_of_generated_at_ms": stale_of_generated_at_ms,
                        "stale_of_generated_at": stale_of_generated_at,
                    }
                )
                gaps.append(
                    {
                        "code": error_code,
                        "dimension": domain,
                        "detail": f"{error_detail}; serving last successful snapshot as of {stale_of_generated_at or 'unknown'}",
                        "fallback": "stale_last_known_snapshot",
                    }
                )
            else:
                gaps.append({"code": error_code, "dimension": domain, "detail": error_detail})
        if stale:
            # Keep the current collection time as the bucket/generated_at anchor;
            # the source observation time is carried separately as as_of.
            bucket_date = end_day
        else:
            bucket_date = datetime.fromtimestamp(generated_at_ms / 1000, tz=timezone.utc).astimezone(SH_TZ).date()
            if not (start_day <= bucket_date <= end_day):
                # Historical backfill only covers existing report timestamps; an
                # unreachable endpoint today still belongs to today's bucket.
                bucket_date = end_day
        bucket = bucket_date.isoformat()
        metrics = report.get("metrics") if isinstance(report, dict) and isinstance(report.get("metrics"), list) else []
        status = (
            str(((report or {}).get("evaluation") or {}).get("status") or "ok")
            if report is not None
            else "unavailable"
        )
        payload = {
            "domain": domain,
            "bucket": bucket,
            "generated_at_ms": generated_at_ms if not stale else now_ms,
            "status": status,
            "available": available,
            "stale": stale,
            "stale_of_generated_at_ms": stale_of_generated_at_ms,
            "stale_of_generated_at": stale_of_generated_at,
            "error_code": error_code,
            "error_detail": error_detail,
            "source_url": path,
            "metrics": metrics,
            "report": report if report is not None else {},
        }
        facts.append(
            _base_fact(
                tenant_id=tenant_id,
                fact_id=f"solution_ops.ops_snapshot:{domain}:{bucket}:{generated_at_ms}",
                event_id=f"solution_ops:{domain}:{bucket}:{generated_at_ms}",
                occurred_ms=now_ms,
                payload=payload,
                domain=domain,
                source_url=url,
            )
        )

    if facts:
        store.insert_facts(obs_conn, facts)
    facts_total_after = store.count_facts(obs_conn, tenant_id)
    snapshots = compute_solution_ops_snapshots(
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
    health = {
        "run_id": str(uuid.uuid4()),
        "collector_id": COLLECTOR_ID,
        "tenant_id": tenant_id,
        "started_at": started_iso,
        "finished_at": iso_utc(datetime.now(timezone.utc)),
        "status": "ok" if reached == len(ENDPOINTS) else "degraded",
        "facts_written": len(facts),
        "declared_dimensions": [d for d, _ in ENDPOINTS],
        "produced_dimensions": produced_domains,
        "stale_dimensions": [s["domain"] for s in stale_fallbacks],
        "gaps": gaps,
        "source_reconciliation": {
            "base_url": base,
            "endpoints_reached": reached,
            "endpoints_total": len(ENDPOINTS),
            "stale_fallbacks": stale_fallbacks,
            "http_timeout_s": timeout_s,
            "http_max_workers": max_workers,
            "range_from": start_day.isoformat(),
            "range_to": end_day.isoformat(),
            "facts_total_after": facts_total_after,
        },
        "catalog_digest": catalog_digest,
        "collector_version": COLLECTOR_VERSION,
        "late_arrival_detected": False,
    }
    store.write_health(obs_conn, health)
    return {
        "tenant_id": tenant_id,
        "base_url": base,
        "range": {"from_date": start_day.isoformat(), "to_date": end_day.isoformat()},
        "catalog": {"catalog_release_id": catalog["catalog_release_id"], "digest": catalog_digest},
        "facts": {"produced": len(facts), "facts_total_after": facts_total_after},
        "snapshots": {"total": len(results), "inserted": inserted, "unchanged": len(results) - inserted},
        "http": {"timeout_s": timeout_s, "max_workers": max_workers},
        "stale_fallbacks": stale_fallbacks,
        "gaps": gaps,
        "health_run_id": health["run_id"],
    }


__all__ = ["COLLECTOR_ID", "COLLECTOR_VERSION", "CATALOG_ID", "ENDPOINTS", "collect_solution_ops"]