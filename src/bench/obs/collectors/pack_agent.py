"""Pack/Agent collector: read FACET's `/api/solution/pack-monitoring/ops` report.

The report reuses FACET's pack monitoring declarations, pack/subagent usage
tables, cost/billing tables and the MonitoringAdapter baseline. Each metric is
stored as a `pack.metric_snapshot` fact; unavailable reports are stored as one
explicit marker fact (`metric_id=__report__`) that expands to unavailable
snapshots in the evaluator, never fabricated zeroes.
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
import uuid
from datetime import date, datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from .. import store
from ..contracts import iso_utc
from ..evaluators.pack_agent import compute_pack_agent_snapshots

COLLECTOR_ID = "pack_agent"
COLLECTOR_VERSION = "0.1.0"
CATALOG_ID = "pack-observation"
OWNER = {"domain_id": "pack_agent", "workspace_id": "pack-monitoring", "owner": "platform-team"}
SOURCE_COLLECTOR_ID = "pack_agent.http"
ENDPOINT_PATH = "/api/solution/pack-monitoring/ops"
SH_TZ = ZoneInfo("Asia/Shanghai")


def _fetch(url: str, timeout_s: float = 30.0) -> tuple[int, Any | None, str | None]:
    try:
        req = urllib.request.Request(
            url,
            headers={"Accept": "application/json", "User-Agent": "bench-obs-pack-agent/0.1"},
        )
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


def _base_fact(*, tenant_id, fact_id, event_id, occurred_ms, payload, source_url):
    ts = iso_utc(datetime.fromtimestamp(occurred_ms / 1000, tz=timezone.utc))
    return {
        "fact_id": fact_id,
        "tenant_id": tenant_id,
        "event_id": event_id,
        "schema_name": "pack.metric_snapshot",
        "schema_version": 1,
        "occurred_at": ts,
        "recorded_at": ts,
        "owner": dict(OWNER),
        "source": {
            "system": "facet",
            "table_or_endpoint": ENDPOINT_PATH,
            "collector_id": SOURCE_COLLECTOR_ID,
            "collector_version": COLLECTOR_VERSION,
            "record_key": f"pack:{occurred_ms}",
        },
        "subject": {"kind": "pack_agent", "key": "pack-monitoring"},
        "dimensions": {},
        "payload": payload,
        "evidence_refs": [source_url],
    }


def collect_pack_agent(
    obs_conn,
    *,
    tenant_id: str = "finddata",
    base_url: str | None = None,
    days: int = 30,
    end_date: str | None = None,
    metric_ids: list[str] | None = None,
    now_ms: int | None = None,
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

    catalog = store.latest_catalog(obs_conn, CATALOG_ID)
    if catalog is None:
        raise RuntimeError("no catalog release published for pack-observation; publish catalog first")
    catalog_digest = catalog["digest"]
    url = f"{base}{ENDPOINT_PATH}"

    http_status, body, error = _fetch(url)
    generated_at_ms = now_ms
    available = False
    error_code = ""
    error_detail = ""
    report: dict[str, Any] | None = None
    if (
        http_status == 200
        and isinstance(body, dict)
        and body.get("available") is True
        and body.get("schema") == "solution-ops/v1"
        and body.get("domain") == "pack-monitoring"
    ):
        report = body
        available = True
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
        elif body.get("domain") != "pack-monitoring":
            error_code = "domain_mismatch"
        elif body.get("available") is not True:
            error_code = "upstream_unavailable"
        else:
            error_code = "invalid_response"
        error_detail = error or (json.dumps(body, ensure_ascii=False)[:300] if isinstance(body, dict) else "invalid response")

    bucket = datetime.fromtimestamp(generated_at_ms / 1000, tz=timezone.utc).astimezone(SH_TZ).date().isoformat()
    facts: list[dict[str, Any]] = []
    gaps: list[dict[str, str]] = []
    metrics_seen = 0
    if available and report is not None:
        raw_metrics = report.get("metrics") if isinstance(report.get("metrics"), list) else []
        by_id: dict[str, dict[str, Any]] = {}
        for m in raw_metrics:
            if not isinstance(m, dict) or m.get("id") is None:
                continue
            full_id = str(m["id"])
            if not full_id.startswith("pack."):
                full_id = f"pack.{full_id}"
            by_id[full_id] = m
        selected = set(metric_ids) if metric_ids else None
        for defn in catalog["payload"]["definitions"]:
            def_id = defn["id"]
            if selected is not None and def_id not in selected:
                continue
            metric = by_id.get(def_id)
            if metric is None:
                gaps.append(
                    {
                        "code": "report_metric_missing",
                        "dimension": def_id,
                        "detail": f"metric {def_id} missing from pack-monitoring report",
                    }
                )
                continue
            metrics_seen += 1
            payload = {
                "metric_id": def_id,
                "bucket": bucket,
                "taken_at_ms": generated_at_ms,
                "collector_id": COLLECTOR_ID,
                "value": metric.get("value"),
                "status": metric.get("status"),
                "gap_code": metric.get("gap_code"),
                "detail": metric.get("detail"),
                "threshold": metric.get("threshold"),
                "source": metric.get("source") or report.get("source"),
                "metric": metric,
            }
            facts.append(
                _base_fact(
                    tenant_id=tenant_id,
                    fact_id=f"pack.metric_snapshot:{def_id}:{bucket}:{generated_at_ms}",
                    event_id=f"pack_agent:{def_id}:{bucket}:{generated_at_ms}",
                    occurred_ms=now_ms,
                    payload=payload,
                    source_url=url,
                )
            )
    else:
        gaps.append({"code": error_code, "dimension": "pack-monitoring", "detail": error_detail})
        facts.append(
            _base_fact(
                tenant_id=tenant_id,
                fact_id=f"pack.metric_snapshot:__report__:{bucket}:{generated_at_ms}",
                event_id=f"pack_agent:__report__:{bucket}:{generated_at_ms}",
                occurred_ms=now_ms,
                payload={
                    "metric_id": "__report__",
                    "bucket": bucket,
                    "taken_at_ms": generated_at_ms,
                    "collector_id": COLLECTOR_ID,
                    "available": False,
                    "error_code": error_code,
                    "error_detail": error_detail,
                    "source_url": ENDPOINT_PATH,
                },
                source_url=url,
            )
        )

    if facts:
        store.insert_facts(obs_conn, facts)
    facts_total_after = store.count_facts(obs_conn, tenant_id)
    snapshots = compute_pack_agent_snapshots(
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
        "status": "ok" if available else "degraded",
        "facts_written": len(facts),
        "declared_dimensions": [d["id"] for d in catalog["payload"]["definitions"]],
        "produced_dimensions": sorted({s["definition_id"] for s in snapshots}),
        "gaps": gaps,
        "source_reconciliation": {
            "base_url": base,
            "endpoint": ENDPOINT_PATH,
            "endpoints_reached": 1 if available else 0,
            "endpoints_total": 1,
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
        "facts": {"produced": len(facts), "metrics_seen": metrics_seen, "facts_total_after": facts_total_after},
        "snapshots": {"total": len(results), "inserted": inserted, "unchanged": len(results) - inserted},
        "gaps": gaps,
        "health_run_id": health["run_id"],
    }


__all__ = ["COLLECTOR_ID", "COLLECTOR_VERSION", "CATALOG_ID", "ENDPOINT_PATH", "collect_pack_agent"]