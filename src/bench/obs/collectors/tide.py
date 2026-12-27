"""Tide source collector: writes raw structured facts + computed snapshots.

Facts are append-only in ``obs_fact_events``:
- ``tide.task_event``: task.done / task.gate_settled / skip_ci_pending / wave_forced_closed
  (event_id = ``task_events:<id>``);
- ``tide.session_opened``: session_budget open fact (event_id = ``session_budget:<sid>:opened``);
- ``tide.session_closed``: session_budget close fact
  (event_id = ``session_budget:<sid>:closed:<closed_at_ms>``).

Checkpoints are stored per tenant/source in ``obs_ingest_checkpoints``.
Snapshots are computed from the obs facts, never directly from Tide tables.
"""

from __future__ import annotations

import time
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable

from .. import store
from ..contracts import iso_utc
from ..evaluators.tide import DAY_MS, SH_TZ, compute_tide_snapshots, day_range, day_start_ms

COLLECTOR_ID = "tide"
COLLECTOR_VERSION = "0.1.0"
CATALOG_ID = "tide-observation"

OWNER = {"domain_id": "tide", "workspace_id": "tide-exec", "owner": "tide-team"}
SOURCE_COLLECTOR_ID = "tide.collector"


def _base_fact(
    *,
    tenant_id: str,
    schema_name: str,
    fact_id: str,
    event_id: str,
    occurred_ms: int,
    payload: dict[str, Any],
    subject_kind: str,
    subject_key: str,
    source_table: str,
    record_key: str,
) -> dict[str, Any]:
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
            "system": "tide",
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


def _chunks(items: list[dict[str, Any]], size: int = 2000) -> Iterable[list[dict[str, Any]]]:
    for i in range(0, len(items), size):
        yield items[i : i + size]


def collect_tide(
    obs_conn,
    source_conn,
    *,
    tenant_id: str = "finddata",
    days: int = 30,
    end_date: str | None = None,
    metric_ids: list[str] | None = None,
    now_ms: int | None = None,
) -> dict[str, Any]:
    """Collect source facts through ``end_date`` and refresh snapshots.

    ``end_date`` defaults to yesterday (Asia/Shanghai) so only complete natural
    days are evaluated. Facts are collected with ``occurred_at < end_of_end_date``.
    """
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    now_dt = datetime.fromtimestamp(now_ms / 1000.0, tz=timezone.utc)
    started_at = iso_utc(now_dt)
    now_sh = now_dt.astimezone(SH_TZ)

    if end_date:
        end_day = datetime.fromisoformat(end_date).date()
    else:
        end_day = now_sh.date() - timedelta(days=1)
    days = max(1, min(31, int(days)))
    start_day = end_day - timedelta(days=days - 1)
    dates = day_range(start_day, end_day)
    start_ms = day_start_ms(start_day)
    end_ms = day_start_ms(end_day) + DAY_MS
    end_exclusive_iso = datetime.fromtimestamp(end_ms / 1000.0, tz=timezone.utc)

    catalog = store.latest_catalog(obs_conn, CATALOG_ID)
    if catalog is None:
        raise RuntimeError("no catalog release published for tide-observation; run publish-catalog first")

    counts: Counter[str] = Counter()
    source_counts: Counter[str] = Counter()
    produced: list[dict[str, Any]] = []

    # 1) Task events (incremental by task_events.id; initial backfill bounded by range)
    cp_task = store.get_checkpoint(obs_conn, tenant_id, COLLECTOR_ID, "task_events")
    last_task_id = int((cp_task or {}).get("checkpoint_value", {}).get("last_id", 0))
    last_max_at_ms = int((cp_task or {}).get("checkpoint_value", {}).get("max_at_ms", 0))
    with source_conn.cursor() as cur:
        if last_task_id > 0:
            cur.execute(
                """
                SELECT id, task_id, kind, at,
                       detail->>'to' AS to_status,
                       detail->>'verdict' AS verdict,
                       CASE WHEN EXISTS (
                           SELECT 1 FROM jsonb_array_elements(
                               CASE WHEN jsonb_typeof(detail->'checks') = 'array' THEN detail->'checks' ELSE '[]'::jsonb END
                           ) c
                           WHERE c->>'id' = 'ci' AND c->>'status' IN ('unknown', 'fail')
                       ) THEN true ELSE false END AS ci_bad
                FROM task_events
                WHERE id > %s
                  AND kind IN ('task.transition', 'task.gate_settled', 'task.skip_ci_pending', 'task.wave_forced_closed')
                  AND (kind <> 'task.transition' OR detail->>'to' = 'done')
                ORDER BY id
                """,
                (last_task_id,),
            )
        else:
            cur.execute(
                """
                SELECT id, task_id, kind, at,
                       detail->>'to' AS to_status,
                       detail->>'verdict' AS verdict,
                       CASE WHEN EXISTS (
                           SELECT 1 FROM jsonb_array_elements(
                               CASE WHEN jsonb_typeof(detail->'checks') = 'array' THEN detail->'checks' ELSE '[]'::jsonb END
                           ) c
                           WHERE c->>'id' = 'ci' AND c->>'status' IN ('unknown', 'fail')
                       ) THEN true ELSE false END AS ci_bad
                FROM task_events
                WHERE at >= %s AND at < %s
                  AND kind IN ('task.transition', 'task.gate_settled', 'task.skip_ci_pending', 'task.wave_forced_closed')
                  AND (kind <> 'task.transition' OR detail->>'to' = 'done')
                ORDER BY id
                """,
                (start_ms, end_ms),
            )
        task_rows = cur.fetchall()
        if last_task_id > 0 and last_max_at_ms == 0:
            cur.execute("SELECT MAX(at) AS max_at FROM task_events WHERE id <= %s", (last_task_id,))
            prior = cur.fetchone()
            if prior and prior["max_at"] is not None:
                last_max_at_ms = int(prior["max_at"])

    max_task_id = last_task_id
    max_at_ms = last_max_at_ms
    late_task_arrival = False
    for row in task_rows:
        at_ms = row["at"]
        if at_ms is None:
            continue
        at_ms = int(at_ms)
        if last_task_id > 0 and at_ms < last_max_at_ms:
            late_task_arrival = True
        max_at_ms = max(max_at_ms, at_ms)
        task_id = str(row["task_id"] or "")
        kind = row["kind"]
        if kind == "task.transition":
            event_type = "task.done"
            payload: dict[str, Any] = {"event_type": event_type, "task_id": task_id, "at_ms": at_ms}
        elif kind == "task.gate_settled":
            event_type = "task.gate_settled"
            payload = {
                "event_type": event_type,
                "task_id": task_id,
                "at_ms": at_ms,
                "verdict": row["verdict"],
                "ci_bad": bool(row["ci_bad"]),
            }
        else:
            event_type = kind
            payload = {"event_type": event_type, "task_id": task_id, "at_ms": at_ms}
        fact = _base_fact(
            tenant_id=tenant_id,
            schema_name="tide.task_event",
            fact_id=f"tide.task_event:{row['id']}",
            event_id=f"task_events:{row['id']}",
            occurred_ms=at_ms,
            payload=payload,
            subject_kind="task",
            subject_key=f"task:{task_id}",
            source_table="public.task_events",
            record_key=str(row["id"]),
        )
        produced.append(fact)
        counts[event_type] += 1
        max_task_id = max(max_task_id, int(row["id"]))
    source_counts["task_events"] = len(task_rows)
    if max_task_id > last_task_id or max_at_ms > last_max_at_ms:
        store.set_checkpoint(
            obs_conn,
            tenant_id,
            COLLECTOR_ID,
            "task_events",
            checkpoint_value={"last_id": max_task_id, "max_at_ms": max_at_ms},
            high_watermark=str(max_task_id),
        )

    # 2) Session opened facts (initial scan catches history needed for attribution)
    cp_opened = store.get_checkpoint(obs_conn, tenant_id, COLLECTOR_ID, "session_budget.opened")
    last_opened = int((cp_opened or {}).get("checkpoint_value", {}).get("last_opened_ms", 0))
    with source_conn.cursor() as cur:
        cur.execute(
            """
            SELECT session_id, task_id, opened_at
            FROM session_budget
            WHERE opened_at > %s AND opened_at < %s
            ORDER BY opened_at, session_id
            """,
            (last_opened, end_ms),
        )
        opened_rows = cur.fetchall()
    max_opened = last_opened
    for row in opened_rows:
        opened_ms = int(row["opened_at"])
        sid = str(row["session_id"])
        task_id = str(row["task_id"] or "")
        fact = _base_fact(
            tenant_id=tenant_id,
            schema_name="tide.session_opened",
            fact_id=f"tide.session_opened:{sid}",
            event_id=f"session_budget:{sid}:opened",
            occurred_ms=opened_ms,
            payload={"session_id": sid, "task_id": task_id, "opened_at_ms": opened_ms},
            subject_kind="session",
            subject_key=f"session:{sid}",
            source_table="public.session_budget",
            record_key=sid,
        )
        produced.append(fact)
        counts["session_opened"] += 1
        max_opened = max(max_opened, opened_ms)
    source_counts["sessions_opened"] = len(opened_rows)
    if max_opened > last_opened:
        store.set_checkpoint(
            obs_conn,
            tenant_id,
            COLLECTOR_ID,
            "session_budget.opened",
            checkpoint_value={"last_opened_ms": max_opened},
            high_watermark=str(max_opened),
        )

    # 3) Session closed facts (close events can arrive after open; separate watermark)
    cp_closed = store.get_checkpoint(obs_conn, tenant_id, COLLECTOR_ID, "session_budget.closed")
    last_closed = int((cp_closed or {}).get("checkpoint_value", {}).get("last_closed_ms", 0))
    with source_conn.cursor() as cur:
        cur.execute(
            """
            SELECT session_id, task_id, closed_at, close_reason
            FROM session_budget
            WHERE closed_at IS NOT NULL AND closed_at > %s AND closed_at < %s
            ORDER BY closed_at, session_id
            """,
            (last_closed, end_ms),
        )
        closed_rows = cur.fetchall()
    max_closed = last_closed
    for row in closed_rows:
        closed_ms = int(row["closed_at"])
        sid = str(row["session_id"])
        task_id = str(row["task_id"] or "")
        fact = _base_fact(
            tenant_id=tenant_id,
            schema_name="tide.session_closed",
            fact_id=f"tide.session_closed:{sid}:{closed_ms}",
            event_id=f"session_budget:{sid}:closed:{closed_ms}",
            occurred_ms=closed_ms,
            payload={
                "session_id": sid,
                "task_id": task_id,
                "closed_at_ms": closed_ms,
                "close_reason": row["close_reason"],
            },
            subject_kind="session",
            subject_key=f"session:{sid}",
            source_table="public.session_budget",
            record_key=f"{sid}:{closed_ms}",
        )
        produced.append(fact)
        counts["session_closed"] += 1
        max_closed = max(max_closed, closed_ms)
    source_counts["sessions_closed"] = len(closed_rows)
    if max_closed > last_closed:
        store.set_checkpoint(
            obs_conn,
            tenant_id,
            COLLECTOR_ID,
            "session_budget.closed",
            checkpoint_value={"last_closed_ms": max_closed},
            high_watermark=str(max_closed),
        )

    # 4) Persist facts (idempotent; ON CONFLICT DO NOTHING in store)
    for chunk in _chunks(produced):
        store.insert_facts(obs_conn, chunk)
    facts_total_after = store.count_facts(obs_conn, tenant_id)

    # 5) Evaluate daily snapshots from obs facts
    snapshots = compute_tide_snapshots(
        obs_conn,
        tenant_id=tenant_id,
        catalog_release=catalog,
        start_date=start_day,
        end_date=end_day,
        metric_ids=metric_ids,
        now_ms=now_ms,
    )
    snapshot_results = [store.insert_snapshot_if_changed(obs_conn, s) for s in snapshots]
    inserted = sum(1 for r in snapshot_results if r["inserted"])
    unchanged = len(snapshot_results) - inserted

    # 6) Collector health (declared dimensions / produced / gaps / reconciliation)
    produced_dims = []
    if "task_events" in source_counts:
        produced_dims.append("task_events")
    if "sessions_opened" in source_counts or "sessions_closed" in source_counts:
        produced_dims.append("session_budget")
    gaps = []
    if facts_total_after == 0 and source_counts["task_events"] == 0 and source_counts["sessions_opened"] == 0:
        gaps.append({"code": "empty_source", "dimension": "task_events,session_budget", "detail": "no source rows collected for this tenant"})
    health = {
        "run_id": str(uuid.uuid4()),
        "collector_id": COLLECTOR_ID,
        "tenant_id": tenant_id,
        "started_at": started_at,
        "finished_at": iso_utc(datetime.now(timezone.utc)),
        "status": "ok",
        "facts_written": len(produced),
        "declared_dimensions": ["task_events", "session_budget"],
        "produced_dimensions": produced_dims,
        "gaps": gaps,
        "source_reconciliation": {
            "source_rows_seen": dict(source_counts),
            "fact_events_produced": dict(counts),
            "facts_total_after": facts_total_after,
            "range_from": dates[0].isoformat(),
            "range_to": dates[-1].isoformat(),
            "range_end_exclusive": iso_utc(end_exclusive_iso),
        },
        "catalog_digest": catalog["digest"],
        "collector_version": COLLECTOR_VERSION,
        "late_arrival_detected": late_task_arrival,
    }
    store.write_health(obs_conn, health)

    return {
        "tenant_id": tenant_id,
        "range": {"from_date": dates[0].isoformat(), "to_date": dates[-1].isoformat()},
        "catalog": {
            "catalog_release_id": catalog["catalog_release_id"],
            "digest": catalog["digest"],
        },
        "facts": {
            "produced": dict(counts),
            "source_rows_seen": dict(source_counts),
            "facts_total_after": facts_total_after,
        },
        "snapshots": {
            "total": len(snapshot_results),
            "inserted": inserted,
            "unchanged": unchanged,
        },
        "late_arrival_detected": late_task_arrival,
        "health_run_id": health["run_id"],
    }


def rebuild_snapshots(
    obs_conn,
    *,
    tenant_id: str = "finddata",
    from_date: str,
    to_date: str,
    metric_ids: list[str] | None = None,
    reason: str | None = None,
    now_ms: int | None = None,
) -> dict[str, Any]:
    """Recompute snapshots from existing facts for a date range (no source access)."""
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    catalog = store.latest_catalog(obs_conn, CATALOG_ID)
    if catalog is None:
        raise RuntimeError("no catalog release published for tide-observation")
    snapshots = compute_tide_snapshots(
        obs_conn,
        tenant_id=tenant_id,
        catalog_release=catalog,
        start_date=from_date,
        end_date=to_date,
        metric_ids=metric_ids,
        now_ms=now_ms,
    )
    results = [store.insert_snapshot_if_changed(obs_conn, s) for s in snapshots]
    inserted = sum(1 for r in results if r["inserted"])
    return {
        "tenant_id": tenant_id,
        "range": {"from_date": from_date, "to_date": to_date},
        "reason": reason,
        "catalog_digest": catalog["digest"],
        "snapshots": {
            "total": len(results),
            "inserted": inserted,
            "unchanged": len(results) - inserted,
            "revisions": [
                {
                    "definition_id": r["definition_id"],
                    "bucket": r["bucket"],
                    "revision": r["revision"],
                    "inserted": r["inserted"],
                }
                for r in results
            ],
        },
    }


__all__ = ["COLLECTOR_ID", "COLLECTOR_VERSION", "CATALOG_ID", "collect_tide", "rebuild_snapshots"]