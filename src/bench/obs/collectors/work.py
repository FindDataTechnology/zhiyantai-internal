"""Collect FACET work-store execution records into bench_obs.

Source of truth is the shared FACET work ledger (``fleet.work_records`` in the
``facet_work`` database; work-session spawns record their ``task_id`` from the
same work task). Records are append-only and keyed by ``seq``.

All execution-bearing kinds are collected: ``evidence`` (executor output,
verdict items/failures), ``ledger`` (tokens/cost/latency/model), ``run`` and
``settlement`` (state/verdict/reason), and ``transcript`` (per-turn actual
prompt/response, stop reason, usage/context/cost, and normalized tool events).
Task cards from ``fleet.work_tasks`` are also collected (``facet.work_task``)
so exported spawn samples can carry the actual prompt/acceptance input. An empty/missing table is an explicit gap
and never coerced into a zero. Outcome, task input and execution evidence
derivation from these facts lives in ``export.py``, so real ``facet work``
verdicts, outputs, failure classes, token/cost/latency and task prompts can be
joined to ability spawn executions by ``task_id``.
"""

from __future__ import annotations

import json
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Iterable
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

import psycopg
from psycopg.rows import dict_row

from .. import store
from ..contracts import iso_utc

COLLECTOR_ID = "work"
COLLECTOR_VERSION = "0.4.1"
WORK_RECORD_SCHEMA = "facet.work_record"
WORK_TASK_SCHEMA = "facet.work_task"
WORK_KINDS = ("evidence", "ledger", "run", "settlement", "transcript")
SH_TZ = ZoneInfo("Asia/Shanghai")
OWNER = {
    "domain_id": "platform",
    "workspace_id": "bench-obs",
    "owner": "observation",
}

DECLARED_DIMENSIONS = ["facet.work_records", "facet.work_tasks"]


def _chunks(items: list[dict[str, Any]], size: int = 1000) -> Iterable[list[dict[str, Any]]]:
    for i in range(0, len(items), size):
        yield items[i : i + size]


def _parse_json(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8", errors="replace")
    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return value
    return value


def _strip_nul(value: Any) -> Any:
    """Remove NUL code points before JSONB insertion.

    PostgreSQL jsonb rejects ``\u0000`` ("unsupported Unicode escape
    sequence"). Real work records (notably ACP transcript/tool output) can
    contain NUL from subprocess pipes; keep the rest of the text but never
    fail the whole hourly collector because of one record.
    """
    if isinstance(value, str):
        return value.replace("\x00", "")
    if isinstance(value, list):
        return [_strip_nul(item) for item in value]
    if isinstance(value, dict):
        return {
            (_strip_nul(key) if isinstance(key, str) else key): _strip_nul(item)
            for key, item in value.items()
        }
    return value


def _table_exists(conn, table: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) AS reg", (f"fleet.{table}",))
        row = cur.fetchone()
        return bool(row and row["reg"] is not None)


def _psycopg_dsn(dsn: str) -> str:
    """Drop the FACET work-store-only ``schema`` query parameter for psycopg.

    ``fleet.work_records`` is schema-qualified in SQL; libpq rejects an unknown
    URI parameter such as ``?schema=fleet``.
    """
    parts = urlsplit(dsn)
    if not parts.query:
        return dsn
    query = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if k != "schema"]
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))


def collect_work(
    obs_conn: psycopg.Connection,
    *,
    work_dsn: str,
    tenant_id: str = "finddata",
    days: int = 30,
    now_ms: int | None = None,
) -> dict[str, Any]:
    """Ingest work records and task cards within ``[now-days, now]``."""
    store.set_tenant(obs_conn, tenant_id)
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    now_dt = datetime.fromtimestamp(now_ms / 1000.0, tz=timezone.utc)
    started_iso = iso_utc(now_dt)
    days = max(1, min(3650, int(days)))
    start_ms = now_ms - days * 86_400_000

    produced: list[dict[str, Any]] = []
    source_counts: dict[str, int] = {}
    produced_dims: list[str] = []
    gaps: list[dict[str, Any]] = []

    with psycopg.connect(_psycopg_dsn(work_dsn), row_factory=dict_row) as src:
        if not _table_exists(src, "work_records"):
            gaps.append(
                {
                    "code": "source_table_missing",
                    "dimension": "facet.work_records",
                    "detail": "fleet.work_records is not present in work source database",
                }
            )
        else:
            with src.cursor() as cur:
                cur.execute(
                    """
                    SELECT seq, kind, task_id, at, json
                    FROM fleet.work_records
                    WHERE kind = ANY(%s)
                    ORDER BY at, seq
                    """,
                    (list(WORK_KINDS),),
                )
                rows = cur.fetchall()
            source_counts["work_records_total"] = len(rows)
            transcript_total = sum(1 for row in rows if str(row.get("kind") or "") == "transcript")
            source_counts["work_transcripts_total"] = transcript_total
            produced_dims.append("facet.work_records")
            in_window = 0
            transcripts_in_window = 0
            for row in rows:
                seq = row.get("seq")
                kind = str(row.get("kind") or "")
                task_id = str(row.get("task_id") or "")
                at_ms = row.get("at")
                try:
                    at_int = int(at_ms)
                    seq_int = int(seq)
                except (TypeError, ValueError):
                    gaps.append(
                        {
                            "code": "invalid_work_record_row",
                            "dimension": "facet.work_records",
                            "detail": f"seq={seq!r} task_id={task_id!r} at={at_ms!r}",
                        }
                    )
                    continue
                if at_int < start_ms or at_int > now_ms:
                    continue
                in_window += 1
                if kind == "transcript":
                    transcripts_in_window += 1
                if not task_id:
                    gaps.append(
                        {
                            "code": "invalid_work_record_row",
                            "dimension": "facet.work_records",
                            "detail": f"seq={seq_int} kind={kind} has empty task_id",
                        }
                    )
                    continue
                record = _parse_json(row.get("json"))
                if not isinstance(record, dict):
                    record = {} if record is None else {"value": record}
                record = _strip_nul(record)
                bucket = (
                    datetime.fromtimestamp(at_int / 1000.0, tz=timezone.utc)
                    .astimezone(SH_TZ)
                    .date()
                    .isoformat()
                )
                fact_id = f"work:record:{seq_int}"
                occurred = datetime.fromtimestamp(at_int / 1000.0, tz=timezone.utc)
                produced.append(
                    {
                        "fact_id": fact_id,
                        "tenant_id": tenant_id,
                        "event_id": fact_id,
                        "schema_name": WORK_RECORD_SCHEMA,
                        "schema_version": 1,
                        "occurred_at": occurred,
                        "recorded_at": now_dt,
                        "owner": dict(OWNER),
                        "source": {
                            "system": "facet_work",
                            "table_or_endpoint": "fleet.work_records",
                            "collector_id": COLLECTOR_ID,
                            "collector_version": COLLECTOR_VERSION,
                            "record_key": str(seq_int),
                        },
                        "subject": {"kind": "work_task", "key": task_id},
                        "dimensions": {
                            "bucket": bucket,
                            "kind": kind,
                        },
                        "payload": {
                            "record_seq": seq_int,
                            "kind": kind,
                            "task_id": task_id,
                            "at_ms": at_int,
                            "bucket": bucket,
                            "record": record,
                        },
                        "evidence_refs": [f"facet_work:fleet.work_records:{seq_int}"],
                    }
                )
            source_counts["work_records_in_window"] = in_window
            source_counts["work_transcripts_in_window"] = transcripts_in_window

        task_rows: list[dict[str, Any]] = []
        if not _table_exists(src, "work_tasks"):
            gaps.append(
                {
                    "code": "source_table_missing",
                    "dimension": "facet.work_tasks",
                    "detail": "fleet.work_tasks is not present in work source database",
                }
            )
        else:
            with src.cursor() as cur:
                cur.execute(
                    """
                    SELECT id, space, state, updated_at, json
                    FROM fleet.work_tasks
                    ORDER BY updated_at, id
                    """
                )
                task_rows = cur.fetchall()
            source_counts["work_tasks_total"] = len(task_rows)
            produced_dims.append("facet.work_tasks")
            tasks_in_window = 0
            for row in task_rows:
                task_id = str(row.get("id") or "")
                updated_ms = row.get("updated_at")
                try:
                    updated_int = int(updated_ms)
                except (TypeError, ValueError):
                    gaps.append(
                        {
                            "code": "invalid_work_task_row",
                            "dimension": "facet.work_tasks",
                            "detail": f"id={task_id!r} updated_at={updated_ms!r}",
                        }
                    )
                    continue
                if updated_int < start_ms or updated_int > now_ms:
                    continue
                tasks_in_window += 1
                if not task_id:
                    gaps.append(
                        {
                            "code": "invalid_work_task_row",
                            "dimension": "facet.work_tasks",
                            "detail": f"updated_at={updated_int} has empty id",
                        }
                    )
                    continue
                task = _parse_json(row.get("json"))
                if not isinstance(task, dict):
                    task = {} if task is None else {"value": task}
                task = _strip_nul(task)
                bucket = (
                    datetime.fromtimestamp(updated_int / 1000.0, tz=timezone.utc)
                    .astimezone(SH_TZ)
                    .date()
                    .isoformat()
                )
                fact_id = f"work:task:{task_id}:{updated_int}"
                occurred = datetime.fromtimestamp(updated_int / 1000.0, tz=timezone.utc)
                produced.append(
                    {
                        "fact_id": fact_id,
                        "tenant_id": tenant_id,
                        "event_id": fact_id,
                        "schema_name": WORK_TASK_SCHEMA,
                        "schema_version": 1,
                        "occurred_at": occurred,
                        "recorded_at": now_dt,
                        "owner": dict(OWNER),
                        "source": {
                            "system": "facet_work",
                            "table_or_endpoint": "fleet.work_tasks",
                            "collector_id": COLLECTOR_ID,
                            "collector_version": COLLECTOR_VERSION,
                            "record_key": f"{task_id}:{updated_int}",
                        },
                        "subject": {"kind": "work_task", "key": task_id},
                        "dimensions": {
                            "bucket": bucket,
                        },
                        "payload": {
                            "task_id": task_id,
                            "space": row.get("space"),
                            "state": row.get("state"),
                            "updated_at_ms": updated_int,
                            "bucket": bucket,
                            "task": task,
                        },
                        "evidence_refs": [f"facet_work:fleet.work_tasks:{task_id}:{updated_int}"],
                    }
                )
            source_counts["work_tasks_in_window"] = tasks_in_window

    for chunk in _chunks(produced):
        store.insert_facts(obs_conn, chunk)
    facts_total_after = store.count_facts(obs_conn, tenant_id)

    health = {
        "run_id": str(uuid.uuid4()),
        "collector_id": COLLECTOR_ID,
        "tenant_id": tenant_id,
        "started_at": started_iso,
        "finished_at": iso_utc(datetime.now(timezone.utc)),
        "status": "degraded" if gaps else "ok",
        "facts_written": len(produced),
        "declared_dimensions": list(DECLARED_DIMENSIONS),
        "produced_dimensions": produced_dims,
        "gaps": gaps,
        "source_reconciliation": {
            "from_ms": start_ms,
            "to_ms": now_ms,
            "source_counts": source_counts,
            "facts_total_after": facts_total_after,
        },
        "collector_version": COLLECTOR_VERSION,
    }
    store.write_health(obs_conn, health)

    return {
        "tenant_id": tenant_id,
        "collector_id": COLLECTOR_ID,
        "facts": {
            "produced": len(produced),
            "source_counts": source_counts,
            "facts_total_after": facts_total_after,
        },
        "health": {"status": health["status"], "gaps": gaps},
    }


__all__ = [
    "COLLECTOR_ID",
    "DECLARED_DIMENSIONS",
    "WORK_RECORD_SCHEMA",
    "collect_work",
]