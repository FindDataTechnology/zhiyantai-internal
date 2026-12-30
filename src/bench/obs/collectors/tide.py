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

import glob
import json
import os
import time
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable

from .. import store
from ..contracts import iso_utc
from ..evaluators.tide import (
    BATCH_FIELDS,
    DAY_MS,
    SH_TZ,
    compute_tide_batch_snapshots,
    compute_tide_snapshots,
    day_range,
    day_start_ms,
)

COLLECTOR_ID = "tide"
COLLECTOR_VERSION = "0.2.0"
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


def _table_exists(conn, table: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) AS reg", (f"public.{table}",))
        return cur.fetchone()["reg"] is not None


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
    store.set_tenant(obs_conn, tenant_id)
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
    until_ms = now_ms + 1
    with source_conn.cursor() as cur:
        cur.execute(
            """
            SELECT session_id, task_id, opened_at
            FROM session_budget
            WHERE opened_at > %s AND opened_at < %s
            ORDER BY opened_at, session_id
            """,
            (last_opened, until_ms),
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
            SELECT session_id, task_id, opened_at, closed_at, close_reason
            FROM session_budget
            WHERE closed_at IS NOT NULL
              AND ((closed_at > %s AND closed_at < %s) OR closed_at < opened_at)
            ORDER BY closed_at, session_id
            """,
            (last_closed, until_ms),
        )
        closed_rows = cur.fetchall()
    # Corrupt source rows with closed_at < opened_at are fetched every run so
    # a late-inserted bad row can never look like an open session; skip ones
    # whose invalid-bounds close fact was already recorded.
    invalid_ids = {
        f"tide.session_closed:{row['session_id']}:{int(row['closed_at'])}"
        for row in closed_rows
        if int(row["closed_at"]) < int(row["opened_at"])
    }
    if invalid_ids:
        with obs_conn.cursor() as cur:
            cur.execute(
                "SELECT fact_id FROM obs_fact_events WHERE tenant_id = %s AND fact_id = ANY(%s)",
                (tenant_id, sorted(invalid_ids)),
            )
            existing_invalid_ids = {row["fact_id"] for row in cur.fetchall()}
        closed_rows = [
            row
            for row in closed_rows
            if f"tide.session_closed:{row['session_id']}:{int(row['closed_at'])}" not in existing_invalid_ids
        ]
    max_closed = last_closed
    invalid_bounds_closed = 0
    for row in closed_rows:
        closed_ms = int(row["closed_at"])
        opened_ms = int(row["opened_at"])
        if closed_ms < opened_ms:
            invalid_bounds_closed += 1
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
    source_counts["sessions_closed_invalid_bounds"] = invalid_bounds_closed
    if max_closed > last_closed:
        store.set_checkpoint(
            obs_conn,
            tenant_id,
            COLLECTOR_ID,
            "session_budget.closed",
            checkpoint_value={"last_closed_ms": max_closed},
            high_watermark=str(max_closed),
        )

    # 3b) Task claim facts: needed for beat decomposition / noop claims. The
    # table is small, so scan all closed claims every run; fact_id carries the
    # closed timestamp so a changed close creates a new fact instead of losing it.
    if _table_exists(source_conn, "task_claims"):
        with source_conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, task_id, started_at, closed_at
                FROM task_claims
                WHERE closed_at IS NOT NULL
                ORDER BY id
                """
            )
            claim_rows = cur.fetchall()
        for row in claim_rows:
            clamp_id = int(row["id"])
            started_ms = int(row["started_at"])
            closed_ms = int(row["closed_at"])
            task_id = str(row["task_id"] or "")
            produced.append(
                _base_fact(
                    tenant_id=tenant_id,
                    schema_name="tide.task_claim",
                    fact_id=f"tide.task_claim:{clamp_id}:{started_ms}:{closed_ms}",
                    event_id=f"task_claims:{clamp_id}:{closed_ms}",
                    occurred_ms=closed_ms,
                    payload={
                        "claim_id": clamp_id,
                        "task_id": task_id,
                        "started_at_ms": started_ms,
                        "closed_at_ms": closed_ms,
                    },
                    subject_kind="task",
                    subject_key=f"task:{task_id}",
                    source_table="public.task_claims",
                    record_key=str(clamp_id),
                )
            )
            counts["task_claim"] += 1
        source_counts["task_claims"] = len(claim_rows)
    else:
        source_counts["task_claims_missing_table"] = 1

    # 3c) Task ledger creation facts (cycle start).
    if _table_exists(source_conn, "task_ledger"):
        with source_conn.cursor() as cur:
            cur.execute(
                "SELECT task_id, created_at FROM task_ledger WHERE created_at IS NOT NULL ORDER BY task_id"
            )
            ledger_rows = cur.fetchall()
        for row in ledger_rows:
            task_id = str(row["task_id"] or "")
            created_ms = int(row["created_at"])
            produced.append(
                _base_fact(
                    tenant_id=tenant_id,
                    schema_name="tide.task_created",
                    fact_id=f"tide.task_created:{task_id}",
                    event_id=f"task_ledger:{task_id}:created",
                    occurred_ms=created_ms,
                    payload={"task_id": task_id, "created_at_ms": created_ms},
                    subject_kind="task",
                    subject_key=f"task:{task_id}",
                    source_table="public.task_ledger",
                    record_key=task_id,
                )
            )
            counts["task_created"] += 1
        source_counts["task_ledger"] = len(ledger_rows)
    else:
        source_counts["task_ledger_missing_table"] = 1

    # 3d) Session budget refusals (incremental by id, bounded by range).
    if _table_exists(source_conn, "session_budget_refusals"):
        cp_ref = store.get_checkpoint(obs_conn, tenant_id, COLLECTOR_ID, "session_budget_refusals")
        last_ref_id = int((cp_ref or {}).get("checkpoint_value", {}).get("last_id", 0))
        with source_conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, at, reason
                FROM session_budget_refusals
                WHERE id > %s AND at >= %s AND at < %s
                ORDER BY id
                """,
                (last_ref_id, start_ms, end_ms),
            )
            refusal_rows = cur.fetchall()
        max_ref_id = last_ref_id
        for row in refusal_rows:
            ref_id = int(row["id"])
            at_ms = int(row["at"])
            produced.append(
                _base_fact(
                    tenant_id=tenant_id,
                    schema_name="tide.session_refusal",
                    fact_id=f"tide.session_refusal:{ref_id}",
                    event_id=f"session_budget_refusals:{ref_id}",
                    occurred_ms=at_ms,
                    payload={"refusal_id": ref_id, "at_ms": at_ms, "reason": str(row["reason"] or "unknown")},
                    subject_kind="session_refusal",
                    subject_key=f"session_refusal:{ref_id}",
                    source_table="public.session_budget_refusals",
                    record_key=str(ref_id),
                )
            )
            counts["session_refusal"] += 1
            max_ref_id = max(max_ref_id, ref_id)
        source_counts["session_refusals"] = len(refusal_rows)
        if max_ref_id > last_ref_id:
            store.set_checkpoint(
                obs_conn,
                tenant_id,
                COLLECTOR_ID,
                "session_budget_refusals",
                checkpoint_value={"last_id": max_ref_id},
                high_watermark=str(max_ref_id),
            )
    else:
        source_counts["session_budget_refusals_missing_table"] = 1

    # 3e) Tide eval v2 rolling-7d batch metrics: reuse the existing authoritative
    # eval layer as external snapshots (no formula duplication).
    if _table_exists(source_conn, "tide_eval_v2_snapshots"):
        with source_conn.cursor() as cur:
            cur.execute(
                """
                SELECT bucket, taken_at, payload
                FROM tide_eval_v2_snapshots
                WHERE bucket >= %s AND bucket <= %s
                  AND payload::jsonb ? 'batch_metrics'
                ORDER BY bucket, taken_at
                """,
                (dates[0].isoformat(), now_sh.date().isoformat()),
            )
            eval_snap_rows = cur.fetchall()
        import json

        for row in eval_snap_rows:
            bucket = str(row["bucket"])
            taken_ms = int(row["taken_at"])
            raw_payload = row["payload"]
            payload_obj = json.loads(raw_payload) if isinstance(raw_payload, str) else (raw_payload or {})
            batch = payload_obj.get("batch_metrics") or {}
            if not isinstance(batch, dict):
                continue
            window_days = int(batch.get("window_days") or 7)
            for field in BATCH_FIELDS:
                if field not in batch:
                    continue
                metric_id = f"tide.batch.{field}"
                produced.append(
                    _base_fact(
                        tenant_id=tenant_id,
                        schema_name="tide.batch_snapshot",
                        fact_id=f"tide.batch_snapshot:{bucket}:{taken_ms}:{field}",
                        event_id=f"tide_eval_v2_snapshots:{bucket}:batch:{taken_ms}:{field}",
                        occurred_ms=taken_ms,
                        payload={
                            "metric_id": metric_id,
                            "bucket": bucket,
                            "taken_at_ms": taken_ms,
                            "window_days": window_days,
                            "window_start_ms": taken_ms - window_days * DAY_MS,
                            "window_end_ms": taken_ms,
                            "value": batch.get(field),
                        },
                        subject_kind="tide_eval_v2_snapshot",
                        subject_key=f"tide_eval_v2:{bucket}",
                        source_table="public.tide_eval_v2_snapshots",
                        record_key=f"{bucket}:{field}",
                    )
                )
                counts["batch_snapshot"] += 1
        source_counts["tide_eval_v2_snapshots"] = len(eval_snap_rows)
    else:
        source_counts["tide_eval_v2_snapshots_missing_table"] = 1

    # 3.5) Tide sprint packets: link observed facet.chat sessions to their sprint
    # packet identity, and emit terminal packet gate outcomes when the packet
    # reached a definitive passed/failed status.  Sprint audits live in
    # ~/.facet/sprint/*.json (or FACET_SPRINT_DIR); only session_id + terminal
    # gate outcome are copied, never prompt/transcript content.
    sprint_dir = (os.environ.get("FACET_SPRINT_DIR") or "").strip()
    sprint_files = sorted(glob.glob(os.path.join(sprint_dir, "sprint-*.json"))) if sprint_dir else []
    sprint_packets_seen = 0
    sprint_terminal = 0
    sprint_status_map = {
        "integrated": "pass",
        "failed": "fail",
        "verify_failed": "fail",
        "blocked": "fail",
    }
    for sprint_file in sprint_files:
        try:
            with open(sprint_file, "r", encoding="utf-8") as fh:
                sprint_obj = json.load(fh)
        except Exception:
            continue
        sprint_id = str(sprint_obj.get("sprintId") or "").strip()
        if not sprint_id:
            continue
        sprint_updated = sprint_obj.get("updatedAt") or sprint_obj.get("createdAt")
        for packet in sprint_obj.get("packets") or []:
            if not isinstance(packet, dict):
                continue
            sprint_packets_seen += 1
            packet_id = str(packet.get("id") or "").strip()
            if not packet_id:
                continue
            task_id = f"sprint:{sprint_id}:{packet_id}"
            session_id = str(packet.get("sessionId") or "").strip()
            started_ms = packet.get("startedAt") or packet.get("createdAt") or sprint_obj.get("createdAt")
            if session_id and started_ms:
                try:
                    started_int = int(started_ms)
                except Exception:
                    started_int = None
                if started_int:
                    produced.append(
                        _base_fact(
                            tenant_id=tenant_id,
                            schema_name="tide.session_opened",
                            fact_id=f"tide.sprint_session_opened:{sprint_id}:{packet_id}:{session_id}",
                            event_id=f"facet.sprint_session:{sprint_id}:{packet_id}:{session_id}",
                            occurred_ms=started_int,
                            payload={
                                "session_id": session_id,
                                "task_id": task_id,
                                "opened_at_ms": started_int,
                                "sprint_id": sprint_id,
                                "packet_id": packet_id,
                                "source": "facet.sprint",
                            },
                            subject_kind="session",
                            subject_key=f"session:{session_id}",
                            source_table="facet.sprint_file",
                            record_key=f"{sprint_id}:{packet_id}",
                        )
                    )
                    counts["sprint_session_opened"] += 1
            status = str(packet.get("status") or "").strip()
            verdict = sprint_status_map.get(status)
            if not verdict:
                continue
            settled_ms = packet.get("finishedAt") or sprint_updated
            try:
                settled_int = int(settled_ms) if settled_ms else None
            except Exception:
                settled_int = None
            if not settled_int:
                continue
            produced.append(
                _base_fact(
                    tenant_id=tenant_id,
                    schema_name="tide.task_event",
                    fact_id=f"tide.sprint_task_gate:{sprint_id}:{packet_id}:{status}",
                    event_id=f"facet.sprint_gate:{sprint_id}:{packet_id}:{status}",
                    occurred_ms=settled_int,
                    payload={
                        "event_type": "task.gate_settled",
                        "task_id": task_id,
                        "at_ms": settled_int,
                        "verdict": verdict,
                        "ci_bad": False,
                        "sprint_id": sprint_id,
                        "packet_id": packet_id,
                        "packet_status": status,
                        "source": "facet.sprint",
                    },
                    subject_kind="task",
                    subject_key=f"task:{task_id}",
                    source_table="facet.sprint_file",
                    record_key=f"{sprint_id}:{packet_id}:{status}",
                )
            )
            counts["sprint_gate_settled"] += 1
            sprint_terminal += 1
            scope = packet.get("scope")
            if isinstance(scope, dict):
                scope = scope.get("files") or scope.get("paths") or list(scope.keys())
            if not isinstance(scope, list):
                scope = []
            acceptance = packet.get("acceptance")
            acceptance_ids = []
            if isinstance(acceptance, list):
                for acc in acceptance:
                    if isinstance(acc, dict):
                        aid = acc.get("id") or acc.get("name")
                        if aid:
                            acceptance_ids.append(str(aid))
            produced.append(
                _base_fact(
                    tenant_id=tenant_id,
                    schema_name="tide.sprint_packet",
                    fact_id=f"tide.sprint_packet:{sprint_id}:{packet_id}:{status}",
                    event_id=f"facet.sprint_packet:{sprint_id}:{packet_id}:{status}",
                    occurred_ms=settled_int,
                    payload={
                        "sprint_id": sprint_id,
                        "packet_id": packet_id,
                        "task_id": task_id,
                        "status": status,
                        "outcome_status": "passed" if verdict == "pass" else "failed",
                        "bucket": datetime.fromtimestamp(settled_int / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d"),
                        "title": str(packet.get("title") or ""),
                        "objective": str(packet.get("objective") or ""),
                        "scope": [str(x) for x in scope][:40],
                        "acceptance_ids": acceptance_ids[:40],
                        "change_id": packet.get("changeId"),
                        "story_id": packet.get("storyId"),
                        "group": packet.get("group"),
                        "candidate_id": packet.get("candidateId"),
                        "blueprint": packet.get("blueprint"),
                        "packet_source": packet.get("source"),
                        "sprint_mode": sprint_obj.get("mode"),
                        "source": "facet.sprint",
                    },
                    subject_kind="task",
                    subject_key=f"task:{task_id}",
                    source_table="facet.sprint_file",
                    record_key=f"{sprint_id}:{packet_id}:{status}",
                )
            )
            counts["sprint_packet"] += 1
    source_counts["sprint_packets"] = sprint_packets_seen
    source_counts["sprint_packets_terminal"] = sprint_terminal

    # 4) Persist facts (idempotent; ON CONFLICT DO NOTHING in store)
    for chunk in _chunks(produced):
        store.insert_facts(obs_conn, chunk)
    facts_total_after = store.count_facts(obs_conn, tenant_id)

    # 5) Evaluate daily + batch snapshots from obs facts
    snapshots = compute_tide_snapshots(
        obs_conn,
        tenant_id=tenant_id,
        catalog_release=catalog,
        start_date=start_day,
        end_date=end_day,
        metric_ids=metric_ids,
        now_ms=now_ms,
    ) + compute_tide_batch_snapshots(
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
    declared_dims = [
        "task_events",
        "session_budget",
        "task_claims",
        "task_ledger",
        "session_budget_refusals",
        "tide_eval_v2_batch",
    ]
    produced_checks = {
        "task_events": "task_events" in source_counts,
        "session_budget": (
            "sessions_opened" in source_counts or "sessions_closed" in source_counts
        ),
        "task_claims": "task_claims" in source_counts,
        "task_ledger": "task_ledger" in source_counts,
        "session_budget_refusals": "session_refusals" in source_counts,
        "tide_eval_v2_batch": "tide_eval_v2_snapshots" in source_counts,
    }
    produced_dims = [dim for dim in declared_dims if produced_checks.get(dim)]
    gaps = []
    if facts_total_after == 0 and source_counts["task_events"] == 0 and source_counts["sessions_opened"] == 0:
        gaps.append({"code": "empty_source", "dimension": "task_events,session_budget", "detail": "no source rows collected for this tenant"})
    missing_tables = {
        "task_claims": "task_claims_missing_table",
        "task_ledger": "task_ledger_missing_table",
        "session_budget_refusals": "session_budget_refusals_missing_table",
        "tide_eval_v2_batch": "tide_eval_v2_snapshots_missing_table",
    }
    for dim, flag in missing_tables.items():
        if flag in source_counts:
            gaps.append(
                {
                    "code": "source_table_missing",
                    "dimension": dim,
                    "detail": f"source table for {dim} is not present in tide source database",
                }
            )
    health = {
        "run_id": str(uuid.uuid4()),
        "collector_id": COLLECTOR_ID,
        "tenant_id": tenant_id,
        "started_at": started_at,
        "finished_at": iso_utc(datetime.now(timezone.utc)),
        "status": "degraded" if gaps else "ok",
        "facts_written": len(produced),
        "declared_dimensions": declared_dims,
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
    store.set_tenant(obs_conn, tenant_id)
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
    ) + compute_tide_batch_snapshots(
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