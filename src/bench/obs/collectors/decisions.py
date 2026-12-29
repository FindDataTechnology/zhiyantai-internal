"""Collect first-party decision/outcome events from existing local authoritative logs.

This collector does not invent decisions: every event maps one real row from an
existing product table (Tide wave reviews / change dispositions, FACET Collab
attention / work-artifact / memory reviews, FACET goal rounds / goal-loop
decisions) into a ``decision.event`` fact stored in bench_obs's tenant-isolated
fact ledger.
"""

from __future__ import annotations

import json
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable
from zoneinfo import ZoneInfo

import psycopg
from psycopg.rows import dict_row

from .. import store
from ..contracts import iso_utc

COLLECTOR_ID = "decisions"
COLLECTOR_VERSION = "0.2.0"
DECISION_SCHEMA = "decision.event"
SH_TZ = ZoneInfo("Asia/Shanghai")
OWNER = {
    "domain_id": "platform",
    "workspace_id": "bench-obs",
    "owner": "observation",
}

DECLARED_DIMENSIONS = [
    "tide.wave_reviews",
    "tide.change_outcomes",
    "facet.collab_attention_decisions",
    "facet.work_artifact_reviews",
    "facet.memory_reviews",
    "facet.goal_round_outcomes",
    "facet.goal_loop_decisions",
]

# Local FACET source uses the "default" tenant for real UI/API work; other
# tenant_id values in harness_memory_reviews are synthetic harness-test rows
# (and some carry future timestamps), so the collector only imports the local
# tenant and the [start_ms, now_ms] window.
FACET_LOCAL_TENANT = "default"


def _table_exists(conn, table: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) AS reg", (f"public.{table}",))
        row = cur.fetchone()
        return bool(row and row["reg"] is not None)


def _chunks(items: list[dict[str, Any]], size: int = 2000) -> Iterable[list[dict[str, Any]]]:
    for i in range(0, len(items), size):
        yield items[i : i + size]


def _base_fact(
    *,
    tenant_id: str,
    decision_id: str,
    schema_source: str,
    source_system: str,
    source_table: str,
    decided_at_ms: int,
    domain: str,
    decision_type: str,
    subject_type: str,
    subject_id: str,
    decision: str,
    outcome: str,
    actor: str,
    reason: str,
    context: dict[str, Any],
    now_dt: datetime,
) -> dict[str, Any]:
    decided_dt = datetime.fromtimestamp(decided_at_ms / 1000.0, tz=timezone.utc)
    bucket = decided_dt.astimezone(SH_TZ).date().isoformat()
    payload = {
        "decision_id": decision_id,
        "domain": domain,
        "decision_type": decision_type,
        "subject_type": subject_type,
        "subject_id": subject_id,
        "decided_at_ms": int(decided_at_ms),
        "bucket": bucket,
        "decision": str(decision or "unknown"),
        "outcome": str(outcome or "unknown"),
        "actor": str(actor or ""),
        "reason": str(reason or ""),
        "context": context,
    }
    return {
        "fact_id": f"decision:{decision_id}",
        "tenant_id": tenant_id,
        "event_id": f"decision:{decision_id}",
        "schema_name": DECISION_SCHEMA,
        "schema_version": 1,
        "occurred_at": decided_dt,
        "recorded_at": now_dt,
        "owner": dict(OWNER),
        "source": {
            "system": source_system,
            "table_or_endpoint": source_table,
            "collector_id": COLLECTOR_ID,
            "collector_version": COLLECTOR_VERSION,
            "record_key": decision_id,
            "schema_source": schema_source,
        },
        "subject": {"kind": subject_type, "key": subject_id},
        "dimensions": {
            "bucket": bucket,
            "domain": domain,
            "decision_type": decision_type,
        },
        "payload": payload,
        "evidence_refs": [f"{source_system}:{source_table}:{schema_source}"],
    }


def _iso_ms(value: Any) -> int | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def _json_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def collect_decisions(
    obs_conn: psycopg.Connection,
    *,
    tide_dsn: str,
    facet_dsn: str,
    tenant_id: str = "finddata",
    days: int = 90,
    now_ms: int | None = None,
    memory_review_tenant: str = FACET_LOCAL_TENANT,
) -> dict[str, Any]:
    """Ingest real decision/outcome rows from Tide and FACET into obs facts."""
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

    with psycopg.connect(tide_dsn, row_factory=dict_row) as tide_conn:
        if _table_exists(tide_conn, "wave_reviews"):
            with tide_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT id, wave_id, cluster_id, change_id, reviewer, verdict,
                           reasons, round, at, task_id
                    FROM wave_reviews
                    WHERE at >= %s AND at <= %s
                    ORDER BY at, id
                    """,
                    (start_ms, now_ms),
                )
                rows = cur.fetchall()
            for row in rows:
                at_ms = int(row["at"])
                decision_id = f"tide.wave_review:{int(row['id'])}"
                produced.append(
                    _base_fact(
                        tenant_id=tenant_id,
                        decision_id=decision_id,
                        schema_source=str(int(row["id"])),
                        source_system="tide",
                        source_table="tide.wave_reviews",
                        decided_at_ms=at_ms,
                        domain="tide",
                        decision_type="wave_review",
                        subject_type="change",
                        subject_id=str(row["change_id"] or ""),
                        decision=str(row["verdict"] or "unknown"),
                        outcome=str(row["verdict"] or "unknown"),
                        actor=str(row["reviewer"] or ""),
                        reason=_json_text(row["reasons"]),
                        context={
                            "wave_id": row["wave_id"],
                            "cluster_id": row["cluster_id"],
                            "round": int(row["round"] or 0),
                            "task_id": row["task_id"],
                            "reasons": row["reasons"],
                        },
                        now_dt=now_dt,
                    )
                )
            source_counts["tide.wave_reviews"] = len(rows)
            produced_dims.append("tide.wave_reviews")
        else:
            gaps.append(
                {
                    "code": "source_table_missing",
                    "dimension": "tide.wave_reviews",
                    "detail": "public.wave_reviews is not present in tide source database",
                }
            )

        if _table_exists(tide_conn, "changes"):
            with tide_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT change_id, phase, blueprint_id, intent, landed_sha,
                           disposition, disposition_reason, superseded_by,
                           updated_at, disposition_at
                    FROM changes
                    WHERE phase IN ('archived', 'cancelled', 'landed')
                      AND COALESCE(disposition_at, updated_at) >= %s
                      AND COALESCE(disposition_at, updated_at) <= %s
                    ORDER BY COALESCE(disposition_at, updated_at), change_id
                    """,
                    (start_ms, now_ms),
                )
                rows = cur.fetchall()
            for row in rows:
                decided_ms = int(row["disposition_at"] or row["updated_at"])
                phase = str(row["phase"] or "unknown")
                disposition = str(row["disposition"] or phase)
                outcome = "landed" if row.get("landed_sha") else phase
                decision_id = f"tide.change_disposition:{row['change_id']}"
                produced.append(
                    _base_fact(
                        tenant_id=tenant_id,
                        decision_id=decision_id,
                        schema_source=str(row["change_id"]),
                        source_system="tide",
                        source_table="tide.changes",
                        decided_at_ms=decided_ms,
                        domain="tide",
                        decision_type="change_disposition",
                        subject_type="change",
                        subject_id=str(row["change_id"] or ""),
                        decision=disposition,
                        outcome=outcome,
                        actor="",
                        reason=str(row["disposition_reason"] or ""),
                        context={
                            "phase": phase,
                            "blueprint_id": row["blueprint_id"],
                            "landed_sha": row["landed_sha"],
                            "superseded_by": row["superseded_by"],
                            "intent": row["intent"],
                        },
                        now_dt=now_dt,
                    )
                )
            source_counts["tide.change_outcomes"] = len(rows)
            produced_dims.append("tide.change_outcomes")
        else:
            gaps.append(
                {
                    "code": "source_table_missing",
                    "dimension": "tide.change_outcomes",
                    "detail": "public.changes is not present in tide source database",
                }
            )

    with psycopg.connect(facet_dsn, row_factory=dict_row) as facet_conn:
        if _table_exists(facet_conn, "collab_attention_items"):
            with facet_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT item_id, kind, title, summary, status, priority,
                           profile_id, decision_action, decision_actor, decision_at,
                           decision_reason, created_at, updated_at
                    FROM collab_attention_items
                    WHERE decision_at IS NOT NULL
                      AND decision_at >= %s AND decision_at <= %s
                    ORDER BY decision_at, item_id
                    """,
                    (start_ms, now_ms),
                )
                rows = cur.fetchall()
            for row in rows:
                at_ms = int(row["decision_at"])
                status = str(row["status"] or "unknown")
                action = str(row["decision_action"] or status)
                decision_id = f"facet.collab_attention:{row['item_id']}"
                produced.append(
                    _base_fact(
                        tenant_id=tenant_id,
                        decision_id=decision_id,
                        schema_source=str(row["item_id"]),
                        source_system="facet",
                        source_table="facet.collab_attention_items",
                        decided_at_ms=at_ms,
                        domain="collab",
                        decision_type="attention_decision",
                        subject_type="attention_item",
                        subject_id=str(row["item_id"] or ""),
                        decision=action,
                        outcome=status,
                        actor=str(row["decision_actor"] or ""),
                        reason=str(row["decision_reason"] or ""),
                        context={
                            "kind": row["kind"],
                            "title": row["title"],
                            "summary": row["summary"],
                            "priority": row["priority"],
                            "profile_id": row["profile_id"],
                        },
                        now_dt=now_dt,
                    )
                )
            source_counts["facet.collab_attention_decisions"] = len(rows)
            produced_dims.append("facet.collab_attention_decisions")
        else:
            gaps.append(
                {
                    "code": "source_table_missing",
                    "dimension": "facet.collab_attention_decisions",
                    "detail": "public.collab_attention_items is not present in facet source database",
                }
            )

        if _table_exists(facet_conn, "goal_rounds"):
            with facet_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT round_id, goal_id, round_number, candidate_id, status,
                           pause_reason, created_at, updated_at, finished_at
                    FROM goal_rounds
                    WHERE finished_at IS NOT NULL
                      AND finished_at >= %s AND finished_at <= %s
                    ORDER BY finished_at, round_id
                    """,
                    (start_ms, now_ms),
                )
                rows = cur.fetchall()
            for row in rows:
                at_ms = int(row["finished_at"])
                status = str(row["status"] or "unknown")
                decision_id = f"facet.goal_round:{row['round_id']}"
                produced.append(
                    _base_fact(
                        tenant_id=tenant_id,
                        decision_id=decision_id,
                        schema_source=str(row["round_id"]),
                        source_system="facet",
                        source_table="facet.goal_rounds",
                        decided_at_ms=at_ms,
                        domain="platform",
                        decision_type="goal_round_outcome",
                        subject_type="goal_round",
                        subject_id=str(row["round_id"] or ""),
                        decision=status,
                        outcome=status,
                        actor="",
                        reason=str(row["pause_reason"] or ""),
                        context={
                            "goal_id": row["goal_id"],
                            "round_number": int(row["round_number"] or 0),
                            "candidate_id": row["candidate_id"],
                        },
                        now_dt=now_dt,
                    )
                )
            source_counts["facet.goal_round_outcomes"] = len(rows)
            produced_dims.append("facet.goal_round_outcomes")
        else:
            gaps.append(
                {
                    "code": "source_table_missing",
                    "dimension": "facet.goal_round_outcomes",
                    "detail": "public.goal_rounds is not present in facet source database",
                }
            )

        if _table_exists(facet_conn, "work_artifact_reviews"):
            with facet_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT review_id, tenant_id, artifact_id, revision, version,
                           decision, actor, note, created_at
                    FROM work_artifact_reviews
                    WHERE created_at >= %s AND created_at <= %s
                    ORDER BY created_at, review_id
                    """,
                    (start_ms, now_ms),
                )
                rows = cur.fetchall()
            for row in rows:
                at_ms = int(row["created_at"])
                decision_value = str(row["decision"] or "unknown")
                decision_id = f"facet.work_artifact_review:{row['review_id']}"
                produced.append(
                    _base_fact(
                        tenant_id=tenant_id,
                        decision_id=decision_id,
                        schema_source=str(row["review_id"]),
                        source_system="facet",
                        source_table="facet.work_artifact_reviews",
                        decided_at_ms=at_ms,
                        domain="collab",
                        decision_type="artifact_review",
                        subject_type="work_artifact",
                        subject_id=str(row["artifact_id"] or ""),
                        decision=decision_value,
                        outcome=decision_value,
                        actor=str(row["actor"] or ""),
                        reason=str(row["note"] or ""),
                        context={
                            "tenant_id": row["tenant_id"],
                            "artifact_id": row["artifact_id"],
                            "revision": row["revision"],
                            "version": row["version"],
                        },
                        now_dt=now_dt,
                    )
                )
            source_counts["facet.work_artifact_reviews"] = len(rows)
            produced_dims.append("facet.work_artifact_reviews")
        else:
            gaps.append(
                {
                    "code": "source_table_missing",
                    "dimension": "facet.work_artifact_reviews",
                    "detail": "public.work_artifact_reviews is not present in facet source database",
                }
            )

        if _table_exists(facet_conn, "harness_memory_reviews"):
            with facet_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT review_id, tenant_id, project_id, entry_id, decision,
                           from_status, to_status, pinned_before, pinned_after,
                           actor, note, created_at, batch_id
                    FROM harness_memory_reviews
                    WHERE tenant_id = %s
                      AND created_at >= %s AND created_at <= %s
                    ORDER BY created_at, review_id
                    """,
                    (memory_review_tenant, start_ms, now_ms),
                )
                rows = cur.fetchall()
            for row in rows:
                at_ms = int(row["created_at"])
                decision_value = str(row["decision"] or "unknown")
                decision_id = f"facet.memory_review:{row['review_id']}"
                produced.append(
                    _base_fact(
                        tenant_id=tenant_id,
                        decision_id=decision_id,
                        schema_source=str(row["review_id"]),
                        source_system="facet",
                        source_table="facet.harness_memory_reviews",
                        decided_at_ms=at_ms,
                        domain="collab",
                        decision_type="memory_review",
                        subject_type="memory_entry",
                        subject_id=str(row["entry_id"] or ""),
                        decision=decision_value,
                        outcome=decision_value,
                        actor=str(row["actor"] or ""),
                        reason=str(row["note"] or ""),
                        context={
                            "tenant_id": row["tenant_id"],
                            "project_id": row["project_id"],
                            "from_status": row["from_status"],
                            "to_status": row["to_status"],
                            "pinned_before": row["pinned_before"],
                            "pinned_after": row["pinned_after"],
                            "batch_id": row["batch_id"],
                        },
                        now_dt=now_dt,
                    )
                )
            source_counts["facet.memory_reviews"] = len(rows)
            produced_dims.append("facet.memory_reviews")
        else:
            gaps.append(
                {
                    "code": "source_table_missing",
                    "dimension": "facet.memory_reviews",
                    "detail": "public.harness_memory_reviews is not present in facet source database",
                }
            )

        if _table_exists(facet_conn, "goal_loops"):
            with facet_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT goal_id, space, status, decision, completed_at, updated_at
                    FROM goal_loops
                    WHERE decision IS NOT NULL
                    ORDER BY updated_at, goal_id
                    """
                )
                rows = cur.fetchall()
            emitted = 0
            for row in rows:
                raw_decision = row["decision"]
                if isinstance(raw_decision, str):
                    try:
                        decision_obj = json.loads(raw_decision)
                    except ValueError:
                        decision_obj = {}
                elif isinstance(raw_decision, dict):
                    decision_obj = raw_decision
                else:
                    decision_obj = {}
                at_ms = _iso_ms(decision_obj.get("at"))
                if at_ms is None:
                    fallback = row["completed_at"] or row["updated_at"]
                    at_ms = int(fallback) if fallback is not None else None
                if at_ms is None or at_ms < start_ms or at_ms > now_ms:
                    continue
                goal_id = str(row["goal_id"] or "")
                action = str(decision_obj.get("action") or row["status"] or "unknown")
                outcome = str(row["status"] or action)
                reason = str(
                    decision_obj.get("reason")
                    or decision_obj.get("summary")
                    or ""
                )
                decision_id = f"facet.goal_loop:{goal_id}:{at_ms}"
                produced.append(
                    _base_fact(
                        tenant_id=tenant_id,
                        decision_id=decision_id,
                        schema_source=goal_id,
                        source_system="facet",
                        source_table="facet.goal_loops",
                        decided_at_ms=at_ms,
                        domain="platform",
                        decision_type="goal_loop_decision",
                        subject_type="goal_loop",
                        subject_id=goal_id,
                        decision=action,
                        outcome=outcome,
                        actor="",
                        reason=reason,
                        context={
                            "goal_id": goal_id,
                            "space": row["space"],
                            "status": row["status"],
                            "title": decision_obj.get("title"),
                            "round_id": decision_obj.get("roundId"),
                            "candidate_id": decision_obj.get("candidateId"),
                            "action": action,
                            "reason": decision_obj.get("reason"),
                            "summary": decision_obj.get("summary"),
                            "stats": decision_obj.get("stats") or {},
                        },
                        now_dt=now_dt,
                    )
                )
                emitted += 1
            source_counts["facet.goal_loop_decisions"] = emitted
            produced_dims.append("facet.goal_loop_decisions")
        else:
            gaps.append(
                {
                    "code": "source_table_missing",
                    "dimension": "facet.goal_loop_decisions",
                    "detail": "public.goal_loops is not present in facet source database",
                }
            )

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
            "memory_review_tenant_filter": memory_review_tenant,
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
            "memory_review_tenant_filter": memory_review_tenant,
        },
        "health": {"status": health["status"], "gaps": gaps},
    }


__all__ = ["COLLECTOR_ID", "DECLARED_DIMENSIONS", "collect_decisions"]
