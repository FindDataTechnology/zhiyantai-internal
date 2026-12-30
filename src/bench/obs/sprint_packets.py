"""Export Tide sprint packet dispatch decisions from collected obs facts.

Tide's sprint loop dispatches one agent session per packet and only marks a
packet ``integrated`` after its gates pass.  ``collectors/tide.py`` captures
the pre-dispatch packet fields and terminal gate outcome as
``tide.sprint_packet`` facts; this module projects those facts into a JSONL
source file used by ``decision_model`` for the ``spawn.outcome_prediction``
decision point.  Only pre-execution fields are exported; summaries, retries,
gate result details and commit data are intentionally excluded to avoid
label leakage.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from . import store

SPRINT_PACKET_EXPORT_SCHEMA = "bench-observation-tide-sprint-packets.v1"
SPRINT_PACKET_ROW_SCHEMA = "bench-observation-tide-sprint-packet.v1"


def export_sprint_packets(
    conn,
    out_path: str | Path,
    *,
    tenant_id: str = "finddata",
    from_date: str | None = None,
    to_date: str | None = None,
) -> dict[str, Any]:
    """Write latest terminal Tide sprint packet decisions as JSONL."""
    store.set_tenant(conn, tenant_id)
    clauses = ["tenant_id = %s", "schema_name = 'tide.sprint_packet'"]
    params: list[Any] = [tenant_id]
    if from_date:
        clauses.append("payload->>'bucket' >= %s")
        params.append(from_date)
    if to_date:
        clauses.append("payload->>'bucket' <= %s")
        params.append(to_date)
    sql = (
        "SELECT fact_id, occurred_at, payload FROM obs_fact_events "
        "WHERE " + " AND ".join(clauses) + " ORDER BY occurred_at, fact_id"
    )
    latest: dict[tuple[str, str], tuple[Any, str, dict[str, Any]]] = {}
    with conn.cursor() as cur:
        cur.execute(sql, tuple(params))
        for row in cur.fetchall():
            fact_id = row["fact_id"]
            occurred_at = row["occurred_at"]
            payload = row["payload"] if isinstance(row["payload"], dict) else {}
            key = (str(payload.get("sprint_id") or ""), str(payload.get("packet_id") or ""))
            if not key[0] or not key[1]:
                continue
            prev = latest.get(key)
            rank = (occurred_at, str(fact_id))
            if prev is None or rank >= (prev[0], prev[1]):
                latest[key] = (occurred_at, str(fact_id), payload)

    rows: list[dict[str, Any]] = []
    by_label: dict[str, int] = {"passed": 0, "failed": 0}
    for (_sprint_id, _packet_id), (_occurred, _fact_id, payload) in sorted(latest.items()):
        outcome_status = str(payload.get("outcome_status") or "")
        if outcome_status not in by_label:
            continue
        by_label[outcome_status] += 1
        rows.append(
            {
                "schema": SPRINT_PACKET_ROW_SCHEMA,
                "sprint_id": payload.get("sprint_id"),
                "packet_id": payload.get("packet_id"),
                "task_id": payload.get("task_id"),
                "bucket": payload.get("bucket"),
                "title": payload.get("title") or "",
                "objective": payload.get("objective") or "",
                "scope": payload.get("scope") or [],
                "acceptance_ids": payload.get("acceptance_ids") or [],
                "change_id": payload.get("change_id"),
                "story_id": payload.get("story_id"),
                "group": payload.get("group"),
                "candidate_id": payload.get("candidate_id"),
                "blueprint": payload.get("blueprint"),
                "packet_source": payload.get("packet_source"),
                "sprint_mode": payload.get("sprint_mode"),
                "status": payload.get("status"),
                "outcome": {
                    "status": outcome_status,
                    "packet_status": payload.get("status"),
                    "source": "facet.sprint",
                },
            }
        )
    path = Path(out_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "".join(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n" for row in rows),
        encoding="utf-8",
    )
    return {
        "schema": SPRINT_PACKET_EXPORT_SCHEMA,
        "path": str(path),
        "rows": len(rows),
        "by_label": by_label,
        "range": {"from_date": from_date, "to_date": to_date},
    }


__all__ = ["SPRINT_PACKET_EXPORT_SCHEMA", "SPRINT_PACKET_ROW_SCHEMA", "export_sprint_packets"]
