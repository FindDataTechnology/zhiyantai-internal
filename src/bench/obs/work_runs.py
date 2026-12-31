"""Export real FACET work-run observations into decision-model input rows.

The bench_obs collector already ingests the FACET fleet work ledger
(``facet.work_record`` / ``facet.work_task`` facts).  This module projects
those facts into a flat ``work_runs.jsonl`` file that the decision-model
dataset builder can consume without inventing or re-labeling anything: each
row is one observed work run and carries its observed verdict/state as the
label, plus the task-card metadata that was known before the run.

Labels are intentionally *not* removed from the row (they are the observed
outcome); ``decision_model._work_run_sample`` only reads non-outcome fields
from ``task_card`` for features, so the card's latest state/verdict can never
leak into the prediction input.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from . import store

WORK_RUN_EXPORT_SCHEMA = "bench-observation-work-run-export.v1"
WORK_RUN_RECORD_SCHEMA = "bench-observation-work-run-record.v1"
SHANGHAI = timezone(timedelta(hours=8))


def _json_obj(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _shanghai_bucket(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(SHANGHAI).date().isoformat()


def _export_sort_key(row: dict[str, Any]) -> tuple[str, str, str, str]:
    return (
        str(row.get("occurred_at") or ""),
        str(row.get("task_id") or ""),
        str(row.get("run_id") or ""),
        str(row.get("fact_id") or ""),
    )


def export_work_runs(
    conn,
    out_path: str | Path,
    *,
    tenant_id: str = store.DEFAULT_TENANT,
    from_date: str | None = None,
    to_date: str | None = None,
) -> dict[str, Any]:
    """Read ``facet.work_record`` run facts + ``facet.work_task`` and write JSONL."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT fact_id, occurred_at, payload
            FROM obs_fact_events
            WHERE tenant_id = %s AND schema_name = 'facet.work_task'
            ORDER BY occurred_at ASC, fact_id ASC
            """,
            (tenant_id,),
        )
        task_rows = cur.fetchall()
        cur.execute(
            """
            SELECT fact_id, occurred_at, payload
            FROM obs_fact_events
            WHERE tenant_id = %s AND schema_name = 'facet.work_record'
            ORDER BY occurred_at ASC, fact_id ASC
            """,
            (tenant_id,),
        )
        record_rows = cur.fetchall()

    tasks: dict[str, dict[str, Any]] = {}
    for row in task_rows:
        payload = _json_obj(row["payload"])
        task = payload.get("task") if isinstance(payload.get("task"), dict) else {}
        task_id = task.get("id") or payload.get("task_id")
        if not task_id:
            continue
        updated_ms = task.get("updatedAt")
        try:
            updated_ms = float(updated_ms)
        except (TypeError, ValueError):
            occurred = row.get("occurred_at")
            updated_ms = occurred.timestamp() * 1000 if isinstance(occurred, datetime) else 0.0
        current = tasks.get(str(task_id))
        if current is None or updated_ms >= current["updated_ms"]:
            tasks[str(task_id)] = {
                "task": task,
                "updated_ms": updated_ms,
                "fact_id": row.get("fact_id"),
            }

    runs: dict[str, dict[str, Any]] = {}
    skipped_unlinked = 0
    for row in record_rows:
        payload = _json_obj(row["payload"])
        if payload.get("kind") != "run":
            continue
        record = _json_obj(payload.get("record"))
        task_id = payload.get("task_id") or record.get("taskId")
        if not task_id or not record:
            skipped_unlinked += 1
            continue
        task_id = str(task_id)
        run_id = str(record.get("id") or record.get("run") or payload.get("record_seq") or row.get("fact_id"))
        occurred_at = row.get("occurred_at")
        bucket = payload.get("bucket") or _shanghai_bucket(occurred_at)
        if from_date and bucket and bucket < from_date:
            continue
        if to_date and bucket and bucket > to_date:
            continue
        task_info = tasks.get(task_id) or {}
        task = task_info.get("task") or {}
        card = task.get("card") if isinstance(task.get("card"), dict) else {}
        card_input = card.get("input") if isinstance(card.get("input"), dict) else {}
        acceptance = card.get("acceptance") if isinstance(card.get("acceptance"), list) else []
        requires = card.get("requires") if isinstance(card.get("requires"), dict) else {}
        cadence = card.get("cadence") if isinstance(card.get("cadence"), dict) else {}
        deadline = card.get("deadline") if isinstance(card.get("deadline"), dict) else {}
        out_row = {
            "schema": WORK_RUN_RECORD_SCHEMA,
            "task_id": task_id,
            "run_id": run_id,
            "run_key": f"{task_id}:{run_id}",
            "bucket": bucket,
            "occurred_at": occurred_at.isoformat() if isinstance(occurred_at, datetime) else None,
            "title": card.get("title") or task.get("title"),
            "space": card.get("space") or task.get("space"),
            "harness": card_input.get("harness") or task.get("harness"),
            "allowed_harnesses": card.get("allowed_harnesses") or [],
            "acceptance": acceptance,
            "requires": requires,
            "cadence": cadence,
            "deadline": deadline,
            "executor": record.get("executor"),
            "executor_kind": record.get("executorKind"),
            "verdict": record.get("verdict"),
            "state": record.get("state"),
            "source": {
                "fact_id": row.get("fact_id"),
                "record_seq": payload.get("record_seq"),
                "task_fact_id": task_info.get("fact_id"),
            },
            "record": record,
            "task_card": card,
        }
        runs.pop(out_row["run_key"], None)
        runs[out_row["run_key"]] = out_row

    ordered = sorted(runs.values(), key=_export_sort_key)
    target = Path(out_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    lines = [json.dumps(row, ensure_ascii=False, sort_keys=True) for row in ordered]
    body = "\n".join(lines) + ("\n" if lines else "")
    target.write_text(body, encoding="utf-8")
    digest = hashlib.sha256(body.encode("utf-8")).hexdigest()
    by_verdict: dict[str, int] = {}
    for row in ordered:
        key = str(row.get("verdict") or "unlabeled")
        by_verdict[key] = by_verdict.get(key, 0) + 1
    return {
        "schema": WORK_RUN_EXPORT_SCHEMA,
        "path": str(target),
        "rows": len(ordered),
        "tasks_with_cards": len(tasks),
        "by_verdict": by_verdict,
        "skipped_unlinked": skipped_unlinked,
        "sha256": digest,
        "bytes": target.stat().st_size,
    }