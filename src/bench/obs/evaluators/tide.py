"""Tide snapshot evaluator over bench_obs facts.

Formulas mirror ``paas-tide/lib/tide-eval-v2.js``:
- Asia/Shanghai natural-day buckets;
- done events count (non ``--merge``) by event, while attribution uses the
  earliest done event per non-merge task;
- ratio denominator zero -> ``value=None`` + ``quality.status=no_denominator``;
- attributed minutes are rounded to 1 decimal before hours/card is computed,
  matching v2's ``round2(round1(minutes) / 60 / cards)`` behaviour.
"""

from __future__ import annotations

import hashlib
import math
import time
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any, Iterable
from zoneinfo import ZoneInfo

from ..contracts import SNAPSHOT_SCHEMA, canonical_json, iso_utc

SH_TZ = ZoneInfo("Asia/Shanghai")
DAY_MS = 86_400_000
SUPPORTED_DEFINITIONS = {
    "tide.done_cards",
    "tide.sessions",
    "tide.sessions_per_done_card",
    "retro.gate_total",
    "retro.gate_pass",
    "retro.gate_pass_code",
    "tide.stale_reap",
    "tide.eval.slot_hours_per_card_attributed",
    "tide.eval.slot_hours_per_card_attributed_effective",
}


def js_round(value: float, digits: int) -> float:
    factor = 10**digits
    if value >= 0:
        return math.floor(value * factor + 0.5) / factor
    return math.ceil(value * factor - 0.5) / factor


def round1(value: float) -> float:
    return js_round(value, 1)


def round2(value: float) -> float:
    return js_round(value, 2)


def day_start_ms(day: date) -> int:
    return int(datetime(day.year, day.month, day.day, tzinfo=SH_TZ).timestamp() * 1000)


def day_bounds_ms(day: date) -> tuple[int, int]:
    start = day_start_ms(day)
    return start, start + DAY_MS


def day_range(start_date: str | date, end_date: str | date) -> list[date]:
    start = date.fromisoformat(start_date) if isinstance(start_date, str) else start_date
    end = date.fromisoformat(end_date) if isinstance(end_date, str) else end_date
    if end < start:
        return []
    days = []
    cur = start
    while cur <= end:
        days.append(cur)
        cur += timedelta(days=1)
    return days


def _dt_ms(value: datetime) -> int:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return int(value.timestamp() * 1000)


def _bucket_for(ms: int, day_starts: dict[str, int]) -> str | None:
    for bucket, start_ms in day_starts.items():
        if start_ms <= ms < start_ms + DAY_MS:
            return bucket
    return None


def _snapshot_id(definition_id: str, definition_version: int, window_start: int, window_end: int, cohort_key: str, catalog_digest: str) -> str:
    blob = canonical_json(
        {
            "definition_id": definition_id,
            "definition_version": definition_version,
            "window_start": window_start,
            "window_end": window_end,
            "cohort_key": cohort_key,
            "catalog_digest": catalog_digest,
        }
    )
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:24]


def _quality_no_denominator(code: str, detail: str) -> dict[str, Any]:
    return {"status": "no_denominator", "gaps": [{"code": code, "detail": detail}]}


def _quality_ok() -> dict[str, Any]:
    return {"status": "ok", "gaps": []}


def _make_snapshot(
    *,
    definition: dict[str, Any],
    catalog_digest: str,
    tenant_id: str,
    day: date,
    value: float | int | None,
    numerator: float | int | None,
    denominator: float | int | None,
    sample_count: int,
    quality: dict[str, Any],
    source_reconciliation: dict[str, Any],
    payload: dict[str, Any],
    now_iso: str,
) -> dict[str, Any]:
    start_ms, end_ms = day_bounds_ms(day)
    bucket = day.isoformat()
    dimensions = {"window_date": bucket, "timezone": "Asia/Shanghai"}
    cohort_key = hashlib.sha256(
        canonical_json({"tenant_id": tenant_id, "dimensions": dimensions}).encode("utf-8")
    ).hexdigest()[:16]
    return {
        "schema": SNAPSHOT_SCHEMA,
        "snapshot_id": _snapshot_id(
            definition["id"], definition["version"], start_ms, end_ms, cohort_key, catalog_digest
        ),
        "revision": 1,
        "definition_id": definition["id"],
        "definition_version": definition["version"],
        "catalog_digest": catalog_digest,
        "tenant_id": tenant_id,
        "window_start": iso_utc(datetime.fromtimestamp(start_ms / 1000, tz=timezone.utc)),
        "window_end": iso_utc(datetime.fromtimestamp(end_ms / 1000, tz=timezone.utc)),
        "bucket": bucket,
        "cohort_key": cohort_key,
        "value": value,
        "numerator": numerator,
        "denominator": denominator,
        "sample_count": int(sample_count),
        "quality": quality,
        "source_reconciliation": source_reconciliation,
        "dimensions": dimensions,
        "computed_at": now_iso,
        "payload": payload,
    }


def _validate_definition_subset(definitions: Iterable[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for defn in definitions:
        if defn.get("id") in SUPPORTED_DEFINITIONS:
            out[defn["id"]] = defn
    missing = SUPPORTED_DEFINITIONS - set(out)
    if missing:
        raise ValueError(f"catalog is missing supported Tide definitions: {sorted(missing)}")
    return out


def compute_tide_snapshots(
    conn,
    *,
    tenant_id: str,
    catalog_release: dict[str, Any],
    start_date: str | date,
    end_date: str | date,
    metric_ids: Iterable[str] | None = None,
    now_ms: int | None = None,
) -> list[dict[str, Any]]:
    """Compute snapshot payloads for the requested complete-day range.

    Reads only ``obs_fact_events`` for this tenant; never touches Tide source
    tables. Returns snapshots sorted by bucket then definition id.
    """
    days = day_range(start_date, end_date)
    if not days:
        return []
    defs = _validate_definition_subset(catalog_release["payload"]["definitions"])
    selected = set(metric_ids) if metric_ids else set(SUPPORTED_DEFINITIONS)
    only = selected & SUPPORTED_DEFINITIONS
    if not only:
        return []
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    now_iso = iso_utc(datetime.fromtimestamp(now_ms / 1000, tz=timezone.utc))
    catalog_digest = catalog_release["digest"]

    day_start_iso = datetime.fromtimestamp(day_start_ms(days[0]) / 1000, tz=timezone.utc)
    end_exclusive_ms = day_start_ms(days[-1]) + DAY_MS
    end_exclusive_iso = datetime.fromtimestamp(end_exclusive_ms / 1000, tz=timezone.utc)

    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT schema_name, occurred_at, payload
            FROM obs_fact_events
            WHERE tenant_id = %s
              AND schema_name IN ('tide.task_event', 'tide.session_opened', 'tide.session_closed')
              AND occurred_at < %s
              AND (schema_name <> 'tide.task_event' OR occurred_at >= %s)
            ORDER BY occurred_at, fact_id
            """,
            (tenant_id, end_exclusive_iso, day_start_iso),
        )
        fact_rows = cur.fetchall()

    sessions: dict[str, dict[str, Any]] = {}
    done_events: list[dict[str, Any]] = []
    gates: list[dict[str, Any]] = []
    for row in fact_rows:
        schema = row["schema_name"]
        payload = row["payload"] or {}
        if schema == "tide.session_opened":
            sid = str(payload.get("session_id"))
            existing = sessions.get(sid)
            if existing is None:
                sessions[sid] = {
                    "session_id": sid,
                    "task_id": str(payload.get("task_id") or ""),
                    "opened_ms": int(payload.get("opened_at_ms")),
                    "closed_ms": None,
                    "close_reason": None,
                }
            else:
                # A close fact may have been processed first (e.g. a corrupted
                # source row with closed_at earlier than opened_at); keep the
                # close state so validity filtering can reject it instead of
                # silently resurrecting it as an open session.
                existing["opened_ms"] = int(payload.get("opened_at_ms"))
                if not existing.get("task_id"):
                    existing["task_id"] = str(payload.get("task_id") or "")
        elif schema == "tide.session_closed":
            sid = str(payload.get("session_id"))
            s = sessions.setdefault(
                sid,
                {
                    "session_id": sid,
                    "task_id": str(payload.get("task_id") or ""),
                    "opened_ms": None,
                    "closed_ms": None,
                    "close_reason": None,
                },
            )
            closed_ms = int(payload.get("closed_at_ms"))
            if s["closed_ms"] is None or closed_ms >= s["closed_ms"]:
                s["closed_ms"] = closed_ms
                s["close_reason"] = payload.get("close_reason")
                if not s.get("task_id"):
                    s["task_id"] = str(payload.get("task_id") or "")
        elif schema == "tide.task_event":
            event_type = payload.get("event_type")
            at_ms = int(payload.get("at_ms") if payload.get("at_ms") is not None else _dt_ms(row["occurred_at"]))
            if event_type == "task.done":
                done_events.append({"task_id": str(payload.get("task_id") or ""), "at_ms": at_ms})
            elif event_type == "task.gate_settled":
                gates.append(
                    {
                        "at_ms": at_ms,
                        "verdict": payload.get("verdict"),
                        "ci_bad": bool(payload.get("ci_bad")),
                    }
                )

    valid_sessions = [
        s
        for s in sessions.values()
        if s["opened_ms"] is not None and (s["closed_ms"] is None or s["closed_ms"] >= s["opened_ms"])
    ]
    by_task_sessions: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for s in valid_sessions:
        if s["opened_ms"] < now_ms:
            by_task_sessions[s["task_id"]].append(s)

    done_by_task: dict[str, int] = {}
    for ev in done_events:
        tid = ev["task_id"]
        if tid.endswith("--merge"):
            continue
        prev = done_by_task.get(tid)
        if prev is None or ev["at_ms"] < prev:
            done_by_task[tid] = ev["at_ms"]

    day_starts = {d.isoformat(): day_start_ms(d) for d in days}
    snapshots: list[dict[str, Any]] = []
    total_facts = len(fact_rows)

    for day in days:
        bucket = day.isoformat()
        start_ms, end_ms = day_bounds_ms(day)

        done_in_bucket = [
            ev for ev in done_events if start_ms <= ev["at_ms"] < end_ms and not ev["task_id"].endswith("--merge")
        ]
        done_cards = len(done_in_bucket)

        sessions_in_bucket = [s for s in valid_sessions if start_ms <= s["opened_ms"] < end_ms]
        sessions_count = len(sessions_in_bucket)
        stale_reaps = [s for s in sessions_in_bucket if s.get("close_reason") == "stale_reap"]
        stale_reap_count = len(stale_reaps)

        gate_in_bucket = [g for g in gates if start_ms <= g["at_ms"] < end_ms]
        gate_total = len(gate_in_bucket)
        gate_pass = 0
        gate_infra_red = 0
        gate_code_fail = 0
        for g in gate_in_bucket:
            if g["verdict"] == "pass":
                gate_pass += 1
            elif g["ci_bad"]:
                gate_infra_red += 1
            else:
                gate_code_fail += 1
        code_denom = gate_total - gate_infra_red

        attributed_cards = 0
        attributed_minutes = 0.0
        attributed_stale_minutes = 0.0
        for task_id, done_ms in done_by_task.items():
            if not (start_ms <= done_ms < end_ms):
                continue
            task_sessions = by_task_sessions.get(task_id)
            if not task_sessions:
                continue
            attributed_cards += 1
            for s in task_sessions:
                opened = s["opened_ms"]
                closed = s["closed_ms"] if s["closed_ms"] is not None else now_ms
                if closed < opened:
                    continue
                minutes = (closed - opened) / 60000.0
                attributed_minutes += minutes
                if s.get("close_reason") == "stale_reap":
                    attributed_stale_minutes += minutes
        attributed_minutes_r = round1(attributed_minutes)
        attributed_stale_r = round1(attributed_stale_minutes)

        bucket_fact_counts = {
            "facts_read": total_facts,
            "done_events": done_cards,
            "sessions": sessions_count,
            "gate_events": gate_total,
            "gate_infra_red": gate_infra_red,
            "gate_code_fail": gate_code_fail,
            "attributed_cards": attributed_cards,
        }

        def snap(definition_id: str, **kw: Any) -> dict[str, Any]:
            return _make_snapshot(
                definition=defs[definition_id],
                catalog_digest=catalog_digest,
                tenant_id=tenant_id,
                day=day,
                source_reconciliation=bucket_fact_counts,
                now_iso=now_iso,
                **kw,
            )

        if "tide.done_cards" in only:
            snapshots.append(
                snap(
                    "tide.done_cards",
                    value=done_cards,
                    numerator=done_cards,
                    denominator=None,
                    sample_count=done_cards,
                    quality=_quality_ok(),
                    payload={
                        "formula": "count(task.done events, task_id not ending --merge)",
                        "done_cards": done_cards,
                        "done_by_task_in_bucket": sum(1 for t, ms in done_by_task.items() if start_ms <= ms < end_ms),
                    },
                )
            )
        if "tide.sessions" in only:
            snapshots.append(
                snap(
                    "tide.sessions",
                    value=sessions_count,
                    numerator=sessions_count,
                    denominator=None,
                    sample_count=sessions_count,
                    quality=_quality_ok(),
                    payload={
                        "formula": "count(valid session_budget rows opened in day)",
                        "sessions": sessions_count,
                        "stale_reap": stale_reap_count,
                    },
                )
            )
        if "tide.sessions_per_done_card" in only:
            value = round1(sessions_count / done_cards) if done_cards > 0 else None
            snapshots.append(
                snap(
                    "tide.sessions_per_done_card",
                    value=value,
                    numerator=sessions_count,
                    denominator=done_cards,
                    sample_count=done_cards,
                    quality=_quality_ok()
                    if done_cards > 0
                    else _quality_no_denominator("zero_done_cards", "done_cards=0 in window; ratio is undefined"),
                    payload={
                        "formula": "round1(sessions / done_cards)",
                        "sessions": sessions_count,
                        "done_cards": done_cards,
                    },
                )
            )
        if "retro.gate_total" in only:
            snapshots.append(
                snap(
                    "retro.gate_total",
                    value=gate_total,
                    numerator=gate_total,
                    denominator=None,
                    sample_count=gate_total,
                    quality=_quality_ok(),
                    payload={"formula": "count(task.gate_settled events)", "gate_total": gate_total},
                )
            )
        if "retro.gate_pass" in only:
            snapshots.append(
                snap(
                    "retro.gate_pass",
                    value=gate_pass,
                    numerator=gate_pass,
                    denominator=None,
                    sample_count=gate_pass,
                    quality=_quality_ok(),
                    payload={"formula": "count(task.gate_settled where verdict=pass)", "gate_pass": gate_pass},
                )
            )
        if "retro.gate_pass_code" in only:
            value = round1(gate_pass / code_denom * 100) if code_denom > 0 else None
            snapshots.append(
                snap(
                    "retro.gate_pass_code",
                    value=value,
                    numerator=gate_pass,
                    denominator=code_denom if code_denom > 0 else code_denom,
                    sample_count=gate_total,
                    quality=_quality_ok()
                    if code_denom > 0
                    else _quality_no_denominator(
                        "no_eligible_gate",
                        "gate_total - gate_infra_red <= 0; code gate pass rate is undefined",
                    ),
                    payload={
                        "formula": "round1(gate_pass / (gate_total - gate_infra_red) * 100)",
                        "gate_total": gate_total,
                        "gate_pass": gate_pass,
                        "gate_infra_red": gate_infra_red,
                        "gate_code_fail": gate_code_fail,
                        "eligible_gate": code_denom,
                    },
                )
            )
        if "tide.stale_reap" in only:
            snapshots.append(
                snap(
                    "tide.stale_reap",
                    value=stale_reap_count,
                    numerator=stale_reap_count,
                    denominator=None,
                    sample_count=stale_reap_count,
                    quality=_quality_ok(),
                    payload={"formula": "count(valid sessions in bucket with close_reason=stale_reap)", "stale_reap": stale_reap_count},
                )
            )
        if "tide.eval.slot_hours_per_card_attributed" in only:
            value = round2(attributed_minutes_r / 60 / attributed_cards) if attributed_cards > 0 else None
            snapshots.append(
                snap(
                    "tide.eval.slot_hours_per_card_attributed",
                    value=value,
                    numerator=attributed_minutes_r,
                    denominator=attributed_cards,
                    sample_count=attributed_cards,
                    quality=_quality_ok()
                    if attributed_cards > 0
                    else _quality_no_denominator("zero_attributed_cards", "no attributed cards in window"),
                    payload={
                        "formula": "round2(round1(attributed_session_minutes) / 60 / attributed_cards)",
                        "attributed_cards": attributed_cards,
                        "attributed_session_minutes": attributed_minutes_r,
                        "attributed_stale_reap_minutes": attributed_stale_r,
                    },
                )
            )
        if "tide.eval.slot_hours_per_card_attributed_effective" in only:
            value = (
                round2(max(0.0, attributed_minutes_r - attributed_stale_r) / 60 / attributed_cards)
                if attributed_cards > 0
                else None
            )
            snapshots.append(
                snap(
                    "tide.eval.slot_hours_per_card_attributed_effective",
                    value=value,
                    numerator=max(0.0, attributed_minutes_r - attributed_stale_r),
                    denominator=attributed_cards,
                    sample_count=attributed_cards,
                    quality=_quality_ok()
                    if attributed_cards > 0
                    else _quality_no_denominator("zero_attributed_cards", "no attributed cards in window"),
                    payload={
                        "formula": "round2(max(0, round1(attributed_minutes) - round1(stale_minutes)) / 60 / attributed_cards)",
                        "attributed_cards": attributed_cards,
                        "attributed_session_minutes": attributed_minutes_r,
                        "attributed_stale_reap_minutes": attributed_stale_r,
                    },
                )
            )

    snapshots.sort(key=lambda s: (s["bucket"], s["definition_id"]))
    return snapshots


__all__ = [
    "SUPPORTED_DEFINITIONS",
    "compute_tide_snapshots",
    "day_bounds_ms",
    "day_range",
    "js_round",
    "round1",
    "round2",
]