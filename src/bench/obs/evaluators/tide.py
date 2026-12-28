"""Tide snapshot evaluator over bench_obs facts.

Daily formulas mirror ``paas-tide/lib/tide-eval-v2.js`` (41 natural-day fields):
- Asia/Shanghai natural-day buckets;
- done events counted by event (non merge) while attribution uses earliest done
  per non-merge task;
- median/percentile fields are null when no samples (quality unavailable), and
  ratio fields with zero denominator are ``value=None`` + ``quality.status=no_denominator``;
- complete-day snapshots set ``done_cards_aligned == done_cards`` (the bench_obs
  collector never writes partial days).

Batch metrics (23 rolling-7d fields) are ingested from the existing Tide eval
v2 snapshot layer as ``tide.batch_snapshot`` facts; this evaluator only turns
those facts into snapshots with explicit rolling-window dimensions.
"""

from __future__ import annotations

import hashlib
import math
import statistics
import time
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any, Iterable
from zoneinfo import ZoneInfo

from .. import store
from ..contracts import SNAPSHOT_SCHEMA, canonical_json, iso_utc

SH_TZ = ZoneInfo("Asia/Shanghai")
DAY_MS = 86_400_000
SLOT_TARGET = 18

FIELD_TO_DEFINITION = {
    "done_cards": "tide.done_cards",
    "done_merges": "tide.done_merges",
    "done_cards_aligned": "tide.done_cards_aligned",
    "queue_wait_p50": "tide.queue_wait_p50",
    "exec_p50": "tide.exec_p50",
    "gate_wait_p50": "tide.gate_wait_p50",
    "cycle_p50": "tide.cycle_p50",
    "cycle_cards": "tide.cycle_cards",
    "gate_total": "retro.gate_total",
    "gate_pass": "retro.gate_pass",
    "gate_infra_red": "tide.gate_infra_red",
    "gate_code_fail": "tide.gate_code_fail",
    "gate_pass_raw": "tide.gate_pass_raw",
    "gate_pass_code": "retro.gate_pass_code",
    "gate_infra_red_share": "tide.gate_infra_red_share",
    "sessions": "tide.sessions",
    "session_p50_min": "tide.session_p50_min",
    "stale_reap": "tide.stale_reap",
    "stale_reap_pct": "tide.stale_reap_pct",
    "stale_reap_minutes": "tide.stale_reap_minutes",
    "stale_reap_minutes_pct": "tide.stale_reap_minutes_pct",
    "harness_minutes": "tide.harness_minutes",
    "harness_min_per_done": "tide.harness_min_per_done",
    "sessions_per_done": "tide.sessions_per_done_card",
    "claims": "tide.claims",
    "noop_claims": "tide.noop_claims",
    "noop_minutes": "tide.noop_minutes",
    "invalid_claims": "tide.invalid_claims",
    "noop_pct": "tide.noop_pct",
    "refusals": "tide.refusals",
    "ci_pending_cards": "tide.ci_pending_cards",
    "forced_closed_cards": "tide.forced_closed_cards",
    "attributed_cards": "tide.attributed_cards",
    "attributed_session_minutes": "tide.attributed_session_minutes",
    "attributed_stale_reap_minutes": "tide.attributed_stale_reap_minutes",
    "slot_hours_per_card_attributed": "tide.eval.slot_hours_per_card_attributed",
    "slot_hours_per_card_attributed_effective": "tide.eval.slot_hours_per_card_attributed_effective",
    "attributed_stale_reap_pct": "tide.attributed_stale_reap_pct",
    "slot_util_pct": "tide.slot_util_pct",
    "slot_hours_per_card": "tide.slot_hours_per_card",
    "effective_slot_hours_per_card": "tide.effective_slot_hours_per_card",
}
SUPPORTED_DEFINITIONS = set(FIELD_TO_DEFINITION.values())

BATCH_FIELDS = [
    "window_days",
    "intra_change_concurrency",
    "intra_change_parallel_share",
    "intra_change_active_changes",
    "landing_wait_share_p50",
    "landing_wait_weighted_share",
    "landing_wait_p50_min",
    "landing_wait_p90_min",
    "landing_wait_n",
    "merge_backlog_cards",
    "merge_backlog_hours",
    "ci_collateral_wait_hours",
    "ci_wait_ongoing_hours",
    "ci_wait_cards",
    "ci_skip_events",
    "ci_skip_cards",
    "rework_settled_ratio",
    "rework_claim_share",
    "rework_slot_share",
    "forced_closed_events",
    "forced_closed_cards",
    "stale_reap_slot_hours",
    "stale_reap_slot_share",
]
BATCH_DEFINITIONS = {f"tide.batch.{name}": name for name in BATCH_FIELDS}
ALL_SUPPORTED_DEFINITIONS = SUPPORTED_DEFINITIONS | set(BATCH_DEFINITIONS)


def js_round(value: float, digits: int) -> float:
    factor = 10**digits
    if value >= 0:
        return math.floor(value * factor + 0.5) / factor
    return math.ceil(value * factor - 0.5) / factor


def round1(value: float | None) -> float | None:
    return None if value is None or not math.isfinite(value) else js_round(value, 1)


def round2(value: float | None) -> float | None:
    return None if value is None or not math.isfinite(value) else js_round(value, 2)


def _median(values: list[float]) -> float | None:
    return statistics.median(values) if values else None


def day_start_ms(day: date) -> int:
    return int(datetime(day.year, day.month, day.day, tzinfo=SH_TZ).timestamp() * 1000)


def day_bounds_ms(day: date) -> tuple[int, int]:
    start = day_start_ms(day)
    return start, start + DAY_MS


def minute_of_day(ms: int) -> int:
    """Asia/Shanghai minute-of-day (0..1439), matching tide-eval-v2.js."""
    return int(((int(ms) + 8 * 3_600_000) % DAY_MS) // 60_000)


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


def _quality_unavailable(code: str, detail: str) -> dict[str, Any]:
    return {"status": "unavailable", "gaps": [{"code": code, "detail": detail}]}


def _quality_ok() -> dict[str, Any]:
    return {"status": "ok", "gaps": []}


def _envelope(
    *,
    definition: dict[str, Any],
    catalog_digest: str,
    tenant_id: str,
    window_start_ms: int,
    window_end_ms: int,
    bucket: str,
    cohort_key: str,
    value: float | int | None,
    numerator: float | int | None,
    denominator: float | int | None,
    sample_count: int,
    quality: dict[str, Any],
    source_reconciliation: dict[str, Any],
    dimensions: dict[str, Any],
    payload: dict[str, Any],
    now_iso: str,
) -> dict[str, Any]:
    return {
        "schema": SNAPSHOT_SCHEMA,
        "snapshot_id": _snapshot_id(
            definition["id"], definition["version"], window_start_ms, window_end_ms, cohort_key, catalog_digest
        ),
        "revision": 1,
        "definition_id": definition["id"],
        "definition_version": definition["version"],
        "catalog_digest": catalog_digest,
        "tenant_id": tenant_id,
        "window_start": iso_utc(datetime.fromtimestamp(window_start_ms / 1000, tz=timezone.utc)),
        "window_end": iso_utc(datetime.fromtimestamp(window_end_ms / 1000, tz=timezone.utc)),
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
    return _envelope(
        definition=definition,
        catalog_digest=catalog_digest,
        tenant_id=tenant_id,
        window_start_ms=start_ms,
        window_end_ms=end_ms,
        bucket=bucket,
        cohort_key=cohort_key,
        value=value,
        numerator=numerator,
        denominator=denominator,
        sample_count=sample_count,
        quality=quality,
        source_reconciliation=source_reconciliation,
        dimensions=dimensions,
        payload=payload,
        now_iso=now_iso,
    )


def _validate_definition_subset(definitions: Iterable[dict[str, Any]], required: set[str]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for defn in definitions:
        if defn.get("id") in required:
            out[defn["id"]] = defn
    missing = required - set(out)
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
    """Compute the 41 daily Tide v2 snapshot fields from bench_obs facts."""
    store.set_tenant(conn, tenant_id)
    days = day_range(start_date, end_date)
    if not days:
        return []
    defs = _validate_definition_subset(catalog_release["payload"]["definitions"], SUPPORTED_DEFINITIONS)
    selected = set(metric_ids) if metric_ids else set(SUPPORTED_DEFINITIONS)
    only = selected & SUPPORTED_DEFINITIONS
    if not only:
        return []
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    now_iso = iso_utc(datetime.fromtimestamp(now_ms / 1000, tz=timezone.utc))
    until_iso = iso_utc(datetime.fromtimestamp((now_ms + 1) / 1000, tz=timezone.utc))
    today_minute = minute_of_day(now_ms)
    catalog_digest = catalog_release["digest"]

    day_start_iso = iso_utc(datetime.fromtimestamp(day_start_ms(days[0]) / 1000, tz=timezone.utc))
    end_exclusive_ms = day_start_ms(days[-1]) + DAY_MS

    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT schema_name, occurred_at, payload
            FROM obs_fact_events
            WHERE tenant_id = %s
              AND schema_name IN (
                'tide.task_event', 'tide.session_opened', 'tide.session_closed',
                'tide.task_claim', 'tide.task_created', 'tide.session_refusal'
              )
              AND occurred_at < %s
              AND (schema_name NOT IN ('tide.task_event', 'tide.session_refusal') OR occurred_at >= %s)
            ORDER BY occurred_at, fact_id
            """,
            (tenant_id, until_iso, day_start_iso),
        )
        fact_rows = cur.fetchall()

    sessions: dict[str, dict[str, Any]] = {}
    done_events: list[dict[str, Any]] = []
    gates: list[dict[str, Any]] = []
    claims: list[dict[str, Any]] = []
    created_by_task: dict[str, int] = {}
    refusals: list[int] = []
    driver_events: list[tuple[str, str, int]] = []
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
            at_ms = int(payload.get("at_ms"))
            task_id = str(payload.get("task_id") or "")
            if event_type == "task.done":
                done_events.append({"task_id": task_id, "at_ms": at_ms, "merge": task_id.endswith("--merge")})
            elif event_type == "task.gate_settled":
                gates.append(
                    {
                        "task_id": task_id,
                        "at_ms": at_ms,
                        "verdict": payload.get("verdict"),
                        "ci_bad": bool(payload.get("ci_bad")),
                    }
                )
            elif event_type in ("task.skip_ci_pending", "task.wave_forced_closed"):
                if task_id:
                    driver_events.append((event_type, task_id, at_ms))
        elif schema == "tide.task_claim":
            started = payload.get("started_at_ms")
            closed = payload.get("closed_at_ms")
            if started is not None and closed is not None:
                claims.append(
                    {
                        "task_id": str(payload.get("task_id") or ""),
                        "started": int(started),
                        "closed": int(closed),
                    }
                )
        elif schema == "tide.task_created":
            created = payload.get("created_at_ms")
            if created is not None:
                created_by_task.setdefault(str(payload.get("task_id") or ""), int(created))
        elif schema == "tide.session_refusal":
            at_ms = payload.get("at_ms")
            if at_ms is not None:
                refusals.append(int(at_ms))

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
        if ev["merge"]:
            continue
        tid = ev["task_id"]
        prev = done_by_task.get(tid)
        if prev is None or ev["at_ms"] < prev:
            done_by_task[tid] = ev["at_ms"]

    claims_cutoff_ms = day_start_ms(days[0]) - DAY_MS
    claims_by_task: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for c in claims:
        if c["closed"] >= claims_cutoff_ms and c["closed"] >= c["started"]:
            claims_by_task[c["task_id"]].append(c)

    first_gate_by_task: dict[str, int] = {}
    for g in gates:
        tid = g["task_id"]
        if not tid:
            continue
        prev = first_gate_by_task.get(tid)
        if prev is None or g["at_ms"] < prev:
            first_gate_by_task[tid] = g["at_ms"]

    snapshots: list[dict[str, Any]] = []
    total_facts = len(fact_rows)

    for day in days:
        bucket = day.isoformat()
        start_ms, end_ms = day_bounds_ms(day)

        done_in_bucket = [ev for ev in done_events if start_ms <= ev["at_ms"] < end_ms]
        done_cards = sum(1 for ev in done_in_bucket if not ev["merge"])
        done_merges = sum(1 for ev in done_in_bucket if ev["merge"])
        # tide-eval/v2 same-clock alignment: count events before "now"'s
        # minute-of-day in every historical day, not only in today's partial bucket.
        done_cards_aligned = sum(
            1 for ev in done_in_bucket if not ev["merge"] and minute_of_day(ev["at_ms"]) < today_minute
        )

        sessions_in_bucket = [s for s in valid_sessions if start_ms <= s["opened_ms"] < end_ms]
        sessions_count = len(sessions_in_bucket)
        stale_reaps = [s for s in sessions_in_bucket if s.get("close_reason") == "stale_reap"]
        stale_reap_count = len(stale_reaps)
        session_minutes_list: list[float] = []
        harness_minutes = 0.0
        stale_minutes = 0.0
        for s in sessions_in_bucket:
            closed = s["closed_ms"] if s["closed_ms"] is not None else now_ms
            if closed < s["opened_ms"]:
                continue
            minutes = (closed - s["opened_ms"]) / 60000.0
            harness_minutes += minutes
            session_minutes_list.append(minutes)
            if s.get("close_reason") == "stale_reap":
                stale_minutes += minutes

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

        bucket_claims = [c for c in claims if start_ms <= c["started"] < end_ms]
        claims_count = 0
        invalid_claims = 0
        noop_claims = 0
        noop_minutes = 0.0
        for c in bucket_claims:
            if c["closed"] < c["started"]:
                invalid_claims += 1
                continue
            claims_count += 1
            duration_ms = c["closed"] - c["started"]
            if duration_ms < 60000:
                noop_claims += 1
                noop_minutes += duration_ms / 60000.0

        refusals_count = sum(1 for at in refusals if start_ms <= at < end_ms)
        ci_cards = {tid for kind, tid, at in driver_events if kind == "task.skip_ci_pending" and start_ms <= at < end_ms}
        forced_cards = {tid for kind, tid, at in driver_events if kind == "task.wave_forced_closed" and start_ms <= at < end_ms}

        queue_values: list[float] = []
        exec_values: list[float] = []
        gate_wait_values: list[float] = []
        cycle_values: list[float] = []
        attributed_cards = 0
        attributed_minutes = 0.0
        attributed_stale_minutes = 0.0
        for task_id, done_ms in done_by_task.items():
            if not (start_ms <= done_ms < end_ms):
                continue
            long_claims = [c for c in claims_by_task.get(task_id, []) if c["closed"] - c["started"] >= 60000]
            if long_claims:
                created = created_by_task.get(task_id)
                if created is not None and done_ms >= created:
                    cycle_values.append((done_ms - created) / 60000.0)
                first_start = min(c["started"] for c in long_claims)
                last_close = max(c["closed"] for c in long_claims)
                if created is not None and first_start >= created:
                    queue_values.append((first_start - created) / 60000.0)
                exec_values.append((last_close - first_start) / 60000.0)
                gate_at = first_gate_by_task.get(task_id)
                if gate_at is not None:
                    gate_wait_values.append((gate_at - last_close) / 60000.0)
            task_sessions = by_task_sessions.get(task_id)
            if not task_sessions:
                continue
            task_minutes = 0.0
            task_stale_minutes = 0.0
            for s in task_sessions:
                opened = s["opened_ms"]
                closed = s["closed_ms"] if s["closed_ms"] is not None else now_ms
                if closed < opened:
                    continue
                minutes = (closed - opened) / 60000.0
                task_minutes += minutes
                if s.get("close_reason") == "stale_reap":
                    task_stale_minutes += minutes
            attributed_cards += 1
            attributed_minutes += task_minutes
            attributed_stale_minutes += task_stale_minutes

        attributed_minutes_r = round1(attributed_minutes)
        attributed_stale_r = round1(attributed_stale_minutes)
        harness_minutes_rounded = int(js_round(harness_minutes, 0))
        stale_minutes_r = round1(stale_minutes)
        noop_minutes_r = round1(noop_minutes)

        bucket_fact_counts = {
            "facts_read": total_facts,
            "done_events": done_cards,
            "done_merges": done_merges,
            "sessions": sessions_count,
            "gate_events": gate_total,
            "gate_infra_red": gate_infra_red,
            "gate_code_fail": gate_code_fail,
            "claims": claims_count,
            "invalid_claims": invalid_claims,
            "refusals": refusals_count,
            "attributed_cards": attributed_cards,
        }

        def snap(field: str, *, value: Any, numerator: Any = None, denominator: Any = None,
                 sample_count: int = 0, quality: dict[str, Any] | None = None,
                 payload: dict[str, Any] | None = None) -> dict[str, Any] | None:
            if field not in FIELD_TO_DEFINITION:
                return None
            return _make_snapshot(
                definition=defs[FIELD_TO_DEFINITION[field]],
                catalog_digest=catalog_digest,
                tenant_id=tenant_id,
                day=day,
                value=value,
                numerator=numerator,
                denominator=denominator,
                sample_count=sample_count,
                quality=quality or _quality_ok(),
                source_reconciliation=bucket_fact_counts,
                payload=payload or {"formula": field},
                now_iso=now_iso,
            )

        def ratio(field: str, numerator: Any, denominator: Any, *, sample_count: int | None = None,
                  code: str = "zero_denominator", detail: str | None = None, payload: dict[str, Any] | None = None,
                  digits: int = 1) -> dict[str, Any] | None:
            if field not in FIELD_TO_DEFINITION:
                return None
            is_percent = field in {
                "gate_pass_raw", "gate_pass_code", "gate_infra_red_share", "stale_reap_pct",
                "stale_reap_minutes_pct", "noop_pct", "attributed_stale_reap_pct",
            }
            if denominator is None or denominator <= 0:
                return snap(
                    field,
                    value=None,
                    numerator=numerator,
                    denominator=denominator,
                    sample_count=sample_count if sample_count is not None else 0,
                    quality=_quality_no_denominator(code, detail or f"{code}: denominator={denominator}"),
                    payload=payload,
                )
            raw = numerator / denominator
            if is_percent:
                raw *= 100.0
            return snap(
                field,
                value=js_round(raw, digits),
                numerator=numerator,
                denominator=denominator,
                sample_count=sample_count if sample_count is not None else int(denominator),
                payload=payload,
            )

        def median_metric(field: str, values: list[float]) -> dict[str, Any] | None:
            if field not in FIELD_TO_DEFINITION:
                return None
            if not values:
                return snap(
                    field,
                    value=None,
                    sample_count=0,
                    quality=_quality_unavailable("no_samples", f"{field}: no valid samples in window"),
                    payload={"formula": f"round1(median({field.replace('_p50', '')}))", "sample_count": 0},
                )
            return snap(
                field,
                value=round1(_median(values)),
                sample_count=len(values),
                payload={"formula": f"round1(median({field.replace('_p50', '')}))", "sample_count": len(values)},
            )

        def count_metric(field: str, value: int, **kwargs: Any) -> dict[str, Any] | None:
            if field not in FIELD_TO_DEFINITION:
                return None
            return snap(field, value=value, numerator=value, sample_count=value, **kwargs)

        pieces: list[dict[str, Any] | None] = [
            count_metric("done_cards", done_cards, payload={"formula": "count(task.done events, task_id not ending --merge)", "done_cards": done_cards}),
            count_metric("done_merges", done_merges, payload={"formula": "count(task.done events, task_id ending --merge)", "done_merges": done_merges}),
            count_metric("done_cards_aligned", done_cards_aligned, payload={"formula": "complete-day aligned window = full natural day", "done_cards_aligned": done_cards_aligned}),
            median_metric("queue_wait_p50", queue_values),
            median_metric("exec_p50", exec_values),
            median_metric("gate_wait_p50", gate_wait_values),
            median_metric("cycle_p50", cycle_values),
            count_metric("cycle_cards", len(cycle_values), payload={"formula": "done non-merge cards with >=1 claim >=60s", "cycle_cards": len(cycle_values)}),
            count_metric("gate_total", gate_total, payload={"formula": "count(task.gate_settled events)", "gate_total": gate_total}),
            count_metric("gate_pass", gate_pass, payload={"formula": "count(gate_settled where verdict=pass)", "gate_pass": gate_pass}),
            count_metric("gate_infra_red", gate_infra_red, payload={"formula": "count(gate_settled verdict!=pass and ci check unknown/fail)", "gate_infra_red": gate_infra_red}),
            count_metric("gate_code_fail", gate_code_fail, payload={"formula": "count(gate_settled verdict!=pass and ci check not bad)", "gate_code_fail": gate_code_fail}),
            ratio("gate_pass_raw", gate_pass, gate_total, sample_count=gate_total, code="zero_gate_total", detail="gate_total=0 in window; raw gate pass rate is undefined", payload={"formula": "round1(gate_pass / gate_total * 100)", "gate_total": gate_total, "gate_pass": gate_pass}),
            ratio("gate_pass_code", gate_pass, code_denom, sample_count=gate_total, code="no_eligible_gate", detail="gate_total - gate_infra_red <= 0; code gate pass rate is undefined", payload={"formula": "round1(gate_pass / (gate_total - gate_infra_red) * 100)", "gate_total": gate_total, "gate_pass": gate_pass, "gate_infra_red": gate_infra_red, "gate_code_fail": gate_code_fail, "eligible_gate": code_denom}),
            ratio("gate_infra_red_share", gate_infra_red, gate_total, sample_count=gate_total, code="zero_gate_total", payload={"formula": "round1(gate_infra_red / gate_total * 100)"}),
            count_metric("sessions", sessions_count, payload={"formula": "count(valid session_budget rows opened in day)", "sessions": sessions_count, "stale_reap": stale_reap_count}),
            snap("session_p50_min", value=round1(_median(session_minutes_list)) if session_minutes_list else None, sample_count=len(session_minutes_list), quality=_quality_ok() if session_minutes_list else _quality_unavailable("no_samples", "no valid session durations in window"), payload={"formula": "round1(median(session minutes))"}),
            count_metric("stale_reap", stale_reap_count),
            ratio("stale_reap_pct", stale_reap_count, sessions_count, sample_count=sessions_count, code="zero_sessions", payload={"formula": "round1(stale_reap / sessions * 100)"}),
            snap("stale_reap_minutes", value=stale_minutes_r, numerator=stale_minutes_r, sample_count=stale_reap_count, payload={"formula": "round1(sum(stale session minutes))", "stale_reap_minutes": stale_minutes_r}),
            ratio("stale_reap_minutes_pct", stale_minutes, harness_minutes, sample_count=sessions_count, code="zero_harness_minutes", payload={"formula": "round1(stale_reap_minutes / harness_minutes * 100)"}),
            snap("harness_minutes", value=harness_minutes_rounded, numerator=harness_minutes_rounded, sample_count=sessions_count, payload={"formula": "Math.round(sum(valid session minutes))", "harness_minutes": harness_minutes_rounded}),
            ratio("harness_min_per_done", harness_minutes_rounded, done_cards, sample_count=done_cards, code="zero_done_cards", payload={"formula": "Math.round(harness_minutes / done_cards)", "harness_minutes": harness_minutes_rounded, "done_cards": done_cards}, digits=0),
            ratio("sessions_per_done", sessions_count, done_cards, sample_count=done_cards, code="zero_done_cards", detail="done_cards=0 in window; ratio is undefined", payload={"formula": "round1(sessions / done_cards)", "sessions": sessions_count, "done_cards": done_cards}),
            count_metric("claims", claims_count),
            count_metric("noop_claims", noop_claims),
            snap("noop_minutes", value=noop_minutes_r, numerator=noop_minutes_r, sample_count=noop_claims, payload={"formula": "round1(sum(claim minutes < 1m))", "noop_minutes": noop_minutes_r}),
            count_metric("invalid_claims", invalid_claims),
            ratio("noop_pct", noop_claims, claims_count, sample_count=claims_count, code="zero_claims", payload={"formula": "round1(noop_claims / claims * 100)"}),
            count_metric("refusals", refusals_count),
            count_metric("ci_pending_cards", len(ci_cards), payload={"formula": "distinct task_id with task.skip_ci_pending in day"}),
            count_metric("forced_closed_cards", len(forced_cards), payload={"formula": "distinct task_id with task.wave_forced_closed in day"}),
            count_metric("attributed_cards", attributed_cards),
            snap("attributed_session_minutes", value=attributed_minutes_r, numerator=attributed_minutes_r, sample_count=attributed_cards, payload={"formula": "round1(sum(session minutes for cards done in day))", "attributed_session_minutes": attributed_minutes_r}),
            snap("attributed_stale_reap_minutes", value=attributed_stale_r, numerator=attributed_stale_r, sample_count=attributed_cards, payload={"formula": "round1(sum(stale session minutes for cards done in day))", "attributed_stale_reap_minutes": attributed_stale_r}),
            ratio("slot_hours_per_card_attributed", attributed_minutes_r / 60.0, attributed_cards, sample_count=attributed_cards, code="zero_attributed_cards", detail="no attributed cards in window", payload={"formula": "round2(round1(attributed_session_minutes) / 60 / attributed_cards)", "attributed_cards": attributed_cards, "attributed_session_minutes": attributed_minutes_r}, digits=2),
            ratio("slot_hours_per_card_attributed_effective", max(0.0, attributed_minutes_r - attributed_stale_r) / 60.0, attributed_cards, sample_count=attributed_cards, code="zero_attributed_cards", detail="no attributed cards in window", payload={"formula": "round2(max(0, round1(attributed_minutes)-round1(stale_minutes)) / 60 / attributed_cards)", "attributed_cards": attributed_cards, "attributed_session_minutes": attributed_minutes_r, "attributed_stale_reap_minutes": attributed_stale_r}, digits=2),
            ratio("attributed_stale_reap_pct", attributed_stale_minutes, attributed_minutes, sample_count=attributed_cards, code="zero_attributed_minutes", payload={"formula": "round1(attributed_stale_reap_minutes / attributed_session_minutes * 100)"}),
            snap("slot_util_pct", value=round1((harness_minutes_rounded / (SLOT_TARGET * 1440)) * 100), numerator=harness_minutes_rounded, denominator=SLOT_TARGET * 1440, sample_count=sessions_count, payload={"formula": "round1(harness_minutes / (18 * 1440) * 100)", "slot_target": SLOT_TARGET, "elapsed_minutes": 1440}),
            ratio("slot_hours_per_card", harness_minutes_rounded / 60.0, done_cards, sample_count=done_cards, code="zero_done_cards", payload={"formula": "round2(harness_minutes / 60 / done_cards)", "harness_minutes": harness_minutes_rounded, "done_cards": done_cards}, digits=2),
            ratio("effective_slot_hours_per_card", max(0.0, harness_minutes_rounded - stale_minutes_r) / 60.0, done_cards, sample_count=done_cards, code="zero_done_cards", payload={"formula": "round2(max(0, harness_minutes - stale_reap_minutes) / 60 / done_cards)", "harness_minutes": harness_minutes_rounded, "stale_reap_minutes": stale_minutes_r, "done_cards": done_cards}, digits=2),
        ]
        for item in pieces:
            if item is not None and item["definition_id"] in only:
                snapshots.append(item)

    snapshots.sort(key=lambda s: (s["bucket"], s["definition_id"]))
    return snapshots


def compute_tide_batch_snapshots(
    conn,
    *,
    tenant_id: str,
    catalog_release: dict[str, Any],
    start_date: str | date,
    end_date: str | date,
    metric_ids: Iterable[str] | None = None,
    now_ms: int | None = None,
) -> list[dict[str, Any]]:
    """Turn ingested Tide eval v2 rolling-7d batch_metrics facts into snapshots."""
    store.set_tenant(conn, tenant_id)
    days = day_range(start_date, end_date)
    if not days:
        return []
    defs = _validate_definition_subset(catalog_release["payload"]["definitions"], set(BATCH_DEFINITIONS))
    selected = set(metric_ids) if metric_ids else set(BATCH_DEFINITIONS)
    only = selected & set(BATCH_DEFINITIONS)
    if not only:
        return []
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    now_iso = iso_utc(datetime.fromtimestamp(now_ms / 1000, tz=timezone.utc))
    catalog_digest = catalog_release["digest"]
    today_sh = datetime.fromtimestamp(now_ms / 1000, tz=timezone.utc).astimezone(SH_TZ).date()
    start_bucket = days[0].isoformat()
    end_bucket = max(days[-1], today_sh).isoformat()
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT schema_name, occurred_at, payload
            FROM obs_fact_events
            WHERE tenant_id = %s
              AND schema_name = 'tide.batch_snapshot'
              AND payload->>'bucket' >= %s
              AND payload->>'bucket' <= %s
            ORDER BY (payload->>'taken_at_ms')::bigint, fact_id
            """,
            (tenant_id, start_bucket, end_bucket),
        )
        rows = cur.fetchall()

    snapshots: list[dict[str, Any]] = []
    for row in rows:
        payload = row["payload"] or {}
        definition_id = str(payload.get("metric_id") or "")
        definition = defs.get(definition_id)
        if definition is None or definition_id not in only:
            continue
        bucket = str(payload.get("bucket"))
        taken_ms = int(payload.get("taken_at_ms"))
        window_days = int(payload.get("window_days") or 7)
        window_start_ms = int(payload.get("window_start_ms") or (taken_ms - window_days * DAY_MS))
        window_end_ms = int(payload.get("window_end_ms") or taken_ms)
        dimensions = {
            "window_date": bucket,
            "window_days": window_days,
            "window_start": iso_utc(datetime.fromtimestamp(window_start_ms / 1000, tz=timezone.utc)),
            "window_end": iso_utc(datetime.fromtimestamp(window_end_ms / 1000, tz=timezone.utc)),
            "as_of": iso_utc(datetime.fromtimestamp(taken_ms / 1000, tz=timezone.utc)),
            "timezone": "Asia/Shanghai",
        }
        # One active rolling-batch observation per bucket: newer taken_at
        # snapshots supersede earlier ones (store keyed by tenant/definition/bucket/cohort).
        cohort_key = hashlib.sha256(
            canonical_json(
                {"tenant_id": tenant_id, "bucket": bucket, "window_days": window_days, "kind": "tide_batch"}
            ).encode("utf-8")
        ).hexdigest()[:16]
        value = payload.get("value")
        if value is None:
            quality = _quality_unavailable("source_null", "Tide eval v2 left this batch metric null (block unavailable or no samples)")
        else:
            quality = _quality_ok()
        snapshots.append(
            _envelope(
                definition=definition,
                catalog_digest=catalog_digest,
                tenant_id=tenant_id,
                window_start_ms=window_start_ms,
                window_end_ms=window_end_ms,
                bucket=bucket,
                cohort_key=cohort_key,
                value=value,
                numerator=value,
                denominator=None,
                sample_count=1 if value is not None else 0,
                quality=quality,
                source_reconciliation={
                    "source": "tide_eval_v2_snapshots.payload.batch_metrics",
                    "bucket": bucket,
                    "taken_at_ms": taken_ms,
                    "window_days": window_days,
                    "as_of": iso_utc(datetime.fromtimestamp(taken_ms / 1000, tz=timezone.utc)),
                },
                dimensions=dimensions,
                payload={
                    "formula": "Tide eval v2 batch_metrics rolling window (external layer reused)",
                    "field": BATCH_DEFINITIONS[definition_id],
                    "taken_at_ms": taken_ms,
                    "window_start_ms": window_start_ms,
                    "window_end_ms": window_end_ms,
                },
                now_iso=now_iso,
            )
        )
    snapshots.sort(key=lambda s: (s["bucket"], s["definition_id"]))
    return snapshots


__all__ = [
    "SUPPORTED_DEFINITIONS",
    "BATCH_DEFINITIONS",
    "ALL_SUPPORTED_DEFINITIONS",
    "FIELD_TO_DEFINITION",
    "compute_tide_snapshots",
    "compute_tide_batch_snapshots",
    "day_bounds_ms",
    "day_range",
    "js_round",
    "round1",
    "round2",
]