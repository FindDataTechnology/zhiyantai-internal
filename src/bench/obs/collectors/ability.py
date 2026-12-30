"""Collect ability-layer snapshots, lineage and spawn executions into bench_obs.

Source of truth is the FACET packs schema (same PostgreSQL database as FACET):

- ``packs.ability_versions``         immutable ability version manifests + digests
- ``packs.ability_relations``        append-only lineage (split/merge/rename/replace/deprecate)
- ``packs.ability_spawn_executions`` immutable spawn snapshots (mount + effective runtime)

Ability versions and lineage are a small immutable catalog: collect them once in
full so a spawn execution can always resolve the exact version/digest it ran
with. Spawn executions are bounded by ``[now - days, now]`` to keep collection
incremental. The collector never coerces an absent source table into zero: a
missing table is reported as an explicit gap and marks the run degraded.
"""

from __future__ import annotations

import hashlib
import json
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Iterable
from zoneinfo import ZoneInfo

import psycopg
from psycopg.rows import dict_row

from .. import store
from ..contracts import iso_utc

COLLECTOR_ID = "ability"
COLLECTOR_VERSION = "0.1.0"
ABILITY_SNAPSHOT_SCHEMA = "ability.snapshot"
ABILITY_RELATION_SCHEMA = "ability.relation"
ABILITY_SPAWN_EXECUTION_SCHEMA = "ability.spawn_execution"
SH_TZ = ZoneInfo("Asia/Shanghai")
OWNER = {
    "domain_id": "platform",
    "workspace_id": "bench-obs",
    "owner": "observation",
}

DECLARED_DIMENSIONS = [
    "facet.ability_versions",
    "facet.ability_relations",
    "facet.ability_spawn_executions",
]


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


def _table_exists(conn, table: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) AS reg", (f"packs.{table}",))
        row = cur.fetchone()
        return bool(row and row["reg"] is not None)


def _iso_ms(value: Any) -> int | None:
    if not value:
        return None
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value).strip()
    if not text:
        return None
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def _base_fact(
    *,
    tenant_id: str,
    schema_name: str,
    fact_id: str,
    source_table: str,
    occurred_ms: int,
    recorded_at: datetime,
    subject_kind: str,
    subject_key: str,
    dimensions: dict[str, Any],
    payload: dict[str, Any],
    record_key: str,
) -> dict[str, Any]:
    occurred_dt = datetime.fromtimestamp(occurred_ms / 1000.0, tz=timezone.utc)
    return {
        "fact_id": fact_id,
        "tenant_id": tenant_id,
        "event_id": fact_id,
        "schema_name": schema_name,
        "schema_version": 1,
        "occurred_at": occurred_dt,
        "recorded_at": recorded_at,
        "owner": dict(OWNER),
        "source": {
            "system": "facet",
            "table_or_endpoint": source_table,
            "collector_id": COLLECTOR_ID,
            "collector_version": COLLECTOR_VERSION,
            "record_key": record_key,
        },
        "subject": {"kind": subject_kind, "key": subject_key},
        "dimensions": dimensions,
        "payload": payload,
        "evidence_refs": [f"facet:{source_table}:{record_key}"],
    }


def collect_ability(
    obs_conn: psycopg.Connection,
    *,
    facet_dsn: str,
    tenant_id: str = "finddata",
    days: int = 90,
    now_ms: int | None = None,
) -> dict[str, Any]:
    """Ingest ability snapshots, lineage and spawn execution snapshots."""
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

    with psycopg.connect(facet_dsn, row_factory=dict_row) as src:
        # 1) Immutable ability versions (catalog is small: collect all)
        if not _table_exists(src, "ability_versions"):
            gaps.append(
                {
                    "code": "source_table_missing",
                    "dimension": "facet.ability_versions",
                    "detail": "packs.ability_versions is not present in facet source database",
                }
            )
        else:
            with src.cursor() as cur:
                cur.execute(
                    """
                    SELECT ability_id, version, digest, manifest, published_at, published_by
                    FROM packs.ability_versions
                    ORDER BY ability_id, version
                    """
                )
                rows = cur.fetchall()
            source_counts["ability_versions"] = len(rows)
            produced_dims.append("facet.ability_versions")
            for row in rows:
                ability_id = str(row["ability_id"] or "")
                version = str(row["version"] or "")
                digest = str(row["digest"] or "")
                published_ms = _iso_ms(row["published_at"])
                if not ability_id or not version or not digest or published_ms is None:
                    gaps.append(
                        {
                            "code": "invalid_ability_version_row",
                            "dimension": "facet.ability_versions",
                            "detail": f"ability_id={ability_id!r} version={version!r} published_at={row['published_at']!r}",
                        }
                    )
                    continue
                manifest = _parse_json(row["manifest"])
                if not isinstance(manifest, dict):
                    gaps.append(
                        {
                            "code": "invalid_ability_manifest",
                            "dimension": "facet.ability_versions",
                            "detail": f"ability {ability_id}@{version} manifest is not a JSON object",
                        }
                    )
                    continue
                bucket = datetime.fromtimestamp(published_ms / 1000.0, tz=timezone.utc).astimezone(SH_TZ).date().isoformat()
                record_key = f"{ability_id}@{version}"
                fact_id = f"ability:version:{ability_id}@{version}:{digest}"
                produced.append(
                    _base_fact(
                        tenant_id=tenant_id,
                        schema_name=ABILITY_SNAPSHOT_SCHEMA,
                        fact_id=fact_id,
                        source_table="packs.ability_versions",
                        occurred_ms=published_ms,
                        recorded_at=now_dt,
                        subject_kind="ability_version",
                        subject_key=record_key,
                        dimensions={
                            "bucket": bucket,
                            "ability_id": ability_id,
                            "ability_version": version,
                        },
                        payload={
                            "ability_id": ability_id,
                            "version": version,
                            "digest": digest,
                            "published_at_ms": published_ms,
                            "published_by": row.get("published_by"),
                            "bucket": bucket,
                            "manifest": manifest,
                        },
                        record_key=record_key,
                    )
                )

        # 2) Append-only lineage (small: collect all)
        if not _table_exists(src, "ability_relations"):
            gaps.append(
                {
                    "code": "source_table_missing",
                    "dimension": "facet.ability_relations",
                    "detail": "packs.ability_relations is not present in facet source database",
                }
            )
        else:
            with src.cursor() as cur:
                cur.execute(
                    """
                    SELECT id, from_ability_id, from_version, from_digest,
                           to_ability_id, to_version, to_digest,
                           relation, reason, created_by, created_at
                    FROM packs.ability_relations
                    ORDER BY created_at, id
                    """
                )
                rows = cur.fetchall()
            source_counts["ability_relations"] = len(rows)
            produced_dims.append("facet.ability_relations")
            for row in rows:
                relation_id = str(row["id"] or "")
                relation = str(row["relation"] or "")
                created_ms = _iso_ms(row["created_at"])
                if not relation_id or not relation or created_ms is None:
                    gaps.append(
                        {
                            "code": "invalid_ability_relation_row",
                            "dimension": "facet.ability_relations",
                            "detail": f"id={relation_id!r} relation={relation!r} created_at={row['created_at']!r}",
                        }
                    )
                    continue
                on_from = {
                    "ability_id": str(row["from_ability_id"] or ""),
                    "version": str(row["from_version"] or ""),
                    "digest": str(row["from_digest"] or ""),
                }
                on_to = (
                    {
                        "ability_id": str(row["to_ability_id"]),
                        "version": str(row["to_version"]),
                        "digest": str(row["to_digest"]),
                    }
                    if row.get("to_ability_id")
                    else None
                )
                bucket = datetime.fromtimestamp(created_ms / 1000.0, tz=timezone.utc).astimezone(SH_TZ).date().isoformat()
                fact_id = f"ability:relation:{relation_id}"
                produced.append(
                    _base_fact(
                        tenant_id=tenant_id,
                        schema_name=ABILITY_RELATION_SCHEMA,
                        fact_id=fact_id,
                        source_table="packs.ability_relations",
                        occurred_ms=created_ms,
                        recorded_at=now_dt,
                        subject_kind="ability_relation",
                        subject_key=relation_id,
                        dimensions={
                            "bucket": bucket,
                            "relation": relation,
                            "from_ability_id": on_from["ability_id"],
                        },
                        payload={
                            "relation_id": relation_id,
                            "relation": relation,
                            "from": on_from,
                            "to": on_to,
                            "reason": row.get("reason"),
                            "created_by": row.get("created_by"),
                            "created_at_ms": created_ms,
                            "bucket": bucket,
                        },
                        record_key=relation_id,
                    )
                )

        # 3) Spawn execution snapshots (windowed by created_at)
        if not _table_exists(src, "ability_spawn_executions"):
            gaps.append(
                {
                    "code": "source_table_missing",
                    "dimension": "facet.ability_spawn_executions",
                    "detail": "packs.ability_spawn_executions is not present in facet source database",
                }
            )
        else:
            with src.cursor() as cur:
                cur.execute(
                    """
                    SELECT id, mount_id, agent_id, task_id, session_id, harness, model, mode,
                           ability_count, ability_set_digest, abilities, runtime, task, created_at,
                           outcome, duration_ms, tokens, cost_usd, turn_count, finished_at, error
                    FROM packs.ability_spawn_executions
                    ORDER BY created_at, id
                    """
                )
                rows = cur.fetchall()
            produced_dims.append("facet.ability_spawn_executions")
            source_counts["ability_spawn_executions_total"] = len(rows)
            in_window = 0
            for row in rows:
                execution_id = str(row["id"] or "")
                created_ms = _iso_ms(row["created_at"])
                if not execution_id or created_ms is None:
                    gaps.append(
                        {
                            "code": "invalid_ability_execution_row",
                            "dimension": "facet.ability_spawn_executions",
                            "detail": f"id={execution_id!r} created_at={row['created_at']!r}",
                        }
                    )
                    continue
                if created_ms < start_ms or created_ms > now_ms:
                    continue
                in_window += 1
                abilities_raw = _parse_json(row["abilities"])
                abilities = []
                if isinstance(abilities_raw, list):
                    for item in abilities_raw:
                        if not isinstance(item, dict):
                            continue
                        aid = item.get("id") or item.get("ability_id")
                        ver = item.get("version")
                        dig = item.get("digest")
                        if aid and ver and dig:
                            abilities.append(
                                {
                                    "ability_id": str(aid),
                                    "version": str(ver),
                                    "digest": str(dig),
                                }
                            )
                runtime = _parse_json(row["runtime"])
                task = _parse_json(row["task"])
                bucket = datetime.fromtimestamp(created_ms / 1000.0, tz=timezone.utc).astimezone(SH_TZ).date().isoformat()
                outcome = row.get("outcome")
                duration_ms = row.get("duration_ms")
                tokens = row.get("tokens")
                cost_usd = row.get("cost_usd")
                turn_count = row.get("turn_count")
                finished_at = row.get("finished_at")
                error = row.get("error")
                # The source row is mutable at the outcome boundary (snapshot
                # at spawn, outcome/cost later). Keep the spawn-time fact stable
                # and emit a distinct revision fact once outcome metrics exist,
                # so ON CONFLICT DO NOTHING never freezes an outcome-less row.
                outcome_signature = ""
                if outcome is not None or finished_at is not None or error is not None:
                    raw_sig = json.dumps(
                        [outcome, duration_ms, tokens, cost_usd, turn_count, finished_at, error],
                        ensure_ascii=False,
                        default=str,
                    )
                    outcome_signature = ":" + hashlib.sha1(raw_sig.encode("utf-8")).hexdigest()[:12]
                fact_id = f"ability:spawn_execution:{execution_id}{outcome_signature}"
                produced.append(
                    _base_fact(
                        tenant_id=tenant_id,
                        schema_name=ABILITY_SPAWN_EXECUTION_SCHEMA,
                        fact_id=fact_id,
                        source_table="packs.ability_spawn_executions",
                        occurred_ms=created_ms,
                        recorded_at=now_dt,
                        subject_kind="spawn_execution",
                        subject_key=execution_id,
                        dimensions={
                            "bucket": bucket,
                            "harness": str(row["harness"] or "unknown"),
                            "mode": str(row["mode"] or "spawn"),
                            "ability_count": int(row["ability_count"] or 0),
                            "outcome": str(outcome) if outcome is not None else "pending",
                        },
                        payload={
                            "execution_id": execution_id,
                            "mount_id": str(row["mount_id"] or ""),
                            "agent_id": row.get("agent_id"),
                            "task_id": row.get("task_id"),
                            "session_id": row.get("session_id"),
                            "harness": row.get("harness"),
                            "model": row.get("model"),
                            "mode": row.get("mode") or "spawn",
                            "ability_count": int(row["ability_count"] or 0),
                            "ability_set_digest": str(row["ability_set_digest"] or ""),
                            "abilities": abilities,
                            "runtime": runtime if isinstance(runtime, dict) else {},
                            "task": task if isinstance(task, dict) else None,
                            "outcome": outcome,
                            "duration_ms": duration_ms,
                            "tokens": tokens,
                            "cost_usd": cost_usd,
                            "turn_count": turn_count,
                            "finished_at": finished_at,
                            "error": error,
                            "created_at_ms": created_ms,
                            "bucket": bucket,
                        },
                        record_key=execution_id,
                    )
                )
            source_counts["ability_spawn_executions"] = in_window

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
    "ABILITY_RELATION_SCHEMA",
    "ABILITY_SNAPSHOT_SCHEMA",
    "ABILITY_SPAWN_EXECUTION_SCHEMA",
    "COLLECTOR_ID",
    "DECLARED_DIMENSIONS",
    "collect_ability",
]