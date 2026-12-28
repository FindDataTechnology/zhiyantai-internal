"""PostgreSQL persistence for bench-observation (`bench_obs` database).

Local/dev default: single PostgreSQL instance on 5432, logical isolation by
role + database (`bench_obs` role owns `bench_obs` database). No password is
hardcoded; connection comes from ``BENCH_OBS_DATABASE_URL`` (or
``OBS_DATABASE_URL``), defaulting to local trust auth as user ``bench_obs``.
"""

from __future__ import annotations

import json
import os
from typing import Any, Iterable, Optional

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .contracts import (
    ObsContractError,
    canonical_json,
    digest_of,
    iso_utc,
    parse_ts,
    validate_catalog,
    validate_fact,
    validate_snapshot,
)

OBS_ROLE = "bench_obs"
OBS_DATABASE = "bench_obs"
DEFAULT_OBS_DSN = "postgresql://bench_obs@127.0.0.1:5432/bench_obs"
DEFAULT_ADMIN_DSN = "postgresql://chengsishi@127.0.0.1:5432/postgres"

DDL = [
    """
    CREATE TABLE IF NOT EXISTS obs_catalog_releases (
        catalog_release_id TEXT NOT NULL,
        catalog_id TEXT NOT NULL,
        version TEXT NOT NULL,
        digest TEXT NOT NULL,
        payload JSONB NOT NULL,
        source TEXT NOT NULL DEFAULT 'seed',
        published_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        PRIMARY KEY (catalog_release_id, digest)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS obs_fact_events (
        fact_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        event_id TEXT NOT NULL,
        schema_name TEXT NOT NULL,
        schema_version INTEGER NOT NULL DEFAULT 1,
        occurred_at TIMESTAMPTZ NOT NULL,
        recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        owner JSONB NOT NULL,
        source JSONB NOT NULL,
        subject JSONB NOT NULL,
        dimensions JSONB NOT NULL DEFAULT '{}'::jsonb,
        payload JSONB NOT NULL,
        evidence_refs JSONB NOT NULL DEFAULT '[]'::jsonb,
        PRIMARY KEY (tenant_id, fact_id),
        UNIQUE (tenant_id, event_id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_obs_fact_events_schema_time ON obs_fact_events (tenant_id, schema_name, occurred_at)",
    "CREATE INDEX IF NOT EXISTS idx_obs_fact_events_subject ON obs_fact_events (tenant_id, subject)",
    """
    CREATE TABLE IF NOT EXISTS obs_metric_snapshots (
        snapshot_id TEXT NOT NULL,
        revision INTEGER NOT NULL CHECK (revision >= 1),
        definition_id TEXT NOT NULL,
        definition_version INTEGER NOT NULL,
        catalog_digest TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        window_start TIMESTAMPTZ NOT NULL,
        window_end TIMESTAMPTZ NOT NULL,
        bucket TEXT NOT NULL,
        cohort_key TEXT NOT NULL,
        value DOUBLE PRECISION,
        numerator DOUBLE PRECISION,
        denominator DOUBLE PRECISION,
        sample_count INTEGER NOT NULL DEFAULT 0,
        quality JSONB NOT NULL,
        source_reconciliation JSONB NOT NULL,
        dimensions JSONB NOT NULL,
        computed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        payload JSONB NOT NULL,
        invalidated_at TIMESTAMPTZ,
        invalidation_reason TEXT,
        PRIMARY KEY (tenant_id, snapshot_id, revision)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_obs_snapshots_def_bucket ON obs_metric_snapshots (tenant_id, definition_id, bucket, revision DESC)",
    "CREATE INDEX IF NOT EXISTS idx_obs_snapshots_bucket ON obs_metric_snapshots (tenant_id, bucket)",
    """
    CREATE OR REPLACE VIEW obs_metric_snapshots_latest AS
    SELECT DISTINCT ON (tenant_id, snapshot_id) *
    FROM obs_metric_snapshots
    WHERE invalidated_at IS NULL
    ORDER BY tenant_id, snapshot_id, revision DESC
    """,
    """
    CREATE TABLE IF NOT EXISTS obs_ingest_checkpoints (
        tenant_id TEXT NOT NULL,
        collector_id TEXT NOT NULL,
        source_key TEXT NOT NULL,
        watermark_at TIMESTAMPTZ,
        high_watermark TEXT,
        checkpoint_value JSONB NOT NULL DEFAULT '{}'::jsonb,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        PRIMARY KEY (tenant_id, collector_id, source_key)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS obs_collector_health (
        run_id TEXT PRIMARY KEY,
        collector_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        started_at TIMESTAMPTZ NOT NULL,
        finished_at TIMESTAMPTZ NOT NULL,
        status TEXT NOT NULL,
        facts_written BIGINT NOT NULL DEFAULT 0,
        declared_dimensions JSONB NOT NULL DEFAULT '[]'::jsonb,
        produced_dimensions JSONB NOT NULL DEFAULT '[]'::jsonb,
        gaps JSONB NOT NULL DEFAULT '[]'::jsonb,
        source_reconciliation JSONB NOT NULL DEFAULT '{}'::jsonb,
        catalog_digest TEXT,
        collector_version TEXT NOT NULL DEFAULT '0.1.0',
        late_arrival_detected BOOLEAN NOT NULL DEFAULT FALSE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_obs_health_collector_time ON obs_collector_health (tenant_id, collector_id, finished_at DESC)",
]


def obs_dsn() -> str:
    return (
        os.environ.get("BENCH_OBS_DATABASE_URL")
        or os.environ.get("OBS_DATABASE_URL")
        or DEFAULT_OBS_DSN
    )


def admin_dsn() -> str:
    return (
        os.environ.get("BENCH_OBS_ADMIN_DATABASE_URL")
        or os.environ.get("OBS_ADMIN_DATABASE_URL")
        or DEFAULT_ADMIN_DSN
    )


def connect(dsn: Optional[str] = None) -> psycopg.Connection:
    return psycopg.connect(dsn or obs_dsn(), row_factory=dict_row)


def ensure_schema(conn: psycopg.Connection) -> None:
    with conn.cursor() as cur:
        for statement in DDL:
            cur.execute(statement)


def bootstrap_role_and_database(*, admin_url: Optional[str] = None, obs_url: Optional[str] = None) -> dict[str, Any]:
    """Create the logical role + database (idempotent) and apply DDL."""
    admin_url = admin_url or admin_dsn()
    obs_url = obs_url or obs_dsn()
    with psycopg.connect(admin_url, autocommit=True, row_factory=dict_row) as admin:
        with admin.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (OBS_ROLE,))
            role_created = cur.rowcount == 0
            if role_created:
                cur.execute(f"CREATE ROLE {OBS_ROLE} LOGIN")
            else:
                cur.execute(f"ALTER ROLE {OBS_ROLE} LOGIN")
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (OBS_DATABASE,))
            db_created = cur.rowcount == 0
            if db_created:
                cur.execute(f"CREATE DATABASE {OBS_DATABASE} OWNER {OBS_ROLE}")
    with connect(obs_url) as conn:
        ensure_schema(conn)
    return {"role": OBS_ROLE, "database": OBS_DATABASE, "role_created": role_created, "database_created": db_created}


def publish_catalog_release(
    conn: psycopg.Connection,
    payload: dict[str, Any],
    *,
    source: str = "seed",
) -> dict[str, Any]:
    validate_catalog(payload)
    digest = digest_of(payload)
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO obs_catalog_releases (catalog_release_id, catalog_id, version, digest, payload, source)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (catalog_release_id, digest) DO NOTHING
            RETURNING catalog_release_id, digest, published_at
            """,
            (
                payload["catalog_release_id"],
                payload["catalog_id"],
                payload["version"],
                digest,
                Jsonb(payload),
                source,
            ),
        )
        inserted = cur.fetchone()
        if inserted is None:
            cur.execute(
                "SELECT catalog_release_id, digest, published_at FROM obs_catalog_releases WHERE catalog_release_id = %s AND digest = %s",
                (payload["catalog_release_id"], digest),
            )
            row = cur.fetchone()
            created = False
        else:
            row = inserted
            created = True
    return {
        "catalog_id": payload["catalog_id"],
        "catalog_release_id": payload["catalog_release_id"],
        "version": payload["version"],
        "digest": digest,
        "inserted": created,
        "published_at": iso_utc(row["published_at"]),
    }


def latest_catalog(conn: psycopg.Connection, catalog_id: Optional[str] = None) -> Optional[dict[str, Any]]:
    if catalog_id:
        rows = latest_catalogs(conn, catalog_id=catalog_id)
        return rows[0] if rows else None
    rows = latest_catalogs(conn)
    return rows[0] if rows else None


def latest_catalogs(conn: psycopg.Connection, *, catalog_id: Optional[str] = None) -> list[dict[str, Any]]:
    """Return the latest release per catalog_id (optionally one catalog)."""
    params: tuple[Any, ...] = ()
    where = ""
    if catalog_id:
        where = "WHERE catalog_id = %s"
        params = (catalog_id,)
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT DISTINCT ON (catalog_id)
                   catalog_release_id, catalog_id, version, digest, payload, source, published_at
            FROM obs_catalog_releases
            {where}
            ORDER BY catalog_id, published_at DESC, digest DESC
            """,
            params,
        )
        rows = cur.fetchall()
    for row in rows:
        row["published_at"] = iso_utc(row["published_at"])
    rows.sort(key=lambda r: (r["published_at"], r["catalog_id"]), reverse=True)
    return rows


def get_catalog_release(conn: psycopg.Connection, release_id: str) -> Optional[dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT catalog_release_id, catalog_id, version, digest, payload, source, published_at
            FROM obs_catalog_releases
            WHERE catalog_release_id = %s
            ORDER BY published_at DESC, digest DESC
            LIMIT 1
            """,
            (release_id,),
        )
        row = cur.fetchone()
    if not row:
        return None
    row["published_at"] = iso_utc(row["published_at"])
    return row


def _fact_row(fact: dict[str, Any]) -> tuple:
    return (
        fact["fact_id"],
        fact["tenant_id"],
        fact["event_id"],
        fact["schema_name"],
        fact.get("schema_version", 1),
        fact["occurred_at"],
        fact["recorded_at"],
        Jsonb(fact["owner"]),
        Jsonb(fact["source"]),
        Jsonb(fact["subject"]),
        Jsonb(fact.get("dimensions", {})),
        Jsonb(fact["payload"]),
        Jsonb(fact.get("evidence_refs", [])),
    )


_FACT_SQL = """
INSERT INTO obs_fact_events (
    fact_id, tenant_id, event_id, schema_name, schema_version, occurred_at, recorded_at,
    owner, source, subject, dimensions, payload, evidence_refs
) VALUES (
    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
)
ON CONFLICT (tenant_id, fact_id) DO NOTHING
"""


def insert_facts(conn: psycopg.Connection, facts: Iterable[dict[str, Any]], *, validate: bool = True) -> int:
    rows = []
    for fact in facts:
        if validate:
            validate_fact(fact)
        if "fact_id" not in fact:
            fact = dict(fact)
            fact["fact_id"] = f"{fact['schema_name']}:{fact['event_id']}"
        fact.setdefault("recorded_at", fact["occurred_at"])
        fact.setdefault("tenant_id", "finddata")
        rows.append(_fact_row(fact))
    if not rows:
        return 0
    with conn.cursor() as cur:
        cur.executemany(_FACT_SQL, rows)
    return len(rows)


def count_facts(conn: psycopg.Connection, tenant_id: str) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) AS n FROM obs_fact_events WHERE tenant_id = %s", (tenant_id,))
        return int(cur.fetchone()["n"])


def _num_for_signature(value: Any) -> Optional[float]:
    if value is None:
        return None
    return float(value)


def _snapshot_signature(row: dict[str, Any]) -> str:
    return canonical_json(
        {
            "value": _num_for_signature(row.get("value")),
            "numerator": _num_for_signature(row.get("numerator")),
            "denominator": _num_for_signature(row.get("denominator")),
            "sample_count": int(row.get("sample_count") or 0),
            "quality": row.get("quality"),
            "catalog_digest": row.get("catalog_digest"),
            "definition_version": int(row.get("definition_version") or 0),
        }
    )


def insert_snapshot_if_changed(conn: psycopg.Connection, snapshot: dict[str, Any]) -> dict[str, Any]:
    validate_snapshot(snapshot)
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT revision, value, numerator, denominator, sample_count, quality,
                   catalog_digest, definition_version
            FROM obs_metric_snapshots
            WHERE tenant_id = %s AND snapshot_id = %s
            ORDER BY revision DESC
            LIMIT 1
            """,
            (snapshot["tenant_id"], snapshot["snapshot_id"]),
        )
        latest = cur.fetchone()
        if latest and _snapshot_signature(latest) == _snapshot_signature(snapshot):
            return {
                "inserted": False,
                "snapshot_id": snapshot["snapshot_id"],
                "revision": latest["revision"],
                "definition_id": snapshot["definition_id"],
                "bucket": snapshot["bucket"],
            }
        revision = (latest["revision"] + 1) if latest else 1
        # A new catalog digest / definition version creates a new snapshot_id
        # for the same logical cell; keep one active series, never expose both.
        cur.execute(
            """
            UPDATE obs_metric_snapshots
               SET invalidated_at = now(),
                   invalidation_reason = 'superseded_by_same_cell_snapshot'
             WHERE tenant_id = %s
               AND definition_id = %s
               AND bucket = %s
               AND cohort_key = %s
               AND snapshot_id <> %s
               AND invalidated_at IS NULL
            """,
            (
                snapshot["tenant_id"],
                snapshot["definition_id"],
                snapshot["bucket"],
                snapshot["cohort_key"],
                snapshot["snapshot_id"],
            ),
        )
        stored = dict(snapshot)
        stored["revision"] = revision
        cur.execute(
            """
            INSERT INTO obs_metric_snapshots (
                snapshot_id, revision, definition_id, definition_version, catalog_digest,
                tenant_id, window_start, window_end, bucket, cohort_key,
                value, numerator, denominator, sample_count, quality,
                source_reconciliation, dimensions, computed_at, payload
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s, %s, %s, %s
            )
            """,
            (
                stored["snapshot_id"],
                revision,
                stored["definition_id"],
                stored["definition_version"],
                stored["catalog_digest"],
                stored["tenant_id"],
                parse_ts(stored["window_start"]),
                parse_ts(stored["window_end"]),
                stored["bucket"],
                stored["cohort_key"],
                stored.get("value"),
                stored.get("numerator"),
                stored.get("denominator"),
                stored.get("sample_count", 0),
                Jsonb(stored["quality"]),
                Jsonb(stored["source_reconciliation"]),
                Jsonb(stored["dimensions"]),
                parse_ts(stored.get("computed_at")),
                Jsonb(stored["payload"]),
            ),
        )
    return {
        "inserted": True,
        "snapshot_id": stored["snapshot_id"],
        "revision": revision,
        "definition_id": stored["definition_id"],
        "bucket": stored["bucket"],
    }


def get_checkpoint(
    conn: psycopg.Connection, tenant_id: str, collector_id: str, source_key: str
) -> Optional[dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT checkpoint_value, watermark_at, high_watermark, updated_at
            FROM obs_ingest_checkpoints
            WHERE tenant_id = %s AND collector_id = %s AND source_key = %s
            """,
            (tenant_id, collector_id, source_key),
        )
        row = cur.fetchone()
    if not row:
        return None
    if row.get("watermark_at") is not None:
        row["watermark_at"] = iso_utc(row["watermark_at"])
    if row.get("updated_at") is not None:
        row["updated_at"] = iso_utc(row["updated_at"])
    return row


def set_checkpoint(
    conn: psycopg.Connection,
    tenant_id: str,
    collector_id: str,
    source_key: str,
    *,
    checkpoint_value: dict[str, Any],
    watermark_at: Any = None,
    high_watermark: Optional[str] = None,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO obs_ingest_checkpoints (
                tenant_id, collector_id, source_key, watermark_at, high_watermark, checkpoint_value, updated_at
            ) VALUES (%s, %s, %s, %s, %s, %s, now())
            ON CONFLICT (tenant_id, collector_id, source_key) DO UPDATE SET
                watermark_at = EXCLUDED.watermark_at,
                high_watermark = EXCLUDED.high_watermark,
                checkpoint_value = EXCLUDED.checkpoint_value,
                updated_at = now()
            """,
            (
                tenant_id,
                collector_id,
                source_key,
                parse_ts(watermark_at) if watermark_at else None,
                high_watermark,
                Jsonb(checkpoint_value),
            ),
        )


def write_health(conn: psycopg.Connection, health: dict[str, Any]) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO obs_collector_health (
                run_id, collector_id, tenant_id, started_at, finished_at, status,
                facts_written, declared_dimensions, produced_dimensions, gaps,
                source_reconciliation, catalog_digest, collector_version, late_arrival_detected
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                health["run_id"],
                health["collector_id"],
                health["tenant_id"],
                parse_ts(health["started_at"]),
                parse_ts(health["finished_at"]),
                health["status"],
                health.get("facts_written", 0),
                Jsonb(health.get("declared_dimensions", [])),
                Jsonb(health.get("produced_dimensions", [])),
                Jsonb(health.get("gaps", [])),
                Jsonb(health.get("source_reconciliation", {})),
                health.get("catalog_digest"),
                health.get("collector_version", "0.1.0"),
                bool(health.get("late_arrival_detected", False)),
            ),
        )


def latest_health(conn: psycopg.Connection, tenant_id: Optional[str] = None) -> list[dict[str, Any]]:
    with conn.cursor() as cur:
        if tenant_id:
            cur.execute(
                """
                SELECT DISTINCT ON (collector_id) *
                FROM obs_collector_health
                WHERE tenant_id = %s
                ORDER BY collector_id, finished_at DESC
                """,
                (tenant_id,),
            )
        else:
            cur.execute(
                """
                SELECT DISTINCT ON (collector_id) *
                FROM obs_collector_health
                ORDER BY collector_id, finished_at DESC
                """
            )
        rows = cur.fetchall()
    result = []
    for row in rows:
        row["started_at"] = iso_utc(row["started_at"])
        row["finished_at"] = iso_utc(row["finished_at"])
        result.append(row)
    return result


__all__ = [
    "OBS_ROLE",
    "OBS_DATABASE",
    "connect",
    "ensure_schema",
    "bootstrap_role_and_database",
    "publish_catalog_release",
    "latest_catalog",
    "latest_catalogs",
    "get_catalog_release",
    "insert_facts",
    "count_facts",
    "insert_snapshot_if_changed",
    "get_checkpoint",
    "set_checkpoint",
    "write_health",
    "latest_health",
]