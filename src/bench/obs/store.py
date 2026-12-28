"""PostgreSQL persistence for bench-observation (`bench_obs` database).

Local/dev default: single PostgreSQL instance on 5432, logical isolation by
role + database (`bench_obs` role owns `bench_obs` database). No password is
hardcoded; connection comes from ``BENCH_OBS_DATABASE_URL`` (or
``OBS_DATABASE_URL``), defaulting to local trust auth as user ``bench_obs``.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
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
DEFAULT_TENANT = "finddata"
TENANT_SETTING = "bench_obs.tenant_id"
RLS_TENANT_TABLES = (
    "obs_fact_events",
    "obs_metric_snapshots",
    "obs_ingest_checkpoints",
    "obs_collector_health",
    "obs_retention_policies",
    "obs_deletion_audit",
)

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
    """
    CREATE TABLE IF NOT EXISTS obs_retention_policies (
        tenant_id TEXT PRIMARY KEY,
        facts_days INTEGER CHECK (facts_days IS NULL OR facts_days >= 0),
        snapshots_days INTEGER CHECK (snapshots_days IS NULL OR snapshots_days >= 0),
        health_days INTEGER CHECK (health_days IS NULL OR health_days >= 0),
        checkpoints_days INTEGER CHECK (checkpoints_days IS NULL OR checkpoints_days >= 0),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS obs_deletion_audit (
        audit_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        tenant_id TEXT NOT NULL,
        action TEXT NOT NULL,
        cutoff TIMESTAMPTZ,
        deleted_count BIGINT NOT NULL DEFAULT 0,
        counts JSONB NOT NULL DEFAULT '{}'::jsonb,
        digest TEXT NOT NULL,
        metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
        created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_obs_deletion_audit_tenant_time ON obs_deletion_audit (tenant_id, created_at DESC)",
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


def set_tenant(conn: psycopg.Connection, tenant_id: str) -> str:
    """Bind the connection's RLS tenant context for subsequent statements.

    RLS policies on all tenant-scoped tables read ``bench_obs.tenant_id``.
    Setting it session-level (not transaction-local) makes the binding stable
    across implicit transactions on one connection; callers that reuse a
    connection for another tenant must call this again (the query helpers do).
    """
    if not isinstance(tenant_id, str) or not tenant_id.strip():
        raise ValueError("tenant_id must be a non-empty string")
    tenant = tenant_id.strip()
    with conn.cursor() as cur:
        cur.execute("SELECT set_config(%s, %s, false)", (TENANT_SETTING, tenant))
    return tenant


def current_tenant(conn: psycopg.Connection) -> Optional[str]:
    """Return the connection's current RLS tenant context, if set."""
    with conn.cursor() as cur:
        cur.execute("SELECT current_setting(%s, true) AS tenant", (TENANT_SETTING,))
        row = cur.fetchone()
    value = row.get("tenant") if isinstance(row, dict) else (row[0] if row else None)
    return value or None


def connect(dsn: Optional[str] = None, tenant_id: Optional[str] = None) -> psycopg.Connection:
    conn = psycopg.connect(dsn or obs_dsn(), row_factory=dict_row)
    set_tenant(conn, tenant_id or os.environ.get("BENCH_OBS_TENANT") or DEFAULT_TENANT)
    return conn


def ensure_schema(conn: psycopg.Connection) -> None:
    with conn.cursor() as cur:
        for statement in DDL:
            cur.execute(statement)
        # Tenant isolation is enforced by PostgreSQL itself (defense in depth
        # on top of the explicit tenant_id predicates in every query). FORCE
        # makes it apply to the table owner too; the bench_obs role is not a
        # superuser and has no BYPASSRLS, so a missing tenant setting fails
        # closed (current_setting(..., true) -> NULL -> zero rows).
        for table in RLS_TENANT_TABLES:
            cur.execute(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")
            cur.execute(f"ALTER TABLE {table} FORCE ROW LEVEL SECURITY")
            cur.execute(
                f"""
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM pg_policies
                        WHERE schemaname = 'public'
                          AND tablename = '{table}'
                          AND policyname = 'obs_tenant_isolation'
                    ) THEN
                        CREATE POLICY obs_tenant_isolation ON {table}
                            USING (tenant_id = current_setting('{TENANT_SETTING}', true))
                            WITH CHECK (tenant_id = current_setting('{TENANT_SETTING}', true));
                    END IF;
                END $$
                """
            )
        cur.execute("ALTER VIEW obs_metric_snapshots_latest SET (security_invoker = true)")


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
        # Catalog releases are immutable: the same catalog release/version
        # must never silently change meaning under an existing digest/id.
        # (Legacy duplicate rows created before this guard remain readable;
        # new conflicts are rejected and require a new version/release id.)
        cur.execute(
            """
            SELECT catalog_release_id, catalog_id, version, digest
            FROM obs_catalog_releases
            WHERE catalog_release_id = %s
               OR (catalog_id = %s AND version = %s)
            """,
            (
                payload["catalog_release_id"],
                payload["catalog_id"],
                payload["version"],
            ),
        )
        existing = cur.fetchall()
        conflicts = [row["digest"] for row in existing if row["digest"] != digest]
        if conflicts:
            raise ObsContractError(
                "catalog_release_immutable_conflict: "
                f"{payload['catalog_id']} version={payload['version']} "
                f"release_id={payload['catalog_release_id']} already published with "
                f"different digest(s) {conflicts}; bump version and catalog_release_id instead"
            )
        cur.execute(
            """
            INSERT INTO obs_catalog_releases (catalog_release_id, catalog_id, version, digest, payload, source, published_at)
            VALUES (%s, %s, %s, %s, %s, %s, clock_timestamp())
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
    tenants: set[str] = set()
    for fact in facts:
        if validate:
            validate_fact(fact)
        if "fact_id" not in fact:
            fact = dict(fact)
            fact["fact_id"] = f"{fact['schema_name']}:{fact['event_id']}"
        fact.setdefault("recorded_at", fact["occurred_at"])
        fact.setdefault("tenant_id", "finddata")
        tenants.add(str(fact["tenant_id"]))
        rows.append(_fact_row(fact))
    if not rows:
        return 0
    if len(tenants) != 1:
        raise ObsContractError(
            f"insert_facts requires a single tenant per batch for RLS safety; got {sorted(tenants)}"
        )
    set_tenant(conn, next(iter(tenants)))
    with conn.cursor() as cur:
        cur.executemany(_FACT_SQL, rows)
    return len(rows)


def count_facts(conn: psycopg.Connection, tenant_id: str) -> int:
    set_tenant(conn, tenant_id)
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
            "dimensions": row.get("dimensions"),
            "catalog_digest": row.get("catalog_digest"),
            "definition_version": int(row.get("definition_version") or 0),
        }
    )


def insert_snapshot_if_changed(conn: psycopg.Connection, snapshot: dict[str, Any]) -> dict[str, Any]:
    validate_snapshot(snapshot)
    set_tenant(conn, snapshot["tenant_id"])
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT revision, value, numerator, denominator, sample_count, quality,
                   dimensions, catalog_digest, definition_version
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


def invalidate_other_cell_snapshots(
    conn: psycopg.Connection,
    *,
    tenant_id: str,
    definition_id: str,
    bucket: str,
    keep_snapshot_ids: Iterable[str],
    reason: str = "superseded_by_canonical_cell_snapshot",
) -> int:
    """Invalidate active snapshots in one logical (definition, bucket) cell.

    ``insert_snapshot_if_changed`` only supersedes snapshots sharing the same
    ``cohort_key``.  Some sources (notably Collab, whose source CLI computes
    every metric over a global requested window) can emit multiple cohort keys
    for the same definition/day; this helper keeps the canonical snapshot id
    and marks all other active variants invalidated so readers never see two
    conflicting values for one logical cell.
    """
    keep = [str(value) for value in keep_snapshot_ids if value]
    set_tenant(conn, tenant_id)
    with conn.cursor() as cur:
        if keep:
            cur.execute(
                """
                UPDATE obs_metric_snapshots
                   SET invalidated_at = now(),
                       invalidation_reason = %s
                 WHERE tenant_id = %s
                   AND definition_id = %s
                   AND bucket = %s
                   AND invalidated_at IS NULL
                   AND NOT (snapshot_id = ANY(%s))
                """,
                (reason, tenant_id, definition_id, bucket, keep),
            )
        else:
            cur.execute(
                """
                UPDATE obs_metric_snapshots
                   SET invalidated_at = now(),
                       invalidation_reason = %s
                 WHERE tenant_id = %s
                   AND definition_id = %s
                   AND bucket = %s
                   AND invalidated_at IS NULL
                """,
                (reason, tenant_id, definition_id, bucket),
            )
        return int(cur.rowcount or 0)


def get_checkpoint(
    conn: psycopg.Connection, tenant_id: str, collector_id: str, source_key: str
) -> Optional[dict[str, Any]]:
    set_tenant(conn, tenant_id)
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
    set_tenant(conn, tenant_id)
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
    set_tenant(conn, health["tenant_id"])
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
    if tenant_id:
        set_tenant(conn, tenant_id)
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


def _parse_retention_days(value: Any, name: str) -> Optional[int]:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ObsContractError(f"{name} must be a non-negative integer or null")
    if value < 0:
        raise ObsContractError(f"{name} must be a non-negative integer or null")
    return value


def set_retention_policy(
    conn: psycopg.Connection,
    tenant_id: str,
    *,
    facts_days: Optional[int] = None,
    snapshots_days: Optional[int] = None,
    health_days: Optional[int] = None,
    checkpoints_days: Optional[int] = None,
) -> dict[str, Any]:
    """Create or replace a tenant's retention TTLs (``None`` = keep forever)."""
    if not isinstance(tenant_id, str) or not tenant_id.strip():
        raise ObsContractError("tenant_id must be a non-empty string")
    tenant = tenant_id.strip()
    policy = {
        "tenant_id": tenant,
        "facts_days": _parse_retention_days(facts_days, "facts_days"),
        "snapshots_days": _parse_retention_days(snapshots_days, "snapshots_days"),
        "health_days": _parse_retention_days(health_days, "health_days"),
        "checkpoints_days": _parse_retention_days(checkpoints_days, "checkpoints_days"),
    }
    set_tenant(conn, tenant)
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO obs_retention_policies (
                tenant_id, facts_days, snapshots_days, health_days, checkpoints_days, updated_at
            )
            VALUES (%s, %s, %s, %s, %s, now())
            ON CONFLICT (tenant_id) DO UPDATE SET
                facts_days = EXCLUDED.facts_days,
                snapshots_days = EXCLUDED.snapshots_days,
                health_days = EXCLUDED.health_days,
                checkpoints_days = EXCLUDED.checkpoints_days,
                updated_at = now()
            RETURNING tenant_id, facts_days, snapshots_days, health_days, checkpoints_days, updated_at
            """,
            (
                tenant,
                policy["facts_days"],
                policy["snapshots_days"],
                policy["health_days"],
                policy["checkpoints_days"],
            ),
        )
        row = cur.fetchone()
    row["updated_at"] = iso_utc(row["updated_at"])
    return row


def get_retention_policy(conn: psycopg.Connection, tenant_id: str) -> Optional[dict[str, Any]]:
    if not isinstance(tenant_id, str) or not tenant_id.strip():
        raise ObsContractError("tenant_id must be a non-empty string")
    tenant = tenant_id.strip()
    set_tenant(conn, tenant)
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT tenant_id, facts_days, snapshots_days, health_days, checkpoints_days, updated_at
            FROM obs_retention_policies
            WHERE tenant_id = %s
            """,
            (tenant,),
        )
        row = cur.fetchone()
    if row:
        row["updated_at"] = iso_utc(row["updated_at"])
    return row


def _record_deletion_audit(
    conn: psycopg.Connection,
    *,
    tenant_id: str,
    action: str,
    cutoff: Optional[datetime],
    counts: dict[str, int],
    metadata: dict[str, Any],
    deleted_count: Optional[int] = None,
) -> dict[str, Any]:
    total = int(sum(int(v) for v in counts.values())) if deleted_count is None else int(deleted_count)
    digest = digest_of(
        {
            "tenant_id": tenant_id,
            "action": action,
            "cutoff": iso_utc(cutoff) if cutoff else None,
            "counts": counts,
            "metadata": metadata,
        }
    )
    set_tenant(conn, tenant_id)
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO obs_deletion_audit (
                tenant_id, action, cutoff, deleted_count, counts, digest, metadata
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            RETURNING audit_id, tenant_id, action, cutoff, deleted_count, counts, digest, metadata, created_at
            """,
            (
                tenant_id,
                action,
                cutoff,
                total,
                Jsonb(counts),
                digest,
                Jsonb(metadata),
            ),
        )
        row = cur.fetchone()
    row["cutoff"] = iso_utc(row["cutoff"]) if row["cutoff"] else None
    row["created_at"] = iso_utc(row["created_at"])
    return row


def prune_retention(
    conn: psycopg.Connection,
    tenant_id: str,
    *,
    now: Optional[datetime] = None,
    dry_run: bool = True,
) -> dict[str, Any]:
    """Delete rows older than the tenant's retention TTLs and audited.

    ``dry_run=True`` only counts matching rows. Audit rows never store row
    contents, only per-table counts / cutoffs / policy digest inputs.
    """
    tenant = tenant_id.strip()
    policy = get_retention_policy(conn, tenant)
    if policy is None:
        raise ObsContractError(
            f"no retention policy configured for tenant {tenant}; set one before pruning"
        )
    now_dt = now or datetime.now(timezone.utc)
    if now_dt.tzinfo is None:
        now_dt = now_dt.replace(tzinfo=timezone.utc)
    table_specs = [
        ("facts", "obs_fact_events", "occurred_at", policy["facts_days"], "facts_days"),
        ("snapshots", "obs_metric_snapshots", "computed_at", policy["snapshots_days"], "snapshots_days"),
        ("health", "obs_collector_health", "finished_at", policy["health_days"], "health_days"),
        ("checkpoints", "obs_ingest_checkpoints", "updated_at", policy["checkpoints_days"], "checkpoints_days"),
    ]
    cutoffs: dict[str, str] = {}
    counts: dict[str, int] = {}
    set_tenant(conn, tenant)
    for name, table, time_col, days, policy_key in table_specs:
        if days is None:
            counts[name] = 0
            continue
        cutoff = now_dt - timedelta(days=int(days))
        cutoffs[name] = iso_utc(cutoff)
        with conn.cursor() as cur:
            if dry_run:
                cur.execute(
                    f"SELECT count(*) AS n FROM {table} WHERE tenant_id = %s AND {time_col} < %s",
                    (tenant, cutoff),
                )
                counts[name] = int(cur.fetchone()["n"])
            else:
                cur.execute(
                    f"DELETE FROM {table} WHERE tenant_id = %s AND {time_col} < %s RETURNING 1",
                    (tenant, cutoff),
                )
                counts[name] = len(cur.fetchall())
    cutoff_values = [datetime.fromisoformat(v.replace("Z", "+00:00")) for v in cutoffs.values()]
    audit_cutoff = max(cutoff_values) if cutoff_values else None
    metadata = {
        "dry_run": bool(dry_run),
        "policy": {
            "facts_days": policy["facts_days"],
            "snapshots_days": policy["snapshots_days"],
            "health_days": policy["health_days"],
            "checkpoints_days": policy["checkpoints_days"],
        },
        "cutoffs": cutoffs,
        "total": int(sum(counts.values())),
    }
    action = "prune_retention_dry_run" if dry_run else "prune_retention"
    audit = _record_deletion_audit(
        conn,
        tenant_id=tenant,
        action=action,
        cutoff=audit_cutoff,
        counts=counts,
        metadata=metadata,
        deleted_count=0 if dry_run else None,
    )
    return {
        "tenant_id": tenant,
        "action": action,
        "dry_run": bool(dry_run),
        "counts": counts,
        "total": metadata["total"],
        "cutoffs": cutoffs,
        "policy": metadata["policy"],
        "audit": audit,
    }


def delete_tenant(
    conn: psycopg.Connection,
    tenant_id: str,
    *,
    confirm: str,
    audit_metadata: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """Delete all tenant-scoped obs rows after explicit ``confirm == tenant_id``.

    Deletion is audited with counts only (``obs_deletion_audit``); audit rows
    remain as the deletion record and are not removed by this operation.
    """
    if not isinstance(tenant_id, str) or not tenant_id.strip():
        raise ObsContractError("tenant_id must be a non-empty string")
    tenant = tenant_id.strip()
    if confirm != tenant:
        raise ObsContractError(
            f"delete_tenant requires confirm to exactly equal tenant_id ({tenant!r}); got {confirm!r}"
        )
    set_tenant(conn, tenant)
    counts: dict[str, int] = {}
    tables = [
        ("facts", "obs_fact_events"),
        ("snapshots", "obs_metric_snapshots"),
        ("checkpoints", "obs_ingest_checkpoints"),
        ("health", "obs_collector_health"),
        ("retention_policies", "obs_retention_policies"),
    ]
    with conn.cursor() as cur:
        for name, table in tables:
            cur.execute(f"DELETE FROM {table} WHERE tenant_id = %s RETURNING 1", (tenant,))
            counts[name] = len(cur.fetchall())
    metadata = {"confirm_matched": True}
    if audit_metadata:
        metadata["details"] = audit_metadata
    audit = _record_deletion_audit(
        conn,
        tenant_id=tenant,
        action="delete_tenant",
        cutoff=datetime.now(timezone.utc),
        counts=counts,
        metadata=metadata,
    )
    return {
        "tenant_id": tenant,
        "action": "delete_tenant",
        "counts": counts,
        "total": int(sum(counts.values())),
        "audit": audit,
    }


def list_deletion_audit(
    conn: psycopg.Connection, tenant_id: str, *, limit: int = 20
) -> list[dict[str, Any]]:
    if not isinstance(tenant_id, str) or not tenant_id.strip():
        raise ObsContractError("tenant_id must be a non-empty string")
    tenant = tenant_id.strip()
    set_tenant(conn, tenant)
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT audit_id, tenant_id, action, cutoff, deleted_count, counts, digest, metadata, created_at
            FROM obs_deletion_audit
            WHERE tenant_id = %s
            ORDER BY audit_id DESC
            LIMIT %s
            """,
            (tenant, max(1, min(200, int(limit)))),
        )
        rows = cur.fetchall()
    for row in rows:
        row["cutoff"] = iso_utc(row["cutoff"]) if row["cutoff"] else None
        row["created_at"] = iso_utc(row["created_at"])
    return rows


__all__ = [
    "OBS_ROLE",
    "OBS_DATABASE",
    "DEFAULT_TENANT",
    "TENANT_SETTING",
    "connect",
    "set_tenant",
    "current_tenant",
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
    "set_retention_policy",
    "get_retention_policy",
    "prune_retention",
    "delete_tenant",
    "list_deletion_audit",
]