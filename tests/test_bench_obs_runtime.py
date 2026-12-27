"""Integration tests: bench_obs store, Tide collector/evaluator, kernel API."""

from __future__ import annotations

import os
import uuid
from datetime import date
from urllib.parse import urlparse, urlunparse

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from src.bench.obs import catalog as obs_catalog
from src.bench.obs import query as obs_query
from src.bench.obs import store
from src.bench.obs.collectors.tide import collect_tide
from src.bench.obs.evaluators.tide import DAY_MS, day_start_ms
from src.web.auth import logto
from src.web.deps import get_db
from src.web.kernel_app import create_app as create_kernel_app
from src.web.routes import obs_api

SECRET = "bench-obs-test-secret"
_HEADERS = {
    "x-cloud-gateway-secret": SECRET,
    "x-forwarded-email": "owner@example.com",
    "x-forwarded-groups": "admin",
}
_SOURCE_DDL = [
    """
    CREATE TABLE task_events (
        id BIGSERIAL PRIMARY KEY,
        task_id VARCHAR,
        attempt INTEGER,
        kind VARCHAR,
        detail JSONB,
        at BIGINT
    )
    """,
    """
    CREATE TABLE session_budget (
        session_id TEXT,
        task_id VARCHAR,
        parent_id VARCHAR,
        agent VARCHAR,
        opened_at BIGINT,
        closed_at BIGINT,
        pack VARCHAR,
        close_reason TEXT,
        slot_class TEXT
    )
    """,
]


def _base_dsn() -> str:
    return (
        os.environ.get("database_url")
        or os.environ.get("DATABASE_URL")
        or "postgresql://chengsishi@127.0.0.1:5432/postgres"
    )


def _with_db(dsn: str, name: str) -> str:
    return urlunparse(urlparse(dsn)._replace(path=f"/{name}"))


@pytest.fixture
def temp_db():
    name = f"bench_obs_test_{os.getpid()}_{uuid.uuid4().hex[:8]}"
    admin = psycopg.connect(_with_db(_base_dsn(), "postgres"), autocommit=True)
    try:
        admin.execute(f'CREATE DATABASE "{name}"')
    finally:
        admin.close()
    dsn = _with_db(_base_dsn(), name)
    conn = psycopg.connect(dsn, row_factory=dict_row)
    store.ensure_schema(conn)
    with conn.cursor() as cur:
        for ddl in _SOURCE_DDL:
            cur.execute(ddl)
    conn.commit()
    yield {"name": name, "dsn": dsn, "conn": conn}
    try:
        conn.close()
    finally:
        admin = psycopg.connect(_with_db(_base_dsn(), "postgres"), autocommit=True)
        try:
            admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        finally:
            admin.close()


def _seed_source(dsn: str, day: date = date(2026, 12, 20)):
    start = day_start_ms(day)
    with psycopg.connect(dsn, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO task_events (task_id, attempt, kind, detail, at) VALUES (%s,%s,%s,%s,%s)",
                ("task-A", 1, "task.transition", Jsonb({"from": "running", "to": "done"}), start + 1000),
            )
            cur.execute(
                "INSERT INTO task_events (task_id, attempt, kind, detail, at) VALUES (%s,%s,%s,%s,%s)",
                ("task-A--merge", 1, "task.transition", Jsonb({"to": "done"}), start + 1500),
            )
            cur.execute(
                "INSERT INTO task_events (task_id, attempt, kind, detail, at) VALUES (%s,%s,%s,%s,%s)",
                ("task-B", 1, "task.gate_settled", Jsonb({"verdict": "pass", "checks": [{"id": "ci", "status": "pass"}]}), start + 2000),
            )
            cur.execute(
                "INSERT INTO task_events (task_id, attempt, kind, detail, at) VALUES (%s,%s,%s,%s,%s)",
                ("task-C", 1, "task.gate_settled", Jsonb({"verdict": "fail", "checks": [{"id": "ci", "status": "unknown"}]}), start + 3000),
            )
            cur.execute(
                "INSERT INTO task_events (task_id, attempt, kind, detail, at) VALUES (%s,%s,%s,%s,%s)",
                ("task-B", 1, "task.skip_ci_pending", Jsonb({}), start + 4000),
            )
            sessions = [
                ("s1", "task-A", start + 500, start + 3_600_500, None),
                ("s2", "task-A", start - 1000, start + 1_800_000, "stale_reap"),
                ("s3", "task-B", start + 1000, start + 61_000, "stale_reap"),
                # corrupted row: closed < opened; must be excluded by evaluator
                ("s4", "task-A", start + 2000, 200, None),
            ]
            for row in sessions:
                cur.execute(
                    "INSERT INTO session_budget (session_id, task_id, opened_at, closed_at, close_reason) VALUES (%s,%s,%s,%s,%s)",
                    row,
                )
    return start


def _collect(temp_db, *, days=2, end_date="2026-12-20", now_ms=None):
    start = day_start_ms(date.fromisoformat(end_date))
    now_ms = now_ms if now_ms is not None else start + 2 * DAY_MS
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as obs_conn:
        with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as source_conn:
            result = collect_tide(
                obs_conn,
                source_conn,
                tenant_id="finddata",
                days=days,
                end_date=end_date,
                now_ms=now_ms,
            )
    return result


def test_collect_tide_is_accurate_idempotent_and_handles_zero_denominator(temp_db):
    _seed_source(temp_db["dsn"])
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as conn:
        obs_catalog.publish_seed_catalog(conn)
    result = _collect(temp_db, days=3, end_date="2026-12-20")
    assert result["facts"]["source_rows_seen"]["task_events"] == 5
    assert result["facts"]["source_rows_seen"]["sessions_opened"] == 4
    assert result["facts"]["source_rows_seen"]["sessions_closed"] == 4
    assert result["snapshots"]["total"] == 27
    assert result["snapshots"]["inserted"] == 27

    conn = temp_db["conn"]
    conn.commit()
    day = "2026-12-20"
    expected = {
        "tide.done_cards": 1,
        "tide.sessions": 2,
        "tide.sessions_per_done_card": 2.0,
        "retro.gate_total": 2,
        "retro.gate_pass": 1,
        "retro.gate_pass_code": 100.0,
        "tide.stale_reap": 1,
        "tide.eval.slot_hours_per_card_attributed": 1.5,
        "tide.eval.slot_hours_per_card_attributed_effective": 1.0,
    }
    for defn, exp in expected.items():
        rows = obs_query.list_snapshots(conn, definition_id=defn, from_date=day, to_date=day, tenant_id="finddata")
        assert len(rows) == 1, defn
        assert rows[0]["value"] == pytest.approx(exp), defn
        assert rows[0]["quality"]["status"] == "ok"

    empty_day = "2026-12-18"
    for defn in ("tide.done_cards", "tide.sessions", "retro.gate_total", "retro.gate_pass", "tide.stale_reap"):
        row = obs_query.list_snapshots(conn, definition_id=defn, from_date=empty_day, to_date=empty_day, tenant_id="finddata")[0]
        assert row["value"] == 0
        assert row["quality"]["status"] == "ok"
    for defn in (
        "tide.sessions_per_done_card",
        "retro.gate_pass_code",
        "tide.eval.slot_hours_per_card_attributed",
        "tide.eval.slot_hours_per_card_attributed_effective",
    ):
        row = obs_query.list_snapshots(conn, definition_id=defn, from_date=empty_day, to_date=empty_day, tenant_id="finddata")[0]
        assert row["value"] is None
        assert row["quality"]["status"] == "no_denominator"
        assert row["quality"]["gaps"]

    health = obs_query.health(conn, tenant_id="finddata")
    assert health["status"] == "ok"
    assert health["collectors"][0]["collector_id"] == "tide"

    # Second run without source changes: no duplicate facts, snapshots unchanged.
    facts_before = store.count_facts(conn, "finddata")
    result2 = _collect(temp_db, days=3, end_date="2026-12-20")
    conn.commit()
    assert store.count_facts(conn, "finddata") == facts_before == 13
    assert result2["facts"]["produced"] == {}
    assert result2["snapshots"]["inserted"] == 0
    assert result2["snapshots"]["unchanged"] == 27


def test_obs_kernel_api_reads_definitions_snapshots_timeline_health(temp_db, seeded_db, monkeypatch):
    _seed_source(temp_db["dsn"])
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as conn:
        obs_catalog.publish_seed_catalog(conn)
    result = _collect(temp_db, days=3, end_date="2026-12-20")

    monkeypatch.setenv("AUTH_MODE", "facet")
    monkeypatch.setenv("FACET_GATEWAY_SECRET", SECRET)
    monkeypatch.delenv("CELL_GATEWAY_SECRET", raising=False)
    monkeypatch.delenv("FACET_TRUST_AUTH", raising=False)
    monkeypatch.setattr(
        logto,
        "verify_reachable",
        lambda: (_ for _ in ()).throw(AssertionError("Logto must not be probed")),
    )
    app = create_kernel_app()
    app.dependency_overrides[get_db] = lambda: seeded_db

    def _obs_db():
        conn = store.connect(temp_db["dsn"])
        try:
            yield conn
        finally:
            conn.close()

    app.dependency_overrides[obs_api.get_obs_db] = _obs_db
    with TestClient(app) as client:
        r = client.get("/api/v1/obs/definitions?domain=tide", headers=_HEADERS)
        assert r.status_code == 200, r.text
        body = r.json()
        assert body["catalog_release_id"] == "tide-observation-v1"
        assert body["digest"] == result["catalog"]["digest"]
        assert len(body["definitions"]) == 9

        r = client.get("/api/v1/obs/snapshots", params={"definition": "tide.done_cards", "from": "2026-12-20", "to": "2026-12-20"}, headers=_HEADERS)
        assert r.status_code == 200, r.text
        snaps = r.json()["snapshots"]
        assert len(snaps) == 1
        assert snaps[0]["value"] == 1.0
        assert snaps[0]["quality"]["status"] == "ok"

        r = client.get("/api/v1/obs/timeline", params={"definition": "tide.sessions_per_done_card", "from": "2026-12-19", "to": "2026-12-20"}, headers=_HEADERS)
        assert r.status_code == 200, r.text
        points = r.json()["points"]
        assert [p["bucket"] for p in points] == ["2026-12-19", "2026-12-20"]
        assert points[0]["value"] is None and points[0]["quality"]["status"] == "no_denominator"
        assert points[1]["value"] == 2.0

        r = client.get("/api/v1/obs/health", headers=_HEADERS)
        assert r.status_code == 200, r.text
        assert r.json()["status"] == "ok"

        r = client.get("/api/v1/obs/catalog-release?release_id=tide-observation-v1", headers=_HEADERS)
        assert r.status_code == 200, r.text
        assert r.json()["catalog_release_id"] == "tide-observation-v1"

        r = client.get("/api/v1/obs/definitions")
        assert r.status_code in (401, 403)