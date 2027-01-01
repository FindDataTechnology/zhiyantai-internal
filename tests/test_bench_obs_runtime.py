"""Integration tests: bench_obs store, Tide collector/evaluator, kernel API."""

from __future__ import annotations

import json
import hashlib
import os
import uuid
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import urlparse, urlunparse

import psycopg
import psycopg.errors
import pytest
from psycopg import sql
from fastapi.testclient import TestClient
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from src.bench.obs import catalog as obs_catalog
from src.bench.obs import export as obs_export
from src.bench.obs import query as obs_query
from src.bench.obs import store
from src.bench.obs import training_loop as obs_loop
from src.bench.obs.collectors.facet_metrics import collect_facet_metrics
from src.bench.obs.collectors.tide import collect_tide
from src.bench.obs.collectors.decisions import collect_decisions
from src.bench.obs.collectors.ability import collect_ability
from src.bench.obs.collectors.work import collect_work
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
    """
    CREATE TABLE task_claims (
        id BIGSERIAL PRIMARY KEY,
        task_id VARCHAR,
        started_at BIGINT,
        closed_at BIGINT
    )
    """,
    """
    CREATE TABLE task_ledger (
        task_id VARCHAR PRIMARY KEY,
        created_at BIGINT
    )
    """,
    """
    CREATE TABLE session_budget_refusals (
        id BIGSERIAL PRIMARY KEY,
        at BIGINT,
        reason TEXT
    )
    """,
    """
    CREATE TABLE tide_eval_v2_snapshots (
        id BIGSERIAL PRIMARY KEY,
        bucket TEXT,
        taken_at BIGINT,
        payload JSONB
    )
    """,
    """
    CREATE TABLE wave_reviews (
        id BIGSERIAL PRIMARY KEY,
        wave_id VARCHAR,
        cluster_id VARCHAR,
        change_id VARCHAR,
        reviewer VARCHAR,
        verdict VARCHAR,
        reasons JSONB,
        round INTEGER,
        at BIGINT,
        task_id VARCHAR
    )
    """,
    """
    CREATE TABLE changes (
        change_id VARCHAR PRIMARY KEY,
        phase VARCHAR,
        blueprint_id VARCHAR,
        intent TEXT,
        acceptance JSONB,
        files_union JSONB,
        created_at BIGINT,
        updated_at BIGINT,
        landed_sha VARCHAR,
        disposition VARCHAR,
        disposition_reason TEXT,
        superseded_by VARCHAR,
        target_story_hash VARCHAR,
        disposition_at BIGINT
    )
    """,
    """
    CREATE TABLE collab_attention_items (
        item_id TEXT PRIMARY KEY,
        kind TEXT,
        title TEXT,
        summary TEXT,
        status TEXT,
        priority TEXT,
        profile_id TEXT,
        decision_action TEXT,
        decision_actor TEXT,
        decision_at BIGINT,
        decision_reason TEXT,
        created_at BIGINT,
        updated_at BIGINT
    )
    """,
    """
    CREATE TABLE goal_rounds (
        round_id TEXT PRIMARY KEY,
        goal_id TEXT,
        round_number INTEGER,
        candidate_id TEXT,
        status TEXT,
        pause_reason TEXT,
        created_at BIGINT,
        updated_at BIGINT,
        finished_at BIGINT
    )
    """,
    """
    CREATE TABLE work_artifact_reviews (
        seq BIGSERIAL PRIMARY KEY,
        review_id TEXT,
        schema TEXT,
        tenant_id TEXT,
        artifact_id TEXT,
        revision INTEGER,
        version TEXT,
        decision TEXT,
        actor TEXT,
        note TEXT,
        created_at BIGINT
    )
    """,
    """
    CREATE TABLE harness_memory_reviews (
        review_id TEXT PRIMARY KEY,
        schema TEXT,
        tenant_id TEXT,
        project_id TEXT,
        entry_id TEXT,
        decision TEXT,
        from_status TEXT,
        to_status TEXT,
        pinned_before BOOLEAN,
        pinned_after BOOLEAN,
        actor TEXT,
        note TEXT,
        created_at BIGINT,
        batch_id TEXT
    )
    """,
    """
    CREATE TABLE goal_loops (
        goal_id TEXT PRIMARY KEY,
        schema TEXT,
        space TEXT,
        status TEXT,
        contract JSONB,
        pause_reason TEXT,
        decision JSONB,
        created_at BIGINT,
        updated_at BIGINT,
        completed_at BIGINT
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
    # Next day 09:00 SH: complete days are evaluated with a realistic same-clock
    # alignment (today_minute=540), matching tide-eval/v2's done_cards_aligned.
    now_ms = now_ms if now_ms is not None else start + DAY_MS + 9 * 3_600_000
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
    assert result["snapshots"]["total"] == 123
    assert result["snapshots"]["inserted"] == 123

    conn = temp_db["conn"]
    conn.commit()
    day = "2026-12-20"
    expected = {
        "tide.done_cards": 1,
        "tide.done_merges": 1,
        "tide.done_cards_aligned": 1,
        "tide.sessions": 2,
        "tide.sessions_per_done_card": 2.0,
        "retro.gate_total": 2,
        "retro.gate_pass": 1,
    }
    expected.update({
        "tide.gate_infra_red": 1,
        "tide.gate_code_fail": 0,
        "tide.gate_pass_raw": 50.0,
        "retro.gate_pass_code": 100.0,
        "tide.gate_infra_red_share": 50.0,
        "tide.stale_reap": 1,
        "tide.stale_reap_pct": 50.0,
        "tide.stale_reap_minutes": 1.0,
        "tide.harness_minutes": 61,
        "tide.stale_reap_minutes_pct": 1.6,
        "tide.harness_min_per_done": 61,
        "tide.session_p50_min": 30.5,
        "tide.cycle_cards": 0,
        "tide.claims": 0,
        "tide.noop_claims": 0,
        "tide.invalid_claims": 0,
        "tide.refusals": 0,
        "tide.ci_pending_cards": 1,
        "tide.forced_closed_cards": 0,
        "tide.attributed_cards": 1,
        "tide.attributed_session_minutes": 90.0,
        "tide.attributed_stale_reap_minutes": 30.0,
        "tide.attributed_stale_reap_pct": 33.3,
        "tide.eval.slot_hours_per_card_attributed": 1.5,
        "tide.eval.slot_hours_per_card_attributed_effective": 1.0,
        "tide.slot_util_pct": 0.2,
        "tide.slot_hours_per_card": 1.02,
        "tide.effective_slot_hours_per_card": 1.0,
    })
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
        "tide.gate_pass_raw",
        "tide.gate_infra_red_share",
        "tide.stale_reap_pct",
        "tide.stale_reap_minutes_pct",
        "tide.harness_min_per_done",
        "tide.noop_pct",
        "tide.attributed_stale_reap_pct",
        "tide.eval.slot_hours_per_card_attributed",
        "tide.eval.slot_hours_per_card_attributed_effective",
        "tide.slot_hours_per_card",
        "tide.effective_slot_hours_per_card",
    ):
        row = obs_query.list_snapshots(conn, definition_id=defn, from_date=empty_day, to_date=empty_day, tenant_id="finddata")[0]
        assert row["value"] is None
        assert row["quality"]["status"] == "no_denominator"
        assert row["quality"]["gaps"]
    for defn in ("tide.queue_wait_p50", "tide.exec_p50", "tide.gate_wait_p50", "tide.cycle_p50", "tide.session_p50_min"):
        row = obs_query.list_snapshots(conn, definition_id=defn, from_date=empty_day, to_date=empty_day, tenant_id="finddata")[0]
        assert row["value"] is None
        assert row["quality"]["status"] == "unavailable"
        assert row["quality"]["gaps"][0]["code"] == "no_samples"
    for defn in ("tide.slot_util_pct", "tide.harness_minutes", "tide.attributed_session_minutes"):
        row = obs_query.list_snapshots(conn, definition_id=defn, from_date=empty_day, to_date=empty_day, tenant_id="finddata")[0]
        assert row["value"] == 0
        assert row["quality"]["status"] == "ok"

    health = obs_query.health(conn, tenant_id="finddata")
    assert health["status"] == "ok"
    assert health["collectors"][0]["collector_id"] == "tide"
    tide_health = health["collectors"][0]
    assert tide_health["dimension_coverage"]["declared_count"] == 6
    assert tide_health["dimension_coverage"]["produced_count"] == 6
    assert tide_health["dimension_coverage"]["missing_declared"] == []
    assert tide_health["dimension_coverage"]["unexpected_produced"] == []
    assert tide_health["dimension_coverage"]["consistent"] is True
    assert health["dimension_consistent"] is True
    assert health["dimension_alerts"] == []

    # Second run without source changes: no duplicate facts, snapshots unchanged.
    facts_before = store.count_facts(conn, "finddata")
    result2 = _collect(temp_db, days=3, end_date="2026-12-20")
    conn.commit()
    assert store.count_facts(conn, "finddata") == facts_before == 13
    assert result2["facts"]["produced"] == {}
    assert result2["snapshots"]["inserted"] == 0
    assert result2["snapshots"]["unchanged"] == 123


def test_done_cards_aligned_equals_done_cards_for_complete_days(temp_db):
    day = date(2026, 12, 20)
    start = day_start_ms(day)
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO task_events (task_id, attempt, kind, detail, at) VALUES (%s,%s,%s,%s,%s)",
                ("task-late", 1, "task.transition", Jsonb({"from": "running", "to": "done"}), start + 20 * 3_600_000),
            )
        conn.commit()
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as obs_conn:
        with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as source_conn:
            obs_catalog.publish_seed_catalog(obs_conn)
            first = collect_tide(
                obs_conn,
                source_conn,
                tenant_id="finddata",
                days=1,
                end_date=day.isoformat(),
                now_ms=start + DAY_MS + 9 * 3_600_000,
            )
            assert first["snapshots"]["inserted"] > 0
            for definition_id in ("tide.done_cards", "tide.done_cards_aligned"):
                row = obs_query.list_snapshots(
                    obs_conn,
                    definition_id=definition_id,
                    from_date=day.isoformat(),
                    to_date=day.isoformat(),
                    tenant_id="finddata",
                )[0]
                assert row["value"] == 1.0
            # Re-evaluating the same complete day later must not revise the
            # aligned count just because the wall clock advanced.
            second = collect_tide(
                obs_conn,
                source_conn,
                tenant_id="finddata",
                days=1,
                end_date=day.isoformat(),
                now_ms=start + DAY_MS + 23 * 3_600_000,
            )
            assert second["snapshots"]["inserted"] == 0
            for definition_id in ("tide.done_cards", "tide.done_cards_aligned"):
                rows = obs_query.list_snapshots(
                    obs_conn,
                    definition_id=definition_id,
                    from_date=day.isoformat(),
                    to_date=day.isoformat(),
                    tenant_id="finddata",
                )
                assert len(rows) == 1 and rows[0]["value"] == 1.0


def test_collect_tide_reconciles_late_invalid_session_bounds(temp_db):
    day = date(2026, 12, 20)
    start = day_start_ms(day)
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO task_events (task_id, attempt, kind, detail, at) VALUES (%s,%s,%s,%s,%s)",
                ("task-valid", 1, "task.transition", Jsonb({"from": "running", "to": "done"}), start + 10 * 3_600_000),
            )
            cur.execute(
                "INSERT INTO session_budget (session_id, task_id, opened_at, closed_at, close_reason) VALUES (%s,%s,%s,%s,%s)",
                ("s-valid", "task-valid", start + 3_600_000, start + 2 * 3_600_000, "settle"),
            )
        conn.commit()
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as obs_conn:
        with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as source_conn:
            obs_catalog.publish_seed_catalog(obs_conn)
            first = collect_tide(
                obs_conn,
                source_conn,
                tenant_id="finddata",
                days=1,
                end_date=day.isoformat(),
                now_ms=start + DAY_MS + 9 * 3_600_000,
            )
            assert first["facts"]["source_rows_seen"]["sessions_closed"] == 1
            assert first["facts"]["source_rows_seen"]["sessions_closed_invalid_bounds"] == 0
            # A corrupt session inserted after the closed watermark advanced
            # must still be reconciled, not left looking like an open session.
            with source_conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO session_budget (session_id, task_id, opened_at, closed_at, close_reason) VALUES (%s,%s,%s,%s,%s)",
                    ("s-corrupt", "task-valid", start + 4 * 3_600_000, 200, "settle"),
                )
            source_conn.commit()
            second = collect_tide(
                obs_conn,
                source_conn,
                tenant_id="finddata",
                days=1,
                end_date=day.isoformat(),
                now_ms=start + DAY_MS + 11 * 3_600_000,
            )
            assert second["facts"]["source_rows_seen"]["sessions_closed_invalid_bounds"] == 1
            assert second["snapshots"]["inserted"] == 0
            rows = obs_query.list_snapshots(
                obs_conn,
                definition_id="tide.harness_minutes",
                from_date=day.isoformat(),
                to_date=day.isoformat(),
                tenant_id="finddata",
            )
            assert len(rows) == 1 and rows[0]["value"] == 60


def test_collect_facet_metrics_reuses_platform_catalog_and_merges_catalogs(temp_db, tmp_path):
    platform_catalog = (
        Path(__file__).resolve().parents[1]
        / "src/bench/obs/catalogs/platform-observation-v1.yaml"
    )
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as conn:
        obs_catalog.publish_seed_catalog(conn)
        obs_catalog.publish_seed_catalog(conn, path=platform_catalog)

    full_day_ms = int(datetime(2026, 12, 20, 15, 0, tzinfo=timezone.utc).timestamp() * 1000)
    partial_day_ms = int(datetime(2026, 12, 28, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
    now_ms = int(datetime(2026, 12, 28, 4, 0, tzinfo=timezone.utc).timestamp() * 1000)
    host_values = {
        "host.disk_free_pct": 20.5,
        "host.disk_used_pct": 79.5,
        "host.mem_free_pct": 12.0,
        "host.load1": 1.2,
        "host.load5": 1.1,
        "host.load15": 1.0,
        "host.rss_bytes": 1024,
        "host.uptime_sec": 3600,
    }
    source = {
        "schema": "facet-metrics-store/v1",
        "snapshots": [
            {
                "schema": "facet-metrics-snapshot/v1",
                "bucket": "2026-12-20",
                "takenAt": full_day_ms,
                "coverage": {"ok": False, "emitted": 8, "declared": 62},
                "collectors": [
                    {
                        "id": "host",
                        "status": "ok",
                        "metrics": {
                            metric_id: {"value": value}
                            for metric_id, value in host_values.items()
                        },
                    },
                    {"id": "facet-platform", "status": "error", "metrics": {}},
                ],
            },
            {
                "schema": "facet-metrics-snapshot/v1",
                "bucket": "2026-12-28",
                "takenAt": partial_day_ms,
                "coverage": {"ok": True, "emitted": 62, "declared": 62},
                "collectors": [
                    {
                        "id": "host",
                        "status": "ok",
                        "metrics": {
                            "host.disk_free_pct": {"value": 99.9},
                        },
                    }
                ],
            },
        ],
    }
    snapshot_path = tmp_path / "facet-metrics.json"
    snapshot_path.write_text(json.dumps(source), encoding="utf-8")

    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as conn:
        result = collect_facet_metrics(
            conn, snapshot_path=snapshot_path, tenant_id="finddata", now_ms=now_ms
        )

    assert result["buckets"]["processed"] == ["2026-12-20"]
    assert result["buckets"]["skipped"] == ["2026-12-28"]
    assert result["snapshots"]["total"] == 20
    assert result["snapshots"]["inserted"] == 20
    assert result["snapshots"]["unavailable"] == 12

    conn = temp_db["conn"]
    conn.commit()
    host_free = obs_query.list_snapshots(
        conn,
        definition_id="host.disk_free_pct",
        from_date="2026-12-20",
        to_date="2026-12-20",
        tenant_id="finddata",
    )
    assert len(host_free) == 1
    assert host_free[0]["bucket"] == "2026-12-20"
    assert host_free[0]["value"] == pytest.approx(20.5)
    assert host_free[0]["quality"]["status"] == "ok"
    assert host_free[0]["payload"]["taken_at_ms"] == full_day_ms

    facet_up = obs_query.list_snapshots(
        conn,
        definition_id="facet.broker_up",
        from_date="2026-12-20",
        to_date="2026-12-20",
        tenant_id="finddata",
    )
    assert len(facet_up) == 1
    assert facet_up[0]["value"] is None
    assert facet_up[0]["quality"]["status"] == "unavailable"
    assert facet_up[0]["quality"]["gaps"][0]["code"] == "collector_not_ok"

    tide_defs = obs_query.list_definitions(conn, domain="tide")
    assert tide_defs["catalog_release_id"] == "tide-observation-v2"
    assert len(tide_defs["definitions"]) == 64
    platform_defs = obs_query.list_definitions(conn, domain="platform")
    assert platform_defs["catalog_release_id"] == "platform-observation-v1"
    assert len(platform_defs["definitions"]) == 20
    combined = obs_query.list_definitions(conn)
    assert combined["definition_count"] == 84
    assert len(combined["catalogs"]) == 2

    # Idempotent rerun: no duplicate facts, no new snapshot revisions.
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as conn:
        result2 = collect_facet_metrics(
            conn, snapshot_path=snapshot_path, tenant_id="finddata", now_ms=now_ms
        )
        facts_after = store.count_facts(conn, "finddata")
        health = obs_query.health(conn, tenant_id="finddata")
    assert facts_after == 20
    assert result2["snapshots"]["inserted"] == 0
    assert result2["snapshots"]["unchanged"] == 20
    assert any(c["collector_id"] == "facet-metrics" for c in health["collectors"])


def test_health_audits_collector_declared_and_produced_dimensions(temp_db):
    conn = temp_db["conn"]
    now_iso = datetime.now(timezone.utc).isoformat()
    store.write_health(
        conn,
        {
            "run_id": "dim-broken",
            "collector_id": "broken",
            "tenant_id": "finddata",
            "started_at": now_iso,
            "finished_at": now_iso,
            "status": "ok",
            "facts_written": 1,
            "declared_dimensions": ["a", "b", "c"],
            "produced_dimensions": ["a"],
            "gaps": [{"code": "x", "dimension": "b", "detail": "explained"}],
            "source_reconciliation": {},
        },
    )
    store.write_health(
        conn,
        {
            "run_id": "dim-explained",
            "collector_id": "explained",
            "tenant_id": "finddata",
            "started_at": now_iso,
            "finished_at": now_iso,
            "status": "ok",
            "facts_written": 1,
            "declared_dimensions": ["x", "y"],
            "produced_dimensions": ["x"],
            "gaps": [{"code": "upstream", "dimension": "y", "detail": "known gap"}],
            "source_reconciliation": {},
        },
    )
    conn.commit()
    health = obs_query.health(conn, tenant_id="finddata")
    by_id = {c["collector_id"]: c for c in health["collectors"]}
    broken = by_id["broken"]["dimension_coverage"]
    assert broken["missing_declared"] == ["b", "c"]
    assert broken["missing_explained_by_gaps"] == ["b"]
    assert broken["missing_unexplained"] == ["c"]
    assert broken["consistent"] is False
    explained = by_id["explained"]["dimension_coverage"]
    assert explained["missing_declared"] == ["y"]
    assert explained["missing_explained_by_gaps"] == ["y"]
    assert explained["missing_unexplained"] == []
    assert explained["consistent"] is True
    assert health["dimension_consistent"] is False
    assert health["status"] == "degraded"
    assert len(health["dimension_alerts"]) == 1
    alert = health["dimension_alerts"][0]
    assert alert["code"] == "collector_dimension_mismatch"
    assert alert["collector_id"] == "broken"
    assert alert["missing_unexplained"] == ["c"]


def test_collect_decisions_and_export_decision_layer(temp_db, tmp_path):
    conn = temp_db["conn"]
    dsn = temp_db["dsn"]
    # 2026-12-20 12:00 Asia/Shanghai = 04:00 UTC
    decided_ms = int(datetime(2026, 12, 20, 4, 0, tzinfo=timezone.utc).timestamp() * 1000)
    with psycopg.connect(dsn, row_factory=dict_row) as source_conn:
        with source_conn.cursor() as cur:
            cur.execute(
                """INSERT INTO wave_reviews VALUES
                   (1, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                ("wave-1", "cluster-1", "change-1", "reviewer-a", "block", Jsonb([{"code": "tests"}]), 1, decided_ms, "task-1"),
            )
            cur.execute(
                """INSERT INTO changes VALUES
                   (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                ("change-1", "archived", "bp-1", "intent", Jsonb([]), Jsonb([]), decided_ms - 1000, decided_ms, None, "keep", "still useful", None, None, decided_ms),
            )
            cur.execute(
                """INSERT INTO collab_attention_items VALUES
                   (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                ("item-1", "approval", "Need approval", "summary", "approved", "high", "p1", "approve", "owner", decided_ms, "ok", decided_ms - 1000, decided_ms),
            )
            cur.execute(
                """INSERT INTO goal_rounds VALUES
                   (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                ("round-1", "goal-1", 1, "cand-1", "verified", None, decided_ms - 1000, decided_ms, decided_ms),
            )
            cur.execute(
                """INSERT INTO work_artifact_reviews
                   (review_id, schema, tenant_id, artifact_id, revision, version,
                    decision, actor, note, created_at)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                ("rv-1", "work-artifact-review/1", "default", "artifact-1", 1, "r1", "approve", "owner", "looks good", decided_ms),
            )
            cur.execute(
                """INSERT INTO harness_memory_reviews
                   (review_id, schema, tenant_id, project_id, entry_id, decision,
                    from_status, to_status, pinned_before, pinned_after, actor, note, created_at, batch_id)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                ("mrev-1", "memory-review/1", "default", "proj-1", "me:1", "keep", "active", "active", False, False, "owner", "keep", decided_ms, None),
            )
            # Synthetic harness-test tenant row and future row: both must not be ingested.
            cur.execute(
                """INSERT INTO harness_memory_reviews
                   (review_id, schema, tenant_id, project_id, entry_id, decision,
                    from_status, to_status, pinned_before, pinned_after, actor, note, created_at, batch_id)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                ("mrev-test", "memory-review/1", "memreview-test", "proj-t", "me:t", "expire", "active", "expired", False, False, "test", "test", decided_ms, None),
            )
            cur.execute(
                """INSERT INTO harness_memory_reviews
                   (review_id, schema, tenant_id, project_id, entry_id, decision,
                    from_status, to_status, pinned_before, pinned_after, actor, note, created_at, batch_id)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                ("mrev-future", "memory-review/1", "default", "proj-1", "me:f", "expire", "active", "expired", False, False, "owner", "future", decided_ms + 86_400_000, None),
            )
            cur.execute(
                """INSERT INTO goal_loops
                   (goal_id, schema, space, status, contract, pause_reason, decision, created_at, updated_at, completed_at)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (
                    "goal-1",
                    "goal-loop/1",
                    "tide",
                    "completed",
                    Jsonb({}),
                    None,
                    Jsonb({
                        "schema": "goal-loop-decision/1",
                        "at": "2026-12-20T04:00:00Z",
                        "action": "completed",
                        "reason": "candidates_exhausted",
                        "summary": "done",
                        "title": "goal one",
                        "roundId": "goal-1:r1",
                        "candidateId": "cand-1",
                        "stats": {"verifiedRounds": 1},
                    }),
                    decided_ms - 1000,
                    decided_ms,
                    decided_ms,
                ),
            )
            cur.execute(
                """INSERT INTO goal_loops
                   (goal_id, schema, space, status, contract, pause_reason, decision, created_at, updated_at, completed_at)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                ("goal-active", "goal-loop/1", "tide", "active", Jsonb({}), None, None, decided_ms, decided_ms, None),
            )
        source_conn.commit()
    now_ms = decided_ms + 60_000
    result = collect_decisions(
        conn,
        tide_dsn=dsn,
        facet_dsn=dsn,
        tenant_id="finddata",
        days=30,
        now_ms=now_ms,
    )
    conn.commit()
    assert result["facts"]["produced"] == 7
    assert result["facts"]["source_counts"] == {
        "tide.wave_reviews": 1,
        "tide.change_outcomes": 1,
        "facet.collab_attention_decisions": 1,
        "facet.work_artifact_reviews": 1,
        "facet.memory_reviews": 1,
        "facet.goal_round_outcomes": 1,
        "facet.goal_loop_decisions": 1,
    }
    assert result["health"] == {"status": "ok", "gaps": []}
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) AS n FROM obs_fact_events WHERE tenant_id='finddata' AND schema_name='decision.event'")
        assert cur.fetchone()["n"] == 7
    # Idempotent re-run: same 7 decisions, no duplicate facts.
    result2 = collect_decisions(conn, tide_dsn=dsn, facet_dsn=dsn, tenant_id="finddata", days=30, now_ms=now_ms + 1000)
    conn.commit()
    assert result2["facts"]["produced"] == 7
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) AS n FROM obs_fact_events WHERE tenant_id='finddata' AND schema_name='decision.event'")
        assert cur.fetchone()["n"] == 7
    health = obs_query.health(conn, tenant_id="finddata")
    decisions_health = next(c for c in health["collectors"] if c["collector_id"] == "decisions")
    assert decisions_health["dimension_coverage"]["declared_count"] == 7
    assert decisions_health["dimension_coverage"]["produced_count"] == 7
    assert decisions_health["dimension_coverage"]["consistent"] is True

    dataset = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-20",
        to_date="2026-12-20",
        generated_at="2026-12-21T00:00:00Z",
    )
    manifest = dataset["manifest"]
    assert manifest["counts"]["decisions"] == 7
    assert manifest["counts"]["decisions_by_domain"] == {"collab": 3, "platform": 2, "tide": 2}
    assert manifest["counts"]["decisions_by_type"] == {
        "artifact_review": 1,
        "attention_decision": 1,
        "change_disposition": 1,
        "goal_loop_decision": 1,
        "goal_round_outcome": 1,
        "memory_review": 1,
        "wave_review": 1,
    }
    decisions = dataset["decisions"]
    assert len(decisions) == 7
    by_id = {d["decision_id"]: d for d in decisions}
    assert by_id["tide.wave_review:1"]["decision"] == "block"
    assert by_id["tide.wave_review:1"]["outcome"] == "block"
    assert by_id["tide.wave_review:1"]["bucket"] == "2026-12-20"
    assert by_id["facet.collab_attention:item-1"]["decision"] == "approve"
    assert by_id["facet.collab_attention:item-1"]["outcome"] == "approved"
    assert by_id["facet.work_artifact_review:rv-1"]["domain"] == "collab"
    assert by_id["facet.work_artifact_review:rv-1"]["decision_type"] == "artifact_review"
    assert by_id["facet.memory_review:mrev-1"]["decision_type"] == "memory_review"
    assert "facet.memory_review:mrev-test" not in by_id
    assert "facet.memory_review:mrev-future" not in by_id
    assert by_id["facet.goal_round:round-1"]["domain"] == "platform"
    goal_loop_decision = next(d for d in decisions if d["decision_type"] == "goal_loop_decision")
    assert goal_loop_decision["domain"] == "platform"
    assert goal_loop_decision["subject"] == {"type": "goal_loop", "id": "goal-1"}
    assert goal_loop_decision["decision"] == "completed"
    assert goal_loop_decision["outcome"] == "completed"
    assert goal_loop_decision["reason"] == "candidates_exhausted"
    assert manifest["digest"]["decisions_jsonl"] == hashlib.sha256(
        dataset["decisions_jsonl"].encode("utf-8")
    ).hexdigest()
    assert manifest["decision_audit"] == {
        "checked": 7,
        "valid": 7,
        "invalid": 0,
        "invalid_by_code": {},
        "sample_invalid": [],
    }
    summaries = dataset["decision_summaries"]
    assert len(summaries) == 3
    assert manifest["counts"]["decision_summaries"] == 3
    tide_summary = next(s for s in summaries if s["domain"] == "tide")
    assert tide_summary["bucket"] == "2026-12-20"
    assert tide_summary["decision_count"] == 2
    assert tide_summary["decision_types"] == {
        "change_disposition": {
            "count": 1,
            "by_decision": {"keep": 1},
            "by_outcome": {"archived": 1},
        },
        "wave_review": {
            "count": 1,
            "by_decision": {"block": 1},
            "by_outcome": {"block": 1},
        },
    }
    assert tide_summary["metric_record_count"] == 0
    collab_summary = next(s for s in summaries if s["domain"] == "collab")
    assert collab_summary["decision_count"] == 3
    assert set(collab_summary["decision_types"]) == {
        "artifact_review",
        "attention_decision",
        "memory_review",
    }
    platform_summary = next(s for s in summaries if s["domain"] == "platform")
    assert platform_summary["decision_count"] == 2
    assert set(platform_summary["decision_types"]) == {
        "goal_loop_decision",
        "goal_round_outcome",
    }
    assert manifest["decision_join"]["keys"] == ["tenant_id", "domain", "bucket"]
    assert manifest["decision_join"]["cells"] == 3
    assert manifest["decision_join"]["joined_cells"] == 0
    assert manifest["decision_join"]["decision_only_cells"] == 3
    assert manifest["decision_join"]["metric_only_cells"] == 0
    assert manifest["decision_join"]["summary_digest"] == hashlib.sha256(
        dataset["decision_summaries_jsonl"].encode("utf-8")
    ).hexdigest()
    assert manifest["digest"]["decision_summaries_jsonl"] == manifest["decision_join"]["summary_digest"]
    written = obs_export.write_training_dataset(dataset, tmp_path / "out")
    assert Path(written["decisions_path"]).exists()
    assert Path(written["decision_summaries_path"]).exists()
    disk_manifest = json.loads(Path(written["manifest_path"]).read_text(encoding="utf-8"))
    assert disk_manifest["files"]["decisions"] == "decisions.jsonl"
    assert disk_manifest["files"]["decision_summaries"] == "decision_summaries.jsonl"
    assert disk_manifest["counts"]["decisions"] == 7
    assert disk_manifest["counts"]["decision_summaries"] == 3
    disk_lines = [json.loads(line) for line in Path(written["decisions_path"]).read_text(encoding="utf-8").splitlines()]
    assert len(disk_lines) == 7
    summary_lines = [
        json.loads(line)
        for line in Path(written["decision_summaries_path"]).read_text(encoding="utf-8").splitlines()
    ]
    assert len(summary_lines) == 3

    # A malformed decision fact (bucket not matching decided_at Shanghai day)
    # is exposed by decision_audit, skipped from exports/summaries, and accounted for.
    bad_ms = int(datetime(2026, 12, 19, 4, 0, tzinfo=timezone.utc).timestamp() * 1000)
    store.insert_facts(
        conn,
        [
            {
                "event_id": "decision:bad-bucket",
                "fact_id": "decision:bad-bucket",
                "tenant_id": "finddata",
                "schema_name": "decision.event",
                "schema_version": 1,
                "occurred_at": datetime(2026, 12, 19, 4, 0, tzinfo=timezone.utc),
                "recorded_at": datetime(2026, 12, 19, 4, 1, tzinfo=timezone.utc),
                "owner": {"domain_id": "platform", "workspace_id": "bench-obs", "owner": "observation"},
                "source": {
                    "system": "test",
                    "table_or_endpoint": "test.decisions",
                    "collector_id": "decisions",
                    "collector_version": "0.1.0",
                    "record_key": "bad-bucket",
                    "schema_source": "bad",
                },
                "subject": {"kind": "change", "key": "bad"},
                "dimensions": {"bucket": "2026-12-20", "domain": "tide", "decision_type": "wave_review"},
                "payload": {
                    "decision_id": "tide.wave_review:bad",
                    "domain": "tide",
                    "decision_type": "wave_review",
                    "subject_type": "change",
                    "subject_id": "bad",
                    "decided_at_ms": bad_ms,
                    "bucket": "2026-12-20",
                    "decision": "pass",
                    "outcome": "pass",
                },
                "evidence_refs": ["test:test.decisions:bad"],
            }
        ],
    )
    conn.commit()
    audited = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-20",
        to_date="2026-12-20",
        generated_at="2026-12-21T00:00:00Z",
    )
    audited_manifest = audited["manifest"]
    assert audited_manifest["decision_audit"]["checked"] == 8
    assert audited_manifest["decision_audit"]["valid"] == 7
    assert audited_manifest["decision_audit"]["invalid"] == 1
    assert audited_manifest["decision_audit"]["invalid_by_code"] == {"bucket_time_mismatch": 1}
    assert audited_manifest["decision_audit"]["sample_invalid"][0]["fact_id"] == "decision:bad-bucket"
    assert audited_manifest["counts"]["decisions"] == 7
    assert audited_manifest["counts"]["decisions_invalid_skipped"] == 1
    assert len(audited["decisions"]) == 7
    assert audited_manifest["dataset_id"] != manifest["dataset_id"]


def test_collect_ability_and_export_execution_snapshots(temp_db, tmp_path):
    conn = temp_db["conn"]
    dsn = temp_db["dsn"]

    # Missing ability tables are an explicit degraded gap, never silent zero.
    missing = collect_ability(
        conn,
        facet_dsn=dsn,
        tenant_id="finddata",
        days=30,
        now_ms=int(datetime(2026, 12, 20, 4, 1, tzinfo=timezone.utc).timestamp() * 1000),
    )
    conn.commit()
    assert missing["facts"]["produced"] == 0
    assert missing["health"]["status"] == "degraded"
    assert {g["dimension"] for g in missing["health"]["gaps"]} == {
        "facet.ability_versions",
        "facet.ability_relations",
        "facet.ability_spawn_executions",
    }

    with psycopg.connect(dsn, row_factory=dict_row) as source_conn:
        with source_conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS packs")
            cur.execute(
                """CREATE TABLE packs.ability_versions (
                    ability_id TEXT NOT NULL,
                    version TEXT NOT NULL,
                    digest TEXT NOT NULL,
                    manifest TEXT NOT NULL,
                    published_at TEXT NOT NULL,
                    published_by TEXT,
                    PRIMARY KEY (ability_id, version)
                )"""
            )
            cur.execute(
                """CREATE TABLE packs.ability_relations (
                    id TEXT PRIMARY KEY,
                    from_ability_id TEXT NOT NULL,
                    from_version TEXT NOT NULL,
                    from_digest TEXT NOT NULL,
                    to_ability_id TEXT,
                    to_version TEXT,
                    to_digest TEXT,
                    relation TEXT NOT NULL,
                    reason TEXT,
                    created_by TEXT,
                    created_at TEXT NOT NULL
                )"""
            )
            cur.execute(
                """CREATE TABLE packs.ability_spawn_executions (
                    id TEXT PRIMARY KEY,
                    mount_id TEXT NOT NULL,
                    agent_id TEXT,
                    task_id TEXT,
                    session_id TEXT,
                    harness TEXT,
                    model TEXT,
                    mode TEXT NOT NULL,
                    ability_count INTEGER NOT NULL,
                    ability_set_digest TEXT NOT NULL,
                    abilities TEXT NOT NULL,
                    runtime TEXT NOT NULL,
                    task TEXT,
                    created_at TEXT NOT NULL,
                    outcome TEXT,
                    duration_ms INTEGER,
                    tokens INTEGER,
                    cost_usd DOUBLE PRECISION,
                    turn_count INTEGER,
                    finished_at TEXT,
                    error TEXT
                )"""
            )
            manifest_a = {
                "schema": "ability/1",
                "id": "legal-research",
                "name": "法律检索",
                "description": "检索并核验效力",
                "owner": "legal-team",
                "domain": "legal",
                "version": "1.0.0",
                "contract": {"input": "query", "output": "verified_cases"},
                "skills": [{"name": "research", "content": "SECRET PROMPT BODY SHOULD NOT BE EXPORTED"}],
                "mcpServers": [{"registryName": "legal-mcp", "allowTools": ["search"]}],
                "permissions": ["legal.read"],
            }
            manifest_b = {
                "schema": "ability/1",
                "id": "legal-search",
                "name": "法规检索",
                "description": "只查法规",
                "version": "1.0.0",
                "skills": [{"name": "statute", "content": "statute guidance"}],
            }
            digest_a = "a" * 64
            digest_b = "b" * 64
            cur.execute(
                "INSERT INTO packs.ability_versions VALUES (%s,%s,%s,%s,%s,%s)",
                ("legal-research", "1.0.0", digest_a, json.dumps(manifest_a), "2026-12-19T00:00:00.000Z", "owner@example.com"),
            )
            cur.execute(
                "INSERT INTO packs.ability_versions VALUES (%s,%s,%s,%s,%s,%s)",
                ("legal-search", "1.0.0", digest_b, json.dumps(manifest_b), "2026-12-19T00:00:00.000Z", "owner@example.com"),
            )
            cur.execute(
                "INSERT INTO packs.ability_relations VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (
                    "rel-1",
                    "legal-research",
                    "1.0.0",
                    digest_a,
                    "legal-search",
                    "1.0.0",
                    digest_b,
                    "split",
                    "拆分法规检索",
                    "owner@example.com",
                    "2026-12-19T01:00:00.000Z",
                ),
            )
            created_at = "2026-12-20T04:00:00.000Z"
            runtime = {"schema": "spawn-runtime/1", "harness": "acp", "mcpServers": ["legal-mcp"], "promptDigest": "d" * 64}
            cur.execute(
                "INSERT INTO packs.ability_spawn_executions VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (
                    "exec-1",
                    "mount-1",
                    "task-abil-1",
                    "task-abil-1",
                    "sess-abil-1",
                    "acp",
                    "test-model",
                    "spawn",
                    1,
                    digest_a,
                    json.dumps([{"id": "legal-research", "version": "1.0.0", "digest": digest_a}]),
                    json.dumps(runtime),
                    json.dumps({"id": "task-abil-1", "title": "检索任务"}),
                    created_at,
                ),
            )
            cur.execute(
                "INSERT INTO packs.ability_spawn_executions VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (
                    "exec-2",
                    "mount-2",
                    "task-abil-2",
                    "task-abil-2",
                    "sess-abil-2",
                    "doubao-acp",
                    "test-model",
                    "spawn",
                    2,
                    "e" * 64,
                    json.dumps(
                        [
                            {"id": "legal-research", "version": "1.0.0", "digest": digest_a},
                            {"id": "legal-search", "version": "1.0.0", "digest": digest_b},
                        ]
                    ),
                    json.dumps(runtime),
                    json.dumps({"id": "task-abil-2", "title": "多能力任务"}),
                    created_at,
                ),
            )
            # exec-3 has no task_id at write time; task linkage must come from
            # tide.session_opened facts (explicit task_id_source).
            cur.execute(
                "INSERT INTO packs.ability_spawn_executions VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (
                    "exec-3",
                    "mount-3",
                    None,
                    None,
                    "sess-abil-3",
                    "doubao-acp",
                    "test-model",
                    "spawn",
                    1,
                    digest_b,
                    json.dumps([{"id": "legal-search", "version": "1.0.0", "digest": digest_b}]),
                    json.dumps(
                        {
                            **runtime,
                            "abilityPromptRenderer": "ability-context/2",
                        }
                    ),
                    json.dumps({"id": None, "title": "仅会话关联任务"}),
                    created_at,
                ),
            )
        source_conn.commit()

    now_ms = int(datetime(2026, 12, 20, 4, 1, tzinfo=timezone.utc).timestamp() * 1000)
    result = collect_ability(conn, facet_dsn=dsn, tenant_id="finddata", days=30, now_ms=now_ms)
    conn.commit()
    assert result["facts"]["produced"] == 6
    assert result["facts"]["source_counts"]["ability_versions"] == 2
    assert result["facts"]["source_counts"]["ability_relations"] == 1
    assert result["facts"]["source_counts"]["ability_spawn_executions"] == 3
    assert result["health"] == {"status": "ok", "gaps": []}
    result2 = collect_ability(conn, facet_dsn=dsn, tenant_id="finddata", days=30, now_ms=now_ms + 1000)
    conn.commit()
    assert result2["facts"]["produced"] == 6
    health = obs_query.health(conn, tenant_id="finddata")
    ability_health = next(c for c in health["collectors"] if c["collector_id"] == "ability")
    assert ability_health["status"] == "ok"
    assert ability_health["dimension_coverage"]["declared_count"] == 3
    assert ability_health["dimension_coverage"]["produced_count"] == 3
    assert ability_health["dimension_coverage"]["consistent"] is True

    # Outcome comes from tide.task_event facts; related decisions from decision.event.
    decided_ms = int(datetime(2026, 12, 20, 4, 0, 5, tzinfo=timezone.utc).timestamp() * 1000)
    store.insert_facts(
        conn,
        [
            {
                "fact_id": "tide.task_event:901",
                "event_id": "task_events:901",
                "tenant_id": "finddata",
                "schema_name": "tide.task_event",
                "schema_version": 1,
                "occurred_at": datetime(2026, 12, 20, 4, 0, 10, tzinfo=timezone.utc),
                "recorded_at": datetime(2026, 12, 20, 4, 0, 11, tzinfo=timezone.utc),
                "owner": {"domain_id": "tide", "workspace_id": "tide-exec", "owner": "tide-team"},
                "source": {"system": "tide", "table_or_endpoint": "public.task_events", "collector_id": "tide.collector", "collector_version": "0.2.0", "record_key": "901"},
                "subject": {"kind": "task", "key": "task:task-abil-1"},
                "dimensions": {},
                "payload": {"event_type": "task.gate_settled", "task_id": "task-abil-1", "at_ms": decided_ms + 5000, "verdict": "pass", "ci_bad": False},
                "evidence_refs": [],
            },
            {
                "fact_id": "decision:task-abil-1-gate",
                "event_id": "decision:task-abil-1-gate",
                "tenant_id": "finddata",
                "schema_name": "decision.event",
                "schema_version": 1,
                "occurred_at": datetime(2026, 12, 20, 4, 0, 5, tzinfo=timezone.utc),
                "recorded_at": datetime(2026, 12, 20, 4, 0, 6, tzinfo=timezone.utc),
                "owner": {"domain_id": "platform", "workspace_id": "bench-obs", "owner": "observation"},
                "source": {"system": "test", "table_or_endpoint": "test.decisions", "collector_id": "decisions", "collector_version": "0.2.0", "record_key": "task-abil-1", "schema_source": "test"},
                "subject": {"kind": "task", "key": "task-abil-1"},
                "dimensions": {"bucket": "2026-12-20", "domain": "tide", "decision_type": "wave_review"},
                "payload": {
                    "decision_id": "test.task_review:task-abil-1",
                    "domain": "tide",
                    "decision_type": "wave_review",
                    "subject_type": "task",
                    "subject_id": "task-abil-1",
                    "decided_at_ms": decided_ms,
                    "bucket": "2026-12-20",
                    "decision": "pass",
                    "outcome": "pass",
                    "context": {"task_id": "task-abil-1"},
                },
                "evidence_refs": [],
            },
            {
                "fact_id": "tide.session_opened:sess-abil-3",
                "event_id": "session_budget:sess-abil-3:opened",
                "tenant_id": "finddata",
                "schema_name": "tide.session_opened",
                "schema_version": 1,
                "occurred_at": datetime(2026, 12, 20, 4, 0, 1, tzinfo=timezone.utc),
                "recorded_at": datetime(2026, 12, 20, 4, 0, 2, tzinfo=timezone.utc),
                "owner": {"domain_id": "tide", "workspace_id": "tide-exec", "owner": "tide-team"},
                "source": {"system": "tide", "table_or_endpoint": "public.session_budget", "collector_id": "tide.collector", "collector_version": "0.2.0", "record_key": "sess-abil-3"},
                "subject": {"kind": "session", "key": "session:sess-abil-3"},
                "dimensions": {},
                "payload": {"event_type": "session.opened", "session_id": "sess-abil-3", "task_id": "task-abil-1", "opened_at_ms": decided_ms},
                "evidence_refs": [],
            },
            {
                "fact_id": "decision:sess-abil-2-session-review",
                "event_id": "decision:sess-abil-2-session-review",
                "tenant_id": "finddata",
                "schema_name": "decision.event",
                "schema_version": 1,
                "occurred_at": datetime(2026, 12, 20, 4, 0, 6, tzinfo=timezone.utc),
                "recorded_at": datetime(2026, 12, 20, 4, 0, 7, tzinfo=timezone.utc),
                "owner": {"domain_id": "platform", "workspace_id": "bench-obs", "owner": "observation"},
                "source": {"system": "test", "table_or_endpoint": "test.decisions", "collector_id": "decisions", "collector_version": "0.2.0", "record_key": "sess-abil-2", "schema_source": "test"},
                "subject": {"kind": "session", "key": "session:sess-abil-2"},
                "dimensions": {"bucket": "2026-12-20", "domain": "tide", "decision_type": "wave_review"},
                "payload": {
                    "decision_id": "test.session_review:sess-abil-2",
                    "domain": "tide",
                    "decision_type": "wave_review",
                    "subject_type": "session",
                    "subject_id": "sess-abil-2",
                    "decided_at_ms": decided_ms + 1000,
                    "bucket": "2026-12-20",
                    "decision": "pass",
                    "outcome": "pass",
                    "context": {"session_id": "sess-abil-2"},
                },
                "evidence_refs": [],
            },
        ],
    )
    conn.commit()

    dataset = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-20",
        to_date="2026-12-20",
        generated_at="2026-12-21T00:00:00Z",
    )
    manifest = dataset["manifest"]
    assert manifest["counts"]["ability_snapshots"] == 2
    assert manifest["counts"]["ability_lineage"] == 1
    assert manifest["counts"]["spawn_executions"] == 3
    assert manifest["counts"]["spawn_executions_invalid_skipped"] == 0
    assert manifest["ability_audit"]["spawn_executions"] == {
        "checked": 3,
        "valid": 3,
        "exported": 3,
        "invalid": 0,
        "invalid_by_code": {},
        "sample_invalid": [],
    }
    assert manifest["ability_summary"] == {
        "executions": 3,
        "single_ability_executions": 2,
        "multi_ability_executions": 1,
        "outcome_status_counts": {"passed": 2, "unavailable": 1},
        "outcome_source_counts": {"tide.task_event": 3},
        "outcome_scope_counts": {"attempt": 0, "task": 2, "unavailable": 1},
        "execution_evidence_status_counts": {"unavailable": 3},
        "execution_evidence": {
            "with_output": 0,
            "with_failure_evidence": 0,
            "with_tokens": 0,
            "with_cost_usd": 0,
            "with_latency_ms": 0,
        },
        "task_input_status_counts": {"unavailable": 3},
        "task_input": {
            "with_prompt": 0,
            "with_acceptance": 0,
            "with_ability_refs": 0,
        },
        "execution_transcript_status_counts": {"unavailable": 3},
        "execution_transcript": {
            "with_turns": 0,
            "with_tool_events": 0,
            "with_usage": 0,
            "with_context_window": 0,
            "with_cost": 0,
            "with_multi_turn": 0,
            "with_error_transcript": 0,
            "total_turns": 0,
        },
        "runtime_prompt_counts": {"prompt_text": 0, "digest_only": 3, "none": 0},
        "executions_with_decisions": 3,
        "executions_with_inferred_task_link": 1,
        "prompt_renderer_counts": {"ability-context/2": 1, "unrecorded": 2},
        "ability_domain_counts": {"legal": 2, "unrecorded": 2},
        "ability_version_counts": {
            "legal-research@1.0.0": 2,
            "legal-search@1.0.0": 2,
        },
        "ability_lineage_family_counts": {
            "lineage:legal-research@1.0.0": 3,
        },
        "ability_lineage_families": {
            "lineage:legal-research@1.0.0": {
                "roots": ["legal-research@1.0.0"],
                "members": ["legal-research@1.0.0", "legal-search@1.0.0"],
            },
        },
        "lineage_edges": 1,
        "lineage_by_relation": {"split": 1},
    }
    assert manifest["ability_audit"]["missing_referenced_snapshot_count"] == 0
    assert manifest["ability_join"]["primary_key"] == "spawn_execution_id"
    assert manifest["ability_join"]["single_ability_filter"] == "ability_count == 1"
    assert manifest["ability_join"]["enforced_binding"] == "none"
    assert manifest["files"]["ability_snapshots"] == "ability_snapshots.jsonl"
    assert manifest["files"]["spawn_executions"] == "spawn_executions.jsonl"
    assert manifest["files"]["ability_lineage"] == "ability_lineage.jsonl"
    assert manifest["digest"]["ability_snapshots_jsonl"] == hashlib.sha256(
        dataset["ability_snapshots_jsonl"].encode("utf-8")
    ).hexdigest()
    assert manifest["digest"]["spawn_executions_jsonl"] == hashlib.sha256(
        dataset["spawn_executions_jsonl"].encode("utf-8")
    ).hexdigest()

    snapshots = {s["ability_id"]: s for s in dataset["ability_snapshots"]}
    assert snapshots["legal-research"]["contract"] == {"input": "query", "output": "verified_cases"}
    assert snapshots["legal-research"]["content_summary"]["skill_count"] == 1
    assert snapshots["legal-research"]["content_summary"]["skills"][0]["name"] == "research"
    assert snapshots["legal-research"]["content_summary"]["skills"][0]["content_chars"] > 0
    assert "content" not in snapshots["legal-research"]["content_summary"]["skills"][0]
    assert snapshots["legal-research"]["content_summary"]["mcp_servers"] == [
        {"registry_name": "legal-mcp", "allow_tools": ["search"]}
    ]
    assert snapshots["legal-research"]["content_summary"]["permissions"] == ["legal.read"]

    spawns = {s["spawn_execution_id"]: s for s in dataset["spawn_executions"]}
    assert spawns["exec-1"]["ability_count"] == 1
    assert spawns["exec-1"]["ability_set_digest"] == "a" * 64
    assert spawns["exec-1"]["abilities"] == [
        {"ability_id": "legal-research", "version": "1.0.0", "digest": "a" * 64}
    ]
    assert spawns["exec-1"]["ability_domains"] == ["legal"]
    assert spawns["exec-1"]["ability_lineage_families"] == [
        "lineage:legal-research@1.0.0"
    ]
    assert spawns["exec-2"]["ability_lineage_families"] == [
        "lineage:legal-research@1.0.0"
    ]
    assert spawns["exec-3"]["ability_lineage_families"] == [
        "lineage:legal-research@1.0.0"
    ]
    assert spawns["exec-1"]["training_sample"]["quality_issue_codes"] == [
        "missing_task_input_prompt",
        "missing_transcript",
    ]
    assert spawns["exec-1"]["training_sample"]["failure_class"] is None
    assert spawns["exec-1"]["training_group"] == {
        "schema": "bench-observation-training-group.v1",
        "sample_key": "exec-1",
        "group_key": "task:task-abil-1",
        "group_key_basis": "task_id",
        "task_group": "task-abil-1",
        "task_group_source": "execution",
    }
    assert spawns["exec-1"]["outcome"]["status"] == "passed"
    assert spawns["exec-1"]["outcome"]["gate_verdict"] == "pass"
    assert spawns["exec-1"]["task_id_source"] == "execution"
    assert spawns["exec-1"]["related_decision_ids"] == ["test.task_review:task-abil-1"]
    assert spawns["exec-2"]["ability_count"] == 2
    assert spawns["exec-2"]["outcome"]["status"] == "unavailable"
    assert spawns["exec-2"]["related_decision_ids"] == ["test.session_review:sess-abil-2"]
    assert len(spawns["exec-2"]["abilities"]) == 2
    assert spawns["exec-2"]["ability_domains"] == ["legal", "unrecorded"]
    assert spawns["exec-3"]["task_id"] == "task-abil-1"
    assert spawns["exec-3"]["task_id_source"] == "tide.session_opened"
    assert spawns["exec-3"]["training_group"] == {
        "schema": "bench-observation-training-group.v1",
        "sample_key": "exec-3",
        "group_key": "task:task-abil-1",
        "group_key_basis": "task_id",
        "task_group": "task-abil-1",
        "task_group_source": "tide.session_opened",
    }
    assert spawns["exec-2"]["training_group"]["group_key"] == "task:task-abil-2"
    assert manifest["ability_training_quality"]["training_groups"] == {
        "sample_key": "spawn_execution_id",
        "group_key_field": "spawn_executions[].training_group.group_key",
        "distinct_groups": 2,
        "sample_basis_counts": {"task_id": 3},
        "group_basis_counts": {"task_id": 2},
        "multi_execution_groups": 1,
        "executions_in_multi_execution_groups": 2,
        "max_group_size": 2,
        "group_size_counts": {"1": 1, "2": 1},
    }
    assert "split_grouping" in manifest["ability_training_quality"]["training_sample_policy"]
    assert "training_group_field" in manifest["ability_join"]
    assert spawns["exec-3"]["ability_domains"] == ["unrecorded"]
    assert spawns["exec-3"]["outcome"]["status"] == "passed"
    assert spawns["exec-3"]["runtime"]["abilityPromptRenderer"] == "ability-context/2"
    assert spawns["exec-3"]["related_decision_ids"] == ["test.task_review:task-abil-1"]
    assert dataset["ability_lineage"][0]["relation"] == "split"
    assert dataset["ability_lineage"][0]["from"]["ability_id"] == "legal-research"
    assert dataset["ability_lineage"][0]["to"]["ability_id"] == "legal-search"

    written = obs_export.write_training_dataset(dataset, tmp_path / "ability-out")
    for key in ("ability_snapshots_path", "spawn_executions_path", "ability_lineage_path", "manifest_path"):
        assert Path(written[key]).exists()
    disk_manifest = json.loads(Path(written["manifest_path"]).read_text(encoding="utf-8"))
    assert disk_manifest["files"]["spawn_executions"] == "spawn_executions.jsonl"
    disk_spawns = [
        json.loads(line)
        for line in Path(written["spawn_executions_path"]).read_text(encoding="utf-8").splitlines()
    ]
    assert len(disk_spawns) == 3

    # Ability execution evidence is cross-domain and still exported under a domain filter.
    filtered = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-20",
        to_date="2026-12-20",
        domains=["tide"],
        generated_at="2026-12-21T00:00:00Z",
    )
    assert filtered["manifest"]["counts"]["spawn_executions"] == 3
    assert filtered["manifest"]["ability_summary"]["ability_domain_counts"] == {
        "legal": 2,
        "unrecorded": 2,
    }
    quality = manifest["ability_training_quality"]
    assert quality["training_samples"]["by_ability_version"] == {
        "legal-research@1.0.0": {
            "total": 2,
            "tier_counts": {"complete": 0, "partial": 1, "unusable": 1},
            "outcome_scope_counts": {"attempt": 0, "task": 1, "unavailable": 1},
            "outcome_status_counts": {"passed": 1, "unavailable": 1},
            # exec-1 single-ability; exec-2 is multi-ability and must NOT enter
            # the single-ability breakdown even though it references this version.
            "single_ability_total": 1,
            "single_ability_tier_counts": {"complete": 0, "partial": 1, "unusable": 0},
            "single_ability_outcome_scope_counts": {
                "attempt": 0,
                "task": 1,
                "unavailable": 0,
            },
            "single_ability_outcome_status_counts": {"passed": 1},
            "failure_class_counts": {"unobserved": 2},
            "quality_issue_combination_counts": {
                "missing_outcome+missing_task_input_prompt+missing_transcript": 1,
                "missing_task_input_prompt+missing_transcript": 1,
            },
        },
        "legal-search@1.0.0": {
            "total": 2,
            "tier_counts": {"complete": 0, "partial": 1, "unusable": 1},
            "outcome_scope_counts": {"attempt": 0, "task": 1, "unavailable": 1},
            "outcome_status_counts": {"passed": 1, "unavailable": 1},
            # exec-3 single-ability; exec-2 is multi-ability.
            "single_ability_total": 1,
            "single_ability_tier_counts": {"complete": 0, "partial": 1, "unusable": 0},
            "single_ability_outcome_scope_counts": {
                "attempt": 0,
                "task": 1,
                "unavailable": 0,
            },
            "single_ability_outcome_status_counts": {"passed": 1},
            "failure_class_counts": {"unobserved": 2},
            "quality_issue_combination_counts": {
                "missing_outcome+missing_task_input_prompt+missing_transcript": 1,
                "missing_task_input_prompt+missing_transcript": 1,
            },
        },
    }
    assert quality["training_signals"]["by_ability_version"] == {
        "legal-research@1.0.0": {
            "total": 2,
            "with_latency": 0,
            "without_observed_latency": 2,
            "with_tokens": 0,
            "without_observed_tokens": 2,
            "with_cost": 0,
            "without_observed_cost": 2,
        },
        "legal-search@1.0.0": {
            "total": 2,
            "with_latency": 0,
            "without_observed_latency": 2,
            "with_tokens": 0,
            "without_observed_tokens": 2,
            "with_cost": 0,
            "without_observed_cost": 2,
        },
    }
    assert quality["by_ability_version"] == {
        "legal-research@1.0.0": {"available": 0, "unavailable": 2, "total": 2},
        "legal-search@1.0.0": {"available": 0, "unavailable": 2, "total": 2},
    }
    # A multi-ability spawn spanning two versions in the same lineage family
    # counts once per family (unlike per-version membership).
    assert quality["training_samples"]["by_ability_lineage_family"] == {
        "lineage:legal-research@1.0.0": {
            "total": 3,
            "tier_counts": {"complete": 0, "partial": 2, "unusable": 1},
            "outcome_scope_counts": {"attempt": 0, "task": 2, "unavailable": 1},
            "outcome_status_counts": {"passed": 2, "unavailable": 1},
            "single_ability_total": 2,
            "single_ability_tier_counts": {"complete": 0, "partial": 2, "unusable": 0},
            "single_ability_outcome_scope_counts": {
                "attempt": 0,
                "task": 2,
                "unavailable": 0,
            },
            "single_ability_outcome_status_counts": {"passed": 2},
            "failure_class_counts": {"unobserved": 3},
            "quality_issue_combination_counts": {
                "missing_outcome+missing_task_input_prompt+missing_transcript": 1,
                "missing_task_input_prompt+missing_transcript": 2,
            },
        },
    }
    assert quality["training_signals"]["by_ability_lineage_family"] == {
        "lineage:legal-research@1.0.0": {
            "total": 3,
            "with_latency": 0,
            "without_observed_latency": 3,
            "with_tokens": 0,
            "without_observed_tokens": 3,
            "with_cost": 0,
            "without_observed_cost": 3,
        },
    }
    assert quality["by_ability_lineage_family"] == {
        "lineage:legal-research@1.0.0": {"available": 0, "unavailable": 3, "total": 3},
    }


def test_ability_lineage_family_index_merges_cycles_and_spawn_membership():
    version_keys = [
        "a@1.0.0",
        "b@1.0.0",
        "c@1.0.0",
        "d@1.0.0",
        "e@1.0.0",
        "f@1.0.0",
    ]
    lineage = [
        {"from": {"ability_id": "a", "version": "1.0.0"}, "to": {"ability_id": "c", "version": "1.0.0"}},
        {"from": {"ability_id": "b", "version": "1.0.0"}, "to": {"ability_id": "c", "version": "1.0.0"}},
        {"from": {"ability_id": "e", "version": "1.0.0"}, "to": {"ability_id": "f", "version": "1.0.0"}},
        {"from": {"ability_id": "f", "version": "1.0.0"}, "to": {"ability_id": "e", "version": "1.0.0"}},
    ]
    index, families = obs_export._ability_lineage_family_index(version_keys, lineage)
    assert families == {
        "lineage:a@1.0.0|b@1.0.0": {
            "roots": ["a@1.0.0", "b@1.0.0"],
            "members": ["a@1.0.0", "b@1.0.0", "c@1.0.0"],
        },
        "lineage:d@1.0.0": {
            "roots": ["d@1.0.0"],
            "members": ["d@1.0.0"],
        },
        "lineage:cycle:e@1.0.0": {
            "roots": [],
            "members": ["e@1.0.0", "f@1.0.0"],
        },
    }
    assert index["c@1.0.0"] == "lineage:a@1.0.0|b@1.0.0"
    spawn = {
        "abilities": [
            {"ability_id": "a", "version": "1.0.0"},
            {"ability_id": "c", "version": "1.0.0"},
        ]
    }
    assert obs_export._ability_lineage_families(spawn, index) == [
        "lineage:a@1.0.0|b@1.0.0"
    ]
    missing = {"abilities": [{"ability_id": "missing-ability", "version": "9.9.9"}]}
    assert obs_export._ability_lineage_families(missing, index) == [
        "lineage:missing-ability@9.9.9"
    ]
    assert obs_export._ability_lineage_families({"abilities": []}, index) == [
        "unrecorded"
    ]


def test_training_sample_diagnostics_failure_class_and_issue_codes():
    def base_spawn():
        return {
            "spawn_execution_id": "exec-diag",
            "ability_count": 1,
            "task_input": {
                "status": "available",
                "prompt": "do the task",
                "acceptance": [{"id": "a", "kind": "output-contains", "expect": "ok"}],
            },
            "outcome": {
                "status": "passed",
                "scope": "task",
                "gate_verdict": "pass",
            },
            "execution_transcript": {
                "status": "available",
                "truncated": False,
                "entries": [{"response": "ok", "system_prompt_digest": "d" * 64}],
            },
            "execution_evidence": {
                "status": "available",
                "truncated": False,
                "latest_evidence": {"failure_class": None, "facts": {}},
            },
        }

    # Structured failure class falls back to latest_evidence.facts.failureClass.
    error_spawn = base_spawn()
    error_spawn["outcome"]["status"] = "failed"
    error_spawn["execution_transcript"]["entries"] = [{"response": "", "error": "boom"}]
    error_spawn["execution_evidence"]["latest_evidence"] = {
        "failure_class": None,
        "facts": {"failureClass": "infra_failed"},
    }
    sample = obs_export._training_sample(error_spawn)
    assert sample["tier"] == "partial"
    assert sample["missing"] == ["transcript_response"]
    assert sample["quality_issue_codes"] == [
        "missing_transcript_response",
        "transcript_error",
    ]
    assert sample["failure_class"] == "infra_failed"

    # Truncation is a fidelity warning in quality_issue_codes but never lowers tier.
    truncated_spawn = base_spawn()
    truncated_spawn["execution_transcript"]["truncated"] = True
    truncated_spawn["execution_evidence"]["truncated"] = True
    truncated_spawn["execution_evidence"]["latest_evidence"] = {
        "failure_class": "agent_failed",
        "facts": {},
    }
    sample = obs_export._training_sample(truncated_spawn)
    assert sample["tier"] == "complete"
    assert sample["missing"] == []
    assert sample["quality_issue_codes"] == [
        "transcript_truncated",
        "evidence_truncated",
    ]
    assert sample["failure_class"] == "agent_failed"

    # Empty/unobserved evidence stays null; error free text is never parsed for a class.
    text_only_spawn = base_spawn()
    text_only_spawn["execution_transcript"]["entries"] = [
        {"response": "", "error": "infra_failed: timeout"}
    ]
    text_only_spawn["execution_evidence"] = {
        "status": "unavailable",
        "truncated": False,
        "latest_evidence": None,
    }
    sample = obs_export._training_sample(text_only_spawn)
    assert sample["tier"] == "partial"
    assert sample["quality_issue_codes"] == [
        "missing_transcript_response",
        "transcript_error",
    ]
    assert sample["failure_class"] is None

    unavailable_spawn = base_spawn()
    unavailable_spawn["task_input"] = {"status": "unavailable", "prompt": None, "acceptance": None}
    unavailable_spawn["outcome"] = {"status": "unavailable", "scope": None, "gate_verdict": None}
    unavailable_spawn["execution_transcript"] = {"status": "unavailable", "entries": []}
    unavailable_spawn["execution_evidence"] = {"status": "unavailable", "latest_evidence": None}
    sample = obs_export._training_sample(unavailable_spawn)
    assert sample["tier"] == "unusable"
    assert sample["quality_issue_codes"] == [
        "missing_task_input_prompt",
        "missing_outcome",
        "missing_transcript",
    ]
    assert sample["failure_class"] is None


def test_training_group_fallback_and_manifest_summary(temp_db):
    conn = temp_db["conn"]
    decided_ms = int(datetime(2026, 12, 20, 4, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)

    def fact(fact_id: str, schema_name: str, payload: dict):
        return {
            "fact_id": fact_id,
            "event_id": fact_id,
            "tenant_id": "finddata",
            "schema_name": schema_name,
            "schema_version": 1,
            "occurred_at": datetime(2026, 12, 20, 4, 0, 0, tzinfo=timezone.utc),
            "recorded_at": datetime(2026, 12, 20, 4, 0, 1, tzinfo=timezone.utc),
            "owner": {"domain_id": "platform", "workspace_id": "bench-obs", "owner": "observation"},
            "source": {
                "system": "test",
                "table_or_endpoint": "test",
                "collector_id": "test",
                "collector_version": "0.1.0",
                "record_key": fact_id,
                "schema_source": "test",
            },
            "subject": {"kind": "spawn_execution", "key": fact_id},
            "dimensions": {"bucket": "2026-12-20"},
            "payload": payload,
            "evidence_refs": [],
        }

    digest = "a" * 64
    facts = [
        fact(
            "ability:version:group-research@1.0.0",
            "ability.snapshot",
            {
                "ability_id": "group-research",
                "version": "1.0.0",
                "digest": digest,
                "published_at_ms": decided_ms,
                "bucket": "2026-12-20",
                "manifest": {
                    "id": "group-research",
                    "version": "1.0.0",
                    "domain": "legal-research",
                },
            },
        )
    ]
    spawn_specs = [
        ("exec-group-a", "task-shared", "sess-a", True),
        ("exec-group-b", "task-shared", "sess-b", True),
        # Unknown task_id and no tide.session_opened mapping: each execution
        # must receive its own unique fallback group (never a shared unknown).
        ("exec-fallback-c", None, "sess-c", False),
        ("exec-fallback-d", None, "sess-d", False),
    ]
    for execution_id, task_id, session_id, with_task in spawn_specs:
        payload = {
            "execution_id": execution_id,
            "mount_id": f"mount-{execution_id}",
            "ability_count": 1,
            "ability_set_digest": "b" * 64,
            "abilities": [{"ability_id": "group-research", "version": "1.0.0", "digest": digest}],
            "created_at_ms": decided_ms,
            "bucket": "2026-12-20",
            "session_id": session_id,
            "harness": "acp",
            "mode": "spawn",
            "runtime": {},
        }
        if with_task:
            payload["task_id"] = task_id
        facts.append(fact(f"ability:spawn_execution:{execution_id}", "ability.spawn_execution", payload))
    store.insert_facts(conn, facts)
    conn.commit()

    dataset = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-20",
        to_date="2026-12-20",
        generated_at="2026-12-21T00:00:00Z",
    )
    spawns = {s["spawn_execution_id"]: s for s in dataset["spawn_executions"]}
    assert spawns["exec-group-a"]["training_group"] == {
        "schema": "bench-observation-training-group.v1",
        "sample_key": "exec-group-a",
        "group_key": "task:task-shared",
        "group_key_basis": "task_id",
        "task_group": "task-shared",
        "task_group_source": "execution",
    }
    assert spawns["exec-group-b"]["training_group"]["group_key"] == "task:task-shared"
    assert spawns["exec-fallback-c"]["training_group"] == {
        "schema": "bench-observation-training-group.v1",
        "sample_key": "exec-fallback-c",
        "group_key": "execution:exec-fallback-c",
        "group_key_basis": "execution_fallback",
        "task_group": None,
        "task_group_source": None,
    }
    assert spawns["exec-fallback-d"]["training_group"]["group_key"] == "execution:exec-fallback-d"
    fallback_keys = {
        spawns["exec-fallback-c"]["training_group"]["group_key"],
        spawns["exec-fallback-d"]["training_group"]["group_key"],
    }
    assert len(fallback_keys) == 2
    assert dataset["manifest"]["ability_training_quality"]["training_groups"] == {
        "sample_key": "spawn_execution_id",
        "group_key_field": "spawn_executions[].training_group.group_key",
        "distinct_groups": 3,
        "sample_basis_counts": {"execution_fallback": 2, "task_id": 2},
        "group_basis_counts": {"execution_fallback": 2, "task_id": 1},
        "multi_execution_groups": 1,
        "executions_in_multi_execution_groups": 2,
        "max_group_size": 2,
        "group_size_counts": {"1": 2, "2": 1},
    }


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
        assert body["catalog_release_id"] == "tide-observation-v2"
        assert body["digest"] == result["catalog"]["digest"]
        assert len(body["definitions"]) == 64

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
        health_body = r.json()
        assert health_body["status"] == "ok"
        assert health_body["max_age_seconds"] == 7200
        assert health_body["checked_at"]
        assert health_body["stale_collectors"] == []
        assert health_body["collectors"][0]["fresh"] is True
        assert health_body["collectors"][0]["age_seconds"] is not None
        r = client.get(
            "/api/v1/obs/health", params={"max_age_seconds": 0}, headers=_HEADERS
        )
        assert r.status_code == 200, r.text
        stale_health = r.json()
        assert stale_health["status"] == "degraded"
        assert stale_health["max_age_seconds"] == 0
        assert "tide" in stale_health["stale_collectors"]
        assert any(
            alert["code"] == "collector_stale" and alert["collector_id"] == "tide"
            for alert in stale_health["freshness_alerts"]
        )
        assert all(c["fresh"] is False for c in stale_health["collectors"])

        r = client.get(
            "/api/v1/obs/coverage",
            params={"from": "2026-12-19", "to": "2026-12-20"},
            headers=_HEADERS,
        )
        assert r.status_code == 200, r.text
        coverage = r.json()
        assert coverage["tenant_id"] == "finddata"
        assert set(coverage["domains"]) == {"tide"}
        tide_cov = coverage["domains"]["tide"]
        assert tide_cov["definitions_total"] == 64
        assert tide_cov["days_with_any_snapshot"] == 2
        assert tide_cov["last_bucket"] == "2026-12-20"
        assert tide_cov["missing_days"] == []
        assert tide_cov["snapshots"]["total"] == sum(tide_cov["snapshots"]["by_quality"].values())
        assert tide_cov["dimensions"]["snapshots_checked"] == tide_cov["snapshots"]["total"]
        assert tide_cov["dimensions"]["snapshots_missing_declared_dimensions"] == 0
        assert tide_cov["dimensions"]["missing_dimension_ratio"] == 0.0
        assert tide_cov["dimensions"]["missing_by_dimension"] == {}
        assert tide_cov["grain"]["duplicate_definition_buckets"] == 0
        assert tide_cov["grain"]["duplicate_rows"] == 0
        assert tide_cov["grain"]["active_snapshots"] == tide_cov["grain"]["definition_buckets"]
        assert tide_cov["contract"]["snapshots_checked"] == tide_cov["snapshots"]["total"]
        assert tide_cov["contract"]["snapshots_with_violations"] == 0
        assert tide_cov["contract"]["violations_by_code"] == {}
        assert tide_cov["definition_days"]["internal_gap_cells"] == 0
        assert tide_cov["definition_days"]["definitions_with_internal_gaps"] == 0
        assert coverage["cross_domain"]["days_with_all_domains"] == 2
        assert coverage["cross_domain"]["effective_window"]["from"] == "2026-12-19"
        assert coverage["cross_domain"]["effective_window"]["to"] == "2026-12-20"
        assert coverage["cross_domain"]["effective_window"]["days"] == 2
        assert coverage["alerts"]["schema"] == "bench-observation-coverage-alerts/v1"
        assert coverage["alerts"]["policy"] == {
            "min_ok_ratio_warn_below": 0.5,
            "max_stale_days": 2,
        }
        assert isinstance(coverage["alerts"]["items"], list)
        assert coverage["contract_ok"] is True
        r = client.get(
            "/api/v1/obs/coverage",
            params={
                "from": "2026-12-19",
                "to": "2026-12-20",
                "min_ok_ratio": 0.9,
                "max_stale_days": 1,
            },
            headers=_HEADERS,
        )
        assert r.status_code == 200, r.text
        assert r.json()["alerts"]["policy"] == {
            "min_ok_ratio_warn_below": 0.9,
            "max_stale_days": 1,
        }
        r = client.get(
            "/api/v1/obs/coverage",
            params={"from": "2026-12-19", "to": "2026-12-20", "domain": "tide"},
            headers=_HEADERS,
        )
        assert r.status_code == 200, r.text
        assert set(r.json()["domains"]) == {"tide"}
        r = client.get(
            "/api/v1/obs/coverage",
            params={"from": "2026-12-19", "to": "2026-12-20", "domain": "nope"},
            headers=_HEADERS,
        )
        assert r.status_code == 400, r.text
        r = client.get(
            "/api/v1/obs/coverage",
            params={"from": "2026-12-21", "to": "2026-12-20"},
            headers=_HEADERS,
        )
        assert r.status_code == 400, r.text

        r = client.get("/api/v1/obs/catalog-release?release_id=tide-observation-v2", headers=_HEADERS)
        assert r.status_code == 200, r.text
        assert r.json()["catalog_release_id"] == "tide-observation-v2"

        r = client.get(
            "/api/v1/obs/export/training",
            params={"from": "2026-12-20", "to": "2026-12-20", "domain": "tide"},
            headers=_HEADERS,
        )
        assert r.status_code == 200, r.text
        export_body = r.json()
        assert export_body["manifest"]["schema"] == "bench-observation-training-manifest.v1"
        assert export_body["manifest"]["counts"]["records"] == len(export_body["records"]) > 0
        assert all(rec["domain"] == "tide" for rec in export_body["records"])
        assert any(rec["metric"]["definition_id"] == "tide.done_cards" for rec in export_body["records"])
        assert export_body["decisions"] == []
        assert isinstance(export_body["decision_summaries"], list)
        assert export_body["manifest"]["decision_join"]["keys"] == ["tenant_id", "domain", "bucket"]

        r = client.get(
            "/api/v1/obs/export/training",
            params={
                "from": "2026-12-20",
                "to": "2026-12-20",
                "domain": "tide",
                "split_basis": "prompt",
                "min_rows_per_split": 2,
            },
            headers=_HEADERS,
        )
        assert r.status_code == 200, r.text
        v19_body = r.json()["manifest"]
        assert v19_body["split_manifest"]["basis"] == "prompt"
        assert v19_body["split_coverage"]["minimum_rows_per_split"] == 2
        r = client.get(
            "/api/v1/obs/export/training",
            params={
                "from": "2026-12-20",
                "to": "2026-12-20",
                "split_basis": "not-a-basis",
            },
            headers=_HEADERS,
        )
        assert r.status_code == 422

        r = client.get(
            "/api/v1/obs/export/training",
            params={"from": "2026-12-20", "to": "2026-12-20", "domain": "platform"},
            headers=_HEADERS,
        )
        assert r.status_code == 200, r.text
        assert r.json()["records"] == []

        r = client.get(
            "/api/v1/obs/export/training",
            params={"from": "2026-12-20", "to": "2026-12-20", "domain": "nope"},
            headers=_HEADERS,
        )
        assert r.status_code == 400

        r = client.get(
            "/api/v1/obs/export/training",
            params={"from": "2026-12-21", "to": "2026-12-20"},
            headers=_HEADERS,
        )
        assert r.status_code == 400

        r = client.get("/api/v1/obs/definitions")
        assert r.status_code in (401, 403)

        # Non-admin readers only see the default tenant unless a trusted
        # obs-tenant:<id> group grants another tenant; admins may cross tenants.
        reader_headers = {"x-cloud-gateway-secret": SECRET, "x-forwarded-email": "reader@example.com"}
        r = client.get(
            "/api/v1/obs/snapshots",
            params={"from": "2026-12-20", "to": "2026-12-20", "tenant": "finddata"},
            headers=reader_headers,
        )
        assert r.status_code == 200, r.text
        assert r.json()["tenant_id"] == "finddata"
        r = client.get(
            "/api/v1/obs/snapshots",
            params={"from": "2026-12-20", "to": "2026-12-20", "tenant": "acme"},
            headers=reader_headers,
        )
        assert r.status_code == 403, r.text
        r = client.get(
            "/api/v1/obs/health",
            params={"tenant": "bad tenant"},
            headers=reader_headers,
        )
        assert r.status_code == 400, r.text
        acme_reader = {**reader_headers, "x-forwarded-groups": "obs-tenant:acme"}
        r = client.get(
            "/api/v1/obs/snapshots",
            params={"from": "2026-12-20", "to": "2026-12-20", "tenant": "acme"},
            headers=acme_reader,
        )
        assert r.status_code == 200, r.text
        assert r.json()["tenant_id"] == "acme"
        assert r.json()["snapshots"] == []
        r = client.get(
            "/api/v1/obs/snapshots",
            params={"from": "2026-12-20", "to": "2026-12-20"},
            headers=acme_reader,
        )
        assert r.status_code == 403, r.text
        r = client.get(
            "/api/v1/obs/export/training",
            params={"from": "2026-12-20", "to": "2026-12-20", "tenant": "acme"},
            headers=reader_headers,
        )
        assert r.status_code == 403, r.text
        r = client.get(
            "/api/v1/obs/coverage",
            params={"from": "2026-12-20", "to": "2026-12-20", "tenant": "acme"},
            headers=reader_headers,
        )
        assert r.status_code == 403, r.text
        r = client.get(
            "/api/v1/obs/health",
            params={"tenant": "acme"},
            headers=_HEADERS,
        )
        assert r.status_code == 200, r.text


def test_coverage_alerts_unit():
    clean = {
        "contract_ok": True,
        "from_date": "2026-12-20",
        "to_date": "2026-12-20",
        "catalog_validation_errors": [],
        "domains": {
            "tide": {
                "definitions_total": 1,
                "definitions_with_data": 1,
                "definitions_missing_count": 0,
                "definitions_missing": [],
                "last_ok_bucket": "2026-12-20",
                "snapshots": {"total": 1, "ok_or_partial_ratio": 1.0},
            }
        },
        "cross_domain": {
            "effective_window": {
                "from": "2026-12-20",
                "to": "2026-12-20",
                "days": 1,
                "days_with_all_domains_ok_or_partial": 1,
                "missing_any_domain_ok_or_partial": [],
            }
        },
    }
    result = obs_query.build_coverage_alerts(clean, min_ok_ratio=0.5, max_stale_days=2)
    assert result["status"] == "ok"
    assert result["items"] == []

    broken = {
        "contract_ok": False,
        "from_date": "2026-12-18",
        "to_date": "2026-12-20",
        "catalog_validation_errors": [{"catalog_id": "bad", "errors": ["oops"]}],
        "domains": {
            "empty": {
                "definitions_total": 2,
                "definitions_with_data": 0,
                "definitions_missing_count": 2,
                "definitions_missing": ["empty.a", "empty.b"],
                "last_ok_bucket": None,
                "snapshots": {"total": 0, "ok_or_partial_ratio": None},
            },
            "partial": {
                "definitions_total": 2,
                "definitions_with_data": 1,
                "definitions_missing_count": 1,
                "definitions_missing": ["partial.b"],
                "last_ok_bucket": "2026-12-15",
                "snapshots": {"total": 10, "ok_or_partial_ratio": 0.2},
                "dimensions": {
                    "snapshots_checked": 10,
                    "snapshots_missing_declared_dimensions": 2,
                    "missing_dimension_ratio": 0.2,
                    "missing_by_dimension": {"bucket": 2},
                },
                "grain": {
                    "definition_buckets": 4,
                    "active_snapshots": 10,
                    "duplicate_definition_buckets": 2,
                    "duplicate_rows": 6,
                    "max_snapshots_per_definition_bucket": 3,
                },
                "contract": {
                    "snapshots_checked": 10,
                    "snapshots_with_violations": 1,
                    "violation_ratio": 0.1,
                    "violations_by_code": {"value_null_for_measured_quality": 1},
                    "sample_violations": [
                        {
                            "snapshot_id": "s1",
                            "definition_id": "partial.a",
                            "bucket": "2026-12-20",
                            "codes": ["value_null_for_measured_quality"],
                        }
                    ],
                },
                "definition_days": {
                    "observed_buckets": 3,
                    "definition_buckets_present": 4,
                    "definitions_with_internal_gaps": 1,
                    "internal_gap_cells": 2,
                    "missing_by_definition": {"partial.a": ["2026-12-19", "2026-12-20"]},
                },
            },
        },
        "cross_domain": {
            "effective_window": {
                "from": "2026-12-18",
                "to": "2026-12-20",
                "days": 3,
                "days_with_all_domains_ok_or_partial": 1,
                "missing_any_domain_ok_or_partial": ["2026-12-18", "2026-12-19"],
            }
        },
    }
    alerts = obs_query.build_coverage_alerts(broken, min_ok_ratio=0.5, max_stale_days=2)
    assert alerts["status"] == "critical"
    codes = {(item["code"], item.get("domain")) for item in alerts["items"]}
    assert ("catalog_contract_invalid", None) in codes
    assert ("domain_zero_data", "empty") in codes
    assert ("domain_missing_definitions", "partial") in codes
    assert ("domain_ok_ratio_low", "partial") in codes
    assert ("domain_dimension_missing", "partial") in codes
    assert ("domain_duplicate_definition_bucket", "partial") in codes
    assert ("domain_contract_violation", "partial") in codes
    assert ("domain_definition_day_gap", "partial") in codes
    assert ("domain_no_recent_ok", "partial") in codes
    assert ("cross_domain_gap", None) in codes


def test_obs_tenant_policy_unit(monkeypatch):
    from src.web.obs_tenant import resolve_tenant_for_user, validate_tenant_id
    from src.web.auth.deps import User

    reader = User(sub="reader", scopes=["content:read"], groups=["team-a", "obs-tenant:Acme"])
    local_reader = User(sub="local", scopes=["content:read"], groups=["team-a"])
    admin = User(sub="admin", scopes=["*"])
    assert resolve_tenant_for_user(local_reader) == "finddata"
    assert resolve_tenant_for_user(reader, "acme") == "acme"
    assert resolve_tenant_for_user(admin, "acme_2") == "acme_2"
    with pytest.raises(PermissionError):
        resolve_tenant_for_user(local_reader, "globex")
    with pytest.raises(PermissionError):
        resolve_tenant_for_user(reader)  # explicit tenant groups narrow access
    with pytest.raises(ValueError):
        validate_tenant_id("../etc")
    monkeypatch.setenv("BENCH_OBS_DEFAULT_TENANT", "default_t")
    monkeypatch.setenv("BENCH_OBS_TENANT_GROUP_PREFIX", "tenant:")
    reader2 = User(sub="r2", scopes=["content:read"], groups=["tenant:globex"])
    assert resolve_tenant_for_user(reader2, "globex") == "globex"
    with pytest.raises(PermissionError):
        resolve_tenant_for_user(reader2)


def test_coverage_contract_audit_and_definition_day_gap(temp_db):
    _seed_source(temp_db["dsn"])
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as conn:
        obs_catalog.publish_seed_catalog(conn)
    _collect(temp_db, days=3, end_date="2026-12-20")
    conn = temp_db["conn"]
    conn.commit()
    with conn.cursor() as cur:
        # 1) Contract violation: measured snapshot with null value.
        cur.execute(
            """
            UPDATE obs_metric_snapshots
               SET value = NULL
             WHERE tenant_id = 'finddata'
               AND definition_id = 'tide.done_cards'
               AND bucket = '2026-12-20'
            """
        )
        # 2) Contract violation: bucket/window alignment + future end.
        cur.execute(
            """
            UPDATE obs_metric_snapshots
               SET window_end = now() + interval '10 days'
             WHERE tenant_id = 'finddata'
               AND definition_id = 'tide.claims'
               AND bucket = '2026-12-20'
            """
        )
        # 3) Internal definition-day gap: remove the middle day for one definition.
        cur.execute(
            """
            DELETE FROM obs_metric_snapshots
             WHERE tenant_id = 'finddata'
               AND definition_id = 'tide.done_cards'
               AND bucket = '2026-12-19'
            """
        )
    conn.commit()

    report = obs_query.coverage(
        conn,
        tenant_id="finddata",
        from_date="2026-12-18",
        to_date="2026-12-20",
    )
    tide = report["domains"]["tide"]
    assert tide["contract"]["snapshots_with_violations"] >= 2
    by_code = tide["contract"]["violations_by_code"]
    assert by_code.get("value_null_for_measured_quality", 0) >= 1
    assert by_code.get("bucket_time_mismatch", 0) >= 1
    assert by_code.get("window_end_in_future", 0) >= 1
    assert tide["contract"]["sample_violations"]
    assert tide["definition_days"]["definitions_with_internal_gaps"] == 1
    assert tide["definition_days"]["internal_gap_cells"] == 1
    assert tide["definition_days"]["missing_by_definition"]["tide.done_cards"] == [
        "2026-12-19"
    ]
    codes = {
        (item["code"], item.get("domain")) for item in report["alerts"]["items"]
    }
    assert ("domain_contract_violation", "tide") in codes
    assert ("domain_definition_day_gap", "tide") in codes
    contract_alert = next(
        item
        for item in report["alerts"]["items"]
        if item["code"] == "domain_contract_violation"
    )
    assert contract_alert["severity"] == "critical"


def test_export_training_dataset_filters_quality_and_writes_manifest(temp_db, tmp_path):
    _seed_source(temp_db["dsn"])
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as conn:
        obs_catalog.publish_seed_catalog(conn)
    _collect(temp_db, days=3, end_date="2026-12-20")
    conn = temp_db["conn"]
    conn.commit()

    dataset = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-19",
        to_date="2026-12-20",
        generated_at="2026-12-28T03:00:00Z",
    )
    records = dataset["records"]
    manifest = dataset["manifest"]
    assert records, "expected active tide snapshots in range"
    assert all(r["domain"] == "tide" for r in records)
    assert all(r["ability"] == "tide_delivery" for r in records)
    assert all(r["label"]["quality_status"] in ("ok", "partial") for r in records)
    assert all(r["label"]["quality_status"] != "no_denominator" for r in records)
    done = next(
        r
        for r in records
        if r["metric"]["definition_id"] == "tide.done_cards" and r["time"]["bucket"] == "2026-12-20"
    )
    assert done["label"]["value"] == 1.0
    assert done["metric"]["title"]
    assert done["provenance"]["catalog_digest"] == dataset["manifest"]["catalogs"][0]["digest"]
    assert manifest["counts"]["records"] == len(records)
    assert manifest["counts"]["by_domain"] == {"tide": len(records)}
    assert manifest["watermark"]["min_bucket"] == "2026-12-19"
    assert manifest["watermark"]["max_bucket"] == "2026-12-20"
    assert manifest["digest"]["records_jsonl"] == hashlib.sha256(dataset["jsonl"].encode("utf-8")).hexdigest()
    assert manifest["dataset_id"].startswith("obs-train-")
    assert any("decision" in item for item in manifest["limitations"])

    # Deterministic dataset_id/digest regardless of generated_at.
    dataset_again = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-19",
        to_date="2026-12-20",
        generated_at="2026-12-28T04:00:00Z",
    )
    assert dataset_again["manifest"]["dataset_id"] == manifest["dataset_id"]
    assert dataset_again["manifest"]["digest"] == manifest["digest"]

    # Quality filter is explicit: asking only for no_denominator returns those
    # records and does not leak into the default export.
    nd_dataset = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-19",
        to_date="2026-12-20",
        include_quality_statuses=("no_denominator",),
    )
    assert nd_dataset["records"]
    assert all(r["label"]["quality_status"] == "no_denominator" for r in nd_dataset["records"])
    assert all(r["label"]["value"] is None for r in nd_dataset["records"])

    # Incremental export and domain filtering.
    empty = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-19",
        to_date="2026-12-20",
        since_computed_at="2999-01-01T00:00:00Z",
    )
    assert empty["records"] == []
    assert empty["manifest"]["counts"]["records"] == 0
    assert empty["manifest"]["digest"]["records_jsonl"] == hashlib.sha256(b"").hexdigest()
    platform = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-19",
        to_date="2026-12-20",
        domains=["platform"],
    )
    assert platform["records"] == []
    assert platform["manifest"]["counts"]["skipped_by_domain"] > 0
    with pytest.raises(ValueError):
        obs_export.build_training_dataset(
            conn,
            tenant_id="finddata",
            from_date="2026-12-19",
            to_date="2026-12-20",
            domains=["nope"],
        )

    written = obs_export.write_training_dataset(dataset, tmp_path)
    assert Path(written["records_path"]).read_text(encoding="utf-8") == dataset["jsonl"]
    on_disk_manifest = json.loads(Path(written["manifest_path"]).read_text(encoding="utf-8"))
    assert on_disk_manifest["dataset_id"] == manifest["dataset_id"]
    assert on_disk_manifest["counts"]["records"] == len(records)

    # Complete-day semantics: an in-progress bucket is excluded by default and
    # counted; explicit include_incomplete includes it with bucket_complete=false.
    partial_day = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-19",
        to_date="2026-12-20",
        generated_at="2026-12-20T10:00:00Z",
    )
    assert partial_day["records"]
    assert {r["time"]["bucket"] for r in partial_day["records"]} == {"2026-12-19"}
    assert all(r["time"]["bucket_complete"] is True for r in partial_day["records"])
    assert partial_day["manifest"]["counts"]["skipped_incomplete"] > 0
    assert partial_day["manifest"]["counts"]["incomplete_records"] == 0
    assert partial_day["manifest"]["filters"]["include_incomplete"] is False

    with_incomplete = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-19",
        to_date="2026-12-20",
        generated_at="2026-12-20T10:00:00Z",
        include_incomplete=True,
    )
    buckets = {r["time"]["bucket"] for r in with_incomplete["records"]}
    assert buckets == {"2026-12-19", "2026-12-20"}
    day20 = [r for r in with_incomplete["records"] if r["time"]["bucket"] == "2026-12-20"]
    assert day20 and all(r["time"]["bucket_complete"] is False for r in day20)
    assert with_incomplete["manifest"]["counts"]["incomplete_records"] == len(day20)
    assert with_incomplete["manifest"]["counts"]["skipped_incomplete"] == 0
    assert with_incomplete["manifest"]["filters"]["include_incomplete"] is True
    assert with_incomplete["manifest"]["dataset_id"] != partial_day["manifest"]["dataset_id"]


def test_catalog_release_immutability_and_pack_v2_publish(temp_db):
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as conn:
        first = obs_catalog.publish_seed_catalog(conn)
        # Re-publishing identical payload is idempotent.
        repeat = obs_catalog.publish_seed_catalog(conn)
        assert repeat["digest"] == first["digest"]
        payload = obs_catalog.load_seed_catalog()
        mutated = dict(payload)
        mutated["definitions"] = [dict(d) for d in payload["definitions"]]
        mutated["definitions"][0]["title"] = mutated["definitions"][0]["title"] + " (mutated)"
        with pytest.raises(store.ObsContractError) as excinfo:
            store.publish_catalog_release(conn, mutated, source="test")
        assert "immutable_conflict" in str(excinfo.value)
        # Original release/version/digest remains the latest readable one.
        latest = store.latest_catalog(conn, payload["catalog_id"])
        assert latest["digest"] == first["digest"]
        assert latest["version"] == payload["version"]

        pack_v1 = (
            Path(__file__).resolve().parents[1]
            / "src/bench/obs/catalogs/pack-observation-v1.yaml"
        )
        pack_v2 = (
            Path(__file__).resolve().parents[1]
            / "src/bench/obs/catalogs/pack-observation-v2.yaml"
        )
        pub_v1 = obs_catalog.publish_seed_catalog(conn, path=pack_v1)
        assert pub_v1["catalog_release_id"] == "pack-observation-v1"
        pub = obs_catalog.publish_seed_catalog(conn, path=pack_v2)
        assert pub["catalog_release_id"] == "pack-observation-v2"
        assert pub["version"] == "2"
        latest_pack = store.latest_catalog(conn, "pack-observation")
        assert latest_pack["catalog_release_id"] == "pack-observation-v2"
        assert latest_pack["digest"] == pub["digest"]
        # Historical v1 rows are untouched.
        with conn.cursor() as cur:
            cur.execute(
                "SELECT count(DISTINCT catalog_release_id) AS n FROM obs_catalog_releases WHERE catalog_id = 'pack-observation'"
            )
            assert cur.fetchone()["n"] == 2


def _bench_obs_role_dsn() -> str:
    parsed = urlparse(_base_dsn())
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 5432
    auth = f"bench_obs:{parsed.password}" if parsed.password else "bench_obs"
    return f"postgresql://{auth}@{host}:{port}"


def _rls_fact(tenant: str, event_id: str, occurred_at: str) -> dict:
    return {
        "event_id": event_id,
        "schema_name": "tide.task_event",
        "schema_version": 1,
        "occurred_at": occurred_at,
        "recorded_at": occurred_at,
        "owner": {"domain_id": "tide", "workspace_id": "ws", "owner": "tester"},
        "source": {"system": "test", "table_or_endpoint": "task_events", "collector_id": "tide"},
        "subject": {"kind": "task", "key": f"task-{event_id}"},
        "dimensions": {},
        "payload": {"event_type": "task.done", "task_id": "task-rls", "at_ms": 1},
        "evidence_refs": [],
        "tenant_id": tenant,
    }


def _rls_health(tenant: str, finished_at: str, run: str) -> dict:
    return {
        "run_id": run,
        "collector_id": "tide",
        "tenant_id": tenant,
        "started_at": finished_at,
        "finished_at": finished_at,
        "status": "ok",
        "facts_written": 1,
        "declared_dimensions": [],
        "produced_dimensions": [],
        "gaps": [],
        "source_reconciliation": {},
    }


def _rls_snapshot(tenant: str, snapshot_id: str, computed_at: str) -> dict:
    return {
        "snapshot_id": snapshot_id,
        "revision": 1,
        "definition_id": "tide.done_cards",
        "definition_version": 1,
        "catalog_digest": "d" * 64,
        "tenant_id": tenant,
        "window_start": "2026-12-28T00:00:00Z",
        "window_end": "2026-12-28T16:00:00Z",
        "bucket": "2026-12-28",
        "cohort_key": "all",
        "value": 1.0,
        "numerator": 1.0,
        "denominator": 1.0,
        "sample_count": 1,
        "quality": {"status": "ok", "gaps": []},
        "source_reconciliation": {},
        "dimensions": {},
        "computed_at": computed_at,
        "payload": {},
    }


def test_bench_obs_rls_retention_and_deletion_audit():
    name = f"bench_obs_rls_{os.getpid()}_{uuid.uuid4().hex[:8]}"
    admin_dsn = _with_db(_base_dsn(), "postgres")
    parsed_base = urlparse(_base_dsn())
    admin = psycopg.connect(admin_dsn, autocommit=True)
    try:
        with admin.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = 'bench_obs'")
            if cur.fetchone() is None:
                if parsed_base.password:
                    cur.execute(
                        sql.SQL("CREATE ROLE bench_obs LOGIN PASSWORD {}").format(
                            sql.Literal(parsed_base.password)
                        )
                    )
                else:
                    cur.execute("CREATE ROLE bench_obs LOGIN")
            else:
                cur.execute("ALTER ROLE bench_obs LOGIN")
                if parsed_base.password:
                    cur.execute(
                        sql.SQL("ALTER ROLE bench_obs PASSWORD {}").format(
                            sql.Literal(parsed_base.password)
                        )
                    )
            cur.execute(f'CREATE DATABASE "{name}" OWNER bench_obs')
    finally:
        admin.close()
    rls_dsn = f"{_bench_obs_role_dsn()}/{name}"
    try:
        bootstrap = psycopg.connect(rls_dsn, row_factory=dict_row)
        try:
            store.ensure_schema(bootstrap)
            bootstrap.commit()
        finally:
            bootstrap.close()

        old = "2026-01-01T00:00:00Z"
        new = "2026-12-28T12:00:00Z"
        conn = psycopg.connect(rls_dsn, row_factory=dict_row)
        try:
            # Insert tenant_a (old + new) and tenant_b (old) data as bench_obs.
            store.insert_facts(conn, [_rls_fact("tenant_a", "a-old", old), _rls_fact("tenant_a", "a-new", new)])
            store.insert_facts(conn, [_rls_fact("tenant_b", "b-old", old)])
            store.insert_snapshot_if_changed(conn, _rls_snapshot("tenant_a", "snap-a", old))
            store.insert_snapshot_if_changed(conn, _rls_snapshot("tenant_b", "snap-b", old))
            store.write_health(conn, _rls_health("tenant_a", old, "run-a"))
            store.write_health(conn, _rls_health("tenant_b", old, "run-b"))
            store.set_checkpoint(conn, "tenant_a", "tide", "src", checkpoint_value={"k": "a"})
            store.set_checkpoint(conn, "tenant_b", "tide", "src", checkpoint_value={"k": "b"})
            store.set_tenant(conn, "tenant_a")
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE obs_ingest_checkpoints SET updated_at = %s WHERE tenant_id = 'tenant_a'",
                    (datetime(2026, 1, 1, tzinfo=timezone.utc),),
                )
            store.set_tenant(conn, "tenant_b")
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE obs_ingest_checkpoints SET updated_at = %s WHERE tenant_id = 'tenant_b'",
                    (datetime(2026, 1, 1, tzinfo=timezone.utc),),
                )
            store.set_retention_policy(
                conn, "tenant_a", facts_days=30, snapshots_days=30, health_days=30, checkpoints_days=30
            )
            store.set_retention_policy(conn, "tenant_b", facts_days=30)
            conn.commit()

            # A fresh connection with no tenant context sees zero rows on all
            # tenant-scoped tables/views (fail closed).
            anon = psycopg.connect(rls_dsn, row_factory=dict_row)
            try:
                assert store.current_tenant(anon) is None
                with anon.cursor() as cur:
                    for table in (
                        "obs_fact_events",
                        "obs_metric_snapshots",
                        "obs_metric_snapshots_latest",
                        "obs_ingest_checkpoints",
                        "obs_collector_health",
                        "obs_retention_policies",
                        "obs_deletion_audit",
                    ):
                        cur.execute(f"SELECT count(*) AS n FROM {table}")
                        assert cur.fetchone()["n"] == 0, table
            finally:
                anon.close()

            # Tenant context changes see exactly one tenant's rows; security_invoker view follows RLS.
            store.set_tenant(conn, "tenant_a")
            with conn.cursor() as cur:
                cur.execute("SELECT count(*) AS n FROM obs_fact_events")
                assert cur.fetchone()["n"] == 2
                cur.execute("SELECT count(*) AS n FROM obs_metric_snapshots_latest")
                assert cur.fetchone()["n"] == 1
                cur.execute("SELECT count(*) AS n FROM obs_collector_health")
                assert cur.fetchone()["n"] == 1
                cur.execute("SELECT count(*) AS n FROM obs_ingest_checkpoints")
                assert cur.fetchone()["n"] == 1
                # Cross-tenant delete is invisible under RLS.
                cur.execute("DELETE FROM obs_fact_events WHERE tenant_id = 'tenant_b' RETURNING 1")
                assert cur.fetchall() == []
            store.set_tenant(conn, "tenant_b")
            with conn.cursor() as cur:
                cur.execute("SELECT count(*) AS n FROM obs_fact_events")
                assert cur.fetchone()["n"] == 1
                cur.execute("SELECT count(*) AS n FROM obs_metric_snapshots_latest")
                assert cur.fetchone()["n"] == 1
            assert store.get_retention_policy(conn, "tenant_a")["facts_days"] == 30
            assert store.get_retention_policy(conn, "tenant_b")["facts_days"] == 30
            conn.commit()

            # WITH CHECK rejects writing another tenant's row while bound to tenant_b.
            probe = psycopg.connect(rls_dsn, row_factory=dict_row)
            try:
                store.set_tenant(probe, "tenant_b")
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    with probe.cursor() as cur:
                        cur.execute(
                            "INSERT INTO obs_retention_policies (tenant_id, facts_days) VALUES ('tenant_a', 1)"
                        )
                probe.rollback()
            finally:
                probe.close()

            now = datetime(2026, 12, 29, tzinfo=timezone.utc)
            dry = store.prune_retention(conn, "tenant_a", now=now, dry_run=True)
            assert dry["counts"] == {"facts": 1, "snapshots": 1, "health": 1, "checkpoints": 1}
            assert dry["total"] == 4
            assert dry["audit"]["action"] == "prune_retention_dry_run"
            assert dry["audit"]["deleted_count"] == 0
            assert dry["audit"]["metadata"]["total"] == 4
            assert dry["audit"]["counts"] == {"facts": 1, "snapshots": 1, "health": 1, "checkpoints": 1}
            # Dry-run did not delete.
            store.set_tenant(conn, "tenant_a")
            with conn.cursor() as cur:
                cur.execute("SELECT count(*) AS n FROM obs_fact_events")
                assert cur.fetchone()["n"] == 2

            applied = store.prune_retention(conn, "tenant_a", now=now, dry_run=False)
            assert applied["counts"] == {"facts": 1, "snapshots": 1, "health": 1, "checkpoints": 1}
            assert applied["audit"]["action"] == "prune_retention"
            store.set_tenant(conn, "tenant_a")
            with conn.cursor() as cur:
                cur.execute("SELECT count(*) AS n FROM obs_fact_events")
                assert cur.fetchone()["n"] == 1
                cur.execute("SELECT count(*) AS n FROM obs_metric_snapshots")
                assert cur.fetchone()["n"] == 0
                cur.execute("SELECT count(*) AS n FROM obs_collector_health")
                assert cur.fetchone()["n"] == 0
                cur.execute("SELECT count(*) AS n FROM obs_ingest_checkpoints")
                assert cur.fetchone()["n"] == 0
            # tenant_b untouched by tenant_a's prune.
            store.set_tenant(conn, "tenant_b")
            with conn.cursor() as cur:
                cur.execute("SELECT count(*) AS n FROM obs_fact_events")
                assert cur.fetchone()["n"] == 1
                cur.execute("SELECT count(*) AS n FROM obs_metric_snapshots")
                assert cur.fetchone()["n"] == 1
                cur.execute("SELECT count(*) AS n FROM obs_collector_health")
                assert cur.fetchone()["n"] == 1
            conn.commit()

            with pytest.raises(store.ObsContractError):
                store.delete_tenant(conn, "tenant_a", confirm="wrong")
            deleted = store.delete_tenant(conn, "tenant_a", confirm="tenant_a")
            assert deleted["counts"] == {
                "facts": 1,
                "snapshots": 0,
                "checkpoints": 0,
                "health": 0,
                "retention_policies": 1,
            }
            assert deleted["audit"]["action"] == "delete_tenant"
            store.set_tenant(conn, "tenant_a")
            with conn.cursor() as cur:
                cur.execute("SELECT count(*) AS n FROM obs_fact_events")
                assert cur.fetchone()["n"] == 0
                cur.execute("SELECT count(*) AS n FROM obs_retention_policies")
                assert cur.fetchone()["n"] == 0
            assert store.get_retention_policy(conn, "tenant_a") is None
            audit_a = store.list_deletion_audit(conn, "tenant_a")
            assert [row["action"] for row in audit_a] == [
                "delete_tenant",
                "prune_retention",
                "prune_retention_dry_run",
            ]
            # Audit rows are tenant-scoped too and contain counts/digests only.
            assert all("digest" in row and row["digest"] for row in audit_a)
            assert all(set(row["counts"]) for row in audit_a)
            assert store.list_deletion_audit(conn, "tenant_b") == []
            # tenant_b remains intact after tenant_a deletion.
            store.set_tenant(conn, "tenant_b")
            with conn.cursor() as cur:
                cur.execute("SELECT count(*) AS n FROM obs_fact_events")
                assert cur.fetchone()["n"] == 1
                cur.execute("SELECT count(*) AS n FROM obs_metric_snapshots")
                assert cur.fetchone()["n"] == 1
            conn.commit()
        finally:
            conn.close()
    finally:
        admin = psycopg.connect(admin_dsn, autocommit=True)
        try:
            admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        finally:
            admin.close()


def test_collect_pack_agent_reuses_report_and_marks_null_unavailable(temp_db, monkeypatch):
    from src.bench.obs.collectors import pack_agent as pack_agent_collector

    pack_catalog = (
        Path(__file__).resolve().parents[1]
        / "src/bench/obs/catalogs/pack-observation-v2.yaml"
    )
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as conn:
        obs_catalog.publish_seed_catalog(conn, path=pack_catalog)

    generated_at = "2026-12-28T02:00:00Z"
    now_ms = int(datetime(2026, 12, 28, 3, 0, tzinfo=timezone.utc).timestamp() * 1000)
    catalog = obs_catalog.load_seed_catalog(pack_catalog)
    metrics = []
    for defn in catalog["definitions"]:
        short = defn["id"].removeprefix("pack.")
        if short == "usage_success_rate":
            metrics.append({"id": short, "value": 1.0, "status": "ok", "threshold": ">= 0.95"})
        elif short == "usage_error_rate":
            metrics.append({"id": short, "value": 0.0, "status": "ok", "threshold": "<= 0.05"})
        elif short == "agent_tokens_per_turn_avg":
            metrics.append(
                {
                    "id": short,
                    "value": None,
                    "status": "no_denominator",
                    "gap_code": "no_agent_token_samples",
                    "detail": "no token samples",
                }
            )
        elif short == "task_cost_usd_total":
            metrics.append(
                {
                    "id": short,
                    "value": None,
                    "status": "unavailable",
                    "gap_code": "no_task_cost_rows",
                    "detail": "task_costs empty",
                }
            )
        else:
            metrics.append({"id": short, "value": 2, "status": "ok"})
    report = {
        "schema": "solution-ops/v1",
        "domain": "pack-monitoring",
        "generated_at": generated_at,
        "available": True,
        "source": "facet:pack-monitoring+agent-monitoring",
        "evaluation": {"status": "warn", "counts": {"pass": 5, "warn": 1, "fail": 0, "blocked": 0}},
        "monitoring": {"status": "pass", "counts": {"pass": 5, "warn": 0, "fail": 0, "blocked": 0}},
        "metrics": metrics,
    }
    monkeypatch.setattr(pack_agent_collector, "_fetch", lambda url: (200, report, None))
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as obs_conn:
        result = pack_agent_collector.collect_pack_agent(
            obs_conn,
            tenant_id="finddata",
            base_url="http://127.0.0.1:3155",
            days=3,
            end_date="2026-12-28",
            now_ms=now_ms,
        )
    assert result["facts"]["metrics_seen"] == len(catalog["definitions"]) == 35
    assert result["gaps"] == []
    assert result["snapshots"]["total"] == 35
    assert result["snapshots"]["inserted"] == 35

    conn = temp_db["conn"]
    conn.commit()
    ok = obs_query.list_snapshots(
        conn,
        definition_id="pack.usage_success_rate",
        from_date="2026-12-28",
        to_date="2026-12-28",
        tenant_id="finddata",
    )[0]
    assert ok["value"] == 1.0
    assert ok["quality"]["status"] == "ok"
    nd = obs_query.list_snapshots(
        conn,
        definition_id="pack.agent_tokens_per_turn_avg",
        from_date="2026-12-28",
        to_date="2026-12-28",
        tenant_id="finddata",
    )[0]
    assert nd["value"] is None
    assert nd["quality"]["status"] == "no_denominator"
    assert nd["quality"]["gaps"][0]["code"] == "no_agent_token_samples"
    unavailable = obs_query.list_snapshots(
        conn,
        definition_id="pack.task_cost_usd_total",
        from_date="2026-12-28",
        to_date="2026-12-28",
        tenant_id="finddata",
    )[0]
    assert unavailable["value"] is None
    assert unavailable["quality"]["status"] == "unavailable"
    assert unavailable["quality"]["gaps"][0]["code"] == "no_task_cost_rows"

    # Endpoint unavailable → marker fact expands to unavailable snapshots, never zeros.
    now_ms2 = now_ms + 60_000
    monkeypatch.setattr(pack_agent_collector, "_fetch", lambda url: (503, None, "HTTP 503: offline"))
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as obs_conn:
        result2 = pack_agent_collector.collect_pack_agent(
            obs_conn,
            tenant_id="finddata",
            base_url="http://127.0.0.1:3155",
            days=3,
            end_date="2026-12-28",
            now_ms=now_ms2,
        )
    assert result2["facts"]["produced"] == 1
    assert result2["gaps"][0]["code"] == "upstream_http_503"
    conn.commit()
    down = obs_query.list_snapshots(
        conn,
        definition_id="pack.usage_success_rate",
        from_date="2026-12-28",
        to_date="2026-12-28",
        tenant_id="finddata",
    )[0]
    assert down["value"] is None
    assert down["quality"]["status"] == "unavailable"
    assert down["quality"]["gaps"][0]["code"] == "upstream_http_503"


def test_collab_declared_windows_and_canonical_selection():
    from src.bench.obs.evaluators.collab import (
        declared_source_window,
        _select_canonical_source_rows,
    )

    defn = {"population": "Collab catalog v7: continuity / rolling_14d"}
    assert declared_source_window(defn) == "14d"
    assert declared_source_window({"population": "Collab catalog v7: decisions / window_end"}) == "24h"
    assert declared_source_window({"population": "unknown"}) is None

    defs = {
        "collab.rolling14": {
            "id": "collab.rolling14",
            "population": "x / rolling_14d",
        },
        "collab.rolling7": {
            "id": "collab.rolling7",
            "population": "x / rolling_7d",
        },
    }
    row = {"fact_id": "f1"}
    candidates = {
        ("collab.rolling14", "2026-12-28"): [
            (row, {"window_size": "14d", "computed_at_ms": 1}),
            (row, {"window_size": "24h", "computed_at_ms": 2}),
        ],
        ("collab.rolling7", "2026-12-28"): [
            (row, {"window_size": "24h", "computed_at_ms": 1}),
            (row, {"window_size": "14d", "computed_at_ms": 2}),
        ],
    }
    selected = _select_canonical_source_rows(candidates, defs)
    got = {
        definition_id: (payload["window_size"], exact, declared)
        for (definition_id, _bucket), (_row, payload, exact, declared) in [
            (key, value) for key, value in zip(sorted(candidates), selected)
        ]
    }
    assert got["collab.rolling14"] == ("14d", True, "14d")
    # rolling_7d has no exact source in this historical bucket: choose the
    # deterministic fallback and flag it as a non-exact window.
    assert got["collab.rolling7"] == ("14d", False, "7d")


def test_collect_collab_one_active_snapshot_per_definition_bucket(temp_db):
    from src.bench.obs.collectors.collab import collect_collab

    collab_catalog = (
        Path(__file__).resolve().parents[1]
        / "src/bench/obs/catalogs/collab-observation-v7.yaml"
    )
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as conn:
        obs_catalog.publish_seed_catalog(conn, path=collab_catalog)
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE collab_metric_snapshots (
                    metric_id TEXT, cohort_key TEXT, metric_schema_version INT,
                    catalog_version INT, definition_version INT, generation INT,
                    blueprint_version TEXT, git_sha TEXT, profile_id TEXT,
                    profile_version TEXT, tenant_id TEXT, harness TEXT, role TEXT,
                    window_start BIGINT, window_end BIGINT, window_size TEXT,
                    value DOUBLE PRECISION, numerator DOUBLE PRECISION,
                    denominator DOUBLE PRECISION, source_counts JSONB,
                    data_quality JSONB, metric_meta JSONB, computed_at BIGINT,
                    updated_at BIGINT
                )
                """
            )
            end_ms = int(datetime(2026, 12, 28, 2, 0, tzinfo=timezone.utc).timestamp() * 1000)
            for window_size, window_ms, value in (
                ("14d", 14 * 86_400_000, 0.8),
                ("24h", 86_400_000, 0.9),
                ("7d", 7 * 86_400_000, 0.7),
            ):
                cur.execute(
                    """
                    INSERT INTO collab_metric_snapshots VALUES (
                        %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s
                    )
                    """,
                    (
                        "north_star_continuation_success_rate",
                        f"cohort-{window_size}",
                        1,
                        7,
                        1,
                        1,
                        "v1",
                        "deadbeef",
                        "p1",
                        "1",
                        "default",
                        "doubao",
                        "steward",
                        end_ms - window_ms,
                        end_ms,
                        window_size,
                        value,
                        4.0,
                        5.0,
                        Jsonb({"runs": 5}),
                        Jsonb({"status": "ok"}),
                        Jsonb({"unit": "ratio"}),
                        end_ms,
                        end_ms,
                    ),
                )
        conn.commit()

    now_ms = int(datetime(2026, 12, 28, 3, 0, tzinfo=timezone.utc).timestamp() * 1000)
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as obs_conn:
        with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as source_conn:
            result = collect_collab(
                obs_conn,
                source_conn,
                tenant_id="finddata",
                days=3,
                end_date="2026-12-28",
                now_ms=now_ms,
            )
    assert result["facts"]["produced"] == 3
    assert result["snapshots"]["total"] == 1
    assert result["snapshots"]["superseded"] == 0
    conn = temp_db["conn"]
    conn.commit()
    active = obs_query.list_snapshots(
        conn,
        definition_id="collab.north_star_continuation_success_rate",
        from_date="2026-12-28",
        to_date="2026-12-28",
        tenant_id="finddata",
    )
    assert len(active) == 1
    assert active[0]["value"] == pytest.approx(0.8)
    assert active[0]["dimensions"]["window_size"] == "14d"
    assert active[0]["dimensions"]["declared_window"] == "14d"
    assert active[0]["dimensions"]["window_alignment"] == "exact"

    cov = obs_query.coverage(
        conn,
        tenant_id="finddata",
        from_date="2026-12-28",
        to_date="2026-12-28",
    )
    assert cov["domains"]["collab"]["grain"]["duplicate_definition_buckets"] == 0
    assert cov["domains"]["collab"]["grain"]["active_snapshots"] == 1
    assert not any(
        item["code"] == "domain_duplicate_definition_bucket"
        for item in cov["alerts"]["items"]
    )


def test_collect_collab_preserves_quality_and_supersedes_same_cell(temp_db):
    from src.bench.obs.collectors.collab import collect_collab

    collab_catalog = (
        Path(__file__).resolve().parents[1]
        / "src/bench/obs/catalogs/collab-observation-v7.yaml"
    )
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as conn:
        obs_catalog.publish_seed_catalog(conn, path=collab_catalog)
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE collab_metric_snapshots (
                    metric_id TEXT, cohort_key TEXT, metric_schema_version INT,
                    catalog_version INT, definition_version INT, generation INT,
                    blueprint_version TEXT, git_sha TEXT, profile_id TEXT,
                    profile_version TEXT, tenant_id TEXT, harness TEXT, role TEXT,
                    window_start BIGINT, window_end BIGINT, window_size TEXT,
                    value DOUBLE PRECISION, numerator DOUBLE PRECISION,
                    denominator DOUBLE PRECISION, source_counts JSONB,
                    data_quality JSONB, metric_meta JSONB, computed_at BIGINT,
                    updated_at BIGINT
                )
                """
            )
            end_ms = int(datetime(2026, 12, 28, 2, 0, tzinfo=timezone.utc).timestamp() * 1000)
            start_ms = end_ms - 14 * 86_400_000
            rows = [
                (
                    "north_star_continuation_success_rate",
                    "cohort-a",
                    1,
                    7,
                    1,
                    1,
                    "v1",
                    "deadbeef",
                    "p1",
                    "1",
                    "default",
                    "doubao",
                    "steward",
                    start_ms,
                    end_ms,
                    "14d",
                    0.8,
                    4.0,
                    5.0,
                    Jsonb({"runs": 5}),
                    Jsonb({"status": "ok"}),
                    Jsonb({"unit": "ratio"}),
                    end_ms,
                    end_ms,
                ),
                (
                    "change_verified_rate",
                    "cohort-b",
                    1,
                    7,
                    1,
                    1,
                    "v1",
                    "deadbeef",
                    "p1",
                    "1",
                    "default",
                    "doubao",
                    "reviewer",
                    start_ms,
                    end_ms,
                    "14d",
                    None,
                    None,
                    None,
                    Jsonb({"runs": 0}),
                    Jsonb({"status": "no_denominator", "reason": "no_verified_runs", "note": "no eligible runs"}),
                    Jsonb({"unit": "ratio"}),
                    end_ms,
                    end_ms,
                ),
            ]
            for row in rows:
                cur.execute(
                    """
                    INSERT INTO collab_metric_snapshots VALUES (
                        %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s
                    )
                    """,
                    row,
                )
        conn.commit()

    now_ms = int(datetime(2026, 12, 28, 3, 0, tzinfo=timezone.utc).timestamp() * 1000)
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as obs_conn:
        with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as source_conn:
            result = collect_collab(
                obs_conn,
                source_conn,
                tenant_id="finddata",
                days=3,
                end_date="2026-12-28",
                now_ms=now_ms,
            )
    assert result["facts"]["produced"] == 2
    assert result["snapshots"]["total"] == 2
    conn = temp_db["conn"]
    conn.commit()
    ok = obs_query.list_snapshots(
        conn,
        definition_id="collab.north_star_continuation_success_rate",
        from_date="2026-12-28",
        to_date="2026-12-28",
        tenant_id="finddata",
    )[0]
    assert ok["value"] == pytest.approx(0.8)
    assert ok["quality"]["status"] == "ok"
    assert ok["dimensions"]["bucket"] == "2026-12-28"
    assert ok["dimensions"]["tenant"] == "finddata"
    nd = obs_query.list_snapshots(
        conn,
        definition_id="collab.change_verified_rate",
        from_date="2026-12-28",
        to_date="2026-12-28",
        tenant_id="finddata",
    )[0]
    assert nd["value"] is None
    assert nd["quality"]["status"] == "no_denominator"
    assert nd["quality"]["gaps"][0]["code"] == "no_verified_runs"

    # Newer snapshot in the same (metric, window, Shanghai day) cell supersedes the old one.
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as source_conn:
        with source_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE collab_metric_snapshots
                SET value = 0.9, computed_at = %s, updated_at = %s
                WHERE metric_id = 'north_star_continuation_success_rate'
                """,
                (now_ms + 1000, now_ms + 1000),
            )
        source_conn.commit()
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as obs_conn:
        with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as source_conn:
            result2 = collect_collab(
                obs_conn,
                source_conn,
                tenant_id="finddata",
                days=3,
                end_date="2026-12-28",
                now_ms=now_ms + 2000,
            )
    assert result2["facts"]["produced"] == 2
    conn.commit()
    latest = obs_query.list_snapshots(
        conn,
        definition_id="collab.north_star_continuation_success_rate",
        from_date="2026-12-28",
        to_date="2026-12-28",
        tenant_id="finddata",
    )
    assert len(latest) == 1
    assert latest[0]["value"] == pytest.approx(0.9)


def test_collect_solution_ops_reuses_reports_and_marks_unreachable_domains(temp_db, monkeypatch):
    from src.bench.obs.collectors import solution_ops as solution_ops_collector

    sol_catalog = (
        Path(__file__).resolve().parents[1]
        / "src/bench/obs/catalogs/solution-ops-observation-v1.yaml"
    )
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as conn:
        obs_catalog.publish_seed_catalog(conn, path=sol_catalog)
    catalog = obs_catalog.load_seed_catalog(sol_catalog)
    facet_metrics = []
    facet_counts = {"pass": 0, "warn": 0, "fail": 0, "blocked": 0}
    for defn in catalog["definitions"]:
        if not defn["id"].startswith("solution_ops.facet."):
            continue
        suffix = defn["id"].removeprefix("solution_ops.facet.")
        if suffix.startswith("checks_") or suffix.startswith("signals_"):
            facet_counts[suffix.split("_", 1)[1]] += 1
        else:
            facet_metrics.append({"id": suffix, "value": 7, "status": "ok"})
    generated_at = "2026-12-28T02:00:00Z"
    facet_report = {
        "schema": "solution-ops/v1",
        "domain": "facet",
        "generated_at": generated_at,
        "available": True,
        "source": "facet:packs-db",
        "evaluation": {"available": True, "status": "pass", "counts": facet_counts, "summary": "ok"},
        "monitoring": {"available": True, "status": "pass", "counts": facet_counts, "summary": "ok"},
        "metrics": facet_metrics,
    }

    def fake_fetch(url):
        if url.endswith("/api/solution/facet/ops"):
            return 200, facet_report, None
        return 503, None, f"HTTP 503: unreachable {url.rsplit('/', 2)[-2]}"

    monkeypatch.setattr(solution_ops_collector, "_fetch", fake_fetch)
    now_ms = int(datetime(2026, 12, 28, 3, 0, tzinfo=timezone.utc).timestamp() * 1000)
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as obs_conn:
        result = solution_ops_collector.collect_solution_ops(
            obs_conn,
            tenant_id="finddata",
            base_url="http://127.0.0.1:3155",
            days=3,
            end_date="2026-12-28",
            now_ms=now_ms,
        )
    assert result["facts"]["produced"] == 6
    assert result["snapshots"]["total"] == len(catalog["definitions"])
    assert len(result["gaps"]) == 5
    conn = temp_db["conn"]
    conn.commit()
    ok = obs_query.list_snapshots(
        conn,
        definition_id="solution_ops.facet.facet_packs",
        from_date="2026-12-28",
        to_date="2026-12-28",
        tenant_id="finddata",
    )[0]
    assert ok["value"] == 7
    assert ok["quality"]["status"] == "ok"
    down_def = next(
        d["id"] for d in catalog["definitions"] if d["id"].startswith("solution_ops.serious-social.")
    )
    down = obs_query.list_snapshots(
        conn,
        definition_id=down_def,
        from_date="2026-12-28",
        to_date="2026-12-28",
        tenant_id="finddata",
    )[0]
    assert down["value"] is None
    assert down["quality"]["status"] == "unavailable"
    assert down["quality"]["gaps"][0]["code"] == "upstream_http_503"

    # Once a domain has one successful snapshot, a later outage serves that
    # report explicitly marked stale/as_of instead of dropping to unavailable.
    serious_def = next(
        d["id"]
        for d in catalog["definitions"]
        if d["id"].startswith("solution_ops.serious-social.")
        and not d["id"].removeprefix("solution_ops.serious-social.").startswith(("checks_", "signals_"))
    )
    serious_suffix = serious_def.removeprefix("solution_ops.serious-social.")
    serious_metrics = []
    serious_counts = {"pass": 0, "warn": 0, "fail": 0, "blocked": 0}
    for defn in catalog["definitions"]:
        if not defn["id"].startswith("solution_ops.serious-social."):
            continue
        sfx = defn["id"].removeprefix("solution_ops.serious-social.")
        if sfx.startswith(("checks_", "signals_")):
            serious_counts[sfx.split("_", 1)[1]] += 1
        else:
            serious_metrics.append({"id": sfx, "value": 42 if sfx == serious_suffix else 3, "status": "ok"})
    serious_report = {
        "schema": "solution-ops/v1",
        "domain": "serious-social",
        "generated_at": "2026-12-28T02:05:00Z",
        "available": True,
        "source": "facet:zhiyu-workspaces",
        "evaluation": {"available": True, "status": "pass", "counts": serious_counts, "summary": "ok"},
        "monitoring": {"available": True, "status": "pass", "counts": serious_counts, "summary": "ok"},
        "metrics": serious_metrics,
    }

    def fake_fetch_both(url):
        if url.endswith("/api/solution/facet/ops"):
            return 200, facet_report, None
        if url.endswith("/api/solution/serious-social/ops"):
            return 200, serious_report, None
        return 503, None, "offline"

    monkeypatch.setattr(solution_ops_collector, "_fetch", fake_fetch_both)
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as obs_conn:
        result_live = solution_ops_collector.collect_solution_ops(
            obs_conn,
            tenant_id="finddata",
            base_url="http://127.0.0.1:3155",
            days=3,
            end_date="2026-12-28",
            now_ms=now_ms + 60_000,
        )
    assert result_live["stale_fallbacks"] == []
    conn.commit()
    live = obs_query.list_snapshots(
        conn,
        definition_id=serious_def,
        from_date="2026-12-28",
        to_date="2026-12-28",
        tenant_id="finddata",
    )[0]
    assert live["value"] == 42
    assert live["quality"]["status"] == "ok"

    def fake_fetch_serious_down(url):
        if url.endswith("/api/solution/facet/ops"):
            return 200, facet_report, None
        return 503, None, "HTTP 503: offline"

    monkeypatch.setattr(solution_ops_collector, "_fetch", fake_fetch_serious_down)
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as obs_conn:
        result_stale = solution_ops_collector.collect_solution_ops(
            obs_conn,
            tenant_id="finddata",
            base_url="http://127.0.0.1:3155",
            days=3,
            end_date="2026-12-28",
            now_ms=now_ms + 120_000,
        )
    assert len(result_stale["stale_fallbacks"]) == 1
    assert {f["domain"] for f in result_stale["stale_fallbacks"]} == {"serious-social"}
    conn.commit()
    stale = obs_query.list_snapshots(
        conn,
        definition_id=serious_def,
        from_date="2026-12-28",
        to_date="2026-12-28",
        tenant_id="finddata",
    )[0]
    assert stale["value"] == 42
    assert stale["quality"]["status"] == "stale"
    codes = [g["code"] for g in stale["quality"]["gaps"]]
    assert "stale_last_known_snapshot" in codes
    assert "upstream_http_503" in codes
    assert stale["dimensions"]["stale"] is True
    assert stale["dimensions"]["as_of"] == "2026-12-28T02:05:00Z"
    assert stale["source_reconciliation"]["stale"] is True
    assert stale["payload"]["stale_of_generated_at_ms"] == int(
        datetime(2026, 12, 28, 2, 5, tzinfo=timezone.utc).timestamp() * 1000
    )


def test_collect_solution_ops_fetches_domains_concurrently(temp_db, monkeypatch):
    import threading

    from src.bench.obs.collectors import solution_ops as solution_ops_collector

    sol_catalog = (
        Path(__file__).resolve().parents[1]
        / "src/bench/obs/catalogs/solution-ops-observation-v1.yaml"
    )
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as conn:
        obs_catalog.publish_seed_catalog(conn, path=sol_catalog)

    barrier = threading.Barrier(len(solution_ops_collector.ENDPOINTS), timeout=3.0)
    lock = threading.Lock()
    state = {"active": 0, "max_active": 0}

    def fake_fetch(url):
        with lock:
            state["active"] += 1
            state["max_active"] = max(state["max_active"], state["active"])
        try:
            barrier.wait()
        finally:
            with lock:
                state["active"] -= 1
        return 503, None, "offline"

    monkeypatch.setattr(solution_ops_collector, "_fetch", fake_fetch)
    monkeypatch.setenv("BENCH_OBS_SOLUTION_OPS_TIMEOUT_S", "7.5")
    now_ms = int(datetime(2026, 12, 28, 3, 0, tzinfo=timezone.utc).timestamp() * 1000)
    with psycopg.connect(temp_db["dsn"], row_factory=dict_row) as obs_conn:
        result = solution_ops_collector.collect_solution_ops(
            obs_conn,
            tenant_id="finddata",
            base_url="http://127.0.0.1:3155",
            days=3,
            end_date="2026-12-28",
            now_ms=now_ms,
            http_workers=len(solution_ops_collector.ENDPOINTS),
        )
    assert state["max_active"] == len(solution_ops_collector.ENDPOINTS)
    assert result["facts"]["produced"] == 6
    assert len(result["gaps"]) == 6
    assert result["http"] == {"timeout_s": 7.5, "max_workers": 6}


def test_collect_work_outcomes_and_ability_join_priority(temp_db):
    conn = temp_db["conn"]
    dsn = temp_db["dsn"]
    decided_ms = int(datetime(2026, 12, 20, 4, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
    now_ms = int(datetime(2026, 12, 20, 5, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)

    # Missing work table is an explicit degraded gap, never silent zero.
    missing = collect_work(conn, work_dsn=dsn, tenant_id="finddata", days=30, now_ms=now_ms)
    conn.commit()
    assert missing["facts"]["produced"] == 0
    assert missing["health"]["status"] == "degraded"
    assert [g["dimension"] for g in missing["health"]["gaps"]] == [
        "facet.work_records",
        "facet.work_tasks",
    ]

    def ability_fact(suffix: str, schema: str, schema_version: int, fact_id: str, payload: dict):
        return {
            "fact_id": fact_id,
            "event_id": fact_id,
            "tenant_id": "finddata",
            "schema_name": schema,
            "schema_version": schema_version,
            "occurred_at": datetime(2026, 12, 20, 4, 0, 0, tzinfo=timezone.utc),
            "recorded_at": datetime(2026, 12, 20, 4, 0, 1, tzinfo=timezone.utc),
            "owner": {"domain_id": "platform", "workspace_id": "bench-obs", "owner": "observation"},
            "source": {"system": "test", "table_or_endpoint": "test", "collector_id": "test", "collector_version": "0.1.0", "record_key": suffix},
            "subject": {"kind": "spawn_execution", "key": suffix},
            "dimensions": {"bucket": "2026-12-20"},
            "payload": payload,
            "evidence_refs": [],
        }

    ability_digest = "a" * 64
    ability_facts = [
        ability_fact(
            "legal-research@1.0.0",
            "ability.snapshot",
            1,
            "ability:version:legal-research@1.0.0",
            {
                "ability_id": "legal-research",
                "version": "1.0.0",
                "digest": ability_digest,
                "published_at_ms": decided_ms,
                "bucket": "2026-12-20",
                "manifest": {
                    "id": "legal-research",
                    "version": "1.0.0",
                    "domain": "legal-research",
                },
            },
        ),
        ability_fact(
            "legal-research@2.0.0",
            "ability.snapshot",
            1,
            "ability:version:legal-research@2.0.0",
            {
                "ability_id": "legal-research",
                "version": "2.0.0",
                "digest": "f" * 64,
                "published_at_ms": decided_ms,
                "bucket": "2026-12-20",
                "manifest": {
                    "id": "legal-research",
                    "version": "2.0.0",
                    "domain": "legal-research",
                },
            },
        ),
    ]
    spawn_specs = [
        ("exec-work-override", "work-task-1"),
        ("exec-work-tide-fallback", "work-task-2"),
        ("exec-work-only", "work-task-3"),
    ]
    for execution_id, task_id in spawn_specs:
        runtime_payload = {"abilityPromptRenderer": "ability-context/2"}
        if execution_id == "exec-work-only":
            runtime_payload.update(
                {
                    "promptDigest": "c" * 64,
                    "promptChars": 18,
                    "promptText": "full spawn prompt",
                }
            )
        ability_facts.append(
            ability_fact(
                execution_id,
                "ability.spawn_execution",
                1,
                f"ability:spawn_execution:{execution_id}",
                {
                    "execution_id": execution_id,
                    "mount_id": f"mount-{execution_id}",
                    "ability_count": 1,
                    "ability_set_digest": "b" * 64,
                    "abilities": [
                        {"ability_id": "legal-research", "version": "1.0.0", "digest": ability_digest}
                    ],
                    "created_at_ms": decided_ms,
                    "bucket": "2026-12-20",
                    "task_id": task_id,
                    "session_id": f"session-{execution_id}",
                    "harness": "acp",
                    "mode": "spawn",
                    "runtime": runtime_payload,
                },
            )
        )
    for task_id in ("work-task-1", "work-task-2"):
        ability_facts.append(
            {
                "fact_id": f"tide.task_event:gate:{task_id}",
                "event_id": f"task_events:gate:{task_id}",
                "tenant_id": "finddata",
                "schema_name": "tide.task_event",
                "schema_version": 1,
                "occurred_at": datetime(2026, 12, 20, 4, 0, 10, tzinfo=timezone.utc),
                "recorded_at": datetime(2026, 12, 20, 4, 0, 11, tzinfo=timezone.utc),
                "owner": {"domain_id": "tide", "workspace_id": "tide-exec", "owner": "tide-team"},
                "source": {"system": "tide", "table_or_endpoint": "public.task_events", "collector_id": "tide.collector", "collector_version": "0.2.0", "record_key": f"gate:{task_id}"},
                "subject": {"kind": "task", "key": task_id},
                "dimensions": {},
                "payload": {"event_type": "task.gate_settled", "task_id": task_id, "at_ms": decided_ms + 5000, "verdict": "pass"},
                "evidence_refs": [],
            }
        )
    store.insert_facts(conn, ability_facts)
    conn.commit()

    with psycopg.connect(dsn, row_factory=dict_row) as source_conn:
        with source_conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS fleet")
            cur.execute(
                """
                CREATE TABLE fleet.work_records (
                    seq BIGSERIAL PRIMARY KEY,
                    kind TEXT NOT NULL,
                    task_id TEXT NOT NULL,
                    at BIGINT NOT NULL,
                    json TEXT NOT NULL
                )
                """
            )
            cur.execute(
                """
                CREATE TABLE fleet.work_tasks (
                    id TEXT PRIMARY KEY,
                    space TEXT NOT NULL,
                    state TEXT NOT NULL,
                    updated_at BIGINT NOT NULL,
                    json TEXT NOT NULL
                )
                """
            )
            rows = [
                # work-task-1: Tide says pass, work run explicitly fails -> work wins.
                ("run", "work-task-1", decided_ms + 1000, {"taskId": "work-task-1", "at": decided_ms + 1000, "state": "predicate_failed", "verdict": "fail", "executor": "harness", "executorKind": "harness"}),
                ("settlement", "work-task-1", decided_ms + 1000, {"taskId": "work-task-1", "at": decided_ms + 1000, "state": "predicate_failed", "reason": "one_shot"}),
                # work-task-3: no Tide event; a real work run pass is enough.
                ("run", "work-task-3", decided_ms + 2000, {"taskId": "work-task-3", "at": decided_ms + 2000, "state": "committed", "verdict": "pass", "executor": "harness", "executorKind": "harness"}),
                ("settlement", "work-task-3", decided_ms + 2000, {"taskId": "work-task-3", "at": decided_ms + 2000, "state": "committed", "reason": "one_shot"}),
                # Evidence + ledger carry real output/failure class and token/cost/latency.
                ("evidence", "work-task-1", decided_ms + 1000, {
                    "taskId": "work-task-1", "at": decided_ms + 1000, "executor": "harness", "kind": "harness",
                    "evidence": {
                        "success": False, "output": "", "facts": {"harness": "acp", "failureClass": "infra_failed"},
                        "evidence": {"failureClass": "infra_failed", "retryable": True},
                        "error": "ACP initialize failed", "failureClass": "infra_failed", "retryable": True,
                    },
                    "verdict": {"outcome": "fail", "items": [{"id": "ran", "outcome": "fail"}], "failed": [{"id": "ran", "outcome": "fail"}], "unknown": []},
                }),
                ("ledger", "work-task-1", decided_ms + 1000, {
                    "run": "work-task-1:1", "id": "work-task-1:1", "taskId": "work-task-1", "outcome": "fail",
                    "tool": "harness", "kind": "harness", "executor": "harness", "provider": "test", "model": "test-model",
                    "tokensIn": 120, "tokensOut": 30, "tokens": 150, "costUsd": 0.0012, "latency": 450, "output": "",
                }),
                ("evidence", "work-task-3", decided_ms + 2000, {
                    "taskId": "work-task-3", "at": decided_ms + 2000, "executor": "harness", "kind": "harness",
                    "evidence": {"success": True, "output": "fake acp ok", "facts": {"harness": "acp", "stopReason": "end_turn"}},
                    "verdict": {"outcome": "pass", "items": [{"id": "ran", "outcome": "pass"}], "failed": [], "unknown": []},
                }),
                ("ledger", "work-task-3", decided_ms + 2000, {
                    "run": "work-task-3:1", "id": "work-task-3:1", "taskId": "work-task-3", "outcome": "pass",
                    "tool": "harness", "kind": "harness", "executor": "harness", "provider": "test", "model": "test-model",
                    "tokensIn": 100, "tokensOut": 80, "tokens": 180, "costUsd": 0.002, "latency": 900, "output": "fake acp ok",
                }),
                # Transcripts are matched strictly by ability spawn execution_id (not mixed across attempts).
                ("transcript", "work-task-1", decided_ms + 1100, {
                    "taskId": "work-task-1", "space": "space-a", "node": "node-a", "sessionId": "session-exec-work-override",
                    "executionId": "exec-work-override", "mountId": "mount-exec-work-override", "abilityDigest": "b" * 64,
                    "surface": "facet.work", "role": "analyst", "buildSha": "abc1234",
                    "builtAt": "2026-12-29T00:00:00Z", "promptRenderer": "ability-context/2",
                    "runtimeAssemblyId": "asm-1", "runtimeAssemblyDigest": "e" * 64,
                    "systemPromptDigest": "d" * 64, "systemPromptChars": 4321,
                    "harness": "acp", "model": "test-model", "attempt": 1, "turnIndex": 1,
                    "startedAt": decided_ms + 1090, "endedAt": decided_ms + 1100, "durationMs": 10,
                    "prompt": "先读取资料", "promptChars": 5, "response": "已读取资料", "responseChars": 5,
                    "stopReason": "end_turn", "usage": {"inputTokens": 20, "outputTokens": 5, "totalTokens": 25},
                    "contextWindow": {"used": 100, "size": 1000}, "cost": {"amount": 0.0005, "currency": "USD"},
                    "toolEvents": [
                        {"type": "tool_call", "callId": "call-1", "toolName": "read", "args": {"path": "a.txt"}},
                        {"type": "tool_result", "callId": "call-1", "toolName": "read", "resultText": "ok", "isError": False},
                    ],
                    "toolEventCount": 2, "error": None, "errorCode": None,
                }),
                ("transcript", "work-task-1", decided_ms + 1200, {
                    "taskId": "work-task-1", "executionId": "exec-work-override", "turnIndex": 2,
                    "surface": "facet.work", "promptRenderer": "ability-context/2",
                    "systemPromptDigest": "d" * 64, "systemPromptChars": 4321,
                    "prompt": "继续总结", "response": "最终结论", "stopReason": "end_turn",
                    "usage": {"inputTokens": 30, "outputTokens": 10, "totalTokens": 40},
                    "toolEvents": [], "toolEventCount": 0, "error": None,
                }),
                ("transcript", "work-task-3", decided_ms + 2100, {
                    "taskId": "work-task-3", "executionId": "exec-work-other", "turnIndex": 1,
                    "prompt": "不属于本次执行", "response": "other attempt", "stopReason": "end_turn",
                    "toolEvents": [], "toolEventCount": 0,
                }),
                # Outside the collection window must be ignored.
                ("run", "work-task-1", decided_ms - 40 * 86_400_000, {"taskId": "work-task-1", "state": "committed", "verdict": "pass"}),
            ]
            cur.executemany(
                "INSERT INTO fleet.work_records (kind, task_id, at, json) VALUES (%s,%s,%s,%s)",
                [(k, t, a, json.dumps(j)) for k, t, a, j in rows],
            )
            task_rows = [
                (
                    "work-task-1",
                    "space-a",
                    "predicate_failed",
                    decided_ms + 1000,
                    json.dumps(
                        {
                            "id": "work-task-1",
                            "space": "space-a",
                            "state": "predicate_failed",
                            "card": {
                                "schema": "run-card/1",
                                "id": "work-task-1",
                                "title": "Investigate case",
                                "input": {"prompt": "请输出一条简要结论。"},
                                "acceptance": [{"id": "out", "kind": "output-contains", "expect": "fake acp ok"}],
                                "abilityRefs": [{"id": "legal-research", "range": "1.0.0"}],
                            },
                            "acceptance": [{"id": "out", "kind": "output-contains", "expect": "fake acp ok"}],
                        }
                    ),
                ),
                (
                    "work-task-3",
                    "space-a",
                    "committed",
                    decided_ms + 2000,
                    json.dumps(
                        {
                            "id": "work-task-3",
                            "space": "space-a",
                            "state": "committed",
                            "card": {
                                "schema": "run-card/1",
                                "id": "work-task-3",
                                "title": "Pass case",
                                "input": {"prompt": "输出 fake acp ok。"},
                                "acceptance": [{"id": "out", "kind": "output-contains", "expect": "fake acp ok"}],
                                "abilityRefs": [{"id": "legal-research", "range": "1.0.0"}],
                            },
                            "acceptance": [{"id": "out", "kind": "output-contains", "expect": "fake acp ok"}],
                        }
                    ),
                ),
                (
                    "work-task-old",
                    "space-a",
                    "committed",
                    decided_ms - 40 * 86_400_000,
                    json.dumps({"id": "work-task-old", "space": "space-a", "state": "committed", "card": {}}),
                ),
            ]
            cur.executemany(
                "INSERT INTO fleet.work_tasks (id, space, state, updated_at, json) VALUES (%s,%s,%s,%s,%s)",
                task_rows,
            )
        source_conn.commit()

    collected = collect_work(conn, work_dsn=dsn + "?schema=fleet", tenant_id="finddata", days=30, now_ms=now_ms)
    conn.commit()
    assert collected["facts"]["produced"] == 13
    assert collected["facts"]["source_counts"]["work_records_total"] == 12
    assert collected["facts"]["source_counts"]["work_records_in_window"] == 11
    assert collected["facts"]["source_counts"]["work_transcripts_total"] == 3
    assert collected["facts"]["source_counts"]["work_transcripts_in_window"] == 3
    assert collected["facts"]["source_counts"]["work_tasks_total"] == 3
    assert collected["facts"]["source_counts"]["work_tasks_in_window"] == 2
    assert collected["health"] == {"status": "ok", "gaps": []}
    again = collect_work(conn, work_dsn=dsn, tenant_id="finddata", days=30, now_ms=now_ms + 1000)
    conn.commit()
    assert again["facts"]["produced"] == 13

    dataset = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-20",
        to_date="2026-12-20",
        generated_at="2026-12-21T00:00:00Z",
    )
    manifest = dataset["manifest"]
    spawns = {s["spawn_execution_id"]: s for s in dataset["spawn_executions"]}
    assert spawns["exec-work-override"]["outcome"]["status"] == "failed"
    assert spawns["exec-work-override"]["outcome"]["source"] == "facet.work_record"
    assert spawns["exec-work-override"]["outcome"]["work_state"] == "predicate_failed"
    assert spawns["exec-work-override"]["outcome"]["work_verdict"] == "fail"
    assert spawns["exec-work-override"]["outcome"]["executor_kind"] == "harness"
    assert spawns["exec-work-override"]["outcome"]["reason"] == "one_shot"
    assert spawns["exec-work-tide-fallback"]["outcome"]["status"] == "passed"
    assert spawns["exec-work-tide-fallback"]["outcome"]["source"] == "tide.task_event"
    assert spawns["exec-work-only"]["outcome"]["status"] == "passed"
    assert spawns["exec-work-only"]["outcome"]["source"] == "facet.work_record"
    assert manifest["ability_summary"]["outcome_status_counts"] == {"failed": 1, "passed": 2}
    assert manifest["ability_summary"]["outcome_source_counts"] == {
        "facet.work_record": 2,
        "tide.task_event": 1,
    }
    assert manifest["ability_summary"]["execution_evidence_status_counts"] == {
        "available": 2,
        "unavailable": 1,
    }
    assert manifest["ability_summary"]["execution_evidence"] == {
        "with_output": 1,
        "with_failure_evidence": 1,
        "with_tokens": 2,
        "with_cost_usd": 2,
        "with_latency_ms": 2,
    }
    assert manifest["ability_summary"]["task_input_status_counts"] == {
        "available": 2,
        "unavailable": 1,
    }
    assert manifest["ability_summary"]["task_input"] == {
        "with_prompt": 2,
        "with_acceptance": 2,
        "with_ability_refs": 2,
    }
    assert manifest["ability_summary"]["runtime_prompt_counts"] == {
        "prompt_text": 1,
        "digest_only": 0,
        "none": 2,
    }
    failed_evidence = spawns["exec-work-override"]["execution_evidence"]
    assert failed_evidence["source"] == "facet.work_record"
    assert failed_evidence["status"] == "available"
    assert failed_evidence["records_observed"] == 4
    assert failed_evidence["counts"] == {"evidence": 1, "ledger": 1, "run": 1, "settlement": 1}
    assert failed_evidence["latest_evidence"]["success"] is False
    assert failed_evidence["latest_evidence"]["failure_class"] == "infra_failed"
    assert failed_evidence["latest_evidence"]["retryable"] is True
    assert failed_evidence["latest_evidence"]["verdict_outcome"] == "fail"
    assert failed_evidence["latest_evidence"]["verdict_failed_ids"] == ["ran"]
    assert failed_evidence["latest_ledger"]["tokens_in"] == 120
    assert failed_evidence["latest_ledger"]["tokens_out"] == 30
    assert failed_evidence["latest_ledger"]["cost_usd"] == 0.0012
    assert failed_evidence["latest_ledger"]["latency_ms"] == 450
    passed_evidence = spawns["exec-work-only"]["execution_evidence"]
    assert passed_evidence["latest_evidence"]["output"] == "fake acp ok"
    assert passed_evidence["latest_evidence"]["success"] is True
    assert passed_evidence["latest_ledger"]["tokens_total"] == 180
    unavailable = spawns["exec-work-tide-fallback"]["execution_evidence"]
    assert unavailable["status"] == "unavailable"
    assert unavailable["source"] is None
    assert unavailable["records_observed"] == 0
    assert unavailable["latest_evidence"] is None
    task_input = spawns["exec-work-override"]["task_input"]
    assert task_input["source"] == "facet.work_task"
    assert task_input["status"] == "available"
    assert task_input["prompt"] == "请输出一条简要结论。"
    assert task_input["prompt_chars"] == len("请输出一条简要结论。")
    assert task_input["card"]["title"] == "Investigate case"
    assert task_input["acceptance"][0]["id"] == "out"
    assert task_input["ability_refs"] == [{"id": "legal-research", "range": "1.0.0"}]
    assert task_input["task_snapshot"]["state"] == "predicate_failed"
    missing_input = spawns["exec-work-tide-fallback"]["task_input"]
    assert missing_input["status"] == "unavailable"
    assert missing_input["source"] is None
    assert missing_input["prompt"] is None
    assert missing_input["task_snapshot"] is None
    assert manifest["ability_summary"]["execution_transcript_status_counts"] == {
        "available": 1,
        "unavailable": 2,
    }
    assert manifest["ability_summary"]["execution_transcript"] == {
        "with_turns": 1,
        "with_tool_events": 1,
        "with_usage": 1,
        "with_context_window": 1,
        "with_cost": 1,
        "with_multi_turn": 1,
        "with_error_transcript": 0,
        "total_turns": 2,
    }
    transcript = spawns["exec-work-override"]["execution_transcript"]
    assert transcript["source"] == "facet.work_record"
    assert transcript["status"] == "available"
    assert transcript["matched_by"] == "execution_id"
    assert transcript["execution_id"] == "exec-work-override"
    assert transcript["records_observed"] == 2
    assert transcript["task_transcript_records"] == 2
    assert transcript["truncated"] is False
    assert [e["turn_index"] for e in transcript["entries"]] == [1, 2]
    first_turn = transcript["entries"][0]
    assert first_turn["prompt"] == "先读取资料"
    assert first_turn["response"] == "已读取资料"
    assert first_turn["stop_reason"] == "end_turn"
    assert first_turn["model"] == "test-model"
    assert first_turn["usage"] == {"inputTokens": 20, "outputTokens": 5, "totalTokens": 25}
    assert first_turn["context_window"] == {"used": 100, "size": 1000}
    assert first_turn["cost"] == {"amount": 0.0005, "currency": "USD"}
    assert first_turn["surface"] == "facet.work"
    assert first_turn["role"] == "analyst"
    assert first_turn["build_sha"] == "abc1234"
    assert first_turn["built_at"] == "2026-12-29T00:00:00Z"
    assert first_turn["prompt_renderer"] == "ability-context/2"
    assert first_turn["runtime_assembly_id"] == "asm-1"
    assert first_turn["runtime_assembly_digest"] == "e" * 64
    assert first_turn["system_prompt_digest"] == "d" * 64
    assert first_turn["system_prompt_chars"] == 4321
    assert first_turn["tool_event_count"] == 2
    assert first_turn["tool_events"][0] == {
        "type": "tool_call",
        "call_id": "call-1",
        "tool_name": "read",
        "args": {"path": "a.txt"},
    }
    assert first_turn["tool_events"][1] == {
        "type": "tool_result",
        "call_id": "call-1",
        "tool_name": "read",
        "result_text": "ok",
        "is_error": False,
    }
    assert transcript["entries"][1]["prompt"] == "继续总结"
    assert transcript["entries"][1]["response"] == "最终结论"
    assert manifest["ability_training_quality"]["execution_transcript"] == {
        "work_outcome_executions": 2,
        "transcript_available_executions": 1,
        "work_outcome_without_transcript": 1,
        "transcript_without_work_outcome": 0,
        "other_execution_transcript_only": 1,
        "truncated_executions": 0,
        "error_turns": 0,
        "entries_with_build_sha": 1,
        "entries_with_prompt_renderer": 2,
        "entries_with_system_prompt_digest": 2,
        "entries_with_surface": 2,
    }
    assert spawns["exec-work-override"]["training_signals"] == {
        "schema": "bench-observation-training-signals.v1",
        "latency_ms": 10,
        "latency_source": "transcript.duration_ms",
        "tokens": {"input": 50, "output": 15, "total": 65, "turns_observed": 2},
        "tokens_source": "transcript.usage",
        "cost": {"amount": 0.0005, "currency": "USD"},
        "cost_source": "transcript.cost",
    }
    assert spawns["exec-work-override"]["training_sample"] == {
        "schema": "bench-observation-training-sample.v1",
        "tier": "complete",
        "single_ability": True,
        "has_task_input": True,
        "has_acceptance": True,
        "has_outcome": True,
        "outcome_status": "failed",
        "outcome_scope": "task",
        "has_transcript": True,
        "transcript_truncated": False,
        "evidence_truncated": False,
        "has_response": True,
        "has_tool_events": True,
        "has_error_transcript": False,
        "missing": [],
        "quality_issue_codes": [],
        "failure_class": "infra_failed",
        "flags": [
            "outcome_failed",
            "single_ability",
            "with_acceptance",
            "with_build_sha",
            "with_observed_cost",
            "with_observed_latency",
            "with_observed_usage",
            "with_prompt_digest",
            "with_tool_events",
        ],
    }
    assert spawns["exec-work-tide-fallback"]["training_signals"] == {
        "schema": "bench-observation-training-signals.v1",
        "latency_ms": None,
        "latency_source": None,
        "tokens": None,
        "tokens_source": None,
        "cost": None,
        "cost_source": None,
    }
    assert spawns["exec-work-tide-fallback"]["training_sample"] == {
        "schema": "bench-observation-training-sample.v1",
        "tier": "partial",
        "single_ability": True,
        "has_task_input": False,
        "has_acceptance": False,
        "has_outcome": True,
        "outcome_status": "passed",
        "outcome_scope": "task",
        "has_transcript": False,
        "transcript_truncated": False,
        "evidence_truncated": False,
        "has_response": False,
        "has_tool_events": False,
        "has_error_transcript": False,
        "missing": ["task_input_prompt", "transcript"],
        "quality_issue_codes": ["missing_task_input_prompt", "missing_transcript"],
        "failure_class": None,
        "flags": ["outcome_passed", "single_ability"],
    }
    assert spawns["exec-work-only"]["training_signals"] == {
        "schema": "bench-observation-training-signals.v1",
        "latency_ms": 900,
        "latency_source": "execution_evidence.latest_ledger.latency_ms",
        "tokens": {"input": 100, "output": 80, "total": 180, "turns_observed": None},
        "tokens_source": "execution_evidence.latest_ledger.tokens",
        "cost": {"amount": 0.002, "currency": "USD"},
        "cost_source": "execution_evidence.latest_ledger.cost_usd",
    }
    assert spawns["exec-work-only"]["training_sample"]["tier"] == "partial"
    assert spawns["exec-work-only"]["training_sample"]["missing"] == ["transcript"]
    assert spawns["exec-work-only"]["training_sample"]["flags"] == [
        "outcome_passed",
        "single_ability",
        "with_acceptance",
        "with_observed_cost",
        "with_observed_latency",
        "with_observed_usage",
    ]
    assert spawns["exec-work-override"]["ability_domains"] == ["legal-research"]
    assert manifest["ability_summary"]["ability_domain_counts"] == {"legal-research": 3}
    assert manifest["ability_summary"]["ability_version_counts"] == {
        "legal-research@1.0.0": 3,
        "legal-research@2.0.0": 0,
    }
    assert manifest["ability_summary"]["ability_lineage_family_counts"] == {
        "lineage:legal-research@1.0.0": 3,
        "lineage:legal-research@2.0.0": 0,
    }
    assert manifest["ability_summary"]["ability_lineage_families"] == {
        "lineage:legal-research@1.0.0": {
            "roots": ["legal-research@1.0.0"],
            "members": ["legal-research@1.0.0"],
        },
        "lineage:legal-research@2.0.0": {
            "roots": ["legal-research@2.0.0"],
            "members": ["legal-research@2.0.0"],
        },
    }
    assert manifest["ability_training_quality"]["training_samples"] == {
        "tier_counts": {"complete": 1, "partial": 2, "unusable": 0},
        "single_ability_tier_counts": {"complete": 1, "partial": 2, "unusable": 0},
        "outcome_scope_counts": {"attempt": 0, "task": 3, "unavailable": 0},
        "missing_counts": {
            "outcome": 0,
            "task_input_prompt": 1,
            "transcript": 2,
            "transcript_response": 0,
        },
        "quality_issue_combination_counts": {
            "missing_task_input_prompt+missing_transcript": 1,
            "missing_transcript": 1,
            "none": 1,
        },
        "failure_class_counts": {"infra_failed": 1, "unobserved": 2},
        "flag_counts": {
            "multi_ability": 0,
            "outcome_failed": 1,
            "outcome_passed": 2,
            "single_ability": 3,
            "with_acceptance": 2,
            "with_build_sha": 1,
            "with_error_transcript": 0,
            "with_observed_cost": 2,
            "with_observed_latency": 2,
            "with_observed_usage": 2,
            "with_prompt_digest": 1,
            "with_tool_events": 1,
            "with_truncated_evidence": 0,
            "with_truncated_transcript": 0,
        },
        "by_harness": {
            "acp": {
                "total": 1,
                "tier_counts": {"complete": 1, "partial": 0, "unusable": 0},
                "outcome_scope_counts": {"attempt": 0, "task": 1, "unavailable": 0},
                "outcome_status_counts": {"failed": 1},
                "single_ability_total": 1,
                "single_ability_tier_counts": {"complete": 1, "partial": 0, "unusable": 0},
                "single_ability_outcome_scope_counts": {
                    "attempt": 0,
                    "task": 1,
                    "unavailable": 0,
                },
                "single_ability_outcome_status_counts": {"failed": 1},
                "failure_class_counts": {"infra_failed": 1, "unobserved": 0},
                "quality_issue_combination_counts": {"none": 1},
            },
            "unrecorded": {
                "total": 2,
                "tier_counts": {"complete": 0, "partial": 2, "unusable": 0},
                "outcome_scope_counts": {"attempt": 0, "task": 2, "unavailable": 0},
                "outcome_status_counts": {"passed": 2},
                "single_ability_total": 2,
                "single_ability_tier_counts": {"complete": 0, "partial": 2, "unusable": 0},
                "single_ability_outcome_scope_counts": {
                    "attempt": 0,
                    "task": 2,
                    "unavailable": 0,
                },
                "single_ability_outcome_status_counts": {"passed": 2},
                "failure_class_counts": {"unobserved": 2},
                "quality_issue_combination_counts": {
                    "missing_task_input_prompt+missing_transcript": 1,
                    "missing_transcript": 1,
                },
            },
        },
        "by_ability_domain": {
            "legal-research": {
                "total": 3,
                "tier_counts": {"complete": 1, "partial": 2, "unusable": 0},
                "outcome_scope_counts": {"attempt": 0, "task": 3, "unavailable": 0},
                "outcome_status_counts": {"failed": 1, "passed": 2},
                "single_ability_total": 3,
                "single_ability_tier_counts": {"complete": 1, "partial": 2, "unusable": 0},
                "single_ability_outcome_scope_counts": {
                    "attempt": 0,
                    "task": 3,
                    "unavailable": 0,
                },
                "single_ability_outcome_status_counts": {"failed": 1, "passed": 2},
                "failure_class_counts": {"infra_failed": 1, "unobserved": 2},
                "quality_issue_combination_counts": {
                    "missing_task_input_prompt+missing_transcript": 1,
                    "missing_transcript": 1,
                    "none": 1,
                },
            },
        },
        "by_ability_version": {
            "legal-research@1.0.0": {
                "total": 3,
                "tier_counts": {"complete": 1, "partial": 2, "unusable": 0},
                "outcome_scope_counts": {"attempt": 0, "task": 3, "unavailable": 0},
                "outcome_status_counts": {"failed": 1, "passed": 2},
                "single_ability_total": 3,
                "single_ability_tier_counts": {"complete": 1, "partial": 2, "unusable": 0},
                "single_ability_outcome_scope_counts": {
                    "attempt": 0,
                    "task": 3,
                    "unavailable": 0,
                },
                "single_ability_outcome_status_counts": {"failed": 1, "passed": 2},
                "failure_class_counts": {"infra_failed": 1, "unobserved": 2},
                "quality_issue_combination_counts": {
                    "missing_task_input_prompt+missing_transcript": 1,
                    "missing_transcript": 1,
                    "none": 1,
                },
            },
            "legal-research@2.0.0": {
                "total": 0,
                "tier_counts": {"complete": 0, "partial": 0, "unusable": 0},
                "outcome_scope_counts": {"attempt": 0, "task": 0, "unavailable": 0},
                "outcome_status_counts": {},
                "single_ability_total": 0,
                "single_ability_tier_counts": {"complete": 0, "partial": 0, "unusable": 0},
                "single_ability_outcome_scope_counts": {
                    "attempt": 0,
                    "task": 0,
                    "unavailable": 0,
                },
                "single_ability_outcome_status_counts": {},
                "failure_class_counts": {"unobserved": 0},
                "quality_issue_combination_counts": {},
            },
        },
        "by_ability_lineage_family": {
            "lineage:legal-research@1.0.0": {
                "total": 3,
                "tier_counts": {"complete": 1, "partial": 2, "unusable": 0},
                "outcome_scope_counts": {"attempt": 0, "task": 3, "unavailable": 0},
                "outcome_status_counts": {"failed": 1, "passed": 2},
                "single_ability_total": 3,
                "single_ability_tier_counts": {"complete": 1, "partial": 2, "unusable": 0},
                "single_ability_outcome_scope_counts": {
                    "attempt": 0,
                    "task": 3,
                    "unavailable": 0,
                },
                "single_ability_outcome_status_counts": {"failed": 1, "passed": 2},
                "failure_class_counts": {"infra_failed": 1, "unobserved": 2},
                "quality_issue_combination_counts": {
                    "missing_task_input_prompt+missing_transcript": 1,
                    "missing_transcript": 1,
                    "none": 1,
                },
            },
            "lineage:legal-research@2.0.0": {
                "total": 0,
                "tier_counts": {"complete": 0, "partial": 0, "unusable": 0},
                "outcome_scope_counts": {"attempt": 0, "task": 0, "unavailable": 0},
                "outcome_status_counts": {},
                "single_ability_total": 0,
                "single_ability_tier_counts": {"complete": 0, "partial": 0, "unusable": 0},
                "single_ability_outcome_scope_counts": {
                    "attempt": 0,
                    "task": 0,
                    "unavailable": 0,
                },
                "single_ability_outcome_status_counts": {},
                "failure_class_counts": {"unobserved": 0},
                "quality_issue_combination_counts": {},
            },
        },
    }
    assert manifest["ability_training_quality"]["training_signals"] == {
        "with_latency": 2,
        "with_tokens": 2,
        "with_cost": 2,
        "latency_source_counts": {
            "execution_evidence.latest_ledger.latency_ms": 1,
            "transcript.duration_ms": 1,
        },
        "tokens_source_counts": {
            "execution_evidence.latest_ledger.tokens": 1,
            "transcript.usage": 1,
        },
        "cost_source_counts": {
            "execution_evidence.latest_ledger.cost_usd": 1,
            "transcript.cost": 1,
        },
        "by_harness": {
            "acp": {
                "total": 1,
                "with_latency": 1,
                "without_observed_latency": 0,
                "with_tokens": 1,
                "without_observed_tokens": 0,
                "with_cost": 1,
                "without_observed_cost": 0,
            },
            "unrecorded": {
                "total": 2,
                "with_latency": 1,
                "without_observed_latency": 1,
                "with_tokens": 1,
                "without_observed_tokens": 1,
                "with_cost": 1,
                "without_observed_cost": 1,
            },
        },
        "by_ability_domain": {
            "legal-research": {
                "total": 3,
                "with_latency": 2,
                "without_observed_latency": 1,
                "with_tokens": 2,
                "without_observed_tokens": 1,
                "with_cost": 2,
                "without_observed_cost": 1,
            },
        },
        "by_ability_version": {
            "legal-research@1.0.0": {
                "total": 3,
                "with_latency": 2,
                "without_observed_latency": 1,
                "with_tokens": 2,
                "without_observed_tokens": 1,
                "with_cost": 2,
                "without_observed_cost": 1,
            },
            "legal-research@2.0.0": {
                "total": 0,
                "with_latency": 0,
                "without_observed_latency": 0,
                "with_tokens": 0,
                "without_observed_tokens": 0,
                "with_cost": 0,
                "without_observed_cost": 0,
            },
        },
        "by_ability_lineage_family": {
            "lineage:legal-research@1.0.0": {
                "total": 3,
                "with_latency": 2,
                "without_observed_latency": 1,
                "with_tokens": 2,
                "without_observed_tokens": 1,
                "with_cost": 2,
                "without_observed_cost": 1,
            },
            "lineage:legal-research@2.0.0": {
                "total": 0,
                "with_latency": 0,
                "without_observed_latency": 0,
                "with_tokens": 0,
                "without_observed_tokens": 0,
                "with_cost": 0,
                "without_observed_cost": 0,
            },
        },
    }
    policy = manifest["ability_training_quality"]["training_sample_policy"]
    assert policy["required_for_complete"] == [
        "task_input_prompt",
        "outcome",
        "transcript_response",
    ]
    assert "tokens" in policy["optional_signals"]
    assert "cost" in policy["optional_signals"]
    assert "tokens" not in policy["required_for_complete"]
    assert "never lower training_sample.tier" in policy["optional_signal_absence_impact"]
    assert set(policy["fidelity_fields"]) == {
        "has_acceptance",
        "transcript_truncated",
        "evidence_truncated",
    }
    assert "full trajectory fidelity" in policy["fidelity_flag_policy"]
    assert "every derived domain bucket" in policy["ability_domain_attribution"]
    assert "zero-count buckets" in policy["ability_version_attribution"]
    assert "multi-ability spawns" in policy["single_ability_attribution"]
    assert "never enter the single-ability breakdown" in policy["single_ability_attribution"]
    assert policy["split_grouping"]["sample_key"] == "spawn_execution_id"
    assert policy["split_grouping"]["group_key_field"] == "spawn_executions[].training_group.group_key"
    assert "same train/validation/test split" in policy["split_grouping"]["rule"]
    assert "unlinked work records" in policy["split_grouping"]["basis_labels"]["execution_fallback"]
    assert "never inferred from free-text error strings" in policy["diagnostic_fields"]["failure_class"]
    assert "mirror training_sample.missing" in policy["diagnostic_fields"]["quality_issue_codes"]
    assert "sorted '+' joined" in policy["quality_issue_combination_policy"]
    assert "never means success or failure by itself" in policy["failure_class_counts_policy"]
    assert "training_sample_diagnostics_field" in manifest["ability_join"]
    zero_signals = obs_export._training_signals(
        {
            "execution_transcript": {
                "status": "available",
                "entries": [
                    {
                        "duration_ms": 0,
                        "usage": {
                            "inputTokens": 0,
                            "outputTokens": 0,
                            "totalTokens": 0,
                        },
                        "cost": {"amount": 0, "currency": "USD"},
                        "error": "boom",
                    }
                ],
            }
        }
    )
    assert zero_signals["latency_ms"] == 0
    assert zero_signals["tokens"]["total"] == 0
    assert zero_signals["cost"] == {"amount": 0, "currency": "USD"}
    error_sample = obs_export._training_sample(
        {
            "ability_count": 2,
            "task_input": {"status": "available", "prompt": "p"},
            "outcome": {"status": "passed"},
            "execution_transcript": {
                "status": "available",
                "entries": [
                    {
                        "response": "",
                        "error": "boom",
                        "tool_events": [],
                        "duration_ms": 0,
                        "usage": {"totalTokens": 0},
                        "cost": {"amount": 0, "currency": "USD"},
                    }
                ],
            },
            "training_signals": zero_signals,
        }
    )
    assert error_sample["tier"] == "partial"
    assert error_sample["missing"] == ["transcript_response"]
    assert "multi_ability" in error_sample["flags"]
    assert "with_error_transcript" in error_sample["flags"]
    # A credit-based harness that never reports token usage/cost still yields
    # a complete sample: those signals are optional observations, not defects.
    credit_based_sample = obs_export._training_sample(
        {
            "ability_count": 1,
            "task_input": {"status": "available", "prompt": "p"},
            "outcome": {"status": "passed", "scope": "attempt"},
            "execution_transcript": {
                "status": "available",
                "entries": [
                    {
                        "response": "done",
                        "error": None,
                        "tool_events": [],
                        "duration_ms": 1200,
                        "usage": None,
                        "cost": None,
                    }
                ],
            },
            "training_signals": {
                "latency_ms": 1200,
                "latency_source": "transcript.duration_ms",
                "tokens": None,
                "tokens_source": None,
                "cost": None,
                "cost_source": None,
            },
        }
    )
    assert credit_based_sample["tier"] == "complete"
    assert credit_based_sample["missing"] == []
    assert credit_based_sample["outcome_scope"] == "attempt"
    assert credit_based_sample["flags"] == [
        "outcome_passed",
        "single_ability",
        "with_observed_latency",
    ]
    unusable_sample = obs_export._training_sample(
        {
            "ability_count": 2,
            "task_input": {"status": "unavailable"},
            "outcome": {"status": "unavailable"},
            "execution_transcript": {"status": "unavailable", "entries": []},
            "training_signals": {
                "latency_ms": None,
                "tokens": None,
                "cost": None,
            },
        }
    )
    assert unusable_sample["tier"] == "unusable"
    assert unusable_sample["missing"] == [
        "task_input_prompt",
        "outcome",
        "transcript",
    ]
    assert unusable_sample["flags"] == ["multi_ability"]
    coverage = manifest["ability_training_quality"]
    assert coverage["by_space"] == {
        "space-a": {"available": 1, "unavailable": 1, "total": 2},
        "unknown": {"available": 0, "unavailable": 1, "total": 1},
    }
    assert coverage["by_surface"] == {
        "facet.work": {"available": 1, "unavailable": 0, "total": 1},
        "unrecorded": {"available": 0, "unavailable": 2, "total": 2},
    }
    assert coverage["by_harness"] == {
        "acp": {"available": 1, "unavailable": 0, "total": 1},
        "unrecorded": {"available": 0, "unavailable": 2, "total": 2},
    }
    assert coverage["by_ability"] == {
        "legal-research": {"available": 1, "unavailable": 2, "total": 3},
    }
    assert coverage["by_ability_domain"] == {
        "legal-research": {"available": 1, "unavailable": 2, "total": 3},
    }
    assert coverage["by_ability_version"] == {
        "legal-research@1.0.0": {"available": 1, "unavailable": 2, "total": 3},
        "legal-research@2.0.0": {"available": 0, "unavailable": 0, "total": 0},
    }
    assert coverage["by_ability_lineage_family"] == {
        "lineage:legal-research@1.0.0": {"available": 1, "unavailable": 2, "total": 3},
        "lineage:legal-research@2.0.0": {"available": 0, "unavailable": 0, "total": 0},
    }
    other_attempt = spawns["exec-work-only"]["execution_transcript"]
    assert other_attempt["status"] == "unavailable"
    assert other_attempt["source"] == "facet.work_record"
    assert other_attempt["reason"] == "no_transcript_for_execution"
    assert other_attempt["task_transcript_records"] == 1
    assert other_attempt["entries"] == []
    missing_transcript = spawns["exec-work-tide-fallback"]["execution_transcript"]
    assert missing_transcript["status"] == "unavailable"
    assert missing_transcript["source"] is None
    assert missing_transcript["reason"] == "no_transcript_observations"
    assert spawns["exec-work-only"]["runtime"]["promptText"] == "full spawn prompt"
    assert manifest["ability_join"]["outcome_sources"] == ["facet.work_record", "tide.task_event"]
    assert "facet.work_record" in manifest["ability_join"]["outcome_source"]
    assert manifest["ability_join"]["execution_evidence_sources"] == ["facet.work_record"]
    assert manifest["ability_join"]["execution_evidence_kinds"] == ["evidence", "ledger"]
    assert manifest["ability_join"]["task_input_sources"] == ["facet.work_task"]
    assert "training_sample" in manifest["ability_join"]["training_sample_field"]
    assert "training_signals" in manifest["ability_join"]["training_signals_field"]
    assert manifest["ability_join"]["execution_transcript_sources"] == ["facet.work_record"]
    assert manifest["ability_join"]["execution_transcript_kinds"] == ["transcript"]
    assert "execution_id" in manifest["ability_join"]["execution_transcript_match"]
    assert "promptText" in manifest["ability_join"]["prompt_text_field"]

def test_work_attempt_outcome_attribution_prefers_execution_id(temp_db):
    conn = temp_db["conn"]
    decided_ms = int(datetime(2026, 12, 20, 4, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
    ability_digest = "a" * 64

    def fact(suffix: str, schema_name: str, payload: dict, at_ms: int) -> dict:
        occurred = datetime.fromtimestamp(at_ms / 1000.0, tz=timezone.utc)
        return {
            "fact_id": f"ability-v9:{suffix}",
            "event_id": f"ability-v9:{suffix}",
            "tenant_id": "finddata",
            "schema_name": schema_name,
            "schema_version": 1,
            "occurred_at": occurred,
            "recorded_at": occurred,
            "owner": {"domain_id": "platform", "workspace_id": "bench-obs", "owner": "observation"},
            "source": {"system": "test", "table_or_endpoint": "test", "collector_id": "test", "collector_version": "0.1.0", "record_key": suffix},
            "subject": {"kind": "test", "key": suffix},
            "dimensions": {"bucket": "2026-12-20"},
            "payload": payload,
            "evidence_refs": [],
        }

    facts = [
        fact(
            "snapshot",
            "ability.snapshot",
            {
                "ability_id": "legal-research",
                "version": "1.0.0",
                "digest": ability_digest,
                "published_at_ms": decided_ms,
                "bucket": "2026-12-20",
                "manifest": {"id": "legal-research", "version": "1.0.0"},
            },
            decided_ms,
        )
    ]
    for execution_id, task_id in (
        ("exec-attempt-fail", "multi-attempt-task"),
        ("exec-attempt-pass", "multi-attempt-task"),
        ("exec-legacy", "legacy-task"),
    ):
        facts.append(
            fact(
                f"spawn:{execution_id}",
                "ability.spawn_execution",
                {
                    "execution_id": execution_id,
                    "mount_id": f"mount-{execution_id}",
                    "ability_count": 1,
                    "ability_set_digest": "b" * 64,
                    "abilities": [
                        {"ability_id": "legal-research", "version": "1.0.0", "digest": ability_digest}
                    ],
                    "created_at_ms": decided_ms,
                    "bucket": "2026-12-20",
                    "task_id": task_id,
                    "session_id": f"session-{execution_id}",
                    "harness": "acp",
                    "mode": "spawn",
                    "runtime": {"abilityPromptRenderer": "ability-context/2"},
                },
                decided_ms,
            )
        )

    def work_record(
        suffix: str,
        task_id: str,
        kind: str,
        record: dict,
        at_ms: int,
        seq: int,
    ) -> dict:
        return fact(
            f"work:{suffix}",
            "facet.work_record",
            {
                "task_id": task_id,
                "kind": kind,
                "at_ms": at_ms,
                "record_seq": seq,
                "record": record,
            },
            at_ms,
        )

    t1 = decided_ms + 1000
    t2 = decided_ms + 5000
    t_legacy = decided_ms + 500
    facts.extend(
        [
            work_record(
                "fail-evidence",
                "multi-attempt-task",
                "evidence",
                {
                    "taskId": "multi-attempt-task",
                    "executionId": "exec-attempt-fail",
                    "at": t1,
                    "executor": "harness",
                    "kind": "harness",
                    "evidence": {"success": False, "output": "", "facts": {"harness": "acp"}},
                    "verdict": {"outcome": "fail", "items": [], "failed": [], "unknown": []},
                },
                t1,
                1,
            ),
            work_record(
                "fail-ledger",
                "multi-attempt-task",
                "ledger",
                {
                    "taskId": "multi-attempt-task",
                    "executionId": "exec-attempt-fail",
                    "run": "multi-attempt-task:1",
                    "outcome": "fail",
                    "tokensIn": 10,
                    "tokensOut": 5,
                    "tokens": 15,
                    "costUsd": 0.1,
                    "latency": 100,
                    "output": "",
                },
                t1 + 1,
                2,
            ),
            work_record(
                "fail-run",
                "multi-attempt-task",
                "run",
                {
                    "taskId": "multi-attempt-task",
                    "executionId": "exec-attempt-fail",
                    "at": t1,
                    "state": "predicate_failed",
                    "verdict": "fail",
                    "executor": "harness",
                    "executorKind": "harness",
                },
                t1 + 2,
                3,
            ),
            work_record(
                "pass-evidence",
                "multi-attempt-task",
                "evidence",
                {
                    "taskId": "multi-attempt-task",
                    "executionId": "exec-attempt-pass",
                    "at": t2,
                    "executor": "harness",
                    "kind": "harness",
                    "evidence": {"success": True, "output": "ok", "facts": {"harness": "acp"}},
                    "verdict": {"outcome": "pass", "items": [], "failed": [], "unknown": []},
                },
                t2,
                4,
            ),
            work_record(
                "pass-ledger",
                "multi-attempt-task",
                "ledger",
                {
                    "taskId": "multi-attempt-task",
                    "executionId": "exec-attempt-pass",
                    "run": "multi-attempt-task:2",
                    "outcome": "pass",
                    "tokensIn": 20,
                    "tokensOut": 7,
                    "tokens": 27,
                    "costUsd": 0.2,
                    "latency": 200,
                    "output": "ok",
                },
                t2 + 1,
                5,
            ),
            work_record(
                "pass-run",
                "multi-attempt-task",
                "run",
                {
                    "taskId": "multi-attempt-task",
                    "executionId": "exec-attempt-pass",
                    "at": t2,
                    "state": "committed",
                    "verdict": "pass",
                    "executor": "harness",
                    "executorKind": "harness",
                },
                t2 + 2,
                6,
            ),
            work_record(
                "legacy-evidence",
                "legacy-task",
                "evidence",
                {
                    "taskId": "legacy-task",
                    "at": t_legacy,
                    "executor": "harness",
                    "kind": "harness",
                    "evidence": {"success": True, "output": "legacy ok", "facts": {"harness": "acp"}},
                    "verdict": {"outcome": "pass", "items": [], "failed": [], "unknown": []},
                },
                t_legacy,
                7,
            ),
            work_record(
                "legacy-ledger",
                "legacy-task",
                "ledger",
                {
                    "taskId": "legacy-task",
                    "run": "legacy-task:1",
                    "outcome": "pass",
                    "tokensIn": 30,
                    "tokensOut": 3,
                    "tokens": 33,
                    "costUsd": 0.3,
                    "latency": 300,
                    "output": "legacy ok",
                },
                t_legacy + 1,
                8,
            ),
            work_record(
                "legacy-run",
                "legacy-task",
                "run",
                {
                    "taskId": "legacy-task",
                    "at": t_legacy,
                    "state": "committed",
                    "verdict": "pass",
                    "executor": "harness",
                    "executorKind": "harness",
                },
                t_legacy + 2,
                9,
            ),
        ]
    )
    store.insert_facts(conn, facts)
    conn.commit()

    dataset = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-20",
        to_date="2026-12-20",
        generated_at="2026-12-21T00:00:00Z",
    )
    manifest = dataset["manifest"]
    spawns = {s["spawn_execution_id"]: s for s in dataset["spawn_executions"]}
    assert set(spawns) == {"exec-attempt-fail", "exec-attempt-pass", "exec-legacy"}
    fail = spawns["exec-attempt-fail"]
    assert fail["outcome"]["status"] == "failed"
    assert fail["outcome"]["scope"] == "attempt"
    assert fail["outcome"]["execution_id"] == "exec-attempt-fail"
    assert fail["execution_evidence"]["scope"] == "attempt"
    assert fail["execution_evidence"]["execution_id"] == "exec-attempt-fail"
    assert fail["execution_evidence"]["records_observed"] == 3
    assert fail["execution_evidence"]["latest_evidence"]["success"] is False
    assert fail["execution_evidence"]["latest_ledger"]["tokens_in"] == 10
    assert fail["execution_evidence"]["latest_ledger"]["cost_usd"] == 0.1
    assert fail["execution_evidence"]["latest_ledger"]["latency_ms"] == 100
    assert fail["training_sample"]["outcome_status"] == "failed"
    assert fail["training_sample"]["outcome_scope"] == "attempt"

    passed = spawns["exec-attempt-pass"]
    assert passed["outcome"]["status"] == "passed"
    assert passed["outcome"]["scope"] == "attempt"
    assert passed["outcome"]["execution_id"] == "exec-attempt-pass"
    assert passed["execution_evidence"]["records_observed"] == 3
    assert passed["execution_evidence"]["latest_evidence"]["success"] is True
    assert passed["execution_evidence"]["latest_ledger"]["tokens_total"] == 27
    assert passed["execution_evidence"]["latest_ledger"]["cost_usd"] == 0.2
    assert passed["training_sample"]["outcome_scope"] == "attempt"

    legacy = spawns["exec-legacy"]
    assert legacy["outcome"]["status"] == "passed"
    assert legacy["outcome"]["scope"] == "task"
    assert "execution_id" not in legacy["outcome"]
    assert legacy["execution_evidence"]["scope"] == "task"
    assert "execution_id" not in legacy["execution_evidence"]
    assert legacy["training_sample"]["outcome_scope"] == "task"

    assert manifest["ability_summary"]["outcome_status_counts"] == {
        "failed": 1,
        "passed": 2,
    }
    assert manifest["ability_summary"]["outcome_scope_counts"] == {
        "attempt": 2,
        "task": 1,
        "unavailable": 0,
    }
    assert manifest["ability_training_quality"]["training_samples"]["outcome_scope_counts"] == {
        "attempt": 2,
        "task": 1,
        "unavailable": 0,
    }
    assert manifest["ability_summary"]["execution_evidence"] == {
        "with_output": 2,
        "with_failure_evidence": 1,
        "with_tokens": 3,
        "with_cost_usd": 3,
        "with_latency_ms": 3,
    }
    assert "outcome_scope_field" in manifest["ability_join"]
    assert "execution_evidence_scope_field" in manifest["ability_join"]



def test_training_sample_fidelity_flags_and_ability_domain_membership():
    sample = obs_export._training_sample(
        {
            "ability_count": 1,
            "task_input": {
                "status": "available",
                "prompt": "p",
                "acceptance": [{"id": "out", "kind": "output-contains"}],
            },
            "outcome": {"status": "passed", "scope": "attempt"},
            "execution_transcript": {
                "status": "available",
                "truncated": True,
                "entries": [
                    {
                        "response": "done",
                        "error": None,
                        "tool_events": [],
                        "usage": None,
                        "cost": None,
                    }
                ],
            },
            "execution_evidence": {"truncated": True},
            "training_signals": {
                "latency_ms": 1500,
                "latency_source": "transcript.duration_ms",
                "tokens": None,
                "tokens_source": None,
                "cost": None,
                "cost_source": None,
            },
        }
    )
    assert sample["tier"] == "complete"
    assert sample["missing"] == []
    assert sample["has_acceptance"] is True
    assert sample["transcript_truncated"] is True
    assert sample["evidence_truncated"] is True
    assert sample["flags"] == [
        "outcome_passed",
        "single_ability",
        "with_acceptance",
        "with_observed_latency",
        "with_truncated_evidence",
        "with_truncated_transcript",
    ]

    snapshot_index = {
        ("a", "1.0.0", "a" * 64): {"domain": "commercial-analysis"},
        ("b", "1.0.0", "b" * 64): {"domain": None},
        ("c", "1.0.0", "c" * 64): {"domain": "legal-research"},
    }
    spawn = {
        "abilities": [
            {"ability_id": "a", "version": "1.0.0", "digest": "a" * 64},
            {"ability_id": "b", "version": "1.0.0", "digest": "b" * 64},
            {"ability_id": "c", "version": "1.0.0", "digest": "c" * 64},
            {"ability_id": "missing", "version": "1.0.0", "digest": "d" * 64},
        ]
    }
    assert obs_export._ability_domains(spawn, snapshot_index) == [
        "commercial-analysis",
        "legal-research",
        "missing_snapshot",
        "unrecorded",
    ]
    assert obs_export._ability_domains({"abilities": []}, snapshot_index) == ["unrecorded"]


def test_training_rows_split_dedupe_comparability_and_validation(temp_db, tmp_path):
    conn = temp_db["conn"]
    obs_catalog.publish_seed_catalog(conn)
    base_ms = int(datetime(2026, 12, 20, 4, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
    new_ms = int(datetime(2026, 12, 20, 5, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
    digest_a = "a" * 64
    digest_c = "c" * 64

    def fact(suffix: str, schema_name: str, payload: dict, at_ms: int = base_ms) -> dict:
        occurred = datetime.fromtimestamp(at_ms / 1000.0, tz=timezone.utc)
        return {
            "fact_id": f"ability-v16:{suffix}",
            "event_id": f"ability-v16:{suffix}",
            "tenant_id": "finddata",
            "schema_name": schema_name,
            "schema_version": 1,
            "occurred_at": occurred,
            "recorded_at": occurred,
            "owner": {"domain_id": "platform", "workspace_id": "bench-obs", "owner": "observation"},
            "source": {"system": "test", "table_or_endpoint": "test", "collector_id": "test", "collector_version": "0.1.0", "record_key": suffix},
            "subject": {"kind": "test", "key": suffix},
            "dimensions": {"bucket": "2026-12-20"},
            "payload": payload,
            "evidence_refs": [],
        }

    manifest_v1 = {
        "id": "legal-research",
        "version": "1.0.0",
        "domain": "legal",
        "contract": {"input": "query", "output": "verified_cases"},
        "skills": [{"name": "research", "content": "v1 guidance"}],
    }
    manifest_v2 = {
        "id": "legal-research",
        "version": "2.0.0",
        "domain": "legal",
        "contract": {"input": "query", "output": "verified_cases"},
        "skills": [{"name": "research", "content": "v2 guidance changed"}],
    }
    facts = [
        fact(
            "snapshot:v1",
            "ability.snapshot",
            {
                "ability_id": "legal-research",
                "version": "1.0.0",
                "digest": digest_a,
                "published_at_ms": base_ms,
                "bucket": "2026-12-20",
                "manifest": manifest_v1,
            },
        ),
        fact(
            "snapshot:v2",
            "ability.snapshot",
            {
                "ability_id": "legal-research",
                "version": "2.0.0",
                "digest": digest_c,
                "published_at_ms": base_ms + 1000,
                "bucket": "2026-12-20",
                "manifest": manifest_v2,
            },
        ),
        fact(
            "relation:rename",
            "ability.relation",
            {
                "relation_id": "rel-v16-rename",
                "relation": "rename",
                "from": {"ability_id": "legal-research", "version": "1.0.0", "digest": digest_a},
                "to": {"ability_id": "legal-research", "version": "2.0.0", "digest": digest_c},
                "created_at_ms": base_ms + 2000,
                "bucket": "2026-12-20",
            },
        ),
    ]
    spawn_specs = [
        ("exec-1", "task-1", [{"ability_id": "legal-research", "version": "1.0.0", "digest": digest_a}], base_ms, "同一个问题", [{"id": "out", "kind": "output-contains", "expect": "ok"}]),
        ("exec-2", "task-2", [{"ability_id": "legal-research", "version": "1.0.0", "digest": digest_a}], base_ms, "同一个问题", [{"id": "out", "kind": "output-contains", "expect": "ok"}]),
        ("exec-3", "task-3", [{"ability_id": "legal-research", "version": "1.0.0", "digest": digest_a}], base_ms, "长转录案例", [{"id": "out", "expect": "turn-3"}]),
        ("exec-4", "task-4", [{"ability_id": "legal-research", "version": "1.0.0", "digest": digest_a}, {"ability_id": "legal-research", "version": "2.0.0", "digest": digest_c}], new_ms, "多能力任务", [{"id": "out", "expect": "multi"}]),
    ]
    for execution_id, task_id, abilities, created_ms, prompt, acceptance in spawn_specs:
        facts.append(
            fact(
                f"spawn:{execution_id}",
                "ability.spawn_execution",
                {
                    "execution_id": execution_id,
                    "mount_id": f"mount-{execution_id}",
                    "ability_count": len(abilities),
                    "ability_set_digest": "b" * 64,
                    "abilities": abilities,
                    "created_at_ms": created_ms,
                    "bucket": "2026-12-20",
                    "task_id": task_id,
                    "session_id": f"session-{execution_id}",
                    "harness": "acp",
                    "mode": "spawn",
                    "runtime": {
                        "abilityPromptRenderer": "ability-context/2",
                        "promptText": "ability-system-prompt-v16",
                        "promptDigest": "f" * 64,
                    },
                },
                created_ms,
            )
        )
        facts.append(
            fact(
                f"task:{task_id}",
                "facet.work_task",
                {
                    "task_id": task_id,
                    "updated_at_ms": created_ms,
                    "space": "space-v16",
                    "state": "committed",
                    "task": {
                        "id": task_id,
                        "card": {
                            "id": task_id,
                            "input": {"prompt": prompt},
                            "acceptance": acceptance,
                        },
                        "acceptance": acceptance,
                    },
                },
                created_ms,
            )
        )
        facts.append(
            fact(
                f"run:{execution_id}",
                "facet.work_record",
                {
                    "task_id": task_id,
                    "kind": "run",
                    "record_seq": 1,
                    "at_ms": created_ms + 100,
                    "record": {
                        "taskId": task_id,
                        "executionId": execution_id,
                        "state": "committed",
                        "verdict": "pass",
                        "executor": "harness",
                        "executorKind": "harness",
                    },
                },
                created_ms,
            )
        )
        facts.append(
            fact(
                f"evidence:{execution_id}",
                "facet.work_record",
                {
                    "task_id": task_id,
                    "kind": "evidence",
                    "record_seq": 2,
                    "at_ms": created_ms + 200,
                    "record": {
                        "taskId": task_id,
                        "executionId": execution_id,
                        "evidence": {"success": True, "output": "ok", "facts": {"harness": "acp"}},
                        "verdict": {"outcome": "pass", "items": [{"id": "out", "outcome": "pass"}], "failed": [], "unknown": []},
                    },
                },
                created_ms,
            )
        )
        facts.append(
            fact(
                f"ledger:{execution_id}",
                "facet.work_record",
                {
                    "task_id": task_id,
                    "kind": "ledger",
                    "record_seq": 3,
                    "at_ms": created_ms + 250,
                    "record": {
                        "taskId": task_id,
                        "executionId": execution_id,
                        "run": f"{task_id}:1",
                        "outcome": "pass",
                        "tokens": 30,
                        "costUsd": 0.0001,
                        "latency": 50,
                        "output": "ok",
                    },
                },
                created_ms,
            )
        )
    transcript_turns = {
        "exec-1": [("q1", "turn-1"), ("q2", "turn-2")],
        "exec-2": [("q1", "turn-2")],
        "exec-3": [("q1", "turn-1"), ("q2", "turn-2"), ("q3", "turn-3")],
    }
    seq_by_task: dict[str, int] = {}
    for execution_id, turns in transcript_turns.items():
        task_id = f"task-{execution_id.split('-')[1]}"
        for index, (prompt, response) in enumerate(turns, start=1):
            seq = seq_by_task.get(task_id, 10) + index
            seq_by_task[task_id] = seq
            facts.append(
                fact(
                    f"transcript:{execution_id}:{index}",
                    "facet.work_record",
                    {
                        "task_id": task_id,
                        "kind": "transcript",
                        "record_seq": seq,
                        "at_ms": base_ms + 1000 + index * 10,
                        "record": {
                            "taskId": task_id,
                            "executionId": execution_id,
                            "turnIndex": index,
                            "prompt": prompt,
                            "response": response,
                            "stopReason": "end_turn",
                            "harness": "acp",
                            "surface": "facet.work",
                            "toolEvents": [],
                            "error": None,
                        },
                    },
                    base_ms + 1000 + index * 10,
                )
            )
    store.insert_facts(conn, facts)
    conn.commit()

    dataset = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-20",
        to_date="2026-12-20",
        generated_at="2026-12-21T00:00:00Z",
        split_seed="ability-v16",
        transcript_limit=2,
    )
    manifest = dataset["manifest"]
    spawns = {s["spawn_execution_id"]: s for s in dataset["spawn_executions"]}
    assert manifest["counts"]["spawn_executions"] == 4
    assert all("training_eligibility" in s for s in spawns.values())
    assert all("content_fingerprint" in s for s in spawns.values())
    assert spawns["exec-1"]["training_eligibility"]["eligible"] is True
    assert spawns["exec-1"]["ability_attribution"]["scope"] == "single_ability"
    assert spawns["exec-1"]["ability_attribution"]["primary_ability"]["ability_id"] == "legal-research"
    assert spawns["exec-4"]["ability_attribution"]["scope"] == "multi_ability_unattributed"
    assert spawns["exec-4"]["ability_attribution"]["primary_ability"] is None
    assert "multi_ability_unattributed" in spawns["exec-4"]["training_eligibility"]["exclusion_reasons"]

    assert (
        spawns["exec-1"]["content_fingerprint"]["task_input_sha256"]
        == spawns["exec-2"]["content_fingerprint"]["task_input_sha256"]
    )
    assert spawns["exec-1"]["content_fingerprint"]["prompt_sha256"] == hashlib.sha256(
        "同一个问题".encode("utf-8")
    ).hexdigest()
    dedupe = manifest["content_dedupe"]["task_input"]
    assert dedupe["cross_group_cluster_count"] >= 1
    assert dedupe["cross_group_spawn_count"] >= 2
    duplicate_cluster = next(
        c for c in dedupe["cross_group_clusters"] if "exec-1" in c["sample_keys"]
    )
    assert "exec-2" in duplicate_cluster["sample_keys"]
    assert set(duplicate_cluster["group_keys"]) == {"task:task-1", "task:task-2"}

    rows = {r["sample_key"]: r for r in dataset["training_rows"]}
    assert set(rows) == {"exec-1", "exec-2"}
    assert "transcript_truncated" in spawns["exec-3"]["training_eligibility"]["exclusion_reasons"]
    assert spawns["exec-3"]["training_eligibility"]["eligible"] is False
    assert manifest["training_ready"]["eligible_count"] == 2
    assert manifest["training_ready"]["excluded_count"] == 2
    assert manifest["counts"]["training_rows"] == 2
    assert rows["exec-1"]["prompt"] == "同一个问题"
    assert rows["exec-1"]["response"] == "turn-2"
    assert rows["exec-1"]["ability"]["ability_id"] == "legal-research"
    assert len(rows["exec-1"]["turns"]) == 2
    assert rows["exec-1"]["split"] in ("train", "validation", "test")
    assert len(rows["exec-1"]["turns"][0]["source_fact_id"]) > 0
    # Direct-use row format: observed system prompt + text-only messages + fidelity metadata.
    assert rows["exec-1"]["system_prompt"] == "ability-system-prompt-v16"
    assert rows["exec-1"]["system_prompt_source"] == "spawn_runtime.promptText"
    assert rows["exec-1"]["system_prompt_sha256"] == hashlib.sha256(
        "ability-system-prompt-v16".encode("utf-8")
    ).hexdigest()
    assert [m["role"] for m in rows["exec-1"]["messages"]] == [
        "system",
        "user",
        "assistant",
        "user",
        "assistant",
    ]
    assert rows["exec-1"]["messages"][1]["content"] == "q1"
    assert rows["exec-1"]["fidelity"]["transcript_truncated"] is False
    assert rows["exec-1"]["fidelity"]["evidence_truncated"] is False
    assert rows["exec-1"]["fidelity"]["turns_returned"] == 2
    assert rows["exec-1"]["fidelity"]["turns_omitted"] == 0
    assert rows["exec-1"]["split_group_key"] == rows["exec-1"]["group_key"]

    # Deterministic split assignment is bucket-derived per group and recorded in rows.
    for execution_id, spawn in spawns.items():
        assert spawn["training_split"]["split"] == rows.get(execution_id, {}).get(
            "split", spawn["training_split"]["split"]
        )
        assert spawn["training_split"]["group_key"] == spawn["training_group"]["group_key"]
    split_manifest = manifest["split_manifest"]
    assert sum(split_manifest["sample_counts"].values()) == 4
    assert sum(split_manifest["group_counts"].values()) == 4
    assert sum(manifest["training_ready"]["rows_by_split"].values()) == manifest["training_ready"]["eligible_count"]
    assert manifest["training_ready"]["rows_by_split"] == {
        split: sum(1 for row in rows.values() if row["split"] == split)
        for split in ("train", "validation", "test")
    }
    assert manifest["ability_attribution"]["scope_counts"] == {
        "multi_ability_unattributed": 1,
        "single_ability_attributable": 3,
    }

    # Truncation preservation: full digest + omitted counts + source fact ids.
    truncated = spawns["exec-3"]["execution_transcript"]
    assert truncated["truncated"] is True
    assert len(truncated["entries"]) == 2
    assert truncated["entries"][-1]["response"] == "turn-3"
    assert truncated["preservation"]["entries_observed"] == 3
    assert truncated["preservation"]["entries_returned"] == 2
    assert truncated["preservation"]["entries_omitted"] == 1
    assert len(truncated["preservation"]["full_entries_sha256"]) == 64
    assert manifest["truncation_preservation"]["transcript_truncated_executions"] >= 1
    assert manifest["truncation_preservation"]["transcript_entries_omitted"] >= 1
    assert manifest["truncation_preservation"]["transcript_full_digests_recorded"] >= 3

    evidence_limited = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-20",
        to_date="2026-12-20",
        generated_at="2026-12-21T00:00:00Z",
        transcript_limit=2,
        evidence_limit=1,
    )
    limited_evidence = {
        s["spawn_execution_id"]: s for s in evidence_limited["spawn_executions"]
    }["exec-1"]["execution_evidence"]
    assert limited_evidence["preservation"]["limit"] == 1
    assert limited_evidence["preservation"]["evidence_observed"] == 1
    assert limited_evidence["preservation"]["evidence_returned"] == 1
    assert limited_evidence["preservation"]["ledger_returned"] == 1
    assert len(limited_evidence["preservation"]["full_evidence_sha256"]) == 64
    assert len(limited_evidence["preservation"]["full_ledger_sha256"]) == 64
    assert limited_evidence["evidence"][0]["source_fact_id"]

    # Version comparability reports structural diffs and explicit lineage, not semantic claims.
    comparability = manifest["ability_version_comparability"]
    assert comparability["multi_version_ability_ids"] == ["legal-research"]
    comparison = comparability["by_ability_id"]["legal-research"]["comparisons"][0]
    assert comparison["from"] == "1.0.0" and comparison["to"] == "2.0.0"
    assert comparison["contract_equal"] is True
    assert comparison["content_summary_equal"] is False
    assert comparison["semantic_fingerprint_equal"] is False
    assert comparison["lineage_relations"][0]["relation"] == "rename"

    # Cross-split content leakage diagnostics (eligible training rows only).
    leakage = manifest["training_leakage"]
    assert leakage["schema"] == "bench-observation-training-leakage.v1"
    assert leakage["rows_total"] == len(rows)
    assert manifest["contract_version"]["training_leakage_schema"] == "bench-observation-training-leakage.v1"
    assert leakage["task_input"]["with_fingerprint"] == len(rows)
    assert leakage["task_input"]["without_fingerprint"] == 0
    assert leakage["task_input"]["cross_split_cluster_count"] == 1
    assert leakage["task_input"]["cross_split_row_count"] == 2
    leakage_cluster = leakage["task_input"]["cross_split_clusters"][0]
    assert set(leakage_cluster["sample_keys"]) == {"exec-1", "exec-2"}
    assert leakage_cluster["splits"] == ["train", "validation"]
    assert leakage_cluster["group_count"] == 2
    assert leakage["prompt"]["cross_split_cluster_count"] == 1
    assert leakage["prompt"]["cross_split_row_count"] == 2

    # Auxiliary normalized leakage diagnostics (NFKC/casefold/whitespace) alongside exact leakage.
    normalized_leakage = manifest["normalized_leakage"]
    assert normalized_leakage["schema"] == "bench-observation-normalized-leakage.v1"
    assert normalized_leakage["rows_total"] == len(rows)
    assert normalized_leakage["task_input"]["cross_split_cluster_count"] == 1
    assert normalized_leakage["prompt"]["cross_split_cluster_count"] == 1
    assert manifest["contract_version"]["normalized_leakage_schema"] == "bench-observation-normalized-leakage.v1"
    norm_fp_a = obs_export._content_fingerprint(
        {"task_input": {"status": "available", "prompt": "Hello   WORLD", "acceptance": ["A"]}}
    )
    norm_fp_b = obs_export._content_fingerprint(
        {"task_input": {"status": "available", "prompt": "ｈｅｌｌｏ world", "acceptance": ["a"]}}
    )
    assert norm_fp_a["prompt_sha256"] != norm_fp_b["prompt_sha256"]
    assert norm_fp_a["normalized_prompt_sha256"] == norm_fp_b["normalized_prompt_sha256"]
    assert norm_fp_a["normalized_task_input_sha256"] == norm_fp_b["normalized_task_input_sha256"]
    norm_rows = [
        {"sample_key": "n1", "group_key": "g1", "split": "train", "prompt": "Hello   WORLD", "acceptance": ["A"], "content_fingerprint": norm_fp_a},
        {"sample_key": "n2", "group_key": "g2", "split": "test", "prompt": "ｈｅｌｌｏ world", "acceptance": ["a"], "content_fingerprint": norm_fp_b},
    ]
    assert obs_export._training_leakage_summary(norm_rows)["prompt"]["cross_split_cluster_count"] == 0
    norm_summary = obs_export._normalized_leakage_summary(norm_rows)
    assert norm_summary["prompt"]["cross_split_cluster_count"] == 1
    assert set(norm_summary["prompt"]["cross_split_clusters"][0]["sample_keys"]) == {"n1", "n2"}
    assert norm_summary["task_input"]["cross_split_cluster_count"] == 1

    # Row-context length profile: character-based buckets/percentiles, no token estimation.
    length_profile = manifest["length_profile"]
    assert length_profile["schema"] == "bench-observation-training-length-profile.v1"
    assert manifest["contract_version"]["training_length_profile_schema"] == "bench-observation-training-length-profile.v1"
    assert length_profile["rows_total"] == len(rows)
    length_summary = length_profile["summary"]
    assert length_summary["context_chars"]["count"] == len(rows)
    assert sum(length_summary["context_budget_buckets"].values()) == len(rows)
    assert set(length_summary["context_budget_buckets"]) == {"<=2k", "2k-8k", "8k-32k", "32k-128k", ">128k"}
    assert length_summary["context_chars"]["min"] <= length_summary["context_chars"]["p50"] <= length_summary["context_chars"]["p90"] <= length_summary["context_chars"]["p95"] <= length_summary["context_chars"]["max"]
    assert length_summary["rows_with_tool_events"] == 0
    assert length_summary["rows_with_observed_tokens"] >= 0
    assert set(length_profile["by_split"]) == {"train", "validation", "test"}
    assert sum(block["rows"] for block in length_profile["by_split"].values()) == len(rows)
    assert sum(block["rows"] for block in length_profile["by_ability_version"].values()) == len(rows)
    assert sum(block["rows"] for block in length_profile["by_harness"].values()) == len(rows)

    # Agentic projection summary and synthetic tool_events mapping (provider-agnostic, nulls preserved).
    agentic_projection = manifest["agentic_projection"]
    assert agentic_projection["schema"] == "bench-observation-training-agentic-row.v1"
    assert manifest["contract_version"]["training_agentic_row_schema"] == "bench-observation-training-agentic-row.v1"
    assert agentic_projection["rows_total"] == len(rows)
    assert agentic_projection["tool_call_count"] == 0
    assert sum(agentic_projection["by_split"].values()) == len(rows)
    synthetic_tool_row = {
        "sample_key": "tool-1",
        "split": "train",
        "system_prompt": "sys",
        "ability": {"ability_id": "legal-research", "version": "1.0.0"},
        "turns": [
            {
                "harness": "h",
                "prompt": "read a",
                "response": "done",
                "tool_events": [
                    {"type": "tool_call", "call_id": "c1", "tool_name": "read_file", "args": {"path": "a"}, "result_text": "ok", "is_error": False},
                    {"type": "tool_call"},
                ],
            }
        ],
        "fidelity": {"turns_observed": 1, "turns_returned": 1, "turns_omitted": 0},
    }
    projected = obs_export._agentic_projection_row(synthetic_tool_row)
    assert projected["schema"] == obs_export.TRAINING_AGENTIC_ROW_SCHEMA
    assert projected["tool_call_count"] == 2
    assert projected["observed_event_types"] == {"tool_call": 2}
    assert projected["tool_names"] == ["read_file"]
    assert [m["role"] for m in projected["messages"]] == ["system", "user", "assistant", "tool", "tool", "assistant"]
    assert projected["messages"][2]["content"] is None
    assert projected["messages"][2]["tool_calls"][0]["function"] == {"name": "read_file", "arguments": {"path": "a"}}
    assert projected["messages"][2]["tool_calls"][1]["function"] == {"name": None, "arguments": None}
    assert projected["messages"][3]["content"] == "ok"
    assert projected["messages"][3]["is_error"] is False
    assert projected["messages"][4]["content"] is None
    assert projected["messages"][4]["tool_call_id"] is None
    assert projected["messages"][5]["content"] == "done"

    # Separated tool_call / tool_result events pair by call_id into one call and
    # one tool message; missing results stay explicit nulls without duplicate calls.
    separated_tool_row = {
        "sample_key": "tool-2",
        "split": "train",
        "system_prompt": "sys",
        "ability": {"ability_id": "legal-research", "version": "1.0.0"},
        "turns": [
            {
                "harness": "h",
                "prompt": "read b",
                "response": "done",
                "tool_events": [
                    {"type": "tool_call", "call_id": "c1", "tool_name": "read_file", "args": {"path": "b"}},
                    {"type": "tool_result", "call_id": "c1", "tool_name": "read_file", "result_text": "content-b", "is_error": False},
                    {"type": "tool_call", "call_id": "c2", "tool_name": "search", "args": {"q": "x"}},
                    {"type": "tool_result", "call_id": "c2", "tool_name": "search", "result_text": "boom", "is_error": True},
                    {"type": "tool_call", "call_id": "c3", "tool_name": "noop"},
                ],
            }
        ],
        "fidelity": {"turns_observed": 1, "turns_returned": 1, "turns_omitted": 0},
    }
    separated = obs_export._agentic_projection_row(separated_tool_row)
    assert separated["tool_call_count"] == 3
    assert separated["observed_event_types"] == {"tool_call": 3, "tool_result": 2}
    assert separated["tool_names"] == ["noop", "read_file", "search"]
    assert [m["role"] for m in separated["messages"]] == [
        "system",
        "user",
        "assistant",
        "tool",
        "tool",
        "tool",
        "assistant",
    ]
    assert [c["id"] for c in separated["messages"][2]["tool_calls"]] == ["c1", "c2", "c3"]
    assert separated["messages"][3]["content"] == "content-b"
    assert separated["messages"][3]["is_error"] is False
    assert separated["messages"][4]["content"] == "boom"
    assert separated["messages"][4]["is_error"] is True
    assert separated["messages"][5]["content"] is None
    assert separated["messages"][5]["tool_call_id"] == "c3"
    assert separated["messages"][5]["name"] == "noop"

    # Split coverage explicitly exposes empty/short splits without making export invalid.
    coverage = manifest["split_coverage"]
    assert coverage["minimum_rows_per_split"] == 1
    assert coverage["eligible_rows_total"] == len(rows)
    assert coverage["splits"]["test"]["status"] == "empty"
    assert "test" in coverage["empty_splits"]
    assert any("split test has 0 eligible training rows" in w for w in coverage["warnings"])

    # Leakage-aware split basis merges duplicate prompt/task_input groups into one split component.
    leakage_aware = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-20",
        to_date="2026-12-20",
        generated_at="2026-12-21T00:00:00Z",
        split_seed="ability-v16",
        split_basis="prompt",
        min_rows_per_split=1,
        transcript_limit=2,
    )
    la_manifest = leakage_aware["manifest"]
    la_rows = {r["sample_key"]: r for r in leakage_aware["training_rows"]}
    assert la_manifest["split_manifest"]["basis"] == "prompt"
    assert la_manifest["split_manifest"]["split_components"]["multi_group_cluster_count"] == 1
    assert la_rows["exec-1"]["split_group_key"].startswith("leak:")
    assert la_rows["exec-1"]["split_group_key"] == la_rows["exec-2"]["split_group_key"]
    assert la_rows["exec-1"]["split"] == la_rows["exec-2"]["split"]
    assert la_manifest["training_leakage"]["task_input"]["cross_split_cluster_count"] == 0
    assert la_manifest["training_leakage"]["prompt"]["cross_split_cluster_count"] == 0
    written_la = obs_export.write_training_dataset(leakage_aware, tmp_path / "v19-prompt-basis")
    la_validation = obs_export.validate_training_export(written_la["out_dir"])
    assert la_validation["valid"] is True
    assert la_validation["failed_checks"] == []
    la_checks = {c["name"]: c["ok"] for c in la_validation["checks"]}
    assert la_checks["split_component_consistency"] is True
    assert la_checks["split_coverage_reconciles"] is True
    # task_input basis also keeps the duplicate pair together.
    task_basis = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-20",
        to_date="2026-12-20",
        generated_at="2026-12-21T00:00:00Z",
        split_seed="ability-v16",
        split_basis="task_input",
        transcript_limit=2,
    )
    tb_rows = {r["sample_key"]: r for r in task_basis["training_rows"]}
    assert tb_rows["exec-1"]["split_group_key"] == tb_rows["exec-2"]["split_group_key"]
    assert tb_rows["exec-1"]["split"] == tb_rows["exec-2"]["split"]
    assert task_basis["manifest"]["training_leakage"]["task_input"]["cross_split_cluster_count"] == 0

    # Deterministic build + write + validator.
    written = obs_export.write_training_dataset(dataset, tmp_path / "v16")
    validation = obs_export.validate_training_export(written["out_dir"])
    assert validation["valid"] is True
    assert validation["failed_checks"] == []
    assert validation["export_contract"] == "v16"
    assert any("cross-split task_input" in w for w in validation["warnings"])
    assert any("cross-split prompt" in w for w in validation["warnings"])
    assert (tmp_path / "v16" / "training_rows.jsonl").exists()

    dataset_again = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-20",
        to_date="2026-12-20",
        generated_at="2026-12-21T01:00:00Z",
        split_seed="ability-v16",
        transcript_limit=2,
    )
    assert dataset_again["manifest"]["dataset_id"] == manifest["dataset_id"]
    assert dataset_again["manifest"]["digest"] == manifest["digest"]
    assert [s["training_split"] for s in dataset_again["spawn_executions"]] == [
        s["training_split"] for s in dataset["spawn_executions"]
    ]
    assert dataset_again["training_rows_jsonl"] == dataset["training_rows_jsonl"]

    # Tampering is detected by the validator.
    tampered_dir = tmp_path / "tampered"
    obs_export.write_training_dataset(dataset, tampered_dir)
    tampered_manifest = json.loads((tampered_dir / "manifest.json").read_text(encoding="utf-8"))
    tampered_manifest["counts"]["training_rows"] += 1
    (tampered_dir / "manifest.json").write_text(json.dumps(tampered_manifest), encoding="utf-8")
    tampered = obs_export.validate_training_export(tampered_dir)
    assert tampered["valid"] is False
    assert "count:training_rows" in tampered["failed_checks"]

    # Leakage diagnostics are reconciled against the actual training rows.
    tampered_leakage_dir = tmp_path / "tampered-leakage"
    obs_export.write_training_dataset(dataset, tampered_leakage_dir)
    tampered_leakage_manifest = json.loads(
        (tampered_leakage_dir / "manifest.json").read_text(encoding="utf-8")
    )
    tampered_leakage_manifest["training_leakage"]["task_input"][
        "cross_split_cluster_count"
    ] = 0
    (tampered_leakage_dir / "manifest.json").write_text(
        json.dumps(tampered_leakage_manifest), encoding="utf-8"
    )
    tampered_leakage = obs_export.validate_training_export(tampered_leakage_dir)
    assert tampered_leakage["valid"] is False
    assert "training_leakage_reconciles" in tampered_leakage["failed_checks"]

    # Split coverage and leakage-aware split component consistency are enforced.
    tampered_coverage_dir = tmp_path / "tampered-coverage"
    obs_export.write_training_dataset(dataset, tampered_coverage_dir)
    tampered_coverage_manifest = json.loads(
        (tampered_coverage_dir / "manifest.json").read_text(encoding="utf-8")
    )
    tampered_coverage_manifest["split_coverage"]["splits"]["test"]["eligible_rows"] = 7
    (tampered_coverage_dir / "manifest.json").write_text(
        json.dumps(tampered_coverage_manifest), encoding="utf-8"
    )
    tampered_coverage = obs_export.validate_training_export(tampered_coverage_dir)
    assert tampered_coverage["valid"] is False
    assert "split_coverage_reconciles" in tampered_coverage["failed_checks"]

    tampered_component_dir = tmp_path / "tampered-component"
    obs_export.write_training_dataset(leakage_aware, tampered_component_dir)
    spawn_lines = [
        json.loads(line)
        for line in (tampered_component_dir / "spawn_executions.jsonl")
        .read_text(encoding="utf-8")
        .splitlines()
        if line.strip()
    ]
    for spawn in spawn_lines:
        if spawn["spawn_execution_id"] == "exec-1":
            spawn["training_split"]["split"] = (
                "test" if spawn["training_split"]["split"] != "test" else "train"
            )
    (tampered_component_dir / "spawn_executions.jsonl").write_text(
        "\n".join(json.dumps(s, ensure_ascii=False) for s in spawn_lines) + "\n",
        encoding="utf-8",
    )
    tampered_component = obs_export.validate_training_export(tampered_component_dir)
    assert tampered_component["valid"] is False
    assert "split_component_consistency" in tampered_component["failed_checks"]

    # Legacy v16/v17 manifests without training_leakage remain valid with an explicit warning.
    legacy_dir = tmp_path / "legacy-no-leakage"
    obs_export.write_training_dataset(dataset, legacy_dir)
    legacy_manifest = json.loads(
        (legacy_dir / "manifest.json").read_text(encoding="utf-8")
    )
    legacy_manifest.pop("training_leakage")
    legacy_manifest["contract_version"].pop("training_leakage_schema", None)
    (legacy_dir / "manifest.json").write_text(
        json.dumps(legacy_manifest), encoding="utf-8"
    )
    legacy_validation = obs_export.validate_training_export(legacy_dir)
    assert legacy_validation["valid"] is True
    assert "manifest has no training_leakage block (legacy export)" in legacy_validation["warnings"]
    legacy_v24_dir = tmp_path / "legacy-no-v24-blocks"
    obs_export.write_training_dataset(dataset, legacy_v24_dir)
    legacy_v24_manifest = json.loads(
        (legacy_v24_dir / "manifest.json").read_text(encoding="utf-8")
    )
    for block_name in ("length_profile", "normalized_leakage", "agentic_projection"):
        legacy_v24_manifest.pop(block_name, None)
    (legacy_v24_dir / "manifest.json").write_text(
        json.dumps(legacy_v24_manifest), encoding="utf-8"
    )
    legacy_v24_validation = obs_export.validate_training_export(legacy_v24_dir)
    assert legacy_v24_validation["valid"] is True
    for block_name in ("length_profile", "normalized_leakage", "agentic_projection"):
        assert (
            f"manifest has no {block_name} block (legacy export)"
            in legacy_v24_validation["warnings"]
        )

    # Incremental merge materialization + parent chain validation.
    base_dir = tmp_path / "merge-base"
    obs_export.write_training_dataset(dataset, base_dir)
    base_dataset_id = manifest["dataset_id"]
    delta = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-20",
        to_date="2026-12-20",
        generated_at="2026-12-21T00:00:00Z",
        split_seed="ability-v16",
        incremental_since="2026-12-20T04:30:00Z",
        parent_dataset_id=base_dataset_id,
        transcript_limit=2,
    )
    delta_dir = tmp_path / "merge-delta"
    obs_export.write_training_dataset(delta, delta_dir)
    merged_dir = tmp_path / "merge-out"
    merged = obs_export.merge_training_exports(
        base_dir, delta_dir, merged_dir, generated_at="2026-12-21T02:00:00Z"
    )
    assert merged["validation"]["valid"] is True
    assert merged["validation"]["failed_checks"] == []
    assert merged["merge_provenance"]["parent_chain_verified"] is True
    assert merged["manifest"]["dataset_versioning"]["export_mode"] == "merged"
    assert merged["manifest"]["dataset_versioning"]["merged_from"] == [
        base_dataset_id,
        delta["manifest"]["dataset_id"],
    ]
    assert merged["manifest"]["counts"]["spawn_executions"] == 4
    assert merged["manifest"]["counts"]["training_rows"] == 2
    assert merged["manifest"]["training_ready"]["eligible_count"] == 2
    spawn_merge = merged["manifest"]["merge_provenance"]["row_merge_counts"]["spawn_executions"]
    assert spawn_merge["added"] == 0
    assert spawn_merge["deduped"] == 1
    assert spawn_merge["ability_context_reconciled_rows"] == {"base": 0, "delta": 1}
    merged_spawns = {
        s["spawn_execution_id"]: s
        for s in (
            json.loads(line)
            for line in (Path(merged["out_dir"]) / "spawn_executions.jsonl")
            .read_text(encoding="utf-8")
            .splitlines()
            if line.strip()
        )
    }
    assert merged_spawns["exec-4"]["ability_domains"] == ["legal"]
    assert merged_spawns["exec-4"]["ability_lineage_families"] == [
        "lineage:legal-research@1.0.0"
    ]
    assert merged["manifest"]["training_leakage"]["prompt"]["cross_split_cluster_count"] == 1
    assert merged["manifest"]["merge_provenance"]["omitted_manifest_blocks"] == []
    for recomputed_block in (
        "ability_summary",
        "ability_training_quality",
        "ability_version_comparability",
        "truncation_preservation",
        "decision_join",
        "catalogs",
        "normalized_leakage",
        "length_profile",
        "agentic_projection",
    ):
        assert merged["manifest"][recomputed_block] == manifest[recomputed_block], recomputed_block
    assert merged["manifest"]["decision_audit"]["basis"] == "merged_exported_rows"
    assert merged["manifest"]["decision_audit"]["checked"] == len(
        [line for line in (Path(merged["out_dir"]) / "decisions.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]
    )
    assert merged["manifest"]["decision_audit"]["upstream"]["base"] == manifest["decision_audit"]
    assert merged["manifest"]["ability_audit"]["basis"] == "merged_exported_rows"
    assert merged["manifest"]["ability_audit"]["missing_referenced_snapshot_count"] == 0
    assert merged["manifest"]["ability_audit"]["upstream"]["base"] == manifest["ability_audit"]
    # Mismatched truncation limits cannot be represented as one merged manifest limit.
    delta_limit_dir = tmp_path / "merge-delta-bad-limit"
    delta_limit = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-20",
        to_date="2026-12-20",
        generated_at="2026-12-21T00:00:00Z",
        split_seed="ability-v16",
        transcript_limit=3,
    )
    obs_export.write_training_dataset(delta_limit, delta_limit_dir)
    with pytest.raises(ValueError, match="truncation_limit_mismatch"):
        obs_export.merge_training_exports(
            base_dir, delta_limit_dir, tmp_path / "merge-bad-limit", allow_unrelated=True
        )
    merged_again = tmp_path / "merge-out-again"
    merged2 = obs_export.merge_training_exports(
        base_dir, delta_dir, merged_again, generated_at="2026-12-21T02:00:00Z"
    )
    assert merged2["dataset_id"] == merged["dataset_id"]
    # Parent chain mismatch is rejected unless explicitly allowed.
    delta_bad = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-20",
        to_date="2026-12-20",
        generated_at="2026-12-21T00:00:00Z",
        split_seed="ability-v16",
        incremental_since="2026-12-20T04:30:00Z",
        parent_dataset_id="obs-train-someone-else",
        transcript_limit=2,
    )
    delta_bad_dir = tmp_path / "merge-delta-bad"
    obs_export.write_training_dataset(delta_bad, delta_bad_dir)
    with pytest.raises(ValueError, match="parent chain mismatch"):
        obs_export.merge_training_exports(base_dir, delta_bad_dir, tmp_path / "merge-bad")
    merged_unrelated = obs_export.merge_training_exports(
        base_dir,
        delta_bad_dir,
        tmp_path / "merge-unrelated",
        allow_unrelated=True,
        generated_at="2026-12-21T02:00:00Z",
    )
    assert merged_unrelated["merge_provenance"]["parent_chain_verified"] is False
    assert merged_unrelated["merge_provenance"]["allow_unrelated"] is True
    assert merged_unrelated["validation"]["valid"] is True

    # CLI paths: export-training v19 flags and merge-export subcommand.
    import subprocess
    import sys
    repo_root = Path(__file__).resolve().parents[1]
    cli_out = tmp_path / "cli-v19-export"
    cli_export = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "export-training",
            "--from",
            "2026-12-20",
            "--to",
            "2026-12-20",
            "--include-incomplete",
            "--tenant",
            "finddata",
            "--generated-at",
            "2026-12-21T00:00:00Z",
            "--split-seed",
            "ability-v16",
            "--split-basis",
            "prompt",
            "--min-rows-per-split",
            "2",
            "--transcript-limit",
            "2",
            "--out",
            str(cli_out),
            "--dsn",
            temp_db["dsn"],
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_export.returncode == 0, cli_export.stderr
    cli_manifest = json.loads((cli_out / "manifest.json").read_text(encoding="utf-8"))
    assert cli_manifest["split_manifest"]["basis"] == "prompt"
    assert cli_manifest["split_coverage"]["minimum_rows_per_split"] == 2
    assert cli_manifest["training_leakage"]["prompt"]["cross_split_cluster_count"] == 0
    assert "2" in cli_export.stdout
    cli_validate = obs_export.validate_training_export(cli_out)
    assert cli_validate["valid"] is True
    assert any("minimum 2" in w for w in cli_validate["warnings"])

    cli_merged_out = tmp_path / "cli-merge-out"
    cli_merge = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "merge-export",
            "--base",
            str(base_dir),
            "--delta",
            str(delta_dir),
            "--out",
            str(cli_merged_out),
            "--generated-at",
            "2026-12-21T02:00:00Z",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_merge.returncode == 0, cli_merge.stderr
    cli_merged_manifest = json.loads(
        (cli_merged_out / "manifest.json").read_text(encoding="utf-8")
    )
    assert cli_merged_manifest["dataset_id"] == merged["dataset_id"]
    assert cli_merged_manifest["merge_provenance"]["parent_chain_verified"] is True

    # Export diff: split/leakage changes between group_key and prompt basis, merge equivalence, tamper and CLI.
    diff_prompt = obs_export.diff_training_exports(base_dir, written_la["out_dir"])
    assert diff_prompt["schema"] == obs_export.TRAINING_DIFF_SCHEMA
    assert diff_prompt["changes"]["dataset_changed"] is True
    assert diff_prompt["changes"]["split_config"]["basis"] == ["group_key", "prompt"]
    assert diff_prompt["changes"]["split_config"]["min_rows_per_split"] == [1, 1]
    assert diff_prompt["changes"]["leakage_cross_split_clusters"]["prompt"] == {
        "left": 1,
        "right": 0,
    }
    assert diff_prompt["changes"]["leakage_cross_split_clusters"]["task_input"] == {
        "left": 1,
        "right": 0,
    }
    assert diff_prompt["changes"]["files"]["records"]["added_count"] == 0
    assert diff_prompt["changes"]["files"]["records"]["changed_count"] == 0
    assert diff_prompt["changes"]["files"]["spawn_executions"]["changed_count"] == 4
    assert diff_prompt["changes"]["files"]["training_rows"]["changed_count"] == 2
    assert diff_prompt["changes"]["training_row_split_changes"]["split_changed_count"] >= 1
    assert diff_prompt["changes"]["training_row_split_changes"]["component_changed_count"] == 2
    assert any(r.startswith("new_empty_splits:") for r in diff_prompt["regressions"])
    assert diff_prompt["validation"]["left"]["valid"] is True
    assert diff_prompt["validation"]["right"]["valid"] is True

    diff_merge = obs_export.diff_training_exports(base_dir, merged["out_dir"])
    assert diff_merge["changes"]["dataset_changed"] is True
    for file_key in ("records", "decisions", "ability_snapshots", "ability_lineage", "spawn_executions", "training_rows"):
        assert diff_merge["changes"]["files"][file_key]["added_count"] == 0
        assert diff_merge["changes"]["files"][file_key]["removed_count"] == 0
        assert diff_merge["changes"]["files"][file_key]["changed_count"] == 0
    assert diff_merge["changes"]["training_row_split_changes"]["split_changed_count"] == 0
    assert diff_merge["regressions"] == []

    # Legacy left export without split_coverage remains valid and does not create false coverage regressions.
    import shutil
    legacy_cov_dir = tmp_path / "diff-legacy-no-coverage"
    shutil.copytree(base_dir, legacy_cov_dir)
    legacy_cov_manifest = json.loads((legacy_cov_dir / "manifest.json").read_text(encoding="utf-8"))
    legacy_cov_manifest.pop("split_coverage")
    (legacy_cov_dir / "manifest.json").write_text(json.dumps(legacy_cov_manifest), encoding="utf-8")
    legacy_cov_validation = obs_export.validate_training_export(legacy_cov_dir)
    assert legacy_cov_validation["valid"] is True
    assert "manifest has no split_coverage block (legacy export)" in legacy_cov_validation["warnings"]
    diff_legacy = obs_export.diff_training_exports(legacy_cov_dir, base_dir)
    assert diff_legacy["validation"]["left"]["valid"] is True
    assert diff_legacy["regressions"] == []

    tampered_copy = tmp_path / "diff-tampered"
    shutil.copytree(base_dir, tampered_copy)
    tampered_rows = [
        json.loads(line)
        for line in (tampered_copy / "training_rows.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    tampered_rows[0]["response"] = "tampered-response"
    (tampered_copy / "training_rows.jsonl").write_text(
        "\n".join(json.dumps(r, ensure_ascii=False) for r in tampered_rows) + "\n",
        encoding="utf-8",
    )
    diff_tampered = obs_export.diff_training_exports(base_dir, tampered_copy)
    assert diff_tampered["validation"]["right"]["valid"] is False
    assert diff_tampered["changes"]["files"]["training_rows"]["changed_count"] == 1
    assert diff_tampered["changes"]["files"]["training_rows"]["changed_samples"][0]["changed_fields"] == [
        "response"
    ]
    assert any(r.startswith("right_export_invalid:") for r in diff_tampered["regressions"])

    # Training package: split JSONL + messages-only SFT projection + dataset card, validation and rejection paths.
    package_dir = tmp_path / "package-base"
    package = obs_export.build_training_package(base_dir, package_dir)
    assert package["validation"]["valid"] is True
    assert package["validation"]["failed_checks"] == []
    assert package["package_id"].startswith("obs-pkg-")
    package_manifest = json.loads((package_dir / "package_manifest.json").read_text(encoding="utf-8"))
    assert package_manifest["schema"] == obs_export.TRAINING_PACKAGE_SCHEMA
    assert package_manifest["source"]["dataset_id"] == json.loads(
        (base_dir / "manifest.json").read_text(encoding="utf-8")
    )["dataset_id"]
    assert package_manifest["counts"]["total_rows"] == 2
    assert sum(package_manifest["counts"]["by_split"].values()) == 2
    assert set(package_manifest["files"]) == {
        "dataset_card.md",
        "splits/train.jsonl",
        "splits/validation.jsonl",
        "splits/test.jsonl",
        "sft/train.jsonl",
        "sft/validation.jsonl",
        "sft/test.jsonl",
        "agentic/train.jsonl",
        "agentic/validation.jsonl",
        "agentic/test.jsonl",
    }
    assert package_manifest["length_profile"] == manifest["length_profile"]
    assert package_manifest["normalized_leakage"] == manifest["normalized_leakage"]
    assert package_manifest["agentic_projection"] == manifest["agentic_projection"]
    assert package_manifest["readiness"]["schema"] == obs_export.TRAINING_READINESS_SCHEMA
    assert package_manifest["readiness"]["status"] == "blocked"
    assert package_manifest["readiness"]["ready"] is False
    assert "cross_split_leakage" in package_manifest["readiness"]["failed_blockers"]
    for split in ("train", "validation", "test"):
        assert (package_dir / "splits" / f"{split}.jsonl").exists()
        assert (package_dir / "sft" / f"{split}.jsonl").exists()
        assert (package_dir / "agentic" / f"{split}.jsonl").exists()
    package_full_train = [
        json.loads(line)
        for line in (package_dir / "splits" / "train.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    package_sft_train = [
        json.loads(line)
        for line in (package_dir / "sft" / "train.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    package_agentic_train = [
        json.loads(line)
        for line in (package_dir / "agentic" / "train.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert len(package_full_train) == package_manifest["counts"]["by_split"]["train"]
    assert package_sft_train == [{"messages": row["messages"]} for row in package_full_train]
    assert package_agentic_train == [
        obs_export._agentic_projection_row(row) for row in package_full_train
    ]
    assert package_manifest["training_leakage"]["prompt"]["cross_split_cluster_count"] == 1
    assert any("leakage" in warning for warning in package_manifest["warnings"])
    card_text = (package_dir / "dataset_card.md").read_text(encoding="utf-8")
    assert package["package_id"] in card_text
    assert "splits/train.jsonl" in card_text and "sft/train.jsonl" in card_text
    assert "agentic/train.jsonl" in card_text
    package_again_dir = tmp_path / "package-base-again"
    package_again = obs_export.build_training_package(base_dir, package_again_dir)
    assert package_again["package_id"] == package["package_id"]
    assert (package_again_dir / "package_manifest.json").read_bytes() == (
        package_dir / "package_manifest.json"
    ).read_bytes()
    assert (package_again_dir / "dataset_card.md").read_bytes() == (
        package_dir / "dataset_card.md"
    ).read_bytes()
    with pytest.raises(ValueError, match="must differ"):
        obs_export.build_training_package(base_dir, base_dir)
    with pytest.raises(ValueError, match="source export invalid"):
        obs_export.build_training_package(tampered_copy, tmp_path / "package-invalid-source")
    with pytest.raises(ValueError, match="not training-ready"):
        obs_export.build_training_package(
            base_dir, tmp_path / "package-require-ready-blocked", require_ready=True
        )
    ready_source_dir = tmp_path / "v24-ready-source"
    shutil.copytree(Path(written_la["out_dir"]), ready_source_dir)
    ready_rows = obs_export._read_jsonl_records(ready_source_dir / "training_rows.jsonl")
    ready_manifest = json.loads((ready_source_dir / "manifest.json").read_text(encoding="utf-8"))
    ready_manifest["split_coverage"] = obs_export._split_coverage_summary(ready_rows, 0)
    (ready_source_dir / "manifest.json").write_text(
        json.dumps(ready_manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    assert obs_export.validate_training_export(ready_source_dir)["valid"] is True
    ready_package_dir = tmp_path / "package-require-ready-ok"
    ready_package = obs_export.build_training_package(
        ready_source_dir, ready_package_dir, require_ready=True
    )
    assert ready_package["validation"]["valid"] is True
    assert ready_package["manifest"]["readiness"]["ready"] is True
    assert ready_package["manifest"]["readiness"]["status"] in (
        "ready",
        "ready_with_warnings",
    )
    assert (ready_package_dir / "agentic" / "train.jsonl").exists()

    # Missing messages cannot silently produce an empty SFT projection.
    import shutil
    no_messages_src = tmp_path / "export-no-messages"
    shutil.copytree(base_dir, no_messages_src)
    no_messages_rows = obs_export._read_jsonl_records(no_messages_src / "training_rows.jsonl")
    no_messages_rows[0].pop("messages", None)
    no_messages_text, no_messages_sha = obs_export._jsonl_digest(no_messages_rows)
    (no_messages_src / "training_rows.jsonl").write_text(no_messages_text, encoding="utf-8")
    no_messages_manifest = json.loads(
        (no_messages_src / "manifest.json").read_text(encoding="utf-8")
    )
    no_messages_manifest["digest"]["training_rows_jsonl"] = no_messages_sha
    no_messages_manifest["training_ready"]["rows_digest"] = no_messages_sha
    no_messages_manifest["length_profile"] = obs_export._training_length_profile(
        no_messages_rows
    )
    no_messages_manifest["agentic_projection"] = obs_export._agentic_projection_summary(
        no_messages_rows
    )
    (no_messages_src / "manifest.json").write_text(
        json.dumps(no_messages_manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    assert obs_export.validate_training_export(no_messages_src)["valid"] is True
    with pytest.raises(ValueError, match="missing non-empty messages"):
        obs_export.build_training_package(no_messages_src, tmp_path / "package-no-messages")

    package_tampered = tmp_path / "package-tampered-sha"
    shutil.copytree(package_dir, package_tampered)
    with (package_tampered / "sft" / "train.jsonl").open("a", encoding="utf-8") as fh:
        fh.write(" ")
    package_tampered_val = obs_export.validate_training_package(package_tampered)
    assert package_tampered_val["valid"] is False
    assert "file_sha256:sft/train.jsonl" in package_tampered_val["failed_checks"]

    package_sft_mismatch = tmp_path / "package-tampered-sft"
    shutil.copytree(package_dir, package_sft_mismatch)
    sft_mismatch_rows = obs_export._read_jsonl_records(package_sft_mismatch / "sft" / "train.jsonl")
    sft_mismatch_rows[0]["messages"][0]["content"] = "tampered-message"
    mismatch_text, mismatch_sha = obs_export._jsonl_digest(sft_mismatch_rows)
    (package_sft_mismatch / "sft" / "train.jsonl").write_text(mismatch_text, encoding="utf-8")
    mismatch_manifest = json.loads(
        (package_sft_mismatch / "package_manifest.json").read_text(encoding="utf-8")
    )
    mismatch_manifest["files"]["sft/train.jsonl"]["sha256"] = mismatch_sha
    mismatch_manifest["files"]["sft/train.jsonl"]["bytes"] = len(mismatch_text.encode("utf-8"))
    (package_sft_mismatch / "package_manifest.json").write_text(
        json.dumps(mismatch_manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    package_sft_mismatch_val = obs_export.validate_training_package(package_sft_mismatch)
    assert package_sft_mismatch_val["valid"] is False
    assert "sft_matches_splits" in package_sft_mismatch_val["failed_checks"]

    package_agentic_mismatch = tmp_path / "package-tampered-agentic"
    shutil.copytree(package_dir, package_agentic_mismatch)
    agentic_rows = obs_export._read_jsonl_records(
        package_agentic_mismatch / "agentic" / "train.jsonl"
    )
    agentic_rows[0]["tool_call_count"] = 99
    agentic_text, agentic_sha = obs_export._jsonl_digest(agentic_rows)
    (package_agentic_mismatch / "agentic" / "train.jsonl").write_text(
        agentic_text, encoding="utf-8"
    )
    agentic_manifest = json.loads(
        (package_agentic_mismatch / "package_manifest.json").read_text(encoding="utf-8")
    )
    agentic_manifest["files"]["agentic/train.jsonl"]["sha256"] = agentic_sha
    agentic_manifest["files"]["agentic/train.jsonl"]["bytes"] = len(
        agentic_text.encode("utf-8")
    )
    (package_agentic_mismatch / "package_manifest.json").write_text(
        json.dumps(agentic_manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    package_agentic_mismatch_val = obs_export.validate_training_package(
        package_agentic_mismatch
    )
    assert package_agentic_mismatch_val["valid"] is False
    assert "agentic_matches_splits" in package_agentic_mismatch_val["failed_checks"]

    package_id_tampered = tmp_path / "package-tampered-id"
    shutil.copytree(package_dir, package_id_tampered)
    id_manifest = json.loads(
        (package_id_tampered / "package_manifest.json").read_text(encoding="utf-8")
    )
    original_package_id = id_manifest["package_id"]
    id_manifest["package_id"] = "obs-pkg-0000000000000000"
    (package_id_tampered / "package_manifest.json").write_text(
        json.dumps(id_manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    package_id_val = obs_export.validate_training_package(package_id_tampered)
    assert package_id_val["valid"] is False
    assert "package_id_recomputes" in package_id_val["failed_checks"]
    assert original_package_id != id_manifest["package_id"]

    # v25: new-format packages (agentic files present) must carry metadata blocks;
    # missing blocks are failures, while legacy packages keep warnings-only behavior.
    for missing_block, expected_check in (
        ("normalized_leakage", "normalized_leakage_present"),
        ("length_profile", "length_profile_present"),
        ("readiness", "readiness_block_present"),
    ):
        hardened_dir = tmp_path / f"package-missing-{missing_block}"
        shutil.copytree(ready_package_dir, hardened_dir)
        hardened_manifest = json.loads(
            (hardened_dir / "package_manifest.json").read_text(encoding="utf-8")
        )
        hardened_manifest.pop(missing_block, None)
        (hardened_dir / "package_manifest.json").write_text(
            json.dumps(hardened_manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        hardened_val = obs_export.validate_training_package(hardened_dir)
        assert hardened_val["valid"] is False
        assert expected_check in hardened_val["failed_checks"]

    legacy_dir = tmp_path / "package-legacy-shape"
    shutil.copytree(ready_package_dir, legacy_dir)
    legacy_manifest = json.loads(
        (legacy_dir / "package_manifest.json").read_text(encoding="utf-8")
    )
    legacy_old_id = legacy_manifest["package_id"]
    for split in ("train", "validation", "test"):
        (legacy_dir / "agentic" / f"{split}.jsonl").unlink()
        legacy_manifest["files"].pop(f"agentic/{split}.jsonl", None)
    for block in ("agentic_projection", "normalized_leakage", "length_profile", "readiness"):
        legacy_manifest.pop(block, None)
    legacy_seed = {
        "schema": obs_export.TRAINING_PACKAGE_SCHEMA,
        "source_dataset_id": legacy_manifest["source"]["dataset_id"],
        "source_manifest_digest": legacy_manifest["source"]["manifest_digest"],
        "split_files_sha256": {
            split: legacy_manifest["files"][f"splits/{split}.jsonl"]["sha256"]
            for split in ("train", "validation", "test")
        },
        "sft_files_sha256": {
            split: legacy_manifest["files"][f"sft/{split}.jsonl"]["sha256"]
            for split in ("train", "validation", "test")
        },
    }
    legacy_new_id = "obs-pkg-" + hashlib.sha256(
        json.dumps(legacy_seed, ensure_ascii=False, sort_keys=True).encode("utf-8")
    ).hexdigest()[:16]
    legacy_manifest["package_id"] = legacy_new_id
    card_path = legacy_dir / "dataset_card.md"
    card_text = card_path.read_text(encoding="utf-8").replace(legacy_old_id, legacy_new_id)
    card_path.write_text(card_text, encoding="utf-8")
    legacy_manifest["files"]["dataset_card.md"]["sha256"] = hashlib.sha256(
        card_text.encode("utf-8")
    ).hexdigest()
    legacy_manifest["files"]["dataset_card.md"]["bytes"] = len(card_text.encode("utf-8"))
    (legacy_dir / "package_manifest.json").write_text(
        json.dumps(legacy_manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    legacy_val = obs_export.validate_training_package(legacy_dir)
    assert legacy_val["valid"] is True
    assert "normalized_leakage_present" not in legacy_val["failed_checks"]
    assert any("legacy package" in warning for warning in legacy_val["warnings"])

    # v26: package admission -> deterministic job -> external trainer run -> reproducible evidence chain.
    loop_config = {
        "base_model": "Qwen/Qwen3-8B",
        "base_model_revision": "rev-2026-12-29",
        "adapter_format": "peft-lora",
        "seed": 42,
        "hyperparameters": {"epochs": 1, "lr": 0.0001},
    }
    job_dir = tmp_path / "loop-job"
    job = obs_loop.build_training_job(ready_package_dir, loop_config, job_dir)
    job_again = obs_loop.build_training_job(
        ready_package_dir, loop_config, tmp_path / "loop-job-again"
    )
    assert job["job_id"] == job_again["job_id"]
    assert job["evidence"] == job_again["evidence"]
    assert (job_dir / "training_job.json").read_bytes() == (
        tmp_path / "loop-job-again" / "training_job.json"
    ).read_bytes()
    assert job["evidence"]["package_id"] == ready_package["package_id"]
    assert job["evidence"]["dataset_id"] == ready_package["manifest"]["source"]["dataset_id"]
    with pytest.raises(obs_loop.TrainingLoopError) as blocked_job_exc:
        obs_loop.build_training_job(package_dir, loop_config, tmp_path / "loop-job-blocked")
    assert blocked_job_exc.value.code == "PACKAGE_NOT_READY"
    assert "cross_split_leakage" in blocked_job_exc.value.details["failed_blockers"]
    with pytest.raises(obs_loop.TrainingLoopError) as invalid_job_exc:
        obs_loop.build_training_job(package_tampered, loop_config, tmp_path / "loop-job-invalid")
    assert invalid_job_exc.value.code == "PACKAGE_INVALID"
    with pytest.raises(obs_loop.TrainingLoopError) as bad_cfg_exc:
        obs_loop.build_training_job(
            ready_package_dir, {"base_model": "Qwen/Qwen3-8B", "seed": True}, tmp_path / "x"
        )
    assert bad_cfg_exc.value.code == "CONFIG_INVALID"

    loop_trainer = tmp_path / "loop_trainer.py"
    loop_trainer.write_text(
        "import hashlib, json, os, pathlib\n"
        "job = json.loads(pathlib.Path(os.environ['BENCH_OBS_JOB_FILE']).read_text())\n"
        "out = pathlib.Path(os.environ['BENCH_OBS_ADAPTER_DIR'])\n"
        "payload = {k: job.get(k) for k in ('job_id', 'package', 'config_hash', 'seed')}\n"
        "canonical = json.dumps(payload, sort_keys=True, separators=(',', ':'))\n"
        "out.joinpath('adapter.json').write_text(canonical + '\\n')\n"
        "out.joinpath('weights.bin').write_bytes(hashlib.sha256(canonical.encode()).digest() * 2)\n"
        "cfg = job['config']\n"
        "manifest = {\n"
        "    'schema': 'bench-observation-adapter-manifest.v1',\n"
        "    'base_model': cfg.get('base_model'),\n"
        "    'base_model_revision': cfg.get('base_model_revision'),\n"
        "    'adapter_format': cfg.get('adapter_format'),\n"
        "    'tokenizer': cfg.get('tokenizer'),\n"
        "    'tokenizer_revision': cfg.get('tokenizer_revision'),\n"
        "    'peft_config': {'peft_type': 'LORA', 'r': 16},\n"
        "}\n"
        "out.joinpath('adapter_manifest.json').write_text("
        "json.dumps(manifest, ensure_ascii=False, sort_keys=True) + '\\n', encoding='utf-8')\n",
        encoding="utf-8",
    )
    run1 = obs_loop.run_training_job(
        job_dir,
        adapter_dir=tmp_path / "loop-adapter-1",
        trainer_command=[sys.executable, str(loop_trainer)],
        out_dir=tmp_path / "loop-run-1",
        trainer_label="fixture-trainer",
    )
    run1_replay = obs_loop.run_training_job(
        job_dir,
        adapter_dir=tmp_path / "loop-adapter-1-replay",
        trainer_command=[sys.executable, str(loop_trainer)],
        out_dir=tmp_path / "loop-run-1-replay",
        trainer_label="fixture-trainer",
    )
    assert run1["run_id"] == run1_replay["run_id"]
    assert run1["adapter"]["adapter_id"] == run1_replay["adapter"]["adapter_id"]
    assert run1["adapter"]["adapter_digest"] == run1_replay["adapter"]["adapter_digest"]
    assert run1["adapter"]["files"] == run1_replay["adapter"]["files"]
    assert run1["evidence"]["package_id"] == ready_package["package_id"]
    assert run1["evidence"]["dataset_id"] == ready_package["manifest"]["source"]["dataset_id"]
    assert run1["evidence"]["config_hash"] == job["config_hash"]
    assert run1["evidence"]["seed"] == 42
    assert (tmp_path / "loop-run-1" / "training_run.json").exists()
    assert job_dir.joinpath("training_job.json").exists()

    job_alt = obs_loop.build_training_job(
        ready_package_dir,
        {**loop_config, "seed": 43},
        tmp_path / "loop-job-alt",
    )
    assert job_alt["job_id"] != job["job_id"]
    run_alt = obs_loop.run_training_job(
        tmp_path / "loop-job-alt",
        adapter_dir=tmp_path / "loop-adapter-alt",
        trainer_command=[sys.executable, str(loop_trainer)],
        out_dir=tmp_path / "loop-run-alt",
        trainer_label="fixture-trainer",
    )
    assert run_alt["adapter"]["adapter_digest"] != run1["adapter"]["adapter_digest"]
    assert run_alt["run_id"] != run1["run_id"]

    failing_trainer = tmp_path / "failing_trainer.py"
    failing_trainer.write_text("import sys\nsys.exit(5)\n", encoding="utf-8")
    with pytest.raises(obs_loop.TrainingLoopError) as trainer_exc:
        obs_loop.run_training_job(
            job_dir,
            adapter_dir=tmp_path / "loop-adapter-fail",
            trainer_command=[sys.executable, str(failing_trainer)],
            out_dir=tmp_path / "loop-run-fail",
        )
    assert trainer_exc.value.code == "TRAINER_FAILED"

    mutated_package = tmp_path / "loop-package-mutated"
    shutil.copytree(ready_package_dir, mutated_package)
    mutated_job_dir = tmp_path / "loop-job-mutated"
    obs_loop.build_training_job(mutated_package, loop_config, mutated_job_dir)
    mutated_manifest = json.loads(
        (mutated_package / "package_manifest.json").read_text(encoding="utf-8")
    )
    mutated_manifest["warnings"] = list(mutated_manifest.get("warnings") or []) + ["post-admission-note"]
    (mutated_package / "package_manifest.json").write_text(
        json.dumps(mutated_manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    with pytest.raises(obs_loop.TrainingLoopError) as changed_exc:
        obs_loop.run_training_job(
            mutated_job_dir,
            adapter_dir=tmp_path / "loop-adapter-changed",
            trainer_command=[sys.executable, str(loop_trainer)],
            out_dir=tmp_path / "loop-run-changed",
        )
    assert changed_exc.value.code in ("PACKAGE_CHANGED", "PACKAGE_INVALID")

    # v27: fixed eval set report keeps sample counts + null/missing signals.
    eval_set_path = tmp_path / "loop-eval-set.jsonl"
    eval_rows = [
        {"sample_key": "eval-1", "ability_id": "ability-a", "ability_version": "1.0.0"},
        {"sample_key": "eval-2", "ability_id": "ability-a", "ability_version": "1.0.0"},
        {"sample_key": "eval-3", "ability_id": "ability-b", "ability_version": "1.0.0"},
    ]
    eval_set_path.write_text(
        "".join(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n" for row in eval_rows),
        encoding="utf-8",
    )

    def _write_results(path, rows):
        path.write_text(
            "".join(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n" for row in rows),
            encoding="utf-8",
        )

    results_good = tmp_path / "loop-results-good.jsonl"
    _write_results(
        results_good,
        [
            {"sample_key": "eval-1", "metrics": {"accuracy": 0.9, "faithfulness": 0.8}},
            {"sample_key": "eval-2", "metrics": {"accuracy": 0.7, "faithfulness": 0.6}},
            {"sample_key": "eval-3", "metrics": {"accuracy": 0.9, "faithfulness": None}},
        ],
    )
    report1 = obs_loop.build_eval_report(
        tmp_path / "loop-run-1",
        eval_set_path,
        results_good,
        tmp_path / "loop-report-1.json",
    )
    assert report1["schema"] == obs_loop.EVAL_REPORT_SCHEMA
    assert report1["run_id"] == run1["run_id"]
    assert report1["adapter_digest"] == run1["adapter"]["adapter_digest"]
    assert report1["sample_count"] == 3 and report1["result_count"] == 3
    assert report1["missing_sample_count"] == 0
    assert report1["metrics"]["accuracy"] == {"value": 0.833333, "n": 3, "null": 0, "absent": 0}
    assert report1["metrics"]["faithfulness"] == {"value": 0.7, "n": 2, "null": 1, "absent": 0}
    assert report1["by_ability"]["ability-a@1.0.0"]["samples"] == 2
    assert report1["by_ability"]["ability-a@1.0.0"]["metrics"]["accuracy"]["value"] == 0.8
    ability_b_faith = report1["by_ability"]["ability-b@1.0.0"]["metrics"]["faithfulness"]
    assert ability_b_faith == {"value": None, "n": 0, "null": 1, "absent": 0}
    report1_again = obs_loop.build_eval_report(
        tmp_path / "loop-run-1",
        eval_set_path,
        results_good,
        tmp_path / "loop-report-1-again.json",
    )
    assert report1_again["report_id"] == report1["report_id"]
    assert report1_again["metrics"] == report1["metrics"]

    results_low = tmp_path / "loop-results-low.jsonl"
    _write_results(
        results_low,
        [
            {"sample_key": "eval-1", "metrics": {"accuracy": 0.5, "faithfulness": 0.8}},
            {"sample_key": "eval-2", "metrics": {"accuracy": 0.5, "faithfulness": 0.6}},
            {"sample_key": "eval-3", "metrics": {"accuracy": 0.5, "faithfulness": None}},
        ],
    )
    report_low = obs_loop.build_eval_report(
        tmp_path / "loop-run-1",
        eval_set_path,
        results_low,
        tmp_path / "loop-report-low.json",
    )
    gate_pass = {"metrics": {"accuracy": {"min": 0.7}}, "min_samples_per_ability": 1}
    gate_fail = {"metrics": {"accuracy": {"min": 0.95}}, "min_samples_per_ability": 1}
    gate_null = {"metrics": {"faithfulness": {"min": 0.5}}, "min_samples_per_ability": 1}
    gate_drop = {"metrics": {"accuracy": {"max_drop": 0.1}}}
    gate_pass_result = obs_loop.evaluate_adapter_gate(report1, gate_pass)
    assert gate_pass_result["passed"] is True and gate_pass_result["reasons"] == []
    gate_fail_result = obs_loop.evaluate_adapter_gate(report1, gate_fail)
    assert gate_fail_result["passed"] is False
    assert {
        (reason["code"], reason["scope"], reason["metric"])
        for reason in gate_fail_result["reasons"]
    } == {
        ("below_min", "overall", "accuracy"),
        ("below_min", "ability:ability-a@1.0.0", "accuracy"),
        ("below_min", "ability:ability-b@1.0.0", "accuracy"),
    }
    gate_null_result = obs_loop.evaluate_adapter_gate(report1, gate_null)
    assert gate_null_result["passed"] is False
    assert any(
        reason["code"] == "ability_metric_missing"
        and reason["scope"] == "ability:ability-b@1.0.0"
        for reason in gate_null_result["reasons"]
    )
    gate_drop_result = obs_loop.evaluate_adapter_gate(
        report_low, gate_drop, baseline_report=report1
    )
    assert gate_drop_result["passed"] is False
    assert any(
        reason["code"] == "drop_exceeds" and reason["scope"] == "overall"
        for reason in gate_drop_result["reasons"]
    )
    with pytest.raises(obs_loop.TrainingLoopError) as eval_mismatch_exc:
        obs_loop.evaluate_adapter_gate(
            report1,
            gate_drop,
            baseline_report={**report1, "eval_set": {"digest": "different"}},
        )
    assert eval_mismatch_exc.value.code == "BASELINE_EVAL_SET_MISMATCH"

    # v28: gate promotion / blocked preservation / rollback registry.
    registry_dir = tmp_path / "loop-registry"
    gate_pass_path = tmp_path / "loop-gate-pass.json"
    gate_fail_path = tmp_path / "loop-gate-fail.json"
    gate_drop_path = tmp_path / "loop-gate-drop.json"
    gate_pass_path.write_text(json.dumps(gate_pass), encoding="utf-8")
    gate_fail_path.write_text(json.dumps(gate_fail), encoding="utf-8")
    gate_drop_path.write_text(json.dumps(gate_drop), encoding="utf-8")
    blocked_apply = obs_loop.apply_adapter_gate(
        registry_dir,
        tmp_path / "loop-run-1",
        tmp_path / "loop-report-1.json",
        gate_fail_path,
    )
    assert blocked_apply["passed"] is False and blocked_apply["applied"] is False
    assert blocked_apply["active"] is None
    assert blocked_apply["audit_event"]["event"] == "promotion_blocked"
    assert blocked_apply["audit_event"]["rollback_basis"] is None
    assert not (registry_dir / "active.json").exists()
    assert not (registry_dir / "adapters").exists()
    promoted1 = obs_loop.apply_adapter_gate(
        registry_dir,
        tmp_path / "loop-run-1",
        tmp_path / "loop-report-1.json",
        gate_pass_path,
    )
    assert promoted1["passed"] is True and promoted1["applied"] is True
    assert promoted1["active"]["adapter_id"] == run1["adapter"]["adapter_id"]
    assert promoted1["active"]["previous_adapter_id"] is None
    assert promoted1["audit_event"]["event"] == "adapter_registered"
    adapter1_record = json.loads(
        (registry_dir / "adapters" / f"{run1['adapter']['adapter_id']}.json").read_text(
            encoding="utf-8"
        )
    )
    assert adapter1_record["package"]["package_id"] == ready_package["package_id"]
    assert adapter1_record["package"]["dataset_id"] == job["evidence"]["dataset_id"]
    assert adapter1_record["package"]["package_manifest_sha256"] == job["evidence"]["package_manifest_sha256"]
    assert adapter1_record["config_hash"] == job["config_hash"]
    assert adapter1_record["seed"] == 42
    assert adapter1_record["eval_report_id"] == report1["report_id"]
    audit_lines_before = (registry_dir / "audit.jsonl").read_text(encoding="utf-8").splitlines()
    promoted1_again = obs_loop.apply_adapter_gate(
        registry_dir,
        tmp_path / "loop-run-1",
        tmp_path / "loop-report-1.json",
        gate_pass_path,
    )
    assert promoted1_again["unchanged"] is True
    assert len((registry_dir / "audit.jsonl").read_text(encoding="utf-8").splitlines()) == len(
        audit_lines_before
    )

    # Generate matching reports for the alternate run before the blocked/good promotion checks.
    report_low_alt = obs_loop.build_eval_report(
        tmp_path / "loop-run-alt",
        eval_set_path,
        results_low,
        tmp_path / "loop-report-low-alt.json",
    )
    report_good_alt = obs_loop.build_eval_report(
        tmp_path / "loop-run-alt",
        eval_set_path,
        results_good,
        tmp_path / "loop-report-good-alt.json",
    )
    blocked_candidate = obs_loop.apply_adapter_gate(
        registry_dir,
        tmp_path / "loop-run-alt",
        tmp_path / "loop-report-low-alt.json",
        gate_drop_path,
    )
    assert blocked_candidate["passed"] is False and blocked_candidate["applied"] is False
    assert blocked_candidate["active"]["adapter_id"] == run1["adapter"]["adapter_id"]
    assert blocked_candidate["audit_event"]["event"] == "promotion_blocked"
    assert blocked_candidate["audit_event"]["rollback_basis"]["adapter_id"] == run1["adapter"]["adapter_id"]
    assert any(
        reason["code"] == "drop_exceeds" for reason in blocked_candidate["gate"]["reasons"]
    )
    assert report_low_alt["adapter_digest"] == run_alt["adapter"]["adapter_digest"]
    promoted2 = obs_loop.apply_adapter_gate(
        registry_dir,
        tmp_path / "loop-run-alt",
        tmp_path / "loop-report-good-alt.json",
        gate_pass_path,
    )
    assert promoted2["passed"] is True and promoted2["applied"] is True
    assert promoted2["active"]["adapter_id"] == run_alt["adapter"]["adapter_id"]
    assert promoted2["active"]["previous_adapter_id"] == run1["adapter"]["adapter_id"]
    assert promoted2["audit_event"]["event"] == "adapter_promoted"
    assert promoted2["audit_event"]["rollback_basis"]["adapter_id"] == run1["adapter"]["adapter_id"]
    assert report_good_alt["report_id"] != report1["report_id"]
    rolled_back = obs_loop.rollback_adapter(registry_dir, reason="regression-check")
    assert rolled_back["active"]["adapter_id"] == run1["adapter"]["adapter_id"]
    assert rolled_back["audit_event"]["event"] == "adapter_rolled_back"
    status = obs_loop.registry_status(registry_dir)
    assert status["valid"] is True
    assert status["active"]["adapter_id"] == run1["adapter"]["adapter_id"]
    assert len(status["adapters"]) == 2

    # CLI path: prepare -> run -> eval report -> gate apply -> status.
    cli_config_path = tmp_path / "loop-config.json"
    cli_config_path.write_text(json.dumps(loop_config), encoding="utf-8")
    cli_job_dir = tmp_path / "cli-loop-job"
    cli_prepare = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "prepare-training-job",
            "--package",
            str(ready_package_dir),
            "--config",
            str(cli_config_path),
            "--out",
            str(cli_job_dir),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_prepare.returncode == 0, cli_prepare.stderr
    assert json.loads(cli_prepare.stdout)["job_id"] == job["job_id"]
    cli_prepare_blocked = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "prepare-training-job",
            "--package",
            str(package_dir),
            "--config",
            str(cli_config_path),
            "--out",
            str(tmp_path / "cli-loop-job-blocked"),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_prepare_blocked.returncode == 1
    cli_run_dir = tmp_path / "cli-loop-run"
    cli_run = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "run-training-job",
            "--job",
            str(cli_job_dir),
            "--adapter-dir",
            str(tmp_path / "cli-loop-adapter"),
            "--trainer-command",
            f"{sys.executable} {loop_trainer}",
            "--trainer-label",
            "fixture-trainer",
            "--out",
            str(cli_run_dir),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_run.returncode == 0, cli_run.stderr
    cli_run_payload = json.loads(cli_run.stdout)
    assert cli_run_payload["adapter"]["adapter_digest"] == run1["adapter"]["adapter_digest"]
    cli_report_path = tmp_path / "cli-loop-report.json"
    cli_report = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "build-eval-report",
            "--run",
            str(cli_run_dir),
            "--eval-set",
            str(eval_set_path),
            "--results",
            str(results_good),
            "--out",
            str(cli_report_path),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_report.returncode == 0, cli_report.stderr
    assert json.loads(cli_report.stdout)["report_id"] == json.loads(
        cli_report_path.read_text(encoding="utf-8")
    )["report_id"]
    cli_registry = tmp_path / "cli-loop-registry"
    cli_gate = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "apply-eval-gate",
            "--registry",
            str(cli_registry),
            "--run",
            str(cli_run_dir),
            "--report",
            str(cli_report_path),
            "--gate",
            str(gate_pass_path),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_gate.returncode == 0, cli_gate.stderr
    assert json.loads(cli_gate.stdout)["applied"] is True
    cli_status = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "adapter-status",
            "--registry",
            str(cli_registry),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_status.returncode == 0, cli_status.stderr
    assert json.loads(cli_status.stdout)["valid"] is True

    # v29: adapter provenance — config/manifest/run/registry/validate chain.
    provenance_config = {
        "base_model": "Qwen/Qwen3-8B",
        "base_model_revision": "rev-2026-12-29",
        "adapter_format": "peft-lora",
        "tokenizer": "Qwen/Qwen3-8B-tokenizer",
        "tokenizer_revision": "tok-v1",
        "seed": 7,
        "hyperparameters": {"epochs": 1},
    }
    minimal_config = {
        "base_model": "Qwen/Qwen3-8B",
        "base_model_revision": "rev-2026-12-29",
        "adapter_format": "peft-lora",
        "seed": 7,
    }
    for label, bad_config in (
        ("missing_revision", {k: v for k, v in provenance_config.items() if k != "base_model_revision"}),
        ("missing_format", {k: v for k, v in provenance_config.items() if k != "adapter_format"}),
        ("empty_revision", {**provenance_config, "base_model_revision": ""}),
        ("empty_format", {**provenance_config, "adapter_format": "  "}),
        ("non_string_revision", {**provenance_config, "base_model_revision": 20261229}),
        ("non_string_format", {**provenance_config, "adapter_format": ["peft-lora"]}),
        ("empty_tokenizer", {**provenance_config, "tokenizer": ""}),
        ("non_string_tokenizer_revision", {**provenance_config, "tokenizer_revision": 1}),
    ):
        bad_out_dir = tmp_path / f"prov-bad-config-{label}"
        with pytest.raises(obs_loop.TrainingLoopError) as cfg_exc:
            obs_loop.build_training_job(ready_package_dir, bad_config, bad_out_dir)
        assert cfg_exc.value.code == "CONFIG_INVALID"
        assert not bad_out_dir.exists()

    bad_cfg_path = tmp_path / "prov-bad-config.json"
    bad_cfg_path.write_text(
        json.dumps({k: v for k, v in provenance_config.items() if k != "base_model_revision"}),
        encoding="utf-8",
    )
    bad_cfg_out = tmp_path / "prov-bad-config-out"
    cli_bad_cfg = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "prepare-training-job",
            "--package",
            str(ready_package_dir),
            "--config",
            str(bad_cfg_path),
            "--out",
            str(bad_cfg_out),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_bad_cfg.returncode == 2
    assert "CONFIG_INVALID" in cli_bad_cfg.stderr
    assert not bad_cfg_out.exists()

    prov_job_dir = tmp_path / "prov-job"
    prov_job = obs_loop.build_training_job(ready_package_dir, provenance_config, prov_job_dir)
    assert prov_job["config"]["base_model"] == "Qwen/Qwen3-8B"
    assert prov_job["config"]["base_model_revision"] == "rev-2026-12-29"
    assert prov_job["config"]["adapter_format"] == "peft-lora"
    assert prov_job["config"]["tokenizer"] == "Qwen/Qwen3-8B-tokenizer"
    assert prov_job["config"]["tokenizer_revision"] == "tok-v1"
    prov_job_minimal_dir = tmp_path / "prov-job-minimal"
    prov_job_minimal = obs_loop.build_training_job(
        ready_package_dir, minimal_config, prov_job_minimal_dir
    )
    assert prov_job_minimal["config"]["base_model_revision"] == "rev-2026-12-29"
    assert "tokenizer" not in prov_job_minimal["config"]
    prov_job_null = obs_loop.build_training_job(
        ready_package_dir,
        {**minimal_config, "tokenizer": None, "tokenizer_revision": None},
        tmp_path / "prov-job-null",
    )
    assert prov_job_null["config"]["tokenizer"] is None
    prov_job_other_rev = obs_loop.build_training_job(
        ready_package_dir,
        {**minimal_config, "base_model_revision": "rev-other"},
        tmp_path / "prov-job-other-rev",
    )
    assert prov_job_other_rev["config_hash"] != prov_job_minimal["config_hash"]
    assert prov_job_other_rev["job_id"] != prov_job_minimal["job_id"]

    def _prov_trainer(name: str, mutate_src: str = "") -> list[str]:
        path = tmp_path / f"prov-trainer-{name}.py"
        path.write_text(
            "import json, os, pathlib\n"
            "job = json.loads(pathlib.Path(os.environ['BENCH_OBS_JOB_FILE']).read_text())\n"
            "out = pathlib.Path(os.environ['BENCH_OBS_ADAPTER_DIR'])\n"
            "cfg = job['config']\n"
            "out.joinpath('weights.bin').write_bytes(b'weights:' + str(job['seed']).encode())\n"
            "manifest = {\n"
            "    'schema': 'bench-observation-adapter-manifest.v1',\n"
            "    'base_model': cfg.get('base_model'),\n"
            "    'base_model_revision': cfg.get('base_model_revision'),\n"
            "    'adapter_format': cfg.get('adapter_format'),\n"
            "    'tokenizer': cfg.get('tokenizer'),\n"
            "    'tokenizer_revision': cfg.get('tokenizer_revision'),\n"
            "    'peft_config': {'peft_type': 'LORA', 'r': 8, 'lora_alpha': 16},\n"
            "}\n"
            + mutate_src
            + "out.joinpath('adapter_manifest.json').write_text("
            "json.dumps(manifest, ensure_ascii=False, sort_keys=True) + '\\n', encoding='utf-8')\n",
            encoding="utf-8",
        )
        return [sys.executable, str(path)]

    prov_adapter_dir = tmp_path / "prov-adapter"
    prov_run_dir = tmp_path / "prov-run"
    prov_run = obs_loop.run_training_job(
        prov_job_dir,
        adapter_dir=prov_adapter_dir,
        trainer_command=_prov_trainer("compliant"),
        out_dir=prov_run_dir,
        trainer_label="fixture-provenance-trainer",
    )
    manifest_bytes = (prov_adapter_dir / "adapter_manifest.json").read_bytes()
    manifest_digest = hashlib.sha256(manifest_bytes).hexdigest()
    assert prov_run["adapter_manifest_digest"] == manifest_digest
    assert prov_run["evidence"]["adapter_manifest_digest"] == manifest_digest
    assert prov_run["adapter"]["files"]["adapter_manifest.json"]["sha256"] == manifest_digest
    assert prov_run["adapter"]["files"]["adapter_manifest.json"]["bytes"] == len(manifest_bytes)
    assert prov_run["adapter_provenance"] == {
        "base_model": "Qwen/Qwen3-8B",
        "base_model_revision": "rev-2026-12-29",
        "tokenizer": "Qwen/Qwen3-8B-tokenizer",
        "tokenizer_revision": "tok-v1",
        "adapter_format": "peft-lora",
        "peft_config": {"peft_type": "LORA", "r": 8, "lora_alpha": 16},
    }
    recomputed_adapter_digest = hashlib.sha256(
        json.dumps(
            {name: entry["sha256"] for name, entry in prov_run["adapter"]["files"].items()},
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()
    assert recomputed_adapter_digest == prov_run["adapter"]["adapter_digest"]
    assert prov_run["adapter"]["adapter_id"] == "obs-adapter-" + recomputed_adapter_digest[:16]
    assert (prov_run_dir / "training_run.json").exists()

    prov_run_replay = obs_loop.run_training_job(
        prov_job_dir,
        adapter_dir=tmp_path / "prov-adapter-replay",
        trainer_command=_prov_trainer("compliant"),
        out_dir=tmp_path / "prov-run-replay",
        trainer_label="fixture-provenance-trainer",
    )
    for key in ("adapter_manifest_digest", "adapter_provenance", "run_id"):
        assert prov_run_replay[key] == prov_run[key]
    assert prov_run_replay["adapter"]["adapter_id"] == prov_run["adapter"]["adapter_id"]
    assert prov_run_replay["adapter"]["adapter_digest"] == prov_run["adapter"]["adapter_digest"]

    peft_variant_run = obs_loop.run_training_job(
        prov_job_dir,
        adapter_dir=tmp_path / "prov-adapter-peft-variant",
        trainer_command=_prov_trainer(
            "peft-variant",
            "manifest['peft_config'] = {'peft_type': 'LORA', 'r': 16}\n",
        ),
        out_dir=tmp_path / "prov-run-peft-variant",
    )
    assert peft_variant_run["adapter"]["adapter_digest"] != prov_run["adapter"]["adapter_digest"]
    assert peft_variant_run["adapter"]["adapter_id"] != prov_run["adapter"]["adapter_id"]
    assert peft_variant_run["run_id"] != prov_run["run_id"]
    assert peft_variant_run["adapter_manifest_digest"] != prov_run["adapter_manifest_digest"]
    assert peft_variant_run["adapter_provenance"]["peft_config"] == {"peft_type": "LORA", "r": 16}

    minimal_run = obs_loop.run_training_job(
        prov_job_minimal_dir,
        adapter_dir=tmp_path / "prov-adapter-minimal",
        trainer_command=_prov_trainer("compliant"),
        out_dir=tmp_path / "prov-run-minimal",
    )
    assert minimal_run["adapter_provenance"] == {
        "base_model": "Qwen/Qwen3-8B",
        "base_model_revision": "rev-2026-12-29",
        "tokenizer": None,
        "tokenizer_revision": None,
        "adapter_format": "peft-lora",
        "peft_config": {"peft_type": "LORA", "r": 8, "lora_alpha": 16},
    }

    missing_manifest_trainer = tmp_path / "prov-trainer-missing.py"
    missing_manifest_trainer.write_text(
        "import json, os, pathlib\n"
        "out = pathlib.Path(os.environ['BENCH_OBS_ADAPTER_DIR'])\n"
        "out.joinpath('weights.bin').write_bytes(b'weights-only')\n",
        encoding="utf-8",
    )
    invalid_json_trainer = tmp_path / "prov-trainer-invalid-json.py"
    invalid_json_trainer.write_text(
        "import os, pathlib\n"
        "out = pathlib.Path(os.environ['BENCH_OBS_ADAPTER_DIR'])\n"
        "out.joinpath('weights.bin').write_bytes(b'weights-only')\n"
        "out.joinpath('adapter_manifest.json').write_text('{not-json', encoding='utf-8')\n",
        encoding="utf-8",
    )
    manifest_dir_trainer = tmp_path / "prov-trainer-manifest-dir.py"
    manifest_dir_trainer.write_text(
        "import os, pathlib\n"
        "out = pathlib.Path(os.environ['BENCH_OBS_ADAPTER_DIR'])\n"
        "out.joinpath('weights.bin').write_bytes(b'weights-only')\n"
        "out.joinpath('adapter_manifest.json').mkdir()\n",
        encoding="utf-8",
    )
    manifest_negative_cases = [
        ("missing_manifest", [sys.executable, str(missing_manifest_trainer)]),
        ("invalid_json", [sys.executable, str(invalid_json_trainer)]),
        ("manifest_is_directory", [sys.executable, str(manifest_dir_trainer)]),
        ("schema_mismatch", _prov_trainer("schema", "manifest['schema'] = 'other.v1'\n")),
        ("missing_base_model", _prov_trainer("no-base", "manifest.pop('base_model')\n")),
        ("missing_revision", _prov_trainer("no-rev", "manifest.pop('base_model_revision')\n")),
        ("missing_format", _prov_trainer("no-format", "manifest.pop('adapter_format')\n")),
        ("base_model_mismatch", _prov_trainer("base-mismatch", "manifest['base_model'] = 'Other/Model'\n")),
        ("revision_mismatch", _prov_trainer("rev-mismatch", "manifest['base_model_revision'] = 'rev-other'\n")),
        ("format_mismatch", _prov_trainer("format-mismatch", "manifest['adapter_format'] = 'peft-dora'\n")),
        ("tokenizer_mismatch", _prov_trainer("tok-mismatch", "manifest['tokenizer'] = 'other-tokenizer'\n")),
        (
            "tokenizer_revision_mismatch",
            _prov_trainer("tokrev-mismatch", "manifest['tokenizer_revision'] = 'tok-v2'\n"),
        ),
        ("bad_peft_config", _prov_trainer("bad-peft", "manifest['peft_config'] = 'qlora'\n")),
        ("empty_optional_tokenizer", _prov_trainer("empty-tok", "manifest['tokenizer'] = ''\n")),
    ]
    for label, trainer_cmd in manifest_negative_cases:
        neg_out = tmp_path / f"prov-run-neg-{label}"
        with pytest.raises(obs_loop.TrainingLoopError) as manifest_exc:
            obs_loop.run_training_job(
                prov_job_dir,
                adapter_dir=tmp_path / f"prov-adapter-neg-{label}",
                trainer_command=trainer_cmd,
                out_dir=neg_out,
            )
        assert manifest_exc.value.code == "ADAPTER_MANIFEST_INVALID", label
        assert not (neg_out / "training_run.json").exists(), label

    cli_manifest_neg_out = tmp_path / "prov-run-cli-neg"
    cli_manifest_neg = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "run-training-job",
            "--job",
            str(prov_job_dir),
            "--adapter-dir",
            str(tmp_path / "prov-adapter-cli-neg"),
            "--trainer-command",
            f"{sys.executable} {missing_manifest_trainer}",
            "--out",
            str(cli_manifest_neg_out),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_manifest_neg.returncode == 1
    assert "ADAPTER_MANIFEST_INVALID" in cli_manifest_neg.stderr
    assert not (cli_manifest_neg_out / "training_run.json").exists()

    prebuilt_dir = tmp_path / "prov-prebuilt-adapter"
    prebuilt_dir.mkdir()
    (prebuilt_dir / "weights.bin").write_bytes(b"prebuilt-weights")
    (prebuilt_dir / "adapter_manifest.json").write_text(
        json.dumps(
            {
                "schema": "bench-observation-adapter-manifest.v1",
                "base_model": "Qwen/Qwen3-8B",
                "base_model_revision": "rev-2026-12-29",
                "adapter_format": "peft-lora",
                "tokenizer": "Qwen/Qwen3-8B-tokenizer",
                "tokenizer_revision": "tok-v1",
                "peft_config": None,
            },
            ensure_ascii=False,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    prebuilt_run = obs_loop.run_training_job(
        prov_job_dir, adapter_dir=prebuilt_dir, out_dir=tmp_path / "prov-run-prebuilt"
    )
    assert prebuilt_run["trainer"]["mode"] == "prebuilt"
    assert prebuilt_run["adapter_provenance"]["peft_config"] is None
    assert prebuilt_run["adapter_manifest_digest"] == hashlib.sha256(
        (prebuilt_dir / "adapter_manifest.json").read_bytes()
    ).hexdigest()
    prebuilt_no_manifest = tmp_path / "prov-prebuilt-no-manifest"
    prebuilt_no_manifest.mkdir()
    (prebuilt_no_manifest / "weights.bin").write_bytes(b"prebuilt-weights")
    with pytest.raises(obs_loop.TrainingLoopError) as prebuilt_exc:
        obs_loop.run_training_job(
            prov_job_dir,
            adapter_dir=prebuilt_no_manifest,
            out_dir=tmp_path / "prov-run-prebuilt-no-manifest",
        )
    assert prebuilt_exc.value.code == "ADAPTER_MANIFEST_INVALID"
    assert not (tmp_path / "prov-run-prebuilt-no-manifest" / "training_run.json").exists()
    with pytest.raises(obs_loop.TrainingLoopError) as missing_dir_exc:
        obs_loop.run_training_job(
            prov_job_dir,
            adapter_dir=tmp_path / "prov-adapter-does-not-exist",
            out_dir=tmp_path / "prov-run-missing-dir",
        )
    assert missing_dir_exc.value.code == "ADAPTER_MISSING"

    # Registry provenance: apply-eval-gate exposes provenance; validate-adapter-registry checks named tampering.
    obs_loop.build_eval_report(
        prov_run_dir, eval_set_path, results_good, tmp_path / "prov-report-good.json"
    )
    prov_registry = tmp_path / "prov-registry"
    prov_gate_fail_path = tmp_path / "prov-gate-fail.json"
    prov_gate_fail_path.write_text(json.dumps(gate_fail), encoding="utf-8")
    prov_gate_pass_path = tmp_path / "prov-gate-pass.json"
    prov_gate_pass_path.write_text(json.dumps(gate_pass), encoding="utf-8")
    prov_gate_drop_path = tmp_path / "prov-gate-drop.json"
    prov_gate_drop_path.write_text(json.dumps(gate_drop), encoding="utf-8")

    prov_fresh_blocked = obs_loop.apply_adapter_gate(
        prov_registry, prov_run_dir, tmp_path / "prov-report-good.json", prov_gate_fail_path
    )
    assert prov_fresh_blocked["passed"] is False and prov_fresh_blocked["applied"] is False
    assert prov_fresh_blocked["active"] is None
    assert prov_fresh_blocked["audit_event"]["event"] == "promotion_blocked"
    assert prov_fresh_blocked["audit_event"]["seq"] == 1
    assert not (prov_registry / "adapters").exists()
    assert not (prov_registry / "active.json").exists()

    prov_promoted = obs_loop.apply_adapter_gate(
        prov_registry, prov_run_dir, tmp_path / "prov-report-good.json", prov_gate_pass_path
    )
    prov_adapter_id = prov_run["adapter"]["adapter_id"]
    prov_record_file = prov_registry / "adapters" / f"{prov_adapter_id}.json"
    prov_record = json.loads(prov_record_file.read_text(encoding="utf-8"))
    four_a = {
        "base_model": prov_run["adapter_provenance"]["base_model"],
        "base_model_revision": prov_run["adapter_provenance"]["base_model_revision"],
        "adapter_format": prov_run["adapter_provenance"]["adapter_format"],
        "adapter_manifest_digest": prov_run["adapter_manifest_digest"],
    }
    for key, value in four_a.items():
        assert prov_record[key] == value
        assert prov_promoted["active"][key] == value
        assert json.loads((prov_registry / "active.json").read_text(encoding="utf-8"))[key] == value
    assert prov_record["tokenizer"] == prov_run["adapter_provenance"]["tokenizer"]
    assert prov_record["tokenizer_revision"] == prov_run["adapter_provenance"]["tokenizer_revision"]
    assert prov_record["peft_config"] == prov_run["adapter_provenance"]["peft_config"]
    assert prov_promoted["audit_event"]["event"] == "adapter_registered"
    assert prov_promoted["audit_event"]["seq"] == 2

    prov_job_b_dir = tmp_path / "prov-job-b"
    obs_loop.build_training_job(ready_package_dir, {**provenance_config, "seed": 8}, prov_job_b_dir)
    prov_run_b_dir = tmp_path / "prov-run-b"
    prov_run_b = obs_loop.run_training_job(
        prov_job_b_dir,
        adapter_dir=tmp_path / "prov-adapter-b",
        trainer_command=_prov_trainer("compliant"),
        out_dir=prov_run_b_dir,
    )
    four_b = {
        "base_model": prov_run_b["adapter_provenance"]["base_model"],
        "base_model_revision": prov_run_b["adapter_provenance"]["base_model_revision"],
        "adapter_format": prov_run_b["adapter_provenance"]["adapter_format"],
        "adapter_manifest_digest": prov_run_b["adapter_manifest_digest"],
    }
    prov_report_b_low = obs_loop.build_eval_report(
        prov_run_b_dir, eval_set_path, results_low, tmp_path / "prov-report-b-low.json"
    )
    obs_loop.build_eval_report(
        prov_run_b_dir, eval_set_path, results_good, tmp_path / "prov-report-b-good.json"
    )
    prov_blocked = obs_loop.apply_adapter_gate(
        prov_registry, prov_run_b_dir, tmp_path / "prov-report-b-low.json", prov_gate_drop_path
    )
    assert prov_blocked["passed"] is False and prov_blocked["applied"] is False
    assert prov_blocked["active"]["adapter_id"] == prov_adapter_id
    assert prov_blocked["audit_event"]["event"] == "promotion_blocked"
    assert prov_blocked["audit_event"]["seq"] == 3
    for key, value in four_a.items():
        assert prov_blocked["audit_event"]["rollback_basis"][key] == value
        assert prov_blocked["audit_event"]["preserved_active"][key] == value
        assert json.loads((prov_registry / "active.json").read_text(encoding="utf-8"))[key] == value

    prov_promoted_b = obs_loop.apply_adapter_gate(
        prov_registry, prov_run_b_dir, tmp_path / "prov-report-b-good.json", prov_gate_drop_path
    )
    prov_adapter_b_id = prov_run_b["adapter"]["adapter_id"]
    assert prov_promoted_b["applied"] is True
    assert prov_promoted_b["active"]["adapter_id"] == prov_adapter_b_id
    assert prov_promoted_b["active"]["previous_adapter_id"] == prov_adapter_id
    assert prov_promoted_b["audit_event"]["event"] == "adapter_promoted"
    assert prov_promoted_b["audit_event"]["seq"] == 4
    for key, value in four_b.items():
        assert prov_promoted_b["active"][key] == value
        assert json.loads((prov_registry / "active.json").read_text(encoding="utf-8"))[key] == value
    for key, value in four_a.items():
        assert prov_promoted_b["audit_event"]["rollback_basis"][key] == value

    prov_rollback = obs_loop.rollback_adapter(prov_registry, reason="provenance-rollback")
    assert prov_rollback["active"]["adapter_id"] == prov_adapter_id
    for key, value in four_a.items():
        assert prov_rollback["active"][key] == value
        assert json.loads((prov_registry / "active.json").read_text(encoding="utf-8"))[key] == value

    prov_status = obs_loop.registry_status(prov_registry)
    assert prov_status["valid"] is True
    assert prov_status["active"]["adapter_id"] == prov_adapter_id
    for key, value in four_a.items():
        assert prov_status["active"][key] == value
    assert len(prov_status["adapters"]) == 2
    status_adapters = {item["adapter_id"]: item for item in prov_status["adapters"]}
    for key, value in four_a.items():
        assert status_adapters[prov_adapter_id][key] == value
    for key, value in four_b.items():
        assert status_adapters[prov_adapter_b_id][key] == value
    audit = prov_status["audit"]
    assert [event["event"] for event in audit] == [
        "promotion_blocked",
        "adapter_registered",
        "promotion_blocked",
        "adapter_promoted",
        "adapter_rolled_back",
    ]
    assert [event["seq"] for event in audit] == [1, 2, 3, 4, 5]

    prov_validation = obs_loop.validate_adapter_registry(prov_registry)
    assert prov_validation["valid"] is True
    assert prov_validation["failed_checks"] == []
    check_by_name = {check["name"]: check["ok"] for check in prov_validation["checks"]}
    for adapter_id in (prov_adapter_id, prov_adapter_b_id):
        assert check_by_name[f"adapter_provenance_present:{adapter_id}"] is True
        assert check_by_name[f"adapter_manifest_digest_matches:{adapter_id}"] is True
        assert check_by_name[f"adapter_files_digest_matches:{adapter_id}"] is True
    assert check_by_name["active_provenance_matches"] is True

    cli_validate_registry = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "validate-adapter-registry",
            "--registry",
            str(prov_registry),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_validate_registry.returncode == 0, cli_validate_registry.stderr
    cli_validate_payload = json.loads(cli_validate_registry.stdout)
    for key in (
        "valid",
        "failed_checks",
        "checks",
        "active",
        "adapter_count",
        "audit_count",
        "warnings",
    ):
        assert key in cli_validate_payload
    assert cli_validate_payload["valid"] is True
    assert cli_validate_payload["adapter_count"] == 2
    assert cli_validate_payload["audit_count"] == 5

    def _tampered_registry(name: str) -> Path:
        dst = tmp_path / f"prov-registry-tampered-{name}"
        shutil.copytree(prov_registry, dst)
        return dst

    def _assert_invalid_registry(reg_dir: Path, expected_check: str) -> dict:
        result = obs_loop.validate_adapter_registry(reg_dir)
        assert result["valid"] is False
        assert expected_check in result["failed_checks"]
        cli = subprocess.run(
            [
                sys.executable,
                "scripts/bench_obs.py",
                "validate-adapter-registry",
                "--registry",
                str(reg_dir),
            ],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=False,
        )
        assert cli.returncode == 1, cli.stderr
        cli_payload = json.loads(cli.stdout)
        assert cli_payload["valid"] is False
        assert cli_payload["failed_checks"] == result["failed_checks"]
        status_cli = subprocess.run(
            [
                sys.executable,
                "scripts/bench_obs.py",
                "adapter-status",
                "--registry",
                str(reg_dir),
            ],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=False,
        )
        assert status_cli.returncode == 1, status_cli.stderr
        status_payload = json.loads(status_cli.stdout)
        assert status_payload["valid"] is False
        assert status_payload["failed_checks"] == result["failed_checks"]
        return result

    def _write_record(reg_dir: Path, adapter_id: str, record: dict) -> None:
        (reg_dir / "adapters" / f"{adapter_id}.json").write_text(
            json.dumps(record, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )

    for field in ("base_model", "base_model_revision", "adapter_format", "adapter_manifest_digest"):
        reg = _tampered_registry(f"missing-{field}")
        record_path = reg / "adapters" / f"{prov_adapter_id}.json"
        record = json.loads(record_path.read_text(encoding="utf-8"))
        record.pop(field)
        _write_record(reg, prov_adapter_id, record)
        _assert_invalid_registry(reg, f"adapter_provenance_present:{prov_adapter_id}")

    reg = _tampered_registry("tampered-manifest-digest")
    record_path = reg / "adapters" / f"{prov_adapter_id}.json"
    record = json.loads(record_path.read_text(encoding="utf-8"))
    record["adapter_manifest_digest"] = "f" * 64
    assert record["adapter_manifest_digest"] != prov_run["adapter_manifest_digest"]
    _write_record(reg, prov_adapter_id, record)
    _assert_invalid_registry(reg, f"adapter_manifest_digest_matches:{prov_adapter_id}")

    reg = _tampered_registry("tampered-manifest-file-digest")
    record_path = reg / "adapters" / f"{prov_adapter_id}.json"
    record = json.loads(record_path.read_text(encoding="utf-8"))
    record["adapter_files"]["adapter_manifest.json"]["sha256"] = "0" * 64
    _write_record(reg, prov_adapter_id, record)
    tampered_manifest_result = _assert_invalid_registry(
        reg, f"adapter_manifest_digest_matches:{prov_adapter_id}"
    )
    assert f"adapter_files_digest_matches:{prov_adapter_id}" in tampered_manifest_result["failed_checks"]

    reg = _tampered_registry("tampered-other-file-digest")
    record_path = reg / "adapters" / f"{prov_adapter_id}.json"
    record = json.loads(record_path.read_text(encoding="utf-8"))
    record["adapter_files"]["weights.bin"]["sha256"] = "1" * 64
    _write_record(reg, prov_adapter_id, record)
    tampered_other_result = _assert_invalid_registry(
        reg, f"adapter_files_digest_matches:{prov_adapter_id}"
    )
    assert f"adapter_manifest_digest_matches:{prov_adapter_id}" not in tampered_other_result["failed_checks"]

    for field in ("base_model", "base_model_revision", "adapter_format", "adapter_manifest_digest"):
        reg = _tampered_registry(f"active-{field}")
        active_path = reg / "active.json"
        active_doc = json.loads(active_path.read_text(encoding="utf-8"))
        active_doc[field] = "a" * 64 if field == "adapter_manifest_digest" else "tampered-model"
        active_path.write_text(
            json.dumps(active_doc, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        _assert_invalid_registry(reg, "active_provenance_matches")

    gate_neg_registry = tmp_path / "prov-registry-gate-neg"
    shutil.copytree(prov_registry, gate_neg_registry)
    adapters_before = sorted(p.name for p in (gate_neg_registry / "adapters").glob("*.json"))
    active_before = (gate_neg_registry / "active.json").read_bytes()
    audit_before = (gate_neg_registry / "audit.jsonl").read_text(encoding="utf-8")

    def _run_copy(name: str, mutate) -> Path:
        run_copy_dir = tmp_path / f"prov-run-copy-{name}"
        run_copy_dir.mkdir()
        run_doc = json.loads((prov_run_dir / "training_run.json").read_text(encoding="utf-8"))
        mutate(run_doc)
        (run_copy_dir / "training_run.json").write_text(
            json.dumps(run_doc, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        return run_copy_dir

    gate_neg_cases = [
        ("missing-digest", lambda doc: doc.pop("adapter_manifest_digest")),
        ("missing-provenance", lambda doc: doc.pop("adapter_provenance")),
        (
            "incomplete-provenance",
            lambda doc: doc["adapter_provenance"].pop("adapter_format"),
        ),
        ("digest-mismatch", lambda doc: doc.__setitem__("adapter_manifest_digest", "e" * 64)),
    ]
    for label, mutate in gate_neg_cases:
        run_copy_dir = _run_copy(label, mutate)
        with pytest.raises(obs_loop.TrainingLoopError) as gate_exc:
            obs_loop.apply_adapter_gate(
                gate_neg_registry,
                run_copy_dir,
                tmp_path / "prov-report-good.json",
                prov_gate_pass_path,
            )
        assert gate_exc.value.code == "ADAPTER_MANIFEST_INVALID", label
        assert sorted(p.name for p in (gate_neg_registry / "adapters").glob("*.json")) == adapters_before
        assert (gate_neg_registry / "active.json").read_bytes() == active_before
        assert (gate_neg_registry / "audit.jsonl").read_text(encoding="utf-8") == audit_before

    gate_neg_run_dir = _run_copy(
        "cli-digest-mismatch", lambda doc: doc.__setitem__("adapter_manifest_digest", "e" * 64)
    )
    cli_gate_neg = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "apply-eval-gate",
            "--registry",
            str(gate_neg_registry),
            "--run",
            str(gate_neg_run_dir),
            "--report",
            str(tmp_path / "prov-report-good.json"),
            "--gate",
            str(prov_gate_pass_path),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_gate_neg.returncode == 1
    assert "ADAPTER_MANIFEST_INVALID" in cli_gate_neg.stderr
    assert sorted(p.name for p in (gate_neg_registry / "adapters").glob("*.json")) == adapters_before
    assert (gate_neg_registry / "active.json").read_bytes() == active_before

    # Training readiness gate: blockers vs informational checks, policy overrides, legacy/no-message exports and CLI exit codes.
    readiness_blocked = obs_export.assess_training_readiness(base_dir)
    assert readiness_blocked["schema"] == obs_export.TRAINING_READINESS_SCHEMA
    assert readiness_blocked["status"] == "blocked"
    assert readiness_blocked["ready"] is False
    assert readiness_blocked["blocked"] is True
    assert "split_minimum_rows" in readiness_blocked["failed_blockers"]
    assert "cross_split_leakage" in readiness_blocked["failed_blockers"]
    assert "cross_split_normalized_leakage" in readiness_blocked["failed_blockers"]
    readiness_checks = {c["name"]: c for c in readiness_blocked["checks"]}
    assert readiness_checks["export_valid"]["passed"] is True
    assert readiness_checks["messages_well_formed"]["passed"] is True
    assert readiness_checks["fidelity_complete"]["passed"] is True
    assert readiness_checks["ability_metadata_complete"]["passed"] is True
    assert readiness_checks["cross_split_normalized_leakage"]["passed"] is False
    assert readiness_checks["cross_split_normalized_leakage"]["severity"] == "blocker"
    assert readiness_checks["optional_signals_observation"]["severity"] == "informational"
    assert readiness_checks["optional_signals_observation"]["passed"] is True
    assert readiness_blocked["summary"]["leakage"]["prompt_cross_split_clusters"] == 1
    assert readiness_blocked["summary"]["leakage"]["normalized_prompt_cross_split_clusters"] == 1
    assert readiness_blocked["policy"]["preset"] == "sft-ready"
    # Overriding split minimum removes the coverage blocker but exact + normalized leakage still block.
    readiness_leak_only = obs_export.assess_training_readiness(
        base_dir, min_rows_per_split=0
    )
    assert readiness_leak_only["failed_blockers"] == [
        "cross_split_leakage",
        "cross_split_normalized_leakage",
    ]
    assert readiness_leak_only["policy"]["min_rows_per_split_source"] == "policy_override"
    # Strict preset applies tighter volume/split gates; explicit arguments override preset defaults.
    readiness_strict = obs_export.assess_training_readiness(
        written_la["out_dir"], preset="strict"
    )
    assert readiness_strict["status"] == "blocked"
    assert readiness_strict["policy"]["preset"] == "strict"
    assert readiness_strict["policy"]["min_rows_per_split"] == 2
    assert readiness_strict["policy"]["min_rows_per_split_source"] == "preset:strict"
    assert "eligible_rows_minimum" in readiness_strict["failed_blockers"]
    assert "split_minimum_rows" in readiness_strict["failed_blockers"]
    readiness_strict_relaxed = obs_export.assess_training_readiness(
        written_la["out_dir"],
        preset="strict",
        min_eligible_rows=1,
        min_rows_per_split=0,
    )
    assert readiness_strict_relaxed["ready"] is True
    assert readiness_strict_relaxed["policy"]["preset"] == "strict"
    assert readiness_strict_relaxed["policy"]["min_rows_per_split_source"] == "policy_override"
    with pytest.raises(ValueError, match="preset must be one of"):
        obs_export.assess_training_readiness(written_la["out_dir"], preset="unknown")
    # Leakage-aware prompt-basis export passes blockers when split minimum is relaxed; validation warnings remain visible.
    written_la_dir = written_la["out_dir"]
    readiness_ready = obs_export.assess_training_readiness(
        written_la_dir, min_rows_per_split=0, max_cross_split_leakage_clusters=0
    )
    assert readiness_ready["ready"] is True
    assert readiness_ready["failed_blockers"] == []
    assert readiness_ready["status"] == "ready_with_warnings"
    assert any(
        "has 0 eligible training rows" in warning for warning in readiness_ready["warnings"]
    )
    # Legacy/no-messages export is blocked by messages gate, and can be made informational explicitly.
    readiness_no_messages = obs_export.assess_training_readiness(
        no_messages_src, min_rows_per_split=0
    )
    assert readiness_no_messages["blocked"] is True
    assert "messages_well_formed" in readiness_no_messages["failed_blockers"]
    readiness_no_messages_allowed = obs_export.assess_training_readiness(
        no_messages_src,
        min_rows_per_split=0,
        max_cross_split_leakage_clusters=1,
        require_messages=False,
    )
    assert readiness_no_messages_allowed["ready"] is True
    assert readiness_no_messages_allowed["failed_blockers"] == []
    assert any(
        c["name"] == "messages_well_formed" and c["severity"] == "informational"
        for c in readiness_no_messages_allowed["checks"]
    )
    # Invalid/missing export path returns a blocked report instead of raising.
    readiness_missing = obs_export.assess_training_readiness(tmp_path / "does-not-exist")
    assert readiness_missing["blocked"] is True
    assert "export_valid" in readiness_missing["failed_blockers"]
    with pytest.raises(ValueError, match="non-negative integer"):
        obs_export.assess_training_readiness(base_dir, min_eligible_rows=-1)

    readiness_cli_out = tmp_path / "readiness-blocked.json"
    cli_readiness_blocked = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "assess-export",
            "--dir",
            str(base_dir),
            "--out",
            str(readiness_cli_out),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_readiness_blocked.returncode == 1, cli_readiness_blocked.stderr
    cli_readiness_payload = json.loads(readiness_cli_out.read_text(encoding="utf-8"))
    assert cli_readiness_payload["status"] == "blocked"
    assert "split_minimum_rows" in cli_readiness_payload["failed_blockers"]

    readiness_cli_ready = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "assess-export",
            "--dir",
            str(written_la_dir),
            "--min-rows-per-split",
            "0",
            "--max-cross-split-leakage-clusters",
            "0",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert readiness_cli_ready.returncode == 0, readiness_cli_ready.stderr
    assert json.loads(readiness_cli_ready.stdout)["ready"] is True

    cli_readiness_strict = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "assess-export",
            "--dir",
            str(written_la_dir),
            "--preset",
            "strict",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_readiness_strict.returncode == 1, cli_readiness_strict.stderr
    strict_payload = json.loads(cli_readiness_strict.stdout)
    assert strict_payload["policy"]["preset"] == "strict"
    assert strict_payload["policy"]["min_rows_per_split"] == 2

    # CLI package-export / validate-package paths.
    cli_package_dir = tmp_path / "cli-package"
    cli_package = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "package-export",
            "--dir",
            str(base_dir),
            "--out",
            str(cli_package_dir),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_package.returncode == 0, cli_package.stderr
    assert json.loads(cli_package.stdout)["package_id"] == package["package_id"]
    cli_package_validate = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "validate-package",
            "--dir",
            str(cli_package_dir),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_package_validate.returncode == 0, cli_package_validate.stderr
    assert json.loads(cli_package_validate.stdout)["valid"] is True
    cli_package_tampered = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "validate-package",
            "--dir",
            str(package_tampered),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_package_tampered.returncode == 1, cli_package_tampered.stderr
    cli_package_require_ready = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "package-export",
            "--dir",
            str(base_dir),
            "--out",
            str(tmp_path / "cli-package-require-ready-blocked"),
            "--require-ready",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_package_require_ready.returncode == 2, cli_package_require_ready.stderr
    assert "not training-ready" in cli_package_require_ready.stderr

    # Artifact index: lineage, readiness/validation summaries, latest ready artifacts, orphan packages and CLI.
    index_root = tmp_path / "artifact-index-root"
    index_root.mkdir()
    shutil.copytree(base_dir, index_root / "export-base")
    shutil.copytree(ready_source_dir, index_root / "export-ready")
    shutil.copytree(ready_package_dir, index_root / "package-ready")
    index = obs_export.build_training_artifact_index(index_root)
    assert index["schema"] == obs_export.TRAINING_ARTIFACT_INDEX_SCHEMA
    assert index["summary"]["export_count"] == 2
    assert index["summary"]["package_count"] == 1
    assert index["summary"]["by_readiness_status"]["blocked"] == 1
    assert index["summary"]["by_readiness_status"]["ready_with_warnings"] == 1
    assert index["summary"]["latest_ready_export"]["dataset_id"] == json.loads(
        (Path(written_la["out_dir"]) / "manifest.json").read_text(encoding="utf-8")
    )["dataset_id"]
    assert index["summary"]["latest_ready_package"]["package_id"] == ready_package["package_id"]
    assert index["summary"]["latest_ready_package"]["dir"] == "package-ready"
    assert index["summary"]["orphan_packages"] == []
    assert index["packages"][0]["has_agentic_projection"] is True
    assert index["packages"][0]["validation"]["valid"] is True
    assert any(
        edge["type"] == "packaged_from"
        and edge["from_dir"] == "export-ready"
        and edge["to_package_id"] == ready_package["package_id"]
        for edge in index["lineage"]
    )
    index_out_path = tmp_path / "index-cli.json"
    cli_index = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "index-exports",
            "--root",
            str(index_root),
            "--out",
            str(index_out_path),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_index.returncode == 0, cli_index.stderr
    cli_index_payload = json.loads(index_out_path.read_text(encoding="utf-8"))
    assert cli_index_payload["summary"]["latest_ready_package"]["package_id"] == ready_package["package_id"]
    cli_index_bad = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "index-exports",
            "--root",
            str(tmp_path / "does-not-exist-root"),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_index_bad.returncode == 2

    diff_out_path = tmp_path / "diff-cli.json"
    cli_diff = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "diff-export",
            "--left",
            str(base_dir),
            "--right",
            str(written_la["out_dir"]),
            "--out",
            str(diff_out_path),
            "--fail-on-regression",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_diff.returncode == 3, cli_diff.stderr
    cli_diff_payload = json.loads(diff_out_path.read_text(encoding="utf-8"))
    assert cli_diff_payload["changes"]["files"]["training_rows"]["changed_count"] == 2
    assert cli_diff_payload["changes"]["leakage_cross_split_clusters"]["prompt"] == {
        "left": 1,
        "right": 0,
    }
    cli_diff_clean = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "diff-export",
            "--left",
            str(base_dir),
            "--right",
            str(merged["out_dir"]),
            "--fail-on-regression",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_diff_clean.returncode == 0, cli_diff_clean.stderr
    cli_diff_invalid = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "diff-export",
            "--left",
            str(base_dir),
            "--right",
            str(tampered_copy),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_diff_invalid.returncode == 1, cli_diff_invalid.stderr

    # Incremental export applies the watermark across ability layers and records lineage metadata.
    incremental = obs_export.build_training_dataset(
        conn,
        tenant_id="finddata",
        from_date="2026-12-20",
        to_date="2026-12-20",
        generated_at="2026-12-21T00:00:00Z",
        incremental_since="2026-12-20T04:30:00Z",
        parent_dataset_id="obs-train-parent-v15",
    )
    inc_manifest = incremental["manifest"]
    assert inc_manifest["dataset_versioning"]["export_mode"] == "incremental"
    assert inc_manifest["dataset_versioning"]["parent_dataset_id"] == "obs-train-parent-v15"
    assert inc_manifest["dataset_versioning"]["counts_skipped_since"] == {
        "decisions": 0,
        "ability_snapshots": 2,
        "ability_lineage": 1,
        "spawn_executions": 3,
    }
    assert inc_manifest["counts"]["spawn_executions"] == 1
    assert [s["spawn_execution_id"] for s in incremental["spawn_executions"]] == ["exec-4"]
    assert inc_manifest["filters"]["parent_dataset_id"] == "obs-train-parent-v15"


# ---------------------------------------------------------------------------
# held-out eval set (pkt-003): deterministic export, validation, report binding
# ---------------------------------------------------------------------------

_HELDOUT_EVAL_CHECK_NAMES = [
    "package_valid",
    "eval_set_manifest_exists",
    "eval_set_manifest_json_parse",
    "eval_set_manifest_schema",
    "eval_set_file_exists",
    "eval_set_file_sha256",
    "eval_set_file_bytes",
    "eval_set_jsonl_parse",
    "eval_rows_schema",
    "eval_rows_unique_sample_keys",
    "eval_set_digest_matches_manifest",
    "manifest_row_count_matches",
    "manifest_ability_keys_match",
    "manifest_samples_by_ability_match",
    "manifest_binds_package",
    "manifest_split_is_test",
    "no_train_validation_leakage",
    "eval_rows_known_in_package_test_split",
    "eval_rows_cover_test_split",
]


def _heldout_eval_row(sample_key, split, ability_id, version):
    return {
        "sample_key": sample_key,
        "split": split,
        "ability": {"ability_id": ability_id, "version": version, "digest": "sha256:" + "0" * 64},
        "group_key": f"group-{sample_key}",
        "prompt": f"prompt-{sample_key}",
        "response": f"response-{sample_key}",
        "messages": [
            {"role": "user", "content": f"prompt-{sample_key}"},
            {"role": "assistant", "content": f"response-{sample_key}"},
        ],
        "fidelity": {
            "turns_observed": 1,
            "turns_returned": 1,
            "turns_omitted": 0,
            "evidence_items_observed": 0,
            "evidence_items_returned": 0,
            "evidence_items_omitted": 0,
            "transcript_truncated": False,
            "evidence_truncated": False,
        },
    }


def _heldout_eval_default_splits():
    return {
        "train": [
            _heldout_eval_row("train-1", "train", "ability-alpha", "1.0.0"),
            _heldout_eval_row("train-2", "train", "ability-beta", "1.0.0"),
        ],
        "validation": [
            _heldout_eval_row("val-1", "validation", "ability-alpha", "1.0.0"),
        ],
        "test": [
            # Intentionally unsorted with two ability versions to assert deterministic ordering.
            _heldout_eval_row("test-c", "test", "local-ops-smoke", "1.0.1"),
            _heldout_eval_row("test-a", "test", "ability-alpha", "1.0.0"),
            _heldout_eval_row("test-b", "test", "local-ops-smoke", "1.0.0"),
        ],
    }


def _heldout_eval_write_package(package_dir, splits, *, readiness="ready"):
    """Write a minimal legacy-format package fixture that passes validate_training_package."""
    package_dir = Path(package_dir)
    package_dir.mkdir(parents=True, exist_ok=True)
    split_names = ("train", "validation", "test")
    all_rows = []
    files = {}
    split_shas = {}
    for split in split_names:
        rows = list(splits.get(split, []))
        all_rows.extend(rows)
        text = "".join(
            json.dumps(row, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
            for row in rows
        )
        raw = text.encode("utf-8")
        rel = f"splits/{split}.jsonl"
        path = package_dir / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
        sha = hashlib.sha256(raw).hexdigest()
        split_shas[split] = sha
        files[rel] = {
            "bytes": len(raw),
            "format": "jsonl",
            "rows": len(rows),
            "sha256": sha,
            "split": split,
        }
    sft_shas = {}
    for split in split_names:
        rows = [{"messages": row.get("messages")} for row in splits.get(split, [])]
        text = "".join(
            json.dumps(row, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
            for row in rows
        )
        raw = text.encode("utf-8")
        rel = f"sft/{split}.jsonl"
        path = package_dir / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
        sha = hashlib.sha256(raw).hexdigest()
        sft_shas[split] = sha
        files[rel] = {
            "bytes": len(raw),
            "format": "jsonl",
            "rows": len(rows),
            "sha256": sha,
            "split": split,
        }
    dataset_id = "obs-train-heldout-eval-fixture"
    manifest_digest = {"training_rows_jsonl": "sha256:" + "1" * 64}
    seed = {
        "schema": obs_export.TRAINING_PACKAGE_SCHEMA,
        "source_dataset_id": dataset_id,
        "source_manifest_digest": manifest_digest,
        "split_files_sha256": split_shas,
        "sft_files_sha256": sft_shas,
    }
    package_id = "obs-pkg-" + hashlib.sha256(
        json.dumps(seed, ensure_ascii=False, sort_keys=True).encode("utf-8")
    ).hexdigest()[:16]
    card_raw = f"# heldout eval fixture package\n\npackage_id: {package_id}\n".encode("utf-8")
    (package_dir / "dataset_card.md").write_bytes(card_raw)
    files["dataset_card.md"] = {
        "bytes": len(card_raw),
        "format": "markdown",
        "sha256": hashlib.sha256(card_raw).hexdigest(),
    }
    manifest = {
        "schema": obs_export.TRAINING_PACKAGE_SCHEMA,
        "package_id": package_id,
        "source": {
            "dataset_id": dataset_id,
            "manifest_digest": manifest_digest,
            "validation": {"valid": True},
        },
        "files": files,
        "counts": {
            "total_rows": len(all_rows),
            "by_split": {split: len(splits.get(split, [])) for split in split_names},
        },
        "split_coverage": obs_export._split_coverage_summary(all_rows, 0),
        "training_leakage": obs_export._training_leakage_summary(all_rows),
        "fidelity": obs_export._training_row_fidelity_summary(all_rows),
    }
    if readiness == "ready":
        manifest["readiness"] = {
            "schema": obs_export.TRAINING_READINESS_SCHEMA,
            "status": "ready",
            "ready": True,
            "failed_blockers": [],
            "warnings": [],
        }
    elif isinstance(readiness, dict):
        manifest["readiness"] = readiness
    (package_dir / "package_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return package_dir


def _heldout_eval_write_rows(eval_dir, rows):
    text = "".join(
        json.dumps(row, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
        for row in rows
    )
    (Path(eval_dir) / "eval_set.jsonl").write_text(text, encoding="utf-8")


def _heldout_eval_patch_manifest(eval_dir, mutator):
    path = Path(eval_dir) / "eval_set_manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    mutator(manifest)
    path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return manifest


def _heldout_eval_make_run(tmp_path, name, manifest):
    run_dir = tmp_path / name
    adapter_dir = tmp_path / f"{name}-adapter"
    adapter_dir.mkdir(parents=True, exist_ok=True)
    (adapter_dir / "adapter_model.bin").write_bytes(b"heldout-eval-adapter")
    files, adapter_digest = obs_loop._adapter_files(adapter_dir)
    adapter_id = "obs-adapter-" + adapter_digest[:16]
    run = {
        "schema": obs_loop.TRAINING_RUN_SCHEMA,
        "run_id": "obs-run-heldouteval001",
        "job_id": "obs-job-heldouteval001",
        "status": "completed",
        "package": {
            "package_id": manifest["package_id"],
            "dataset_id": manifest["dataset_id"],
            "package_manifest_sha256": manifest["package_manifest_sha256"],
        },
        "config_hash": "cfg-heldout-eval",
        "seed": 42,
        "adapter": {"adapter_id": adapter_id, "adapter_digest": adapter_digest, "files": files},
        "adapter_dir": str(adapter_dir),
    }
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "training_run.json").write_text(
        json.dumps(run, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return run_dir, run


def test_heldout_eval_export_manifest_repeatability_and_validation(tmp_path):
    import shutil
    import subprocess
    import sys

    package_dir = _heldout_eval_write_package(tmp_path / "pkg", _heldout_eval_default_splits())
    validation = obs_export.validate_training_package(package_dir)
    assert validation["valid"] is True, validation["failed_checks"]

    package_manifest_raw = (package_dir / "package_manifest.json").read_bytes()
    package_manifest = json.loads(package_manifest_raw.decode("utf-8"))
    package_manifest_sha = hashlib.sha256(package_manifest_raw).hexdigest()

    out1 = tmp_path / "eval-out-1"
    out2 = tmp_path / "eval-out-2"
    result1 = obs_loop.export_eval_set(package_dir, out1)
    result2 = obs_loop.export_eval_set(package_dir, out2)

    assert result1["schema"] == obs_loop.EVAL_SET_EXPORT_SCHEMA == "bench-observation-eval-set-export.v1"
    assert result1["package_id"] == package_manifest["package_id"]
    assert result1["dataset_id"] == package_manifest["source"]["dataset_id"]
    assert result1["package_manifest_sha256"] == package_manifest_sha
    assert result1["split"] == "test"
    assert result1["row_count"] == 3
    assert result1["ability_keys"] == [
        "ability-alpha@1.0.0",
        "local-ops-smoke@1.0.0",
        "local-ops-smoke@1.0.1",
    ]
    assert result1["out_dir"] == str(out1.resolve())
    assert result1["eval_set_path"] == str(out1.resolve() / "eval_set.jsonl")
    assert result1["manifest_path"] == str(out1.resolve() / "eval_set_manifest.json")
    assert result2["out_dir"] == str(out2.resolve())

    eval1 = (out1 / "eval_set.jsonl").read_bytes()
    eval2 = (out2 / "eval_set.jsonl").read_bytes()
    man1 = (out1 / "eval_set_manifest.json").read_bytes()
    man2 = (out2 / "eval_set_manifest.json").read_bytes()
    assert eval1 == eval2
    assert man1 == man2
    assert hashlib.sha256(eval1).hexdigest() == result1["eval_set_sha256"]
    assert hashlib.sha256(man1).hexdigest() == result1["eval_set_manifest_sha256"]
    assert result2["eval_set_sha256"] == result1["eval_set_sha256"]
    assert result2["eval_set_digest"] == result1["eval_set_digest"]
    assert result2["eval_set_manifest_sha256"] == result1["eval_set_manifest_sha256"]

    lines = eval1.decode("utf-8").splitlines()
    assert eval1.endswith(b"\n")
    assert len(lines) == 3
    rows = [json.loads(line) for line in lines]
    assert [row["sample_key"] for row in rows] == ["test-a", "test-b", "test-c"]
    for line, row in zip(lines, rows):
        assert set(row) == {"sample_key", "ability_id", "ability_version"}
        assert line == json.dumps(row, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        assert all(isinstance(row[key], str) and row[key].strip() for key in row)
    assert rows[0] == {"sample_key": "test-a", "ability_id": "ability-alpha", "ability_version": "1.0.0"}
    assert rows[1] == {"sample_key": "test-b", "ability_id": "local-ops-smoke", "ability_version": "1.0.0"}
    assert rows[2] == {"sample_key": "test-c", "ability_id": "local-ops-smoke", "ability_version": "1.0.1"}
    assert b"messages" not in eval1 and b"response" not in eval1 and b"prompt" not in eval1

    _norm_rows, _by_key, file_meta = obs_loop.load_eval_set(out1 / "eval_set.jsonl")
    manifest = json.loads(man1.decode("utf-8"))
    assert manifest["schema"] == "bench-observation-eval-set-manifest.v1"
    assert manifest["package_id"] == package_manifest["package_id"]
    assert manifest["dataset_id"] == package_manifest["source"]["dataset_id"]
    assert manifest["package_manifest_sha256"] == package_manifest_sha
    assert manifest["split"] == "test"
    assert manifest["row_count"] == 3
    assert manifest["ability_keys"] == [
        "ability-alpha@1.0.0",
        "local-ops-smoke@1.0.0",
        "local-ops-smoke@1.0.1",
    ]
    assert manifest["samples_by_ability"] == {
        "ability-alpha@1.0.0": 1,
        "local-ops-smoke@1.0.0": 1,
        "local-ops-smoke@1.0.1": 1,
    }
    assert manifest["eval_set"] == {
        "file": "eval_set.jsonl",
        "rows": 3,
        "bytes": len(eval1),
        "sha256": hashlib.sha256(eval1).hexdigest(),
        "digest": file_meta["digest"],
    }
    assert result1["eval_set_digest"] == file_meta["digest"]
    assert isinstance(manifest["policy"], dict) and manifest["policy"]
    manifest_text = man1.decode("utf-8")
    assert "generated_at" not in manifest_text and "created_at" not in manifest_text
    assert str(tmp_path) not in manifest_text
    assert manifest_text == json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n"

    report = obs_loop.validate_eval_set(package_dir, out1)
    assert report["schema"] == "bench-observation-eval-set-validation.v1"
    assert report["valid"] is True
    assert report["failed_checks"] == []
    assert report["errors"] == []
    assert [c["name"] for c in report["checks"]] == _HELDOUT_EVAL_CHECK_NAMES
    assert all(c["ok"] is True for c in report["checks"])
    assert report["package_id"] == package_manifest["package_id"]
    assert report["dataset_id"] == package_manifest["source"]["dataset_id"]
    assert report["package_manifest_sha256"] == package_manifest_sha
    assert report["eval_set_manifest_sha256"] == hashlib.sha256(man1).hexdigest()
    assert report["split"] == "test"
    assert report["row_count"] == 3
    assert report["ability_keys"] == manifest["ability_keys"]

    # CLI surface: export-eval-set and validate-eval-set stream/exit contracts.
    repo_root = Path(__file__).resolve().parents[1]
    cli_out = tmp_path / "eval-out-cli"
    cli_export = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "export-eval-set",
            "--package",
            str(package_dir),
            "--out",
            str(cli_out),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_export.returncode == 0, cli_export.stderr
    cli_summary = json.loads(cli_export.stdout)
    assert cli_summary["schema"] == "bench-observation-eval-set-export.v1"
    assert cli_summary["eval_set_sha256"] == result1["eval_set_sha256"]
    assert cli_summary["eval_set_digest"] == result1["eval_set_digest"]
    assert cli_summary["eval_set_manifest_sha256"] == result1["eval_set_manifest_sha256"]
    assert (cli_out / "eval_set.jsonl").read_bytes() == eval1
    assert (cli_out / "eval_set_manifest.json").read_bytes() == man1

    cli_validate = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "validate-eval-set",
            "--package",
            str(package_dir),
            "--eval-set",
            str(cli_out),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_validate.returncode == 0, cli_validate.stderr
    cli_validation = json.loads(cli_validate.stdout)
    assert cli_validation["valid"] is True
    assert cli_validation["failed_checks"] == []

    # Non-ready packages (legacy without readiness block, blocked readiness) are rejected before writing.
    legacy_pkg = _heldout_eval_write_package(
        tmp_path / "pkg-legacy", _heldout_eval_default_splits(), readiness=None
    )
    assert obs_export.validate_training_package(legacy_pkg)["valid"] is True
    legacy_out = tmp_path / "legacy-out"
    with pytest.raises(obs_loop.TrainingLoopError) as legacy_exc:
        obs_loop.export_eval_set(legacy_pkg, legacy_out)
    assert legacy_exc.value.code == "PACKAGE_NOT_READY"
    assert not legacy_out.exists()
    cli_not_ready = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "export-eval-set",
            "--package",
            str(legacy_pkg),
            "--out",
            str(legacy_out),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_not_ready.returncode == 1
    assert "PACKAGE_NOT_READY" in cli_not_ready.stderr
    assert not legacy_out.exists()

    blocked_pkg = _heldout_eval_write_package(
        tmp_path / "pkg-blocked",
        _heldout_eval_default_splits(),
        readiness={
            "schema": obs_export.TRAINING_READINESS_SCHEMA,
            "status": "blocked",
            "ready": False,
            "failed_blockers": ["cross_split_leakage"],
            "warnings": [],
        },
    )
    blocked_out = tmp_path / "blocked-out"
    with pytest.raises(obs_loop.TrainingLoopError) as blocked_exc:
        obs_loop.export_eval_set(blocked_pkg, blocked_out)
    assert blocked_exc.value.code == "PACKAGE_NOT_READY"
    assert not blocked_out.exists()

    # Package missing / invalid.
    missing_out = tmp_path / "missing-out"
    with pytest.raises(obs_loop.TrainingLoopError) as missing_exc:
        obs_loop.export_eval_set(tmp_path / "pkg-does-not-exist", missing_out)
    assert missing_exc.value.code == "PACKAGE_MISSING"
    assert not missing_out.exists()

    bad_pkg = tmp_path / "pkg-invalid"
    shutil.copytree(package_dir, bad_pkg)
    with (bad_pkg / "splits" / "train.jsonl").open("a", encoding="utf-8") as handle:
        handle.write(" ")
    bad_out = tmp_path / "invalid-out"
    with pytest.raises(obs_loop.TrainingLoopError) as invalid_exc:
        obs_loop.export_eval_set(bad_pkg, bad_out)
    assert invalid_exc.value.code == "PACKAGE_INVALID"
    assert not bad_out.exists()
    cli_invalid = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "export-eval-set",
            "--package",
            str(bad_pkg),
            "--out",
            str(bad_out),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_invalid.returncode == 1
    assert "PACKAGE_INVALID" in cli_invalid.stderr
    assert not bad_out.exists()

    # Zero-row test split and missing ability fields are EVAL_SET_INVALID and never write artifacts.
    empty_splits = _heldout_eval_default_splits()
    empty_splits["test"] = []
    empty_pkg = _heldout_eval_write_package(tmp_path / "pkg-empty-test", empty_splits)
    assert obs_export.validate_training_package(empty_pkg)["valid"] is True
    empty_out = tmp_path / "empty-test-out"
    with pytest.raises(obs_loop.TrainingLoopError) as empty_exc:
        obs_loop.export_eval_set(empty_pkg, empty_out)
    assert empty_exc.value.code == "EVAL_SET_INVALID"
    assert not empty_out.exists()

    no_ability_splits = _heldout_eval_default_splits()
    no_ability_splits["test"][0]["ability"] = {"ability_id": "local-ops-smoke"}
    no_ability_pkg = _heldout_eval_write_package(tmp_path / "pkg-no-ability-version", no_ability_splits)
    assert obs_export.validate_training_package(no_ability_pkg)["valid"] is True
    no_ability_out = tmp_path / "no-ability-out"
    with pytest.raises(obs_loop.TrainingLoopError) as no_ability_exc:
        obs_loop.export_eval_set(no_ability_pkg, no_ability_out)
    assert no_ability_exc.value.code == "EVAL_SET_INVALID"
    assert not no_ability_out.exists()


def test_heldout_eval_validation_rejects_leakage_unknown_and_tamper(tmp_path):
    import shutil

    package_dir = _heldout_eval_write_package(tmp_path / "pkg", _heldout_eval_default_splits())
    good_dir = tmp_path / "eval-good"
    obs_loop.export_eval_set(package_dir, good_dir)
    manifest = json.loads((good_dir / "eval_set_manifest.json").read_text(encoding="utf-8"))

    def codes(report):
        return [entry["code"] for entry in report["errors"]]

    def error_entry(report, code):
        return next(entry for entry in report["errors"] if entry["code"] == code)

    def failed(report):
        return set(report["failed_checks"])

    base_rows = [
        json.loads(line)
        for line in (good_dir / "eval_set.jsonl").read_text(encoding="utf-8").splitlines()
    ]

    # Leakage: replacing a test row with a validation/train sample_key must surface
    # EVAL_SET_LEAKAGE even though the raw file digest also mismatches (EVAL_SET_INVALID kept too).
    for leak_key in ("val-1", "train-1"):
        leak_dir = tmp_path / f"eval-leak-{leak_key}"
        shutil.copytree(good_dir, leak_dir)
        leak_rows = [row for row in base_rows if row["sample_key"] != "test-a"]
        leak_rows.append(
            {"sample_key": leak_key, "ability_id": "ability-alpha", "ability_version": "1.0.0"}
        )
        _heldout_eval_write_rows(leak_dir, leak_rows)
        report = obs_loop.validate_eval_set(package_dir, leak_dir)
        assert report["valid"] is False
        assert "no_train_validation_leakage" in failed(report)
        assert "EVAL_SET_LEAKAGE" in codes(report)
        assert "EVAL_SET_INVALID" in codes(report)
        assert error_entry(report, "EVAL_SET_LEAKAGE")["sample_keys"] == [leak_key]

    # Unknown sample_key: EVAL_SET_INVALID, never EVAL_SET_LEAKAGE.
    unknown_dir = tmp_path / "eval-unknown"
    shutil.copytree(good_dir, unknown_dir)
    unknown_rows = [row for row in base_rows if row["sample_key"] != "test-a"]
    unknown_rows.append(
        {"sample_key": "unknown-sample", "ability_id": "ability-alpha", "ability_version": "1.0.0"}
    )
    _heldout_eval_write_rows(unknown_dir, unknown_rows)
    report = obs_loop.validate_eval_set(package_dir, unknown_dir)
    assert report["valid"] is False
    assert "EVAL_SET_LEAKAGE" not in codes(report)
    assert "EVAL_SET_INVALID" in codes(report)
    assert "eval_rows_known_in_package_test_split" in failed(report)
    assert "eval_rows_cover_test_split" in failed(report)
    assert error_entry(report, "EVAL_SET_INVALID")["sample_keys"] == ["test-a", "unknown-sample"]

    # Ability mismatch for a known test sample_key.
    mismatch_dir = tmp_path / "eval-ability-mismatch"
    shutil.copytree(good_dir, mismatch_dir)
    mismatch_rows = [dict(row) for row in base_rows]
    for row in mismatch_rows:
        if row["sample_key"] == "test-a":
            row["ability_version"] = "9.9.9"
    _heldout_eval_write_rows(mismatch_dir, mismatch_rows)
    report = obs_loop.validate_eval_set(package_dir, mismatch_dir)
    assert report["valid"] is False
    assert "eval_rows_known_in_package_test_split" in failed(report)
    assert error_entry(report, "EVAL_SET_INVALID")["sample_keys"] == ["test-a"]

    # Extra field on an otherwise matching row (manifest patched to isolate the schema check).
    extra_dir = tmp_path / "eval-extra-field"
    shutil.copytree(good_dir, extra_dir)
    extra_rows = [dict(row) for row in base_rows]
    extra_rows[0] = {**extra_rows[0], "messages": [{"role": "user", "content": "leak"}]}
    extra_text = "".join(
        json.dumps(row, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
        for row in extra_rows
    ).encode("utf-8")
    (extra_dir / "eval_set.jsonl").write_bytes(extra_text)
    normalized_extra = [
        {**row, "ability_key": f"{row['ability_id']}@{row['ability_version']}"} for row in extra_rows
    ]
    extra_digest = obs_loop._jsonl_canonical_digest(normalized_extra)
    _heldout_eval_patch_manifest(
        extra_dir,
        lambda m: m["eval_set"].update(
            {
                "bytes": len(extra_text),
                "sha256": hashlib.sha256(extra_text).hexdigest(),
                "digest": extra_digest,
            }
        ),
    )
    report = obs_loop.validate_eval_set(package_dir, extra_dir)
    assert report["valid"] is False
    assert "eval_rows_schema" in failed(report)
    assert "EVAL_SET_INVALID" in codes(report)

    # Duplicate sample_key rows.
    dup_dir = tmp_path / "eval-duplicate"
    shutil.copytree(good_dir, dup_dir)
    _heldout_eval_write_rows(dup_dir, base_rows + [base_rows[0]])
    report = obs_loop.validate_eval_set(package_dir, dup_dir)
    assert report["valid"] is False
    assert "eval_rows_unique_sample_keys" in failed(report)
    assert "EVAL_SET_INVALID" in codes(report)

    # Manifest field tampering: each case must fail its named check with EVAL_SET_INVALID.
    tamper_cases = [
        ("sha256", lambda m: m["eval_set"].__setitem__("sha256", "0" * 64), "eval_set_file_sha256"),
        ("bytes", lambda m: m["eval_set"].__setitem__("bytes", 1), "eval_set_file_bytes"),
        ("digest", lambda m: m["eval_set"].__setitem__("digest", "0" * 64), "eval_set_digest_matches_manifest"),
        ("row_count", lambda m: m.__setitem__("row_count", 5), "manifest_row_count_matches"),
        (
            "ability_keys",
            lambda m: m.__setitem__("ability_keys", ["ability-alpha@1.0.0"]),
            "manifest_ability_keys_match",
        ),
        (
            "samples_by_ability",
            lambda m: m.__setitem__("samples_by_ability", {"ability-alpha@1.0.0": 3}),
            "manifest_samples_by_ability_match",
        ),
        (
            "package_manifest_sha256",
            lambda m: m.__setitem__("package_manifest_sha256", "0" * 64),
            "manifest_binds_package",
        ),
        (
            "package_id",
            lambda m: m.__setitem__("package_id", "obs-pkg-0000000000000000"),
            "manifest_binds_package",
        ),
        (
            "dataset_id",
            lambda m: m.__setitem__("dataset_id", "obs-train-other"),
            "manifest_binds_package",
        ),
        ("split", lambda m: m.__setitem__("split", "train"), "manifest_split_is_test"),
    ]
    for name, mutator, expected_check in tamper_cases:
        tamper_dir = tmp_path / f"eval-tamper-{name}"
        shutil.copytree(good_dir, tamper_dir)
        _heldout_eval_patch_manifest(tamper_dir, mutator)
        report = obs_loop.validate_eval_set(package_dir, tamper_dir)
        assert report["valid"] is False, name
        assert expected_check in failed(report), name
        assert "EVAL_SET_INVALID" in codes(report), name
        assert "EVAL_SET_LEAKAGE" not in codes(report), name

    # Raw eval_set.jsonl byte tamper.
    tampered_eval_dir = tmp_path / "eval-tampered-bytes"
    shutil.copytree(good_dir, tampered_eval_dir)
    (tampered_eval_dir / "eval_set.jsonl").write_bytes(
        (tampered_eval_dir / "eval_set.jsonl").read_bytes() + b" "
    )
    report = obs_loop.validate_eval_set(package_dir, tampered_eval_dir)
    assert report["valid"] is False
    assert "eval_set_file_sha256" in failed(report)
    assert "EVAL_SET_INVALID" in codes(report)

    # Missing manifest / missing eval file / unparsable manifest.
    missing_manifest_dir = tmp_path / "eval-missing-manifest"
    shutil.copytree(good_dir, missing_manifest_dir)
    (missing_manifest_dir / "eval_set_manifest.json").unlink()
    report = obs_loop.validate_eval_set(package_dir, missing_manifest_dir)
    assert report["valid"] is False
    assert "eval_set_manifest_exists" in failed(report)
    assert "EVAL_SET_INVALID" in codes(report)

    missing_file_dir = tmp_path / "eval-missing-file"
    shutil.copytree(good_dir, missing_file_dir)
    (missing_file_dir / "eval_set.jsonl").unlink()
    report = obs_loop.validate_eval_set(package_dir, missing_file_dir)
    assert report["valid"] is False
    assert "eval_set_file_exists" in failed(report)
    assert "EVAL_SET_INVALID" in codes(report)
    assert "EVAL_SET_LEAKAGE" not in codes(report)

    bad_json_dir = tmp_path / "eval-bad-manifest-json"
    shutil.copytree(good_dir, bad_json_dir)
    (bad_json_dir / "eval_set_manifest.json").write_text("{not json", encoding="utf-8")
    report = obs_loop.validate_eval_set(package_dir, bad_json_dir)
    assert report["valid"] is False
    assert "eval_set_manifest_json_parse" in failed(report)
    assert "EVAL_SET_INVALID" in codes(report)

    # validate-eval-set only requires validate-package valid=true, not readiness=ready:
    # a valid non-ready package still validates an eval set bound to its manifest digest.
    nonready_pkg = _heldout_eval_write_package(
        tmp_path / "pkg-nonready", _heldout_eval_default_splits(), readiness=None
    )
    assert obs_export.validate_training_package(nonready_pkg)["valid"] is True
    nonready_manifest_raw = (nonready_pkg / "package_manifest.json").read_bytes()
    nonready_manifest = json.loads(nonready_manifest_raw.decode("utf-8"))
    assert nonready_manifest["package_id"] == manifest["package_id"]
    nonready_dir = tmp_path / "eval-nonready-binding"
    shutil.copytree(good_dir, nonready_dir)
    _heldout_eval_patch_manifest(
        nonready_dir,
        lambda m: m.__setitem__(
            "package_manifest_sha256", hashlib.sha256(nonready_manifest_raw).hexdigest()
        ),
    )
    report = obs_loop.validate_eval_set(nonready_pkg, nonready_dir)
    assert report["valid"] is True, report["failed_checks"]
    assert report["failed_checks"] == []
    assert report["package_manifest_sha256"] == hashlib.sha256(nonready_manifest_raw).hexdigest()

    # Invalid package: PACKAGE_INVALID only; package-dependent checks are false with package_invalid.
    bad_pkg = tmp_path / "pkg-invalid"
    shutil.copytree(package_dir, bad_pkg)
    (bad_pkg / "splits" / "train.jsonl").write_bytes(
        (bad_pkg / "splits" / "train.jsonl").read_bytes() + b" "
    )
    report = obs_loop.validate_eval_set(bad_pkg, good_dir)
    assert report["valid"] is False
    assert "package_valid" in failed(report)
    assert codes(report) == ["PACKAGE_INVALID"]
    for name in (
        "manifest_binds_package",
        "no_train_validation_leakage",
        "eval_rows_known_in_package_test_split",
        "eval_rows_cover_test_split",
    ):
        entry = next(c for c in report["checks"] if c["name"] == name)
        assert entry["ok"] is False and entry.get("detail") == "package_invalid", name


def test_heldout_eval_report_directory_binding_and_legacy_jsonl_compat(tmp_path):
    import shutil
    import subprocess
    import sys

    package_dir = _heldout_eval_write_package(tmp_path / "pkg", _heldout_eval_default_splits())
    eval_dir = tmp_path / "eval-frozen"
    obs_loop.export_eval_set(package_dir, eval_dir)
    manifest_raw = (eval_dir / "eval_set_manifest.json").read_bytes()
    manifest = json.loads(manifest_raw.decode("utf-8"))
    manifest_sha = hashlib.sha256(manifest_raw).hexdigest()

    run_dir, run = _heldout_eval_make_run(tmp_path, "run", manifest)
    results_rows = [
        {"sample_key": "test-a", "metrics": {"accuracy": 1.0, "latency_ms": 10}},
        {"sample_key": "test-b", "metrics": {"accuracy": 0.0, "latency_ms": 20}},
        {"sample_key": "test-c", "metrics": {"accuracy": 0.5, "latency_ms": None}},
    ]
    results_path = tmp_path / "results.jsonl"
    results_path.write_text(
        "".join(
            json.dumps(row, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
            for row in results_rows
        ),
        encoding="utf-8",
    )

    report_path = tmp_path / "report-dir.json"
    report = obs_loop.build_eval_report(run_dir, eval_dir, results_path, report_path)
    assert report["schema"] == "bench-observation-eval-report.v1"
    assert report["eval_set_manifest_sha256"] == manifest_sha
    assert report["eval_set_digest"] == manifest["eval_set"]["digest"]
    assert report["eval_set"] == {
        "digest": manifest["eval_set"]["digest"],
        "rows": 3,
        "abilities": manifest["ability_keys"],
        "manifest_sha256": manifest_sha,
        "package_id": manifest["package_id"],
        "dataset_id": manifest["dataset_id"],
        "package_manifest_sha256": manifest["package_manifest_sha256"],
        "split": "test",
    }
    assert report["sample_count"] == 3
    assert report["result_count"] == 3
    assert report["missing_sample_count"] == 0
    assert report["metrics"]["accuracy"] == {"value": 0.5, "n": 3, "null": 0, "absent": 0}
    assert report["metrics"]["latency_ms"] == {"value": 15.0, "n": 2, "null": 1, "absent": 0}
    assert report["by_ability"]["local-ops-smoke@1.0.0"]["samples"] == 1
    assert report["by_ability"]["ability-alpha@1.0.0"]["metrics"]["accuracy"]["value"] == 1.0

    core_dir = {
        "run_id": report["run_id"],
        "job_id": report["job_id"],
        "package_id": report["package_id"],
        "dataset_id": report["dataset_id"],
        "package_manifest_sha256": report["package_manifest_sha256"],
        "config_hash": report["config_hash"],
        "seed": report["seed"],
        "adapter_id": report["adapter_id"],
        "adapter_digest": report["adapter_digest"],
        "eval_set_digest": report["eval_set_digest"],
        "eval_set_manifest_sha256": manifest_sha,
        "metrics": report["metrics"],
        "by_ability": report["by_ability"],
    }
    expected_report_id = "obs-eval-" + hashlib.sha256(
        obs_loop._canonical_json({"schema": "bench-observation-eval-report.v1", **core_dir}).encode("utf-8")
    ).hexdigest()[:16]
    assert report["report_id"] == expected_report_id

    # Re-running on the same run/dir/results reproduces identical bytes and report_id.
    first_bytes = report_path.read_bytes()
    report_again = obs_loop.build_eval_report(run_dir, eval_dir, results_path, report_path)
    assert report_again["report_id"] == report["report_id"]
    assert report_path.read_bytes() == first_bytes

    # Legacy bare JSONL file mode: no new fields, unchanged report_id formula, identical aggregation.
    bare_jsonl = tmp_path / "eval_set_file.jsonl"
    bare_jsonl.write_bytes((eval_dir / "eval_set.jsonl").read_bytes())
    file_report_path = tmp_path / "report-file.json"
    file_report = obs_loop.build_eval_report(run_dir, bare_jsonl, results_path, file_report_path)
    assert "eval_set_manifest_sha256" not in file_report
    assert set(file_report["eval_set"]) == {"digest", "rows", "abilities"}
    assert file_report["eval_set_digest"] == manifest["eval_set"]["digest"] == report["eval_set_digest"]
    for field in (
        "metrics",
        "by_ability",
        "sample_count",
        "result_count",
        "missing_sample_count",
        "missing_sample_keys",
    ):
        assert file_report[field] == report[field], field
    assert file_report["report_id"] != report["report_id"]
    core_file = {
        "run_id": file_report["run_id"],
        "job_id": file_report["job_id"],
        "package_id": file_report["package_id"],
        "dataset_id": file_report["dataset_id"],
        "package_manifest_sha256": file_report["package_manifest_sha256"],
        "config_hash": file_report["config_hash"],
        "seed": file_report["seed"],
        "adapter_id": file_report["adapter_id"],
        "adapter_digest": file_report["adapter_digest"],
        "eval_set_digest": file_report["eval_set_digest"],
        "metrics": file_report["metrics"],
        "by_ability": file_report["by_ability"],
    }
    expected_file_id = "obs-eval-" + hashlib.sha256(
        obs_loop._canonical_json({"schema": "bench-observation-eval-report.v1", **core_file}).encode("utf-8")
    ).hexdigest()[:16]
    assert file_report["report_id"] == expected_file_id

    # Invalid frozen directories must raise EVAL_SET_INVALID and never create --out.
    def expect_invalid(eval_path, out_name, label):
        out_path = tmp_path / out_name
        with pytest.raises(obs_loop.TrainingLoopError) as exc:
            obs_loop.build_eval_report(run_dir, eval_path, results_path, out_path)
        assert exc.value.code == "EVAL_SET_INVALID", label
        assert not out_path.exists(), label

    missing_manifest_dir = tmp_path / "dir-missing-manifest"
    missing_manifest_dir.mkdir()
    (missing_manifest_dir / "eval_set.jsonl").write_bytes((eval_dir / "eval_set.jsonl").read_bytes())
    expect_invalid(missing_manifest_dir, "out-missing-manifest.json", "missing manifest")

    digest_dir = tmp_path / "dir-bad-digest"
    shutil.copytree(eval_dir, digest_dir)
    _heldout_eval_patch_manifest(digest_dir, lambda m: m["eval_set"].__setitem__("digest", "0" * 64))
    expect_invalid(digest_dir, "out-bad-digest.json", "bad digest")

    extra_dir = tmp_path / "dir-extra-field"
    shutil.copytree(eval_dir, extra_dir)
    rows = [json.loads(line) for line in (eval_dir / "eval_set.jsonl").read_text(encoding="utf-8").splitlines()]
    rows[0] = {**rows[0], "messages": []}
    _heldout_eval_write_rows(extra_dir, rows)
    expect_invalid(extra_dir, "out-extra-field.json", "extra field")

    dup_dir = tmp_path / "dir-duplicate"
    shutil.copytree(eval_dir, dup_dir)
    _heldout_eval_write_rows(dup_dir, rows + [rows[0]])
    expect_invalid(dup_dir, "out-duplicate.json", "duplicate")

    other_splits = _heldout_eval_default_splits()
    other_splits["train"] = [
        _heldout_eval_row("train-other", "train", "ability-alpha", "1.0.0"),
    ]
    other_pkg = _heldout_eval_write_package(tmp_path / "pkg-other", other_splits)
    other_eval_dir = tmp_path / "eval-other-pkg"
    obs_loop.export_eval_set(other_pkg, other_eval_dir)
    expect_invalid(other_eval_dir, "out-binding-mismatch.json", "run package binding mismatch")

    # CLI: invalid directory exits non-zero with EVAL_SET_INVALID and no report file; valid dir/file succeed.
    repo_root = Path(__file__).resolve().parents[1]
    cli_out = tmp_path / "cli-invalid-report.json"
    cli_bad = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "build-eval-report",
            "--run",
            str(run_dir),
            "--eval-set",
            str(missing_manifest_dir),
            "--results",
            str(results_path),
            "--out",
            str(cli_out),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_bad.returncode != 0
    assert "EVAL_SET_INVALID" in cli_bad.stderr
    assert not cli_out.exists()

    cli_good_out = tmp_path / "cli-good-report.json"
    cli_good = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "build-eval-report",
            "--run",
            str(run_dir),
            "--eval-set",
            str(eval_dir),
            "--results",
            str(results_path),
            "--out",
            str(cli_good_out),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_good.returncode == 0, cli_good.stderr
    cli_report = json.loads(cli_good.stdout)
    assert cli_report["eval_set_manifest_sha256"] == manifest_sha
    assert cli_report["report_id"] == report["report_id"]

    cli_file_out = tmp_path / "cli-file-report.json"
    cli_file = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "build-eval-report",
            "--run",
            str(run_dir),
            "--eval-set",
            str(bare_jsonl),
            "--results",
            str(results_path),
            "--out",
            str(cli_file_out),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_file.returncode == 0, cli_file.stderr
    cli_file_report = json.loads(cli_file.stdout)
    assert "eval_set_manifest_sha256" not in cli_file_report
    assert cli_file_report["report_id"] == file_report["report_id"]


# ---------------------------------------------------------------------------
# v30: active adapter consumption resolution (us-ability-training-adapter-consumption)
# ---------------------------------------------------------------------------

ACTIVE_ADAPTER_DOCUMENT_KEYS = {
    "schema",
    "adapter_id",
    "adapter_digest",
    "run_id",
    "adapter_dir",
    "base_model",
    "base_model_revision",
    "tokenizer",
    "tokenizer_revision",
    "adapter_format",
    "peft_config",
    "adapter_manifest_digest",
    "verified_files_digest",
}


def _adapter_consumption_eval_inputs(tmp_path):
    splits = _heldout_eval_default_splits()
    eval_rows = []
    result_rows = []
    for split in ("train", "validation", "test"):
        for row in splits[split]:
            eval_rows.append(
                {
                    "sample_key": row["sample_key"],
                    "ability_id": row["ability"]["ability_id"],
                    "ability_version": row["ability"]["version"],
                }
            )
            result_rows.append({"sample_key": row["sample_key"], "metrics": {"accuracy": 1.0}})
    eval_path = tmp_path / "adapter-consumption-eval-set.jsonl"
    eval_path.write_text(
        "".join(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n" for row in eval_rows),
        encoding="utf-8",
    )
    results_path = tmp_path / "adapter-consumption-results.jsonl"
    results_path.write_text(
        "".join(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n" for row in result_rows),
        encoding="utf-8",
    )
    gate_path = tmp_path / "adapter-consumption-gate.json"
    gate_path.write_text(
        json.dumps({"metrics": {"accuracy": {"min": 0.5}}, "min_samples_per_ability": 1}),
        encoding="utf-8",
    )
    return eval_path, results_path, gate_path


def _adapter_consumption_candidate(
    tmp_path,
    package_dir,
    *,
    seed,
    name,
    eval_path,
    results_path,
    gate_path,
    tokenizer=None,
    tokenizer_revision=None,
    peft_config=None,
):
    config = {
        "base_model": "Qwen/Qwen3-8B",
        "base_model_revision": "rev-2026-12-30",
        "adapter_format": "peft-lora",
        "seed": seed,
    }
    if tokenizer is not None:
        config["tokenizer"] = tokenizer
    if tokenizer_revision is not None:
        config["tokenizer_revision"] = tokenizer_revision
    if peft_config is not None:
        config["peft_config"] = peft_config
    job_dir = tmp_path / f"job-{name}"
    job = obs_loop.build_training_job(package_dir, config, job_dir)
    adapter_dir = tmp_path / f"adapter-{name}"
    adapter_dir.mkdir(parents=True, exist_ok=True)
    canonical = obs_loop._canonical_json({"adapter": name, "seed": seed})
    (adapter_dir / "adapter.json").write_text(canonical + "\n", encoding="utf-8")
    (adapter_dir / "weights.bin").write_bytes(
        hashlib.sha256(f"weights-{name}-{seed}".encode("utf-8")).digest() * 2
    )
    manifest = {
        "schema": obs_loop.ADAPTER_MANIFEST_SCHEMA,
        "base_model": config["base_model"],
        "base_model_revision": config["base_model_revision"],
        "adapter_format": config["adapter_format"],
        "tokenizer": config.get("tokenizer"),
        "tokenizer_revision": config.get("tokenizer_revision"),
        "peft_config": peft_config,
    }
    (adapter_dir / "adapter_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    run_dir = tmp_path / f"run-{name}"
    run = obs_loop.run_training_job(job_dir, adapter_dir=adapter_dir, out_dir=run_dir)
    report_path = tmp_path / f"report-{name}.json"
    report = obs_loop.build_eval_report(run_dir, eval_path, results_path, report_path)
    return {
        "job": job,
        "job_dir": job_dir,
        "adapter_dir": adapter_dir,
        "run_dir": run_dir,
        "run": run,
        "report_path": report_path,
        "report": report,
        "gate_path": gate_path,
    }


def _adapter_consumption_tree(root):
    root = Path(root)
    if not root.exists():
        return {}
    return {
        path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(root.rglob("*"))
        if path.is_file() and not path.is_symlink()
    }


def _adapter_consumption_fingerprint(registry_dir, adapter_dirs):
    fingerprint = {}
    for rel, sha in _adapter_consumption_tree(registry_dir).items():
        fingerprint[f"registry/{rel}"] = sha
    for label, adapter_dir in adapter_dirs:
        for rel, sha in _adapter_consumption_tree(adapter_dir).items():
            fingerprint[f"{label}/{rel}"] = sha
    return fingerprint


def _adapter_consumption_run_cli(repo_root, args):
    import subprocess
    import sys

    return subprocess.run(
        [sys.executable, "scripts/bench_obs.py", *args],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )


def test_adapter_consumption_resolve_switch_determinism_and_readonly(tmp_path):
    package_dir = _heldout_eval_write_package(tmp_path / "pkg", _heldout_eval_default_splits())
    eval_path, results_path, gate_path = _adapter_consumption_eval_inputs(tmp_path)
    candidate_a = _adapter_consumption_candidate(
        tmp_path,
        package_dir,
        seed=42,
        name="a",
        eval_path=eval_path,
        results_path=results_path,
        gate_path=gate_path,
    )
    candidate_b = _adapter_consumption_candidate(
        tmp_path,
        package_dir,
        seed=43,
        name="b",
        eval_path=eval_path,
        results_path=results_path,
        gate_path=gate_path,
        tokenizer="Qwen/Qwen3-8B-tokenizer",
        tokenizer_revision="tok-rev-2026-12-30",
        peft_config={"peft_type": "LORA", "r": 16},
    )
    run_a = candidate_a["run"]
    run_b = candidate_b["run"]
    adapter_a_dir = candidate_a["adapter_dir"]
    adapter_b_dir = candidate_b["adapter_dir"]
    adapter_a_id = run_a["adapter"]["adapter_id"]
    adapter_b_id = run_b["adapter"]["adapter_id"]
    assert adapter_a_id != adapter_b_id
    registry = tmp_path / "registry"
    repo_root = Path(__file__).resolve().parents[1]

    # 1. Register A: record gains adapter_dir / run_dir while preserving existing bindings.
    registered = obs_loop.apply_adapter_gate(
        registry, candidate_a["run_dir"], candidate_a["report_path"], gate_path
    )
    assert registered["passed"] is True and registered["applied"] is True
    record_a_path = registry / "adapters" / f"{adapter_a_id}.json"
    record_a = json.loads(record_a_path.read_text(encoding="utf-8"))
    assert record_a["adapter_dir"] == run_a["adapter_dir"]
    assert record_a["adapter_dir"] == str(adapter_a_dir.resolve())
    assert record_a["run_dir"] == str(candidate_a["run_dir"].resolve())
    assert record_a["adapter_manifest_digest"] == run_a["adapter_manifest_digest"]
    for field in (
        "adapter_id",
        "adapter_digest",
        "run_id",
        "job_id",
        "package",
        "config_hash",
        "seed",
        "base_model",
        "base_model_revision",
        "tokenizer",
        "tokenizer_revision",
        "adapter_format",
        "peft_config",
        "adapter_manifest_digest",
        "eval_report_id",
        "eval_report_digest",
        "gate_id",
        "gate_passed",
        "adapter_files",
        "policy",
    ):
        assert field in record_a, field
    assert record_a["adapter_id"] == adapter_a_id
    assert record_a["adapter_digest"] == run_a["adapter"]["adapter_digest"]
    assert record_a["run_id"] == run_a["run_id"]
    assert record_a["job_id"] == run_a["job_id"]
    assert record_a["package"]["package_id"] == run_a["package"]["package_id"]
    assert record_a["package"]["dataset_id"] == run_a["package"]["dataset_id"]
    assert record_a["config_hash"] == run_a["config_hash"]
    assert record_a["seed"] == 42
    assert record_a["tokenizer"] is None and record_a["tokenizer_revision"] is None
    assert record_a["peft_config"] is None
    assert record_a["adapter_files"] == run_a["adapter"]["files"]
    assert record_a["gate_passed"] is True
    assert obs_loop.validate_adapter_registry(registry)["valid"] is True
    assert obs_loop.registry_status(registry)["valid"] is True

    # 2. Resolve active A into the 13-key active_adapter.json.
    out_dir = tmp_path / "outputs"
    out_a = out_dir / "active-a.json"
    doc_a = obs_loop.resolve_active_adapter(registry, out_a)
    assert set(doc_a) == ACTIVE_ADAPTER_DOCUMENT_KEYS
    assert doc_a["schema"] == "bench-observation-active-adapter.v1"
    active_a = json.loads((registry / "active.json").read_text(encoding="utf-8"))
    assert active_a["adapter_id"] == adapter_a_id
    assert (
        doc_a["adapter_id"]
        == record_a["adapter_id"]
        == active_a["adapter_id"]
        == run_a["adapter"]["adapter_id"]
    )
    assert (
        doc_a["adapter_digest"]
        == record_a["adapter_digest"]
        == run_a["adapter"]["adapter_digest"]
        == active_a["adapter_digest"]
    )
    assert doc_a["run_id"] == record_a["run_id"] == run_a["run_id"] == active_a["run_id"]
    assert doc_a["adapter_dir"] == record_a["adapter_dir"] == run_a["adapter_dir"]
    for field in (
        "base_model",
        "base_model_revision",
        "tokenizer",
        "tokenizer_revision",
        "adapter_format",
        "peft_config",
    ):
        assert doc_a[field] == record_a[field], field
        assert doc_a[field] == run_a["adapter_provenance"][field], field
    assert doc_a["tokenizer"] is None and doc_a["tokenizer_revision"] is None
    assert doc_a["peft_config"] is None
    assert (
        doc_a["adapter_manifest_digest"]
        == record_a["adapter_manifest_digest"]
        == run_a["adapter_manifest_digest"]
        == active_a["adapter_manifest_digest"]
    )
    manifest_a_sha = hashlib.sha256((adapter_a_dir / "adapter_manifest.json").read_bytes()).hexdigest()
    assert doc_a["adapter_manifest_digest"] == manifest_a_sha
    _, recomputed_digest_a = obs_loop._adapter_files(adapter_a_dir)
    assert doc_a["verified_files_digest"] == doc_a["adapter_digest"] == recomputed_digest_a
    expected_bytes_a = (
        json.dumps(doc_a, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    ).encode("utf-8")
    assert out_a.read_bytes() == expected_bytes_a
    assert json.loads(out_a.read_text(encoding="utf-8")) == doc_a

    # 3. Determinism: same active/disk state reproduces identical bytes (API + CLI).
    out_a2 = out_dir / "active-a-2.json"
    doc_a2 = obs_loop.resolve_active_adapter(registry, out_a2)
    assert doc_a2 == doc_a
    assert out_a2.read_bytes() == out_a.read_bytes()
    obs_loop.resolve_active_adapter(registry, out_a)
    assert out_a.read_bytes() == expected_bytes_a

    cli_out = out_dir / "active-cli.json"
    cli = _adapter_consumption_run_cli(
        repo_root,
        ["resolve-active-adapter", "--registry", str(registry), "--out", str(cli_out)],
    )
    assert cli.returncode == 0, cli.stderr
    assert cli.stdout == expected_bytes_a.decode("utf-8")
    assert cli_out.read_bytes() == expected_bytes_a

    # 4. Read-only: resolve only writes --out; registry + adapter files keep fingerprints.
    adapter_roots = [("adapter-a", adapter_a_dir), ("adapter-b", adapter_b_dir)]
    fingerprint_before = _adapter_consumption_fingerprint(registry, adapter_roots)
    tree_before = _adapter_consumption_tree(tmp_path)
    out_ro = out_dir / "active-ro.json"
    doc_ro = obs_loop.resolve_active_adapter(registry, out_ro)
    assert doc_ro == doc_a
    assert _adapter_consumption_fingerprint(registry, adapter_roots) == fingerprint_before
    tree_after = _adapter_consumption_tree(tmp_path)
    added = sorted(set(tree_after) - set(tree_before))
    changed = sorted(
        key for key in set(tree_before) & set(tree_after) if tree_before[key] != tree_after[key]
    )
    assert added == ["outputs/active-ro.json"]
    assert changed == []

    # 5. Active pointer switches immediately: promote B, then rollback to A.
    promoted = obs_loop.apply_adapter_gate(
        registry, candidate_b["run_dir"], candidate_b["report_path"], gate_path
    )
    assert promoted["passed"] is True and promoted["applied"] is True
    assert promoted["active"]["adapter_id"] == adapter_b_id
    assert promoted["active"]["previous_adapter_id"] == adapter_a_id
    out_b = out_dir / "active-b.json"
    doc_b = obs_loop.resolve_active_adapter(registry, out_b)
    assert doc_b["adapter_id"] == adapter_b_id
    assert doc_b["tokenizer"] == "Qwen/Qwen3-8B-tokenizer"
    assert doc_b["tokenizer_revision"] == "tok-rev-2026-12-30"
    assert doc_b["peft_config"] == {"peft_type": "LORA", "r": 16}
    assert (
        doc_b["verified_files_digest"] == doc_b["adapter_digest"] == run_b["adapter"]["adapter_digest"]
    )
    assert out_b.read_bytes() != out_a.read_bytes()

    rolled = obs_loop.rollback_adapter(registry, reason="probe-rollback")
    assert rolled["active"]["adapter_id"] == adapter_a_id
    assert rolled["audit_event"]["event"] == "adapter_rolled_back"
    audit_events = [
        json.loads(line)
        for line in (registry / "audit.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert audit_events[-1]["event"] == "adapter_rolled_back"
    out_a_again = out_dir / "active-a-again.json"
    doc_a_again = obs_loop.resolve_active_adapter(registry, out_a_again)
    assert doc_a_again == doc_a
    assert out_a_again.read_bytes() == expected_bytes_a

    # 6. Boundary: no active pointer → NO_ACTIVE_ADAPTER; CLI usage/--help surface.
    empty_registry = tmp_path / "empty-registry"
    empty_out = tmp_path / "never-created" / "nested" / "active.json"
    with pytest.raises(obs_loop.TrainingLoopError) as no_active_exc:
        obs_loop.resolve_active_adapter(empty_registry, empty_out)
    assert no_active_exc.value.code == "NO_ACTIVE_ADAPTER"
    assert not empty_out.exists() and not empty_out.parent.exists()

    cli_no_active = _adapter_consumption_run_cli(
        repo_root,
        ["resolve-active-adapter", "--registry", str(empty_registry), "--out", str(empty_out)],
    )
    assert cli_no_active.returncode == 1
    assert "NO_ACTIVE_ADAPTER" in cli_no_active.stderr
    assert cli_no_active.stdout == ""
    assert not empty_out.exists() and not empty_out.parent.exists()

    cli_missing_out = _adapter_consumption_run_cli(
        repo_root, ["resolve-active-adapter", "--registry", str(registry)]
    )
    assert cli_missing_out.returncode == 2
    cli_help = _adapter_consumption_run_cli(repo_root, ["resolve-active-adapter", "--help"])
    assert cli_help.returncode == 0
    for token in ("resolve-active-adapter", "--registry", "--out"):
        assert token in cli_help.stdout

    # 7. apply-eval-gate rejects a run without a non-empty adapter_dir before writing registry.
    active_bytes_before = (registry / "active.json").read_bytes()
    audit_bytes_before = (registry / "audit.jsonl").read_bytes()
    adapters_before = sorted(path.name for path in (registry / "adapters").glob("*.json"))
    base_run = json.loads((candidate_a["run_dir"] / "training_run.json").read_text(encoding="utf-8"))
    for label, mutated_adapter_dir in (("missing", None), ("blank", "   ")):
        bad_run_dir = tmp_path / f"bad-run-{label}"
        bad_run_dir.mkdir(parents=True, exist_ok=True)
        bad_run = dict(base_run)
        if mutated_adapter_dir is None:
            bad_run.pop("adapter_dir", None)
        else:
            bad_run["adapter_dir"] = mutated_adapter_dir
        (bad_run_dir / "training_run.json").write_text(
            json.dumps(bad_run, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        with pytest.raises(obs_loop.TrainingLoopError) as run_invalid_exc:
            obs_loop.apply_adapter_gate(registry, bad_run_dir, candidate_a["report_path"], gate_path)
        assert run_invalid_exc.value.code == "RUN_INVALID", label
        cli_invalid = _adapter_consumption_run_cli(
            repo_root,
            [
                "apply-eval-gate",
                "--registry",
                str(registry),
                "--run",
                str(bad_run_dir),
                "--report",
                str(candidate_a["report_path"]),
                "--gate",
                str(gate_path),
            ],
        )
        assert cli_invalid.returncode == 1, label
        assert "RUN_INVALID" in cli_invalid.stderr, label
    assert (registry / "active.json").read_bytes() == active_bytes_before
    assert (registry / "audit.jsonl").read_bytes() == audit_bytes_before
    assert sorted(path.name for path in (registry / "adapters").glob("*.json")) == adapters_before


def test_adapter_consumption_rejects_missing_mutated_provenance_and_recovers(tmp_path):
    import shutil

    package_dir = _heldout_eval_write_package(tmp_path / "pkg", _heldout_eval_default_splits())
    eval_path, results_path, gate_path = _adapter_consumption_eval_inputs(tmp_path)
    candidate_a = _adapter_consumption_candidate(
        tmp_path,
        package_dir,
        seed=42,
        name="a",
        eval_path=eval_path,
        results_path=results_path,
        gate_path=gate_path,
    )
    candidate_b = _adapter_consumption_candidate(
        tmp_path,
        package_dir,
        seed=43,
        name="b",
        eval_path=eval_path,
        results_path=results_path,
        gate_path=gate_path,
    )
    run_a = candidate_a["run"]
    run_b = candidate_b["run"]
    adapter_a_dir = candidate_a["adapter_dir"]
    adapter_a_id = run_a["adapter"]["adapter_id"]
    adapter_b_id = run_b["adapter"]["adapter_id"]
    registry = tmp_path / "registry"
    repo_root = Path(__file__).resolve().parents[1]

    # Register A → promote B → default rollback (previous) back to A.
    obs_loop.apply_adapter_gate(registry, candidate_a["run_dir"], candidate_a["report_path"], gate_path)
    obs_loop.apply_adapter_gate(registry, candidate_b["run_dir"], candidate_b["report_path"], gate_path)
    rolled = obs_loop.rollback_adapter(registry)
    assert rolled["active"]["adapter_id"] == adapter_a_id
    active_path = registry / "active.json"
    assert json.loads(active_path.read_text(encoding="utf-8"))["adapter_id"] == adapter_a_id

    record_a_path = registry / "adapters" / f"{adapter_a_id}.json"
    run_a_path = candidate_a["run_dir"] / "training_run.json"

    # guard --out already exists; fresh --out has a non-existent parent directory.
    guard_dir = tmp_path / "guards"
    guard_dir.mkdir(parents=True, exist_ok=True)
    guard_out = guard_dir / "active-guard.json"
    guard_out.write_bytes(b'{"guard": "keep-bytes"}\n')
    fresh_out = tmp_path / "fresh-out" / "nested" / "active.json"

    def expect_reject(code, label):
        guard_before = guard_out.read_bytes()
        tree_before = _adapter_consumption_tree(tmp_path)
        fingerprint_before = _adapter_consumption_fingerprint(
            registry, [("adapter-a", adapter_a_dir)]
        )
        with pytest.raises(obs_loop.TrainingLoopError) as api_exc:
            obs_loop.resolve_active_adapter(registry, guard_out)
        assert api_exc.value.code == code, f"{label}: {api_exc.value.code}"
        with pytest.raises(obs_loop.TrainingLoopError) as api_fresh_exc:
            obs_loop.resolve_active_adapter(registry, fresh_out)
        assert api_fresh_exc.value.code == code, f"{label}: fresh {api_fresh_exc.value.code}"
        for out_path, label_out in ((guard_out, "guard"), (fresh_out, "fresh")):
            cli = _adapter_consumption_run_cli(
                repo_root,
                [
                    "resolve-active-adapter",
                    "--registry",
                    str(registry),
                    "--out",
                    str(out_path),
                ],
            )
            assert cli.returncode == 1, f"{label}/{label_out}: {cli.stderr}"
            assert code in cli.stderr, f"{label}/{label_out}: {cli.stderr}"
            assert cli.stdout == "", f"{label}/{label_out}"
        assert guard_out.read_bytes() == guard_before, label
        assert not fresh_out.exists() and not fresh_out.parent.exists(), label
        assert (
            _adapter_consumption_fingerprint(registry, [("adapter-a", adapter_a_dir)])
            == fingerprint_before
        ), label
        assert _adapter_consumption_tree(tmp_path) == tree_before, label
        assert json.loads(active_path.read_text(encoding="utf-8"))["adapter_id"] == adapter_a_id, label

    # (1) missing files → ACTIVE_ADAPTER_MISSING (missing wins over digest drift)
    weights_path = adapter_a_dir / "weights.bin"
    weights_original = weights_path.read_bytes()
    weights_path.unlink()
    expect_reject("ACTIVE_ADAPTER_MISSING", "missing weights.bin")
    weights_path.write_bytes(weights_original)

    manifest_path = adapter_a_dir / "adapter_manifest.json"
    manifest_original = manifest_path.read_bytes()
    manifest_path.unlink()
    expect_reject("ACTIVE_ADAPTER_MISSING", "missing adapter_manifest.json")
    manifest_path.write_bytes(manifest_original)

    # (2) content / digest drift → ACTIVE_ADAPTER_MUTATED
    weights_path.write_bytes(weights_original + b"tampered")
    expect_reject("ACTIVE_ADAPTER_MUTATED", "weights content drift")
    weights_path.write_bytes(weights_original)

    extra_path = adapter_a_dir / "extra.bin"
    extra_path.write_bytes(b"unrecorded")
    expect_reject("ACTIVE_ADAPTER_MUTATED", "unrecorded file")
    extra_path.unlink()

    manifest_path.write_bytes(manifest_original + b" ")
    expect_reject("ACTIVE_ADAPTER_MUTATED", "manifest bytes drift")
    manifest_path.write_bytes(manifest_original)

    # (3) provenance / binding mismatches → ACTIVE_ADAPTER_PROVENANCE_MISMATCH
    record_original = record_a_path.read_bytes()
    record_doc = json.loads(record_original.decode("utf-8"))
    record_a_path.write_text(
        json.dumps({**record_doc, "base_model": "other/base-model"}, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    expect_reject("ACTIVE_ADAPTER_PROVENANCE_MISMATCH", "record base_model mismatch")
    record_a_path.write_bytes(record_original)

    alias_dir = tmp_path / "adapter-a-alias"
    shutil.copytree(adapter_a_dir, alias_dir)
    record_a_path.write_text(
        json.dumps(
            {**record_doc, "adapter_dir": str(alias_dir.resolve())},
            ensure_ascii=False,
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    expect_reject("ACTIVE_ADAPTER_PROVENANCE_MISMATCH", "record adapter_dir vs run mismatch")
    record_a_path.write_bytes(record_original)

    run_original = run_a_path.read_bytes()
    run_doc = json.loads(run_original.decode("utf-8"))
    run_a_path.write_text(
        json.dumps(
            {
                **run_doc,
                "adapter_provenance": {
                    **run_doc["adapter_provenance"],
                    "base_model": "other/base-model",
                },
            },
            ensure_ascii=False,
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    expect_reject("ACTIVE_ADAPTER_PROVENANCE_MISMATCH", "run adapter_provenance mismatch")
    run_a_path.write_bytes(run_original)

    active_original = active_path.read_bytes()
    active_doc = json.loads(active_original.decode("utf-8"))
    active_path.write_text(
        json.dumps({**active_doc, "base_model": "other/base-model"}, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    expect_reject("ACTIVE_ADAPTER_PROVENANCE_MISMATCH", "active base_model mismatch")
    active_path.write_bytes(active_original)

    # (4) legacy record without adapter_dir/run_dir → ACTIVE_ADAPTER_MISSING, no migration.
    old_registry = tmp_path / "registry-old"
    shutil.copytree(registry, old_registry)
    old_record_path = old_registry / "adapters" / f"{adapter_a_id}.json"
    old_record = json.loads(old_record_path.read_text(encoding="utf-8"))
    old_record.pop("adapter_dir", None)
    old_record.pop("run_dir", None)
    old_record_path.write_text(
        json.dumps(old_record, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    old_out = tmp_path / "old-out" / "active.json"
    with pytest.raises(obs_loop.TrainingLoopError) as legacy_exc:
        obs_loop.resolve_active_adapter(old_registry, old_out)
    assert legacy_exc.value.code == "ACTIVE_ADAPTER_MISSING"
    assert not old_out.exists() and not old_out.parent.exists()
    old_record_after = json.loads(old_record_path.read_text(encoding="utf-8"))
    assert "adapter_dir" not in old_record_after and "run_dir" not in old_record_after

    # (5) recovery: leave A tampered, resolve fails without moving active, explicit rollback to B resolves.
    weights_path.write_bytes(weights_original + b"tampered")
    with pytest.raises(obs_loop.TrainingLoopError) as tampered_a_exc:
        obs_loop.resolve_active_adapter(registry, tmp_path / "recovered-out" / "should-not-exist.json")
    assert tampered_a_exc.value.code == "ACTIVE_ADAPTER_MUTATED"
    assert not (tmp_path / "recovered-out").exists()
    assert json.loads(active_path.read_text(encoding="utf-8"))["adapter_id"] == adapter_a_id

    cli_rollback = _adapter_consumption_run_cli(
        repo_root,
        ["rollback-adapter", "--registry", str(registry), "--to", adapter_b_id],
    )
    assert cli_rollback.returncode == 0, cli_rollback.stderr
    assert json.loads(active_path.read_text(encoding="utf-8"))["adapter_id"] == adapter_b_id
    recovered_out = tmp_path / "recovered-out" / "active-b.json"
    doc_recovered = obs_loop.resolve_active_adapter(registry, recovered_out)
    assert doc_recovered["adapter_id"] == adapter_b_id
    assert (
        doc_recovered["verified_files_digest"]
        == doc_recovered["adapter_digest"]
        == run_b["adapter"]["adapter_digest"]
    )
    record_b = json.loads(
        (registry / "adapters" / f"{adapter_b_id}.json").read_text(encoding="utf-8")
    )
    assert doc_recovered["adapter_dir"] == record_b["adapter_dir"]
    assert recovered_out.exists()
    assert json.loads(recovered_out.read_text(encoding="utf-8")) == doc_recovered


# ---------------------------------------------------------------------------
# us-ability-training-eval-runner: run-eval external evaluator contract
# ---------------------------------------------------------------------------


def _eval_runner_fixture(root, *, seed=42, name="run"):
    """Ready package + admitted job + prebuilt adapter run + frozen eval set."""
    root = Path(root)
    package_dir = _heldout_eval_write_package(root / "pkg", _heldout_eval_default_splits())
    config = {
        "base_model": "Qwen/Qwen3-8B",
        "base_model_revision": "rev-eval-runner",
        "adapter_format": "peft-lora",
        "seed": seed,
    }
    job_dir = root / f"job-{name}"
    obs_loop.build_training_job(package_dir, config, job_dir)
    adapter_dir = root / f"adapter-{name}"
    adapter_dir.mkdir(parents=True, exist_ok=True)
    (adapter_dir / "adapter.json").write_text(
        obs_loop._canonical_json({"adapter": name, "seed": seed}) + "\n", encoding="utf-8"
    )
    (adapter_dir / "weights.bin").write_bytes(
        hashlib.sha256(f"weights-{name}-{seed}".encode("utf-8")).digest() * 2
    )
    manifest = {
        "schema": obs_loop.ADAPTER_MANIFEST_SCHEMA,
        "base_model": config["base_model"],
        "base_model_revision": config["base_model_revision"],
        "adapter_format": config["adapter_format"],
        "tokenizer": None,
        "tokenizer_revision": None,
        "peft_config": None,
    }
    (adapter_dir / "adapter_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    run_dir = root / f"run-{name}"
    obs_loop.run_training_job(job_dir, adapter_dir=adapter_dir, out_dir=run_dir)
    eval_dir = root / "eval-set"
    obs_loop.export_eval_set(package_dir, eval_dir)
    run_doc = json.loads((run_dir / "training_run.json").read_text(encoding="utf-8"))
    job_doc = json.loads((job_dir / "training_job.json").read_text(encoding="utf-8"))
    return {
        "root": root,
        "package_dir": package_dir,
        "job_dir": job_dir,
        "job_doc": job_doc,
        "adapter_dir": adapter_dir,
        "run_dir": run_dir,
        "run_doc": run_doc,
        "eval_dir": eval_dir,
    }


def _eval_runner_write_script(root, name, lines):
    script = Path(root) / f"evaluator_{name}.py"
    script.write_text("\n".join(["import json, os, pathlib, sys"] + lines + [""]), encoding="utf-8")
    return script


def _eval_runner_capture_script(root, name="capture"):
    """Evaluator that records the six BENCH_OBS_* variables then writes full results."""
    return _eval_runner_write_script(
        root,
        name,
        [
            "capture = pathlib.Path(sys.argv[1])",
            "keys = ['BENCH_OBS_RUN_DIR', 'BENCH_OBS_ADAPTER_DIR', 'BENCH_OBS_EVAL_SET_FILE', 'BENCH_OBS_RESULTS_FILE', 'BENCH_OBS_RUN_ID', 'BENCH_OBS_ADAPTER_ID']",
            "capture.write_text(json.dumps({k: os.environ.get(k) for k in keys}, ensure_ascii=False, sort_keys=True) + '\\n', encoding='utf-8')",
            "rows = [json.loads(line) for line in pathlib.Path(os.environ['BENCH_OBS_EVAL_SET_FILE']).read_text(encoding='utf-8').splitlines() if line.strip()]",
            "out = pathlib.Path(os.environ['BENCH_OBS_RESULTS_FILE'])",
            "out.write_text(''.join(json.dumps({'sample_key': row['sample_key'], 'metrics': {'accuracy': 1.0, 'faithfulness': 0.8}}, ensure_ascii=False, sort_keys=True) + '\\n' for row in rows), encoding='utf-8')",
        ],
    )


def _eval_runner_results_script(root, name="results"):
    """Mode-driven evaluator (argv[1]): ok/fail/sleep/nowrite/bad results/mutation modes."""
    return _eval_runner_write_script(
        root,
        name,
        [
            "mode = sys.argv[1]",
            "rows = [json.loads(line) for line in pathlib.Path(os.environ['BENCH_OBS_EVAL_SET_FILE']).read_text(encoding='utf-8').splitlines() if line.strip()]",
            "out = pathlib.Path(os.environ['BENCH_OBS_RESULTS_FILE'])",
            "adapter = pathlib.Path(os.environ['BENCH_OBS_ADAPTER_DIR'])",
            "def write_rows(payloads):",
            "    out.write_text(''.join(json.dumps(p, ensure_ascii=False, sort_keys=True) + '\\n' for p in payloads), encoding='utf-8')",
            "def ok_rows():",
            "    return [{'sample_key': row['sample_key'], 'metrics': {'accuracy': 1.0, 'faithfulness': 0.8}} for row in rows]",
            "if mode == 'ok':",
            "    write_rows(ok_rows())",
            "elif mode == 'fail':",
            "    sys.stderr.write('evaluator boom\\n')",
            "    raise SystemExit(3)",
            "elif mode == 'sleep':",
            "    import time",
            "    time.sleep(5)",
            "    write_rows(ok_rows())",
            "elif mode == 'nowrite':",
            "    pass",
            "elif mode == 'dup':",
            "    write_rows([{'sample_key': rows[0]['sample_key'], 'metrics': {'accuracy': 1.0}}, {'sample_key': rows[0]['sample_key'], 'metrics': {'accuracy': 0.5}}])",
            "elif mode == 'unknown':",
            "    write_rows([{'sample_key': 'unknown-key', 'metrics': {'accuracy': 1.0}}])",
            "elif mode == 'metric_str':",
            "    write_rows([{'sample_key': rows[0]['sample_key'], 'metrics': {'accuracy': 'high'}}])",
            "elif mode == 'metric_bool':",
            "    write_rows([{'sample_key': rows[0]['sample_key'], 'metrics': {'accuracy': True}}])",
            "elif mode == 'metric_nan':",
            "    out.write_text('{\"sample_key\": \"' + rows[0]['sample_key'] + '\", \"metrics\": {\"accuracy\": NaN}}\\n', encoding='utf-8')",
            "elif mode == 'missing_sample_null':",
            "    omitted = rows[1]['sample_key']",
            "    write_rows([{'sample_key': row['sample_key'], 'metrics': {'accuracy': 0.9, 'faithfulness': None}} for row in rows if row['sample_key'] != omitted])",
            "elif mode == 'mutate_append':",
            "    target = adapter / 'weights.bin'",
            "    target.write_bytes(target.read_bytes() + b'!')",
            "    write_rows(ok_rows())",
            "elif mode == 'mutate_add':",
            "    (adapter / 'extra.bin').write_bytes(b'unrecorded')",
            "    write_rows(ok_rows())",
            "elif mode == 'mutate_delete':",
            "    (adapter / 'adapter.json').unlink()",
            "    write_rows(ok_rows())",
            "elif mode == 'mutate_empty':",
            "    for child in list(adapter.iterdir()):",
            "        if child.is_file():",
            "            child.unlink()",
            "    write_rows(ok_rows())",
            "else:",
            "    raise SystemExit('unknown mode: ' + mode)",
        ],
    )


def _eval_runner_command(script, *extra):
    import shlex
    import sys

    return shlex.join([sys.executable, str(script), *[str(item) for item in extra]])


def test_eval_runner_success_env_binding_report_and_determinism(tmp_path):
    import shlex
    import sys

    repo_root = Path(__file__).resolve().parents[1]
    fixture = _eval_runner_fixture(tmp_path / "fx", seed=42)
    run_dir = fixture["run_dir"]
    eval_dir = fixture["eval_dir"]
    run_doc = fixture["run_doc"]

    # run record increments package_dir (canonical absolute path, same as job package_dir)
    assert run_doc["package_dir"] == str(fixture["package_dir"].resolve())
    assert run_doc["package_dir"] == fixture["job_doc"]["package_dir"]

    capture = tmp_path / "env-capture.json"
    capture_script = _eval_runner_capture_script(tmp_path)
    cmd = _eval_runner_command(capture_script, capture)
    argv = shlex.split(cmd)

    out_a = tmp_path / "out-a"
    result = obs_loop.run_eval(run_dir, eval_dir, cmd, "probe-fixture-evaluator", out_a)

    eval_run_path = out_a / "eval_run.json"
    report_path = out_a / "eval_report.json"
    results_path = out_a / "eval_results.jsonl"
    assert eval_run_path.exists() and report_path.exists() and results_path.exists()

    raw = eval_run_path.read_bytes()
    doc = json.loads(raw.decode("utf-8"))
    expected_keys = {
        "schema",
        "eval_run_id",
        "run_id",
        "adapter_id",
        "adapter_digest",
        "package_id",
        "dataset_id",
        "eval_set_digest",
        "eval_set_manifest_sha256",
        "evaluator_label",
        "command_digest",
        "results_digest",
        "report_id",
        "evaluator",
        "policy",
    }
    assert set(doc.keys()) == expected_keys and len(doc) == 15
    assert raw == (
        json.dumps(doc, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    ).encode("utf-8")
    assert doc["schema"] == obs_loop.EVAL_RUN_SCHEMA == "bench-observation-eval-run.v1"

    manifest_raw = (eval_dir / "eval_set_manifest.json").read_bytes()
    manifest = json.loads(manifest_raw.decode("utf-8"))
    report_raw = report_path.read_bytes()
    report = json.loads(report_raw.decode("utf-8"))

    assert doc["run_id"] == run_doc["run_id"]
    assert doc["adapter_id"] == run_doc["adapter"]["adapter_id"]
    assert doc["adapter_digest"] == run_doc["adapter"]["adapter_digest"]
    assert doc["package_id"] == run_doc["package"]["package_id"]
    assert doc["dataset_id"] == run_doc["package"]["dataset_id"]
    assert doc["eval_set_digest"] == manifest["eval_set"]["digest"] == report["eval_set"]["digest"]
    assert doc["eval_set_manifest_sha256"] == hashlib.sha256(manifest_raw).hexdigest()
    assert doc["evaluator_label"] == "probe-fixture-evaluator"
    assert doc["command_digest"] == obs_loop._sha256_text(obs_loop._canonical_json(argv))
    assert doc["results_digest"] == hashlib.sha256(results_path.read_bytes()).hexdigest()
    assert doc["report_id"] == report["report_id"]
    assert doc["evaluator"] == {
        "mode": "command",
        "command": argv,
        "label": "probe-fixture-evaluator",
        "exit_code": 0,
    }
    assert isinstance(doc["policy"], dict) and set(doc["policy"].keys()) == {
        "scope",
        "inputs",
        "integrity",
        "identity",
    }
    core = {
        key: doc[key]
        for key in (
            "run_id",
            "adapter_id",
            "adapter_digest",
            "package_id",
            "dataset_id",
            "eval_set_digest",
            "eval_set_manifest_sha256",
            "evaluator_label",
            "command_digest",
            "results_digest",
            "report_id",
        )
    }
    expected_eval_run_id = "obs-evalrun-" + hashlib.sha256(
        json.dumps(
            {"schema": obs_loop.EVAL_RUN_SCHEMA, **core},
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()[:16]
    assert doc["eval_run_id"] == expected_eval_run_id

    # evaluator received the six contract variables with resolved absolute paths
    captured = json.loads(capture.read_text(encoding="utf-8"))
    assert run_doc["adapter_dir"] == str(fixture["adapter_dir"].resolve())
    assert captured == {
        "BENCH_OBS_RUN_DIR": str(run_dir.resolve()),
        "BENCH_OBS_ADAPTER_DIR": str(fixture["adapter_dir"].resolve()),
        "BENCH_OBS_EVAL_SET_FILE": str(eval_dir.resolve() / "eval_set.jsonl"),
        "BENCH_OBS_RESULTS_FILE": str(results_path.resolve()),
        "BENCH_OBS_RUN_ID": run_doc["run_id"],
        "BENCH_OBS_ADAPTER_ID": run_doc["adapter"]["adapter_id"],
    }

    # returned paths exist on the returned payload only, never inside eval_run.json
    assert result["eval_run_path"] == str(eval_run_path.resolve())
    assert result["report_path"] == str(report_path.resolve())
    assert result["results_path"] == str(results_path.resolve())
    assert "eval_run_path" not in doc and "report_path" not in doc and "results_path" not in doc

    # report contract: same report_id and fields as build-eval-report, plus eval_run_id
    assert report["schema"] == obs_loop.EVAL_REPORT_SCHEMA
    assert report["eval_run_id"] == doc["eval_run_id"]
    assert report["missing_sample_count"] == 0
    assert report["missing_sample_keys"] == []
    assert report["sample_count"] == 3 and report["result_count"] == 3

    direct = obs_loop.build_eval_report(
        run_dir, eval_dir, results_path, tmp_path / "direct-report.json"
    )
    direct_doc = {key: value for key, value in direct.items() if key != "report_path"}
    assert direct_doc["report_id"] == report["report_id"]
    assert direct_doc == {key: value for key, value in report.items() if key != "eval_run_id"}

    # deterministic rerun: eval_run.json and eval_report.json are byte-identical
    out_b = tmp_path / "out-b"
    obs_loop.run_eval(run_dir, eval_dir, cmd, "probe-fixture-evaluator", out_b)
    assert (out_b / "eval_run.json").read_bytes() == raw
    assert (out_b / "eval_report.json").read_bytes() == report_raw

    # CLI surface: flags and stdout payload
    help_result = _adapter_consumption_run_cli(repo_root, ["run-eval", "--help"])
    assert help_result.returncode == 0, help_result.stderr
    for flag in (
        "--run",
        "--eval-set",
        "--evaluator-command",
        "--evaluator-label",
        "--out",
        "--timeout",
    ):
        assert flag in help_result.stdout

    out_cli = tmp_path / "out-cli"
    cli = _adapter_consumption_run_cli(
        repo_root,
        [
            "run-eval",
            "--run",
            str(run_dir),
            "--eval-set",
            str(eval_dir),
            "--evaluator-command",
            cmd,
            "--evaluator-label",
            "probe-fixture-evaluator",
            "--out",
            str(out_cli),
        ],
    )
    assert cli.returncode == 0, cli.stderr
    payload = json.loads(cli.stdout)
    assert set(payload.keys()) == expected_keys | {
        "eval_run_path",
        "report_path",
        "results_path",
    }
    assert payload["eval_run_id"] == doc["eval_run_id"]
    assert payload["eval_run_path"] == str((out_cli / "eval_run.json").resolve())
    assert payload["report_path"] == str((out_cli / "eval_report.json").resolve())
    assert payload["results_path"] == str((out_cli / "eval_results.jsonl").resolve())
    assert (out_cli / "eval_run.json").read_bytes() == raw

    # --run may point at training_run.json itself; env RUN_DIR is still the run directory
    capture_file = tmp_path / "env-capture-file.json"
    cmd_file = _eval_runner_command(capture_script, capture_file)
    out_file = tmp_path / "out-file"
    obs_loop.run_eval(
        run_dir / "training_run.json", eval_dir, cmd_file, "probe-fixture-evaluator", out_file
    )
    captured_file = json.loads(capture_file.read_text(encoding="utf-8"))
    assert captured_file["BENCH_OBS_RUN_DIR"] == str(run_dir.resolve())
    assert (out_file / "eval_run.json").exists() and (out_file / "eval_report.json").exists()


def test_eval_runner_preflight_rejects_without_starting_evaluator(tmp_path):
    import shutil

    repo_root = Path(__file__).resolve().parents[1]
    fixture = _eval_runner_fixture(tmp_path / "fx", seed=42)
    run_dir = fixture["run_dir"]
    eval_dir = fixture["eval_dir"]
    run_doc = fixture["run_doc"]

    marker = tmp_path / "evaluator-started.marker"
    marker_script = _eval_runner_write_script(
        tmp_path,
        "marker",
        ["pathlib.Path(sys.argv[1]).write_text('started', encoding='utf-8')"],
    )
    marker_cmd = _eval_runner_command(marker_script, marker)

    def run_cli(args, *, code, needle):
        if marker.exists():
            marker.unlink()
        proc = _adapter_consumption_run_cli(repo_root, args)
        assert proc.returncode == code, (args, proc.returncode, proc.stderr)
        assert needle in proc.stderr, (args, proc.stderr)
        assert not marker.exists(), f"evaluator must not start for {needle}"
        return proc

    def write_run_copy(name, mutate):
        doc = json.loads(json.dumps(run_doc))
        mutate(doc)
        copy_dir = tmp_path / name
        copy_dir.mkdir(parents=True, exist_ok=True)
        (copy_dir / "training_run.json").write_text(
            json.dumps(doc, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        return copy_dir

    # USAGE (exit 2): blank command, blank label, --out pointing at an existing file
    for index, (bad_cmd, bad_label) in enumerate(
        [("   ", "probe-marker"), (marker_cmd, "   ")]
    ):
        out_dir = tmp_path / f"out-usage-{index}"
        run_cli(
            [
                "run-eval",
                "--run",
                str(run_dir),
                "--eval-set",
                str(eval_dir),
                "--evaluator-command",
                bad_cmd,
                "--evaluator-label",
                bad_label,
                "--out",
                str(out_dir),
            ],
            code=2,
            needle="USAGE",
        )
        assert not out_dir.exists()
    out_is_file = tmp_path / "out-is-file"
    out_is_file.write_text("occupied", encoding="utf-8")
    run_cli(
        [
            "run-eval",
            "--run",
            str(run_dir),
            "--eval-set",
            str(eval_dir),
            "--evaluator-command",
            marker_cmd,
            "--evaluator-label",
            "probe-marker",
            "--out",
            str(out_is_file),
        ],
        code=2,
        needle="USAGE",
    )
    assert out_is_file.read_text(encoding="utf-8") == "occupied"
    with pytest.raises(obs_loop.TrainingLoopError) as usage_exc:
        obs_loop.run_eval(run_dir, eval_dir, "", "label", tmp_path / "out-fn-usage")
    assert usage_exc.value.code == "USAGE"
    with pytest.raises(obs_loop.TrainingLoopError) as usage_exc2:
        obs_loop.run_eval(run_dir, eval_dir, marker_cmd, "  ", tmp_path / "out-fn-usage2")
    assert usage_exc2.value.code == "USAGE"
    assert not (tmp_path / "out-fn-usage").exists()
    assert not (tmp_path / "out-fn-usage2").exists()

    # RUN_MISSING / RUN_INVALID
    out_missing_run = tmp_path / "out-missing-run"
    run_cli(
        [
            "run-eval",
            "--run",
            str(tmp_path / "no-such-run"),
            "--eval-set",
            str(eval_dir),
            "--evaluator-command",
            marker_cmd,
            "--evaluator-label",
            "probe-marker",
            "--out",
            str(out_missing_run),
        ],
        code=1,
        needle="RUN_MISSING",
    )
    assert not out_missing_run.exists()
    bad_schema = write_run_copy(
        "run-bad-schema", lambda d: d.update({"schema": "bench-observation-training-run.v0"})
    )
    out_bad_schema = tmp_path / "out-bad-schema"
    run_cli(
        [
            "run-eval",
            "--run",
            str(bad_schema),
            "--eval-set",
            str(eval_dir),
            "--evaluator-command",
            marker_cmd,
            "--evaluator-label",
            "probe-marker",
            "--out",
            str(out_bad_schema),
        ],
        code=1,
        needle="RUN_INVALID",
    )
    assert not out_bad_schema.exists()

    # PACKAGE_DIR_MISSING: deleted key or blank string
    for suffix, mutator in (
        ("missing", lambda d: d.pop("package_dir", None)),
        ("blank", lambda d: d.update({"package_dir": "   "})),
    ):
        copy_dir = write_run_copy(f"run-pkg-{suffix}", mutator)
        out_dir = tmp_path / f"out-pkg-{suffix}"
        run_cli(
            [
                "run-eval",
                "--run",
                str(copy_dir),
                "--eval-set",
                str(eval_dir),
                "--evaluator-command",
                marker_cmd,
                "--evaluator-label",
                "probe-marker",
                "--out",
                str(out_dir),
            ],
            code=1,
            needle="PACKAGE_DIR_MISSING",
        )
        assert not out_dir.exists()

    # ADAPTER_MISSING / ADAPTER_EMPTY / ADAPTER_MUTATED
    missing_adapter_run = write_run_copy(
        "run-adapter-missing", lambda d: d.update({"adapter_dir": str(tmp_path / "no-such-adapter")})
    )
    out_adapter_missing = tmp_path / "out-adapter-missing"
    run_cli(
        [
            "run-eval",
            "--run",
            str(missing_adapter_run),
            "--eval-set",
            str(eval_dir),
            "--evaluator-command",
            marker_cmd,
            "--evaluator-label",
            "probe-marker",
            "--out",
            str(out_adapter_missing),
        ],
        code=1,
        needle="ADAPTER_MISSING",
    )
    assert not out_adapter_missing.exists()
    empty_adapter = tmp_path / "empty-adapter"
    empty_adapter.mkdir()
    empty_adapter_run = write_run_copy(
        "run-adapter-empty", lambda d: d.update({"adapter_dir": str(empty_adapter)})
    )
    out_adapter_empty = tmp_path / "out-adapter-empty"
    run_cli(
        [
            "run-eval",
            "--run",
            str(empty_adapter_run),
            "--eval-set",
            str(eval_dir),
            "--evaluator-command",
            marker_cmd,
            "--evaluator-label",
            "probe-marker",
            "--out",
            str(out_adapter_empty),
        ],
        code=1,
        needle="ADAPTER_EMPTY",
    )
    assert not out_adapter_empty.exists()
    mutated_fixture = _eval_runner_fixture(tmp_path / "fx-mutated", seed=43)
    weights = mutated_fixture["adapter_dir"] / "weights.bin"
    weights.write_bytes(weights.read_bytes() + b"tampered")
    out_mutated = tmp_path / "out-adapter-mutated"
    run_cli(
        [
            "run-eval",
            "--run",
            str(mutated_fixture["run_dir"]),
            "--eval-set",
            str(mutated_fixture["eval_dir"]),
            "--evaluator-command",
            marker_cmd,
            "--evaluator-label",
            "probe-marker",
            "--out",
            str(out_mutated),
        ],
        code=1,
        needle="ADAPTER_MUTATED",
    )
    assert not out_mutated.exists()
    extra_fixture = _eval_runner_fixture(tmp_path / "fx-extra", seed=44)
    (extra_fixture["adapter_dir"] / "extra.bin").write_bytes(b"unrecorded")
    out_extra = tmp_path / "out-adapter-extra"
    run_cli(
        [
            "run-eval",
            "--run",
            str(extra_fixture["run_dir"]),
            "--eval-set",
            str(extra_fixture["eval_dir"]),
            "--evaluator-command",
            marker_cmd,
            "--evaluator-label",
            "probe-marker",
            "--out",
            str(out_extra),
        ],
        code=1,
        needle="ADAPTER_MUTATED",
    )
    assert not out_extra.exists()

    # PACKAGE_INVALID: package_dir missing manifest dir, and validate-package failure
    broken_pkg = tmp_path / "broken-package"
    broken_pkg.mkdir()
    pkg_missing_run = write_run_copy(
        "run-pkg-invalid-missing", lambda d: d.update({"package_dir": str(broken_pkg)})
    )
    out_pkg_invalid = tmp_path / "out-pkg-invalid"
    run_cli(
        [
            "run-eval",
            "--run",
            str(pkg_missing_run),
            "--eval-set",
            str(eval_dir),
            "--evaluator-command",
            marker_cmd,
            "--evaluator-label",
            "probe-marker",
            "--out",
            str(out_pkg_invalid),
        ],
        code=1,
        needle="PACKAGE_INVALID",
    )
    assert not out_pkg_invalid.exists()
    tampered_pkg = tmp_path / "tampered-package"
    shutil.copytree(fixture["package_dir"], tampered_pkg)
    test_split = tampered_pkg / "splits" / "test.jsonl"
    test_split.write_bytes(test_split.read_bytes() + b" ")
    pkg_broken_run = write_run_copy(
        "run-pkg-invalid-tampered", lambda d: d.update({"package_dir": str(tampered_pkg)})
    )
    out_pkg_broken = tmp_path / "out-pkg-broken"
    run_cli(
        [
            "run-eval",
            "--run",
            str(pkg_broken_run),
            "--eval-set",
            str(eval_dir),
            "--evaluator-command",
            marker_cmd,
            "--evaluator-label",
            "probe-marker",
            "--out",
            str(out_pkg_broken),
        ],
        code=1,
        needle="PACKAGE_INVALID",
    )
    assert not out_pkg_broken.exists()

    # EVAL_SET_LEAKAGE: train key and validation key injected into the frozen eval set
    for suffix, leak_key in (("train", "train-1"), ("validation", "val-1")):
        leak_dir = tmp_path / f"eval-leak-{suffix}"
        shutil.copytree(eval_dir, leak_dir)
        rows = [
            json.loads(line)
            for line in (leak_dir / "eval_set.jsonl").read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        rows[0]["sample_key"] = leak_key
        (leak_dir / "eval_set.jsonl").write_text(
            "".join(
                json.dumps(row, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
                for row in rows
            ),
            encoding="utf-8",
        )
        out_leak = tmp_path / f"out-leak-{suffix}"
        run_cli(
            [
                "run-eval",
                "--run",
                str(run_dir),
                "--eval-set",
                str(leak_dir),
                "--evaluator-command",
                marker_cmd,
                "--evaluator-label",
                "probe-marker",
                "--out",
                str(out_leak),
            ],
            code=1,
            needle="EVAL_SET_LEAKAGE",
        )
        assert not out_leak.exists()

    # EVAL_SET_INVALID (exit 2): tampered manifest digest and a file passed as --eval-set
    tamper_dir = tmp_path / "eval-tampered"
    shutil.copytree(eval_dir, tamper_dir)
    manifest_path = tamper_dir / "eval_set_manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["eval_set"]["digest"] = "0" * 64
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    out_tamper = tmp_path / "out-eval-tampered"
    run_cli(
        [
            "run-eval",
            "--run",
            str(run_dir),
            "--eval-set",
            str(tamper_dir),
            "--evaluator-command",
            marker_cmd,
            "--evaluator-label",
            "probe-marker",
            "--out",
            str(out_tamper),
        ],
        code=2,
        needle="EVAL_SET_INVALID",
    )
    assert not out_tamper.exists()
    out_file_eval = tmp_path / "out-eval-file"
    run_cli(
        [
            "run-eval",
            "--run",
            str(run_dir),
            "--eval-set",
            str(eval_dir / "eval_set.jsonl"),
            "--evaluator-command",
            marker_cmd,
            "--evaluator-label",
            "probe-marker",
            "--out",
            str(out_file_eval),
        ],
        code=2,
        needle="EVAL_SET_INVALID",
    )
    assert not out_file_eval.exists()


def test_eval_runner_failures_tamper_invalid_results_and_missing_sample_gate(tmp_path):
    repo_root = Path(__file__).resolve().parents[1]
    fixture = _eval_runner_fixture(tmp_path / "fx", seed=42)
    run_dir = fixture["run_dir"]
    eval_dir = fixture["eval_dir"]
    script = _eval_runner_results_script(tmp_path)

    def cmd_for(mode):
        return _eval_runner_command(script, mode)

    guard_out = tmp_path / "guard-out"
    guard_out.mkdir()
    guard_run = guard_out / "eval_run.json"
    guard_report = guard_out / "eval_report.json"
    guard_run_bytes = b'{"guard": "eval_run"}\n'
    guard_report_bytes = b'{"guard": "eval_report"}\n'
    guard_run.write_bytes(guard_run_bytes)
    guard_report.write_bytes(guard_report_bytes)

    def cli_run(mode, out_dir, *, extra=None):
        args = [
            "run-eval",
            "--run",
            str(run_dir),
            "--eval-set",
            str(eval_dir),
            "--evaluator-command",
            cmd_for(mode),
            "--evaluator-label",
            "probe-results",
            "--out",
            str(out_dir),
        ]
        if extra:
            args = args + extra
        return _adapter_consumption_run_cli(repo_root, args)

    # EVALUATOR_FAILED: non-zero exit leaves guard files untouched; fresh out gets no artifacts
    failed = cli_run("fail", guard_out)
    assert failed.returncode == 1
    assert "EVALUATOR_FAILED" in failed.stderr and '"exit_code": 3' in failed.stderr
    assert guard_run.read_bytes() == guard_run_bytes
    assert guard_report.read_bytes() == guard_report_bytes
    out_fail = tmp_path / "out-fail"
    assert cli_run("fail", out_fail).returncode == 1
    assert not (out_fail / "eval_run.json").exists()
    assert not (out_fail / "eval_report.json").exists()
    with pytest.raises(obs_loop.TrainingLoopError) as fail_exc:
        obs_loop.run_eval(run_dir, eval_dir, cmd_for("fail"), "probe-results", tmp_path / "out-fail-fn")
    assert fail_exc.value.code == "EVALUATOR_FAILED"
    assert fail_exc.value.details["exit_code"] == 3
    assert "evaluator boom" in fail_exc.value.details["stderr"]
    out_timeout = tmp_path / "out-timeout"
    timed = cli_run("sleep", out_timeout, extra=["--timeout", "0.3"])
    assert timed.returncode == 1 and "EVALUATOR_FAILED" in timed.stderr
    assert not (out_timeout / "eval_run.json").exists()
    assert not (out_timeout / "eval_report.json").exists()

    # EVAL_RESULTS_INVALID (exit 2): duplicate/unknown sample_key, illegal metrics, missing results
    for mode in ("dup", "unknown", "metric_str", "metric_bool", "metric_nan"):
        out_dir = tmp_path / f"out-invalid-{mode}"
        proc = cli_run(mode, out_dir)
        assert proc.returncode == 2, (mode, proc.stderr)
        assert "EVAL_RESULTS_INVALID" in proc.stderr, (mode, proc.stderr)
        assert not (out_dir / "eval_run.json").exists()
        assert not (out_dir / "eval_report.json").exists()
    out_nowrite = tmp_path / "out-nowrite"
    out_nowrite.mkdir()
    stale_results = out_nowrite / "eval_results.jsonl"
    stale_results.write_text(
        "".join(
            json.dumps({"sample_key": key, "metrics": {"accuracy": 1.0}}, sort_keys=True) + "\n"
            for key in ("test-a", "test-b", "test-c")
        ),
        encoding="utf-8",
    )
    proc_nowrite = cli_run("nowrite", out_nowrite)
    assert proc_nowrite.returncode == 2 and "EVAL_RESULTS_INVALID" in proc_nowrite.stderr
    assert not stale_results.exists()
    assert not (out_nowrite / "eval_run.json").exists()
    assert not (out_nowrite / "eval_report.json").exists()

    # ADAPTER_MUTATED: evaluator mutates the adapter during evaluation; guard files untouched
    for index, mode in enumerate(("mutate_append", "mutate_add", "mutate_delete", "mutate_empty")):
        mut_fixture = _eval_runner_fixture(tmp_path / f"fx-{mode}", seed=50 + index)
        mut_guard = tmp_path / f"guard-{mode}"
        mut_guard.mkdir()
        (mut_guard / "eval_run.json").write_bytes(guard_run_bytes)
        (mut_guard / "eval_report.json").write_bytes(guard_report_bytes)
        proc = _adapter_consumption_run_cli(
            repo_root,
            [
                "run-eval",
                "--run",
                str(mut_fixture["run_dir"]),
                "--eval-set",
                str(mut_fixture["eval_dir"]),
                "--evaluator-command",
                cmd_for(mode),
                "--evaluator-label",
                "probe-results",
                "--out",
                str(mut_guard),
            ],
        )
        assert proc.returncode == 1, (mode, proc.stderr)
        assert "ADAPTER_MUTATED" in proc.stderr, (mode, proc.stderr)
        assert (mut_guard / "eval_run.json").read_bytes() == guard_run_bytes
        assert (mut_guard / "eval_report.json").read_bytes() == guard_report_bytes

    # compliant results with a missing sample: explicit missing counts/keys, null semantics, gate rejects
    out_missing = tmp_path / "out-missing-sample"
    ok_missing = cli_run("missing_sample_null", out_missing)
    assert ok_missing.returncode == 0, ok_missing.stderr
    report = json.loads((out_missing / "eval_report.json").read_text(encoding="utf-8"))
    eval_run_doc = json.loads((out_missing / "eval_run.json").read_text(encoding="utf-8"))
    assert report["missing_sample_count"] == 1
    assert report["missing_sample_keys"] == ["test-b"]
    assert report["sample_count"] == 3 and report["result_count"] == 2
    assert report["metrics"]["accuracy"] == {"value": 0.9, "n": 2, "null": 0, "absent": 0}
    assert report["metrics"]["faithfulness"] == {"value": None, "n": 0, "null": 2, "absent": 0}
    smoke_100 = report["by_ability"]["local-ops-smoke@1.0.0"]
    assert smoke_100["samples"] == 1 and smoke_100["results"] == 0
    assert smoke_100["metrics"]["faithfulness"]["value"] is None
    assert smoke_100["metrics"]["faithfulness"]["n"] == 0
    assert report["eval_run_id"] == eval_run_doc["eval_run_id"]

    gate_null = tmp_path / "gate-null.json"
    gate_null.write_text(
        json.dumps(
            {"metrics": {"faithfulness": {"min": 0.5}}, "min_samples_per_ability": 1},
            ensure_ascii=False,
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    registry = tmp_path / "registry"
    blocked = obs_loop.apply_adapter_gate(registry, run_dir, out_missing / "eval_report.json", gate_null)
    assert blocked["passed"] is False and blocked["applied"] is False
    reasons = blocked["gate"]["reasons"]
    overall_missing = [
        reason
        for reason in reasons
        if reason["code"] == "metric_missing"
        and reason["scope"] == "overall"
        and reason["metric"] == "faithfulness"
    ]
    assert overall_missing, reasons
    ability_missing = sorted(
        reason["scope"]
        for reason in reasons
        if reason["code"] == "ability_metric_missing" and reason["metric"] == "faithfulness"
    )
    assert ability_missing == [
        "ability:ability-alpha@1.0.0",
        "ability:local-ops-smoke@1.0.0",
        "ability:local-ops-smoke@1.0.1",
    ]
    assert not (registry / "active.json").exists()
    adapters_dir = registry / "adapters"
    assert not adapters_dir.exists() or not list(adapters_dir.glob("*.json"))
    audit_lines = (registry / "audit.jsonl").read_text(encoding="utf-8").splitlines()
    assert json.loads(audit_lines[-1])["event"] == "promotion_blocked"
    blocked_again = obs_loop.apply_adapter_gate(
        registry, run_dir, out_missing / "eval_report.json", gate_null
    )
    assert blocked_again["passed"] is False and not (registry / "active.json").exists()

    # gate pass path: registry record digest binds the run-eval report including eval_run_id
    out_ok = tmp_path / "out-ok"
    ok_full = cli_run("ok", out_ok)
    assert ok_full.returncode == 0, ok_full.stderr
    report_ok = json.loads((out_ok / "eval_report.json").read_text(encoding="utf-8"))
    assert report_ok["missing_sample_count"] == 0 and "eval_run_id" in report_ok
    gate_pass = tmp_path / "gate-pass.json"
    gate_pass.write_text(
        json.dumps(
            {"metrics": {"accuracy": {"min": 0.45}}, "min_samples_per_ability": 1},
            ensure_ascii=False,
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    registry_pass = tmp_path / "registry-pass"
    passed = obs_loop.apply_adapter_gate(
        registry_pass, run_dir, out_ok / "eval_report.json", gate_pass
    )
    assert passed["passed"] is True and passed["applied"] is True
    adapter_id = fixture["run_doc"]["adapter"]["adapter_id"]
    record = json.loads(
        (registry_pass / "adapters" / f"{adapter_id}.json").read_text(encoding="utf-8")
    )
    assert record["eval_report_id"] == report_ok["report_id"]
    assert record["eval_report_digest"] == hashlib.sha256(
        obs_loop._canonical_json(report_ok).encode("utf-8")
    ).hexdigest()
    without_eval_run_id = {k: v for k, v in report_ok.items() if k != "eval_run_id"}
    assert record["eval_report_digest"] != hashlib.sha256(
        obs_loop._canonical_json(without_eval_run_id).encode("utf-8")
    ).hexdigest()
    assert obs_loop.registry_status(registry_pass)["valid"] is True

    # deterministic rerun reproduces the same report_id / eval_run_id and byte-identical eval_run.json
    out_r1 = tmp_path / "out-r1"
    out_r2 = tmp_path / "out-r2"
    assert cli_run("ok", out_r1).returncode == 0
    assert cli_run("ok", out_r2).returncode == 0
    eval_run_1 = json.loads((out_r1 / "eval_run.json").read_text(encoding="utf-8"))
    eval_run_2 = json.loads((out_r2 / "eval_run.json").read_text(encoding="utf-8"))
    report_1 = json.loads((out_r1 / "eval_report.json").read_text(encoding="utf-8"))
    report_2 = json.loads((out_r2 / "eval_report.json").read_text(encoding="utf-8"))
    assert eval_run_1["report_id"] == eval_run_2["report_id"] == report_1["report_id"]
    assert eval_run_1["eval_run_id"] == eval_run_2["eval_run_id"]
    assert (out_r1 / "eval_run.json").read_bytes() == (out_r2 / "eval_run.json").read_bytes()
    for key in (
        "run_id",
        "adapter_id",
        "adapter_digest",
        "eval_set_digest",
        "eval_set_manifest_sha256",
    ):
        assert eval_run_1[key] == eval_run_2[key] == report_1[key]
    assert eval_run_1["command_digest"] == eval_run_2["command_digest"]
    assert eval_run_1["results_digest"] == eval_run_2["results_digest"]
    assert (out_r1 / "eval_report.json").read_bytes() == (out_r2 / "eval_report.json").read_bytes()


def test_eval_runner_training_run_records_package_dir(tmp_path):
    fixture = _eval_runner_fixture(tmp_path / "fx", seed=42)
    run_doc = fixture["run_doc"]
    job_doc = fixture["job_doc"]
    adapter = run_doc["adapter"]
    assert run_doc["package_dir"] == str(fixture["package_dir"].resolve())
    assert run_doc["package_dir"] == job_doc["package_dir"]
    # existing ids and formulas are unchanged by the added field
    assert adapter["adapter_id"] == "obs-adapter-" + adapter["adapter_digest"][:16]
    expected_run_id = "obs-run-" + obs_loop._sha256_text(
        obs_loop._canonical_json(
            {
                "schema": obs_loop.TRAINING_RUN_SCHEMA,
                "job_id": run_doc["job_id"],
                "adapter_digest": adapter["adapter_digest"],
            }
        )
    )[:16]
    assert run_doc["run_id"] == expected_run_id
    # old records without package_dir stay untouched on disk and only run-eval rejects them
    run_doc_copy = json.loads(json.dumps(run_doc))
    run_doc_copy.pop("package_dir")
    old_run_dir = tmp_path / "old-run"
    old_run_dir.mkdir()
    (old_run_dir / "training_run.json").write_text(
        json.dumps(run_doc_copy, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    with pytest.raises(obs_loop.TrainingLoopError) as exc:
        obs_loop.run_eval(
            old_run_dir,
            fixture["eval_dir"],
            _eval_runner_command(
                _eval_runner_write_script(tmp_path, "noop", ["pass"])
            ),
            "probe-old-record",
            tmp_path / "out-old-run",
        )
    assert exc.value.code == "PACKAGE_DIR_MISSING"
    assert exc.value.details == {"run_id": run_doc["run_id"]}
    assert not (tmp_path / "out-old-run").exists()


# ---------------------------------------------------------------------------
# Training-loop read-only index + HTTP read-only surface
# ---------------------------------------------------------------------------


def _training_loop_index_cli(root, out, *, repo_root=None):
    import subprocess
    import sys

    repo_root = repo_root or Path(__file__).resolve().parents[1]
    return subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "index-training-loop",
            "--root",
            str(root),
            "--out",
            str(out),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )


def _training_loop_index_fixture(tmp_path, *, name="loop", seed=42):
    """Complete loop root: job, run, frozen eval set, eval run, report, gate, adapter, registry."""
    base = _eval_runner_fixture(tmp_path / name, seed=seed)
    root = base["root"]
    script = _eval_runner_write_script(
        tmp_path,
        f"index_{name}_results",
        [
            "rows = [json.loads(line) for line in pathlib.Path(os.environ['BENCH_OBS_EVAL_SET_FILE']).read_text(encoding='utf-8').splitlines() if line.strip()]",
            "out = pathlib.Path(os.environ['BENCH_OBS_RESULTS_FILE'])",
            "out.write_text(''.join(json.dumps({'sample_key': row['sample_key'], 'metrics': {'accuracy': 1.0, 'faithfulness': 0.8}}, ensure_ascii=False, sort_keys=True) + '\\n' for row in rows), encoding='utf-8')",
        ],
    )
    eval_out_dir = root / "eval-out"
    obs_loop.run_eval(
        base["run_dir"],
        base["eval_dir"],
        _eval_runner_command(script),
        "index-fixture-evaluator",
        eval_out_dir,
    )
    gate_config_path = tmp_path / f"gate-config-{name}.json"
    gate_config_path.write_text(
        json.dumps({"metrics": {"accuracy": {"min": 0.5}}, "min_samples_per_ability": 1}),
        encoding="utf-8",
    )
    registry_dir = root / "registry"
    applied = obs_loop.apply_adapter_gate(
        registry_dir,
        base["run_dir"],
        eval_out_dir / "eval_report.json",
        gate_config_path,
    )
    assert applied["passed"] is True
    return {
        **base,
        "eval_out_dir": eval_out_dir,
        "eval_run_path": eval_out_dir / "eval_run.json",
        "eval_report_path": eval_out_dir / "eval_report.json",
        "eval_run_doc": json.loads((eval_out_dir / "eval_run.json").read_text(encoding="utf-8")),
        "report_doc": json.loads((eval_out_dir / "eval_report.json").read_text(encoding="utf-8")),
        "registry_dir": registry_dir,
        "gate_config_path": gate_config_path,
        "applied": applied,
    }


def _training_loop_tree(root):
    root = Path(root)
    files = {}
    dirs = []
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            continue
        if path.is_dir():
            dirs.append(path.relative_to(root).as_posix())
        elif path.is_file():
            files[path.relative_to(root).as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
    return {"files": files, "dirs": sorted(dirs)}


def _training_loop_entry(doc, kind, artifact_id=None):
    matches = [
        entry
        for entry in doc["artifacts"]
        if entry["kind"] == kind and (artifact_id is None or entry["id"] == artifact_id)
    ]
    assert len(matches) == 1, (kind, artifact_id, [e.get("id") for e in matches])
    return matches[0]


def _training_loop_error_codes(entry):
    return [error["code"] for error in entry["validation"]["errors"]]


def _training_loop_index_digest(doc):
    body = {key: value for key, value in doc.items() if key != "index_digest"}
    return hashlib.sha256(
        json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _training_loop_rewrite_json(path, mutator):
    doc = json.loads(Path(path).read_text(encoding="utf-8"))
    mutator(doc)
    Path(path).write_text(
        json.dumps(doc, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return doc


def _training_loop_flat_root(tmp_path, fx, name):
    """Copy the 7 non-registry artifacts flat (no registry dir) for binding-error cases."""
    import shutil

    root = tmp_path / name
    for sub in ("job", "run", "eval-set", "eval-out", "gate", "adapter"):
        (root / sub).mkdir(parents=True)
    shutil.copyfile(fx["job_dir"] / "training_job.json", root / "job" / "training_job.json")
    shutil.copyfile(fx["run_dir"] / "training_run.json", root / "run" / "training_run.json")
    shutil.copyfile(
        fx["eval_dir"] / "eval_set_manifest.json", root / "eval-set" / "eval_set_manifest.json"
    )
    shutil.copyfile(fx["eval_dir"] / "eval_set.jsonl", root / "eval-set" / "eval_set.jsonl")
    shutil.copyfile(fx["eval_out_dir"] / "eval_run.json", root / "eval-out" / "eval_run.json")
    shutil.copyfile(fx["eval_out_dir"] / "eval_report.json", root / "eval-out" / "eval_report.json")
    gate_id = fx["applied"]["gate"]["gate_id"]
    adapter_id = fx["applied"]["adapter"]["adapter_id"]
    shutil.copyfile(fx["registry_dir"] / "gates" / f"{gate_id}.json", root / "gate" / "gate.json")
    shutil.copyfile(
        fx["registry_dir"] / "adapters" / f"{adapter_id}.json", root / "adapter" / "adapter.json"
    )
    return root


def test_training_loop_index_cli_all_kinds_sorting_and_determinism(tmp_path):
    fx = _training_loop_index_fixture(tmp_path / "fx")
    root = fx["root"]

    out1 = tmp_path / "out-a.json"
    out2 = tmp_path / "out-dir" / "nested" / "out-b.json"
    res1 = _training_loop_index_cli(root, out1)
    assert res1.returncode == 0, res1.stderr
    res2 = _training_loop_index_cli(root, out2)
    assert res2.returncode == 0, res2.stderr
    raw1 = out1.read_bytes()
    raw2 = out2.read_bytes()
    assert raw1 == raw2
    assert res1.stdout.encode("utf-8") == raw1
    assert res2.stdout.encode("utf-8") == raw1

    doc = json.loads(raw1.decode("utf-8"))
    assert set(doc.keys()) == {"schema", "root", "summary", "artifacts", "index_digest"}
    assert doc["schema"] == "bench-observation-training-loop-index.v1"
    assert doc["root"] == str(root.resolve())
    assert doc["index_digest"] == _training_loop_index_digest(doc)
    assert len(doc["index_digest"]) == 64

    kinds = {entry["kind"] for entry in doc["artifacts"]}
    assert kinds == {
        "job",
        "run",
        "eval_set",
        "eval_run",
        "eval_report",
        "gate",
        "adapter",
        "registry",
    }
    assert doc["summary"]["total"] == 8
    assert doc["summary"]["invalid"] == 0
    for entry in doc["artifacts"]:
        assert set(entry.keys()) == {
            "kind",
            "schema",
            "id",
            "digest",
            "path",
            "paths",
            "bindings",
            "validation",
        }
        assert entry["validation"] == {"valid": True, "errors": []}
        assert isinstance(entry["digest"], str) and len(entry["digest"]) == 64
        assert entry["paths"] == sorted(entry["paths"])
        assert entry["path"] == entry["paths"][0]
        assert isinstance(entry["bindings"], dict)
        assert entry["id"]

    rank = {
        "job": 0,
        "run": 1,
        "eval_set": 2,
        "eval_run": 3,
        "eval_report": 4,
        "gate": 5,
        "adapter": 6,
        "registry": 7,
        "unknown": 8,
    }
    sort_keys = [(rank[e["kind"]], e["id"] or "", e["path"]) for e in doc["artifacts"]]
    assert sort_keys == sorted(sort_keys)

    summary = doc["summary"]
    assert summary["valid"] == sum(1 for e in doc["artifacts"] if e["validation"]["valid"])
    assert summary["invalid"] == summary["total"] - summary["valid"]
    assert set(summary["by_kind"]) == kinds
    for kind, bucket in summary["by_kind"].items():
        entries = [e for e in doc["artifacts"] if e["kind"] == kind]
        assert bucket["total"] == len(entries)
        assert bucket["valid"] == sum(1 for e in entries if e["validation"]["valid"])
        assert bucket["invalid"] == bucket["total"] - bucket["valid"]
    assert summary["active_adapter_id"] == fx["run_doc"]["adapter"]["adapter_id"]

    # binding spot checks on the published index
    job_entry = _training_loop_entry(doc, "job")
    assert job_entry["id"] == fx["run_doc"]["job_id"]
    run_entry = _training_loop_entry(doc, "run")
    assert run_entry["id"] == fx["run_doc"]["run_id"]
    assert run_entry["bindings"]["adapter_manifest_digest"] == fx["run_doc"]["adapter_manifest_digest"]
    eval_set_entry = _training_loop_entry(doc, "eval_set")
    assert eval_set_entry["bindings"]["eval_set_digest"] == eval_set_entry["id"]
    assert eval_set_entry["bindings"]["row_count"] == 3
    assert eval_set_entry["bindings"]["eval_set_file_sha256"]
    report_entry = _training_loop_entry(doc, "eval_report")
    assert report_entry["id"] == fx["report_doc"]["report_id"]
    assert report_entry["paths"] == sorted(
        [
            "eval-out/eval_report.json",
            f"registry/eval-reports/{fx['report_doc']['report_id']}.json",
        ]
    )
    assert report_entry["validation"] == {"valid": True, "errors": []}
    expected_report_digest = hashlib.sha256(
        json.dumps(fx["report_doc"], ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(
            "utf-8"
        )
    ).hexdigest()
    assert report_entry["digest"] == expected_report_digest
    registry_entry = _training_loop_entry(doc, "registry")
    assert registry_entry["id"] == "registry"
    assert registry_entry["bindings"]["active_adapter_id"] == fx["run_doc"]["adapter"]["adapter_id"]
    assert registry_entry["bindings"]["adapter_count"] == 1
    assert registry_entry["bindings"]["eval_report_count"] == 1
    assert registry_entry["bindings"]["gate_count"] == 1
    assert registry_entry["bindings"]["audit_count"] == 1

    # --out as a directory (no .json suffix) → <OUT>/training_loop_index.json
    out_dir = tmp_path / "out-dir-only"
    res3 = _training_loop_index_cli(root, out_dir)
    assert res3.returncode == 0, res3.stderr
    assert (out_dir / "training_loop_index.json").read_bytes() == raw1
    assert res3.stdout.encode("utf-8") == raw1


def test_training_loop_index_tamper_missing_and_invalid_json(tmp_path):
    import shutil

    fx = _training_loop_index_fixture(tmp_path / "fx")
    flat = _training_loop_flat_root(tmp_path, fx, "flat-base")

    def index_copy(name):
        copy_root = tmp_path / name
        shutil.copytree(flat, copy_root)
        return copy_root

    # (a) tampered eval report (metrics edited, report_id kept) → EVAL_REPORT_ID_MISMATCH
    root_a = index_copy("tamper-report")
    _training_loop_rewrite_json(
        root_a / "eval-out" / "eval_report.json",
        lambda doc: doc["metrics"]["accuracy"].__setitem__("value", 0.1),
    )
    out_a = tmp_path / "tamper-report.out.json"
    res_a = _training_loop_index_cli(root_a, out_a)
    assert res_a.returncode == 0, res_a.stderr
    doc_a = json.loads(out_a.read_text(encoding="utf-8"))
    assert doc_a["summary"]["total"] == 7
    report_entry = _training_loop_entry(doc_a, "eval_report", fx["report_doc"]["report_id"])
    assert report_entry["validation"]["valid"] is False
    assert "EVAL_REPORT_ID_MISMATCH" in _training_loop_error_codes(report_entry)
    for kind in ("job", "run", "eval_set", "eval_run", "gate"):
        assert _training_loop_entry(doc_a, kind)["validation"]["valid"] is True, kind
    adapter_entry_a = _training_loop_entry(doc_a, "adapter")
    assert "ADAPTER_REPORT_MISMATCH" in _training_loop_error_codes(adapter_entry_a)
    assert doc_a["summary"]["invalid"] == 2

    # (b) tampered training run: seed / status / run_id / adapter_digest → named codes
    root_b = index_copy("tamper-run")
    _training_loop_rewrite_json(
        root_b / "run" / "training_run.json", lambda doc: doc.__setitem__("seed", 43)
    )
    doc_b = obs_loop.build_training_loop_index(root_b)
    run_entry = _training_loop_entry(doc_b, "run", fx["run_doc"]["run_id"])
    assert run_entry["validation"]["valid"] is False
    assert "RUN_JOB_MISMATCH" in _training_loop_error_codes(run_entry)
    assert "RUN_EVIDENCE_MISMATCH" in _training_loop_error_codes(run_entry)

    root_b2 = index_copy("tamper-run-status")
    _training_loop_rewrite_json(
        root_b2 / "run" / "training_run.json", lambda doc: doc.__setitem__("status", "failed")
    )
    doc_b2 = obs_loop.build_training_loop_index(root_b2)
    run_entry = _training_loop_entry(doc_b2, "run", fx["run_doc"]["run_id"])
    assert _training_loop_error_codes(run_entry) == ["RUN_STATUS_INVALID"]

    root_b3 = index_copy("tamper-run-id")
    _training_loop_rewrite_json(
        root_b3 / "run" / "training_run.json",
        lambda doc: doc.__setitem__("run_id", "obs-run-0000000000000000"),
    )
    doc_b3 = obs_loop.build_training_loop_index(root_b3)
    run_entry = _training_loop_entry(doc_b3, "run", "obs-run-0000000000000000")
    assert "RUN_ID_MISMATCH" in _training_loop_error_codes(run_entry)

    root_b4 = index_copy("tamper-run-adapter-digest")
    _training_loop_rewrite_json(
        root_b4 / "run" / "training_run.json",
        lambda doc: doc["adapter"].__setitem__("adapter_digest", "0" * 64),
    )
    doc_b4 = obs_loop.build_training_loop_index(root_b4)
    run_entry = _training_loop_entry(doc_b4, "run", fx["run_doc"]["run_id"])
    assert "RUN_ID_MISMATCH" in _training_loop_error_codes(run_entry)
    assert "RUN_ADAPTER_FILES_DIGEST_MISMATCH" in _training_loop_error_codes(run_entry)

    # (c) deleted eval_set.jsonl → EVAL_SET_FILE_MISSING, everything else stays valid
    root_c = index_copy("missing-eval-set-file")
    (root_c / "eval-set" / "eval_set.jsonl").unlink()
    out_c = tmp_path / "missing-eval-set.out.json"
    res_c = _training_loop_index_cli(root_c, out_c)
    assert res_c.returncode == 0
    doc_c = json.loads(out_c.read_text(encoding="utf-8"))
    eval_set_entry = _training_loop_entry(doc_c, "eval_set")
    assert eval_set_entry["validation"]["valid"] is False
    assert _training_loop_error_codes(eval_set_entry) == ["EVAL_SET_FILE_MISSING"]
    assert doc_c["summary"]["total"] == 7
    assert doc_c["summary"]["invalid"] == 1
    for kind in ("job", "run", "eval_run", "eval_report", "gate", "adapter"):
        assert _training_loop_entry(doc_c, kind)["validation"]["valid"] is True, kind

    # (d) a canonical artifact file written as invalid JSON → ARTIFACT_JSON_INVALID
    root_d = index_copy("invalid-json")
    (root_d / "run" / "training_run.json").write_text("{ not valid json", encoding="utf-8")
    out_d = tmp_path / "invalid-json.out.json"
    res_d = _training_loop_index_cli(root_d, out_d)
    assert res_d.returncode == 0
    doc_d = json.loads(out_d.read_text(encoding="utf-8"))
    bad_runs = [e for e in doc_d["artifacts"] if e["kind"] == "run"]
    assert len(bad_runs) == 1
    bad_run = bad_runs[0]
    assert bad_run["id"] is None
    assert bad_run["validation"]["valid"] is False
    assert "ARTIFACT_JSON_INVALID" in _training_loop_error_codes(bad_run)
    assert bad_run["path"] == "run/training_run.json"
    assert bad_run["digest"] == hashlib.sha256(b"{ not valid json").hexdigest()
    for kind in ("job", "eval_set"):
        assert _training_loop_entry(doc_d, kind)["validation"]["valid"] is True, kind
    assert doc_d["summary"]["total"] == 7


def test_training_loop_index_conflict_folding_and_unknown(tmp_path):
    import shutil

    fx = _training_loop_index_fixture(tmp_path / "fx")
    root = tmp_path / "folding"
    shutil.copytree(fx["root"], root)

    # same (kind,id) + identical digest → merged into one entry with sorted paths
    dup_dir = root / "aaa-dup"
    dup_dir.mkdir()
    shutil.copyfile(root / "job-run" / "training_job.json", dup_dir / "training_job.json")
    # same (kind,id) + different digest → single ARTIFACT_ID_CONFLICT entry
    conflict_dir = root / "zzz-conflict"
    conflict_dir.mkdir()
    report_doc = json.loads(
        (root / "eval-out" / "eval_report.json").read_text(encoding="utf-8")
    )
    report_doc["metrics"]["accuracy"]["value"] = 0.25
    (conflict_dir / "copied_report.json").write_text(
        json.dumps(report_doc, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )

    # non-artifact JSON files are ignored (no entries, no invalid count)
    (root / "config-x.json").write_text(json.dumps({"base_model": "m", "seed": 1}), encoding="utf-8")
    (root / "gate-threshold.json").write_text(
        json.dumps({"metrics": {"accuracy": {"min": 0.5}}}), encoding="utf-8"
    )
    (root / "pipeline_manifest.json").write_text(
        json.dumps({"schema": "bench-observation-pipeline-manifest.v1", "stages": []}),
        encoding="utf-8",
    )
    (root / "validate-eval-set.json").write_text(json.dumps({"valid": True}), encoding="utf-8")

    doc = obs_loop.build_training_loop_index(root)
    by_path = {e["path"]: e for e in doc["artifacts"]}

    job_entry = _training_loop_entry(doc, "job")
    assert job_entry["paths"] == ["aaa-dup/training_job.json", "job-run/training_job.json"]
    assert job_entry["path"] == "aaa-dup/training_job.json"
    assert job_entry["validation"]["valid"] is True

    conflict_entries = [
        e
        for e in doc["artifacts"]
        if e["kind"] == "eval_report" and e["id"] == fx["report_doc"]["report_id"]
    ]
    assert len(conflict_entries) == 1
    conflict = conflict_entries[0]
    assert conflict["validation"]["valid"] is False
    assert conflict["schema"] is None
    conflict_error = conflict["validation"]["errors"][0]
    assert conflict_error["code"] == "ARTIFACT_ID_CONFLICT"
    registry_copy = f"registry/eval-reports/{fx['report_doc']['report_id']}.json"
    assert set(conflict_error["paths"]) == {
        "eval-out/eval_report.json",
        registry_copy,
        "zzz-conflict/copied_report.json",
    }
    assert conflict["path"] == "eval-out/eval_report.json"
    assert conflict["paths"] == sorted(
        ["eval-out/eval_report.json", registry_copy, "zzz-conflict/copied_report.json"]
    )
    assert conflict["digest"] == hashlib.sha256(
        json.dumps(conflict_error["paths"], ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    assert all(value is None for value in conflict["bindings"].values())

    ignored = {"config-x.json", "gate-threshold.json", "pipeline_manifest.json", "validate-eval-set.json"}
    assert not (ignored & set(by_path))
    assert doc["summary"]["total"] == 8
    invalid_kinds = {e["kind"] for e in doc["artifacts"] if e["validation"]["valid"] is False}
    assert invalid_kinds == {"eval_report", "eval_run", "gate", "adapter"}
    assert doc["summary"]["invalid"] == 4

    # other unparseable *.json → kind=unknown invalid entry (not folded, no interruption)
    (root / "notes").mkdir()
    (root / "notes" / "broken.json").write_text("{oops", encoding="utf-8")
    (root / "notes" / "also-broken.json").write_text("[1, 2", encoding="utf-8")
    doc2 = obs_loop.build_training_loop_index(root)
    unknown = [e for e in doc2["artifacts"] if e["kind"] == "unknown"]
    assert sorted(e["path"] for e in unknown) == ["notes/also-broken.json", "notes/broken.json"]
    assert all(e["id"] is None for e in unknown)
    assert all(e["validation"]["valid"] is False for e in unknown)
    assert all("ARTIFACT_JSON_INVALID" in _training_loop_error_codes(e) for e in unknown)
    assert doc2["summary"]["total"] == 10
    assert doc2["summary"]["invalid"] == 6
    assert doc2["summary"]["by_kind"]["unknown"] == {"total": 2, "valid": 0, "invalid": 2}

    # legacy directory with only bare eval-set.jsonl → no eval_set artifact fabricated
    old_root = tmp_path / "old-root"
    (old_root / "legacy").mkdir(parents=True)
    (old_root / "legacy" / "eval_set.jsonl").write_text(
        '{"sample_key":"a","ability_id":"x","ability_version":"1.0.0"}\n', encoding="utf-8"
    )
    old_doc = obs_loop.build_training_loop_index(old_root)
    assert old_doc["summary"]["total"] == 0
    assert old_doc["summary"]["by_kind"] == {}
    assert old_doc["artifacts"] == []

    # the same artifacts nested under stage directories yield the same entries (only path differs)
    flat_root = _training_loop_flat_root(tmp_path, fx, "flat-for-nesting")
    nested_root = tmp_path / "nested-stages"
    for file_path in sorted(flat_root.rglob("*")):
        if file_path.is_file():
            dest = nested_root / "stage-a" / "inner" / file_path.relative_to(flat_root)
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(file_path.read_bytes())
    flat_doc = obs_loop.build_training_loop_index(flat_root)
    nested_doc = obs_loop.build_training_loop_index(nested_root)

    def shape(doc):
        return sorted(
            json.dumps(
                {key: entry[key] for key in ("kind", "schema", "id", "digest", "bindings", "validation")},
                ensure_ascii=False,
                sort_keys=True,
            )
            for entry in doc["artifacts"]
        )

    assert flat_doc["summary"]["total"] == 7
    assert shape(flat_doc) == shape(nested_doc)
    assert nested_doc["summary"]["invalid"] == 0
    assert all(entry["path"].startswith("stage-a/inner/") for entry in nested_doc["artifacts"])
    assert all(all(p.startswith("stage-a/inner/") for p in entry["paths"]) for entry in nested_doc["artifacts"])


def test_training_loop_index_binding_errors_and_registry_checks(tmp_path):
    import shutil

    fx = _training_loop_index_fixture(tmp_path / "fx")
    flat = _training_loop_flat_root(tmp_path, fx, "flat-base")
    base_doc = obs_loop.build_training_loop_index(flat)
    assert base_doc["summary"]["total"] == 7
    assert base_doc["summary"]["invalid"] == 0
    assert "registry" not in base_doc["summary"]["by_kind"]

    def flat_copy(name):
        dest = tmp_path / name
        shutil.copytree(flat, dest)
        return dest

    # run without job → RUN_JOB_MISSING
    root = flat_copy("no-job")
    (root / "job" / "training_job.json").unlink()
    doc = obs_loop.build_training_loop_index(root)
    run_entry = _training_loop_entry(doc, "run", fx["run_doc"]["run_id"])
    assert _training_loop_error_codes(run_entry) == ["RUN_JOB_MISSING"]

    # job tampered (seed) → JOB_EVIDENCE_MISMATCH on job + RUN_JOB_MISMATCH on run
    root = flat_copy("job-seed")
    _training_loop_rewrite_json(
        root / "job" / "training_job.json", lambda d: d.__setitem__("seed", 43)
    )
    doc = obs_loop.build_training_loop_index(root)
    job_entry = _training_loop_entry(doc, "job", fx["run_doc"]["job_id"])
    assert _training_loop_error_codes(job_entry) == ["JOB_EVIDENCE_MISMATCH"]
    run_entry = _training_loop_entry(doc, "run", fx["run_doc"]["run_id"])
    assert "RUN_JOB_MISMATCH" in _training_loop_error_codes(run_entry)

    # eval_run bindings: adapter_digest / eval_set_digest / report_id / missing field
    root = flat_copy("eval-run-mismatch")
    _training_loop_rewrite_json(
        root / "eval-out" / "eval_run.json",
        lambda d: d.__setitem__("adapter_digest", "0" * 64),
    )
    doc = obs_loop.build_training_loop_index(root)
    eval_run_entry = _training_loop_entry(doc, "eval_run", fx["eval_run_doc"]["eval_run_id"])
    codes = _training_loop_error_codes(eval_run_entry)
    assert "EVAL_RUN_RUN_MISMATCH" in codes
    assert "EVAL_RUN_REPORT_MISMATCH" in codes

    root = flat_copy("eval-run-eval-set-missing")
    _training_loop_rewrite_json(
        root / "eval-out" / "eval_run.json",
        lambda d: d.__setitem__("eval_set_digest", "0" * 64),
    )
    doc = obs_loop.build_training_loop_index(root)
    eval_run_entry = _training_loop_entry(doc, "eval_run", fx["eval_run_doc"]["eval_run_id"])
    assert "EVAL_RUN_EVAL_SET_MISSING" in _training_loop_error_codes(eval_run_entry)

    root = flat_copy("eval-run-report-missing")
    _training_loop_rewrite_json(
        root / "eval-out" / "eval_run.json",
        lambda d: d.__setitem__("report_id", "obs-eval-0000000000000000"),
    )
    doc = obs_loop.build_training_loop_index(root)
    eval_run_entry = _training_loop_entry(doc, "eval_run", fx["eval_run_doc"]["eval_run_id"])
    assert "EVAL_RUN_REPORT_MISSING" in _training_loop_error_codes(eval_run_entry)

    root = flat_copy("eval-run-missing-field")
    _training_loop_rewrite_json(
        root / "eval-out" / "eval_run.json", lambda d: d.pop("evaluator_label")
    )
    doc = obs_loop.build_training_loop_index(root)
    eval_run_entry = _training_loop_entry(doc, "eval_run", fx["eval_run_doc"]["eval_run_id"])
    missing = [
        error
        for error in eval_run_entry["validation"]["errors"]
        if error["code"] == "ARTIFACT_REQUIRED_FIELD_MISSING"
    ]
    assert missing and missing[0]["field"] == "evaluator_label"

    # eval_report: report_id mismatch + counts mismatch + run mismatch + eval_set missing
    root = flat_copy("report-metrics")
    _training_loop_rewrite_json(
        root / "eval-out" / "eval_report.json",
        lambda d: d["metrics"]["accuracy"].__setitem__("value", 0.2),
    )
    doc = obs_loop.build_training_loop_index(root)
    report_entry = _training_loop_entry(doc, "eval_report", fx["report_doc"]["report_id"])
    assert "EVAL_REPORT_ID_MISMATCH" in _training_loop_error_codes(report_entry)

    root = flat_copy("report-counts")
    _training_loop_rewrite_json(
        root / "eval-out" / "eval_report.json",
        lambda d: d.__setitem__("sample_count", 999),
    )
    doc = obs_loop.build_training_loop_index(root)
    report_entry = _training_loop_entry(doc, "eval_report", fx["report_doc"]["report_id"])
    codes = _training_loop_error_codes(report_entry)
    assert codes == ["EVAL_REPORT_COUNTS_MISMATCH"]

    root = flat_copy("report-config-hash")
    _training_loop_rewrite_json(
        root / "eval-out" / "eval_report.json",
        lambda d: d.__setitem__("config_hash", "cfg-tampered"),
    )
    doc = obs_loop.build_training_loop_index(root)
    report_entry = _training_loop_entry(doc, "eval_report", fx["report_doc"]["report_id"])
    assert "EVAL_REPORT_RUN_MISMATCH" in _training_loop_error_codes(report_entry)

    root = flat_copy("report-eval-set-missing")
    _training_loop_rewrite_json(
        root / "eval-out" / "eval_report.json",
        lambda d: d.__setitem__("eval_set_digest", "0" * 64),
    )
    doc = obs_loop.build_training_loop_index(root)
    report_entry = _training_loop_entry(doc, "eval_report", fx["report_doc"]["report_id"])
    assert "EVAL_REPORT_EVAL_SET_MISSING" in _training_loop_error_codes(report_entry)

    # gate: tampered config (gate_id kept) → GATE_ID_MISMATCH; baseline missing
    root = flat_copy("gate-tamper")
    _training_loop_rewrite_json(
        root / "gate" / "gate.json",
        lambda d: d["config"]["metrics"]["accuracy"].__setitem__("min", 0.6),
    )
    doc = obs_loop.build_training_loop_index(root)
    gate_entry = _training_loop_entry(doc, "gate", fx["applied"]["gate"]["gate_id"])
    codes = _training_loop_error_codes(gate_entry)
    assert "GATE_ID_MISMATCH" in codes

    root = flat_copy("gate-baseline-missing")
    _training_loop_rewrite_json(
        root / "gate" / "gate.json",
        lambda d: d.__setitem__("baseline_report_id", "obs-eval-0000000000000000"),
    )
    doc = obs_loop.build_training_loop_index(root)
    gate_entry = _training_loop_entry(doc, "gate", fx["applied"]["gate"]["gate_id"])
    assert "GATE_BASELINE_REPORT_MISSING" in _training_loop_error_codes(gate_entry)

    root = flat_copy("gate-report-missing")
    (root / "eval-out" / "eval_report.json").unlink()
    doc = obs_loop.build_training_loop_index(root)
    gate_entry = _training_loop_entry(doc, "gate", fx["applied"]["gate"]["gate_id"])
    assert "GATE_REPORT_MISSING" in _training_loop_error_codes(gate_entry)

    # adapter: gate_passed false → ADAPTER_GATE_MISMATCH; report digest → ADAPTER_REPORT_MISMATCH
    root = flat_copy("adapter-gate-flag")
    _training_loop_rewrite_json(
        root / "adapter" / "adapter.json", lambda d: d.__setitem__("gate_passed", False)
    )
    doc = obs_loop.build_training_loop_index(root)
    adapter_entry = _training_loop_entry(doc, "adapter", fx["applied"]["adapter"]["adapter_id"])
    assert "ADAPTER_GATE_MISMATCH" in _training_loop_error_codes(adapter_entry)

    root = flat_copy("adapter-report-digest")
    _training_loop_rewrite_json(
        root / "adapter" / "adapter.json",
        lambda d: d.__setitem__("eval_report_digest", "0" * 64),
    )
    doc = obs_loop.build_training_loop_index(root)
    adapter_entry = _training_loop_entry(doc, "adapter", fx["applied"]["adapter"]["adapter_id"])
    assert "ADAPTER_REPORT_MISMATCH" in _training_loop_error_codes(adapter_entry)

    root = flat_copy("adapter-digest")
    _training_loop_rewrite_json(
        root / "adapter" / "adapter.json",
        lambda d: d.__setitem__("adapter_digest", "0" * 64),
    )
    doc = obs_loop.build_training_loop_index(root)
    adapter_entry = _training_loop_entry(doc, "adapter", fx["applied"]["adapter"]["adapter_id"])
    codes = _training_loop_error_codes(adapter_entry)
    assert "ADAPTER_FILES_DIGEST_MISMATCH" in codes
    assert "ADAPTER_ID_MISMATCH" in codes

    # registry: audit sequence broken → REGISTRY_CHECK_FAILED{check: audit_seq_monotonic}
    reg_root = tmp_path / "registry-audit"
    shutil.copytree(fx["root"], reg_root)
    audit_path = reg_root / "registry" / "audit.jsonl"
    lines = audit_path.read_text(encoding="utf-8").splitlines()
    audit_path.write_text("\n".join([lines[0], lines[0]]) + "\n", encoding="utf-8")
    doc = obs_loop.build_training_loop_index(reg_root)
    registry_entry = _training_loop_entry(doc, "registry")
    assert registry_entry["validation"]["valid"] is False
    checks = [error.get("check") for error in registry_entry["validation"]["errors"]]
    assert "audit_seq_monotonic" in checks
    assert all(error["code"] == "REGISTRY_CHECK_FAILED" for error in registry_entry["validation"]["errors"])
    assert doc["summary"]["invalid"] >= 1
    assert doc["summary"]["by_kind"]["registry"] == {"total": 1, "valid": 0, "invalid": 1}


def test_training_loop_index_root_missing_and_readonly(tmp_path):
    import subprocess
    import sys

    # missing root: exit 1, named error on stderr, --out untouched (parent not created)
    missing_root = tmp_path / "no-such-root"
    out = tmp_path / "new-parent" / "out.json"
    res = _training_loop_index_cli(missing_root, out)
    assert res.returncode == 1
    assert res.stderr.startswith("index-training-loop: ")
    payload = json.loads(res.stderr[len("index-training-loop: ") :].strip())
    assert payload["code"] == "TRAINING_LOOP_ROOT_NOT_FOUND"
    assert payload["message"]
    assert not out.exists()
    assert not out.parent.exists()

    # root is a regular file → same named error, no out
    file_root = tmp_path / "root-file.txt"
    file_root.write_text("x", encoding="utf-8")
    out2 = tmp_path / "out2.json"
    res2 = _training_loop_index_cli(file_root, out2)
    assert res2.returncode == 1
    payload2 = json.loads(res2.stderr[len("index-training-loop: ") :].strip())
    assert payload2["code"] == "TRAINING_LOOP_ROOT_NOT_FOUND"
    assert not out2.exists()

    # argparse usage errors → exit 2
    repo_root = Path(__file__).resolve().parents[1]
    for argv in (
        ["index-training-loop", "--root", str(tmp_path)],
        ["index-training-loop", "--out", str(tmp_path / "x.json")],
    ):
        usage = subprocess.run(
            [sys.executable, "scripts/bench_obs.py", *argv],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=False,
        )
        assert usage.returncode == 2

    fx = _training_loop_index_fixture(tmp_path / "fx")
    root = fx["root"]
    before = _training_loop_tree(root)
    outside = tmp_path / "outside-index.json"
    res3 = _training_loop_index_cli(root, outside)
    assert res3.returncode == 0, res3.stderr
    assert _training_loop_tree(root) == before

    # --out inside the root: only that output file appears; scan excludes it (rerun identical)
    inner_out = root / "training_loop_index.json"
    res4 = _training_loop_index_cli(root, inner_out)
    assert res4.returncode == 0, res4.stderr
    first_bytes = inner_out.read_bytes()
    assert res4.stdout.encode("utf-8") == first_bytes
    after = _training_loop_tree(root)
    assert set(after["files"]) == set(before["files"]) | {"training_loop_index.json"}
    assert {k: v for k, v in after["files"].items() if k != "training_loop_index.json"} == before["files"]
    assert after["dirs"] == before["dirs"]
    inner_doc = json.loads(first_bytes.decode("utf-8"))
    assert all("training_loop_index.json" not in entry["path"] for entry in inner_doc["artifacts"])

    res5 = _training_loop_index_cli(root, inner_out)
    assert res5.returncode == 0
    assert inner_out.read_bytes() == first_bytes

    nested_out = root / "nested-out" / "idx.json"
    res6 = _training_loop_index_cli(root, nested_out)
    assert res6.returncode == 0
    assert nested_out.read_bytes() == first_bytes
    nested_doc = json.loads(nested_out.read_text(encoding="utf-8"))
    assert all("nested-out" not in entry["path"] for entry in nested_doc["artifacts"])


def _training_loop_api_env(monkeypatch, root=None):
    monkeypatch.setenv("AUTH_MODE", "facet")
    monkeypatch.setenv("FACET_GATEWAY_SECRET", SECRET)
    monkeypatch.delenv("CELL_GATEWAY_SECRET", raising=False)
    monkeypatch.delenv("FACET_TRUST_AUTH", raising=False)
    monkeypatch.setattr(
        logto,
        "verify_reachable",
        lambda: (_ for _ in ()).throw(AssertionError("Logto must not be probed")),
    )
    if root is None:
        monkeypatch.delenv("BENCH_OBS_TRAINING_LOOP_ROOT", raising=False)
    else:
        monkeypatch.setenv("BENCH_OBS_TRAINING_LOOP_ROOT", str(root))


def test_training_loop_api_index_views_same_source_without_db(tmp_path, monkeypatch):
    fx = _training_loop_index_fixture(tmp_path / "fx")
    root = fx["root"]
    run_id = fx["run_doc"]["run_id"]
    adapter_id = fx["run_doc"]["adapter"]["adapter_id"]

    cli_out = tmp_path / "cli-index.json"
    cli_res = _training_loop_index_cli(root, cli_out)
    assert cli_res.returncode == 0, cli_res.stderr
    cli_doc = json.loads(cli_out.read_text(encoding="utf-8"))

    _training_loop_api_env(monkeypatch, root)
    app = create_kernel_app()

    def _no_db():
        raise AssertionError("training-loop endpoints must not touch the bench_obs database")

    app.dependency_overrides[obs_api.get_obs_db] = _no_db
    before = _training_loop_tree(root)

    with TestClient(app) as client:
        r = client.get("/api/v1/obs/training-loop", headers=_HEADERS)
        assert r.status_code == 200, r.text
        assert r.json() == cli_doc
        first_body = r.content
        r2 = client.get("/api/v1/obs/training-loop", headers=_HEADERS)
        assert r2.status_code == 200
        assert r2.content == first_body

        r = client.get(f"/api/v1/obs/training-loop/runs/{run_id}", headers=_HEADERS)
        assert r.status_code == 200, r.text
        detail = r.json()
        assert detail["schema"] == "bench-observation-training-loop-run-detail.v1"
        assert detail["index_digest"] == cli_doc["index_digest"]
        assert detail["run_id"] == run_id
        cli_run = _training_loop_entry(cli_doc, "run", run_id)
        assert detail["run"] == cli_run
        assert detail["package"] == {
            key: cli_run["bindings"][key]
            for key in ("package_id", "dataset_id", "package_manifest_sha256", "config_hash", "seed")
        }
        assert detail["job"]["id"] == fx["run_doc"]["job_id"]
        assert detail["adapter"]["record"]["id"] == adapter_id
        assert detail["adapter"]["adapter_digest"] == fx["run_doc"]["adapter"]["adapter_digest"]
        assert detail["adapter"]["adapter_manifest_digest"] == fx["run_doc"]["adapter_manifest_digest"]
        assert set(detail["adapter"]["provenance"]) == set(obs_loop.ADAPTER_PROVENANCE_KEYS)
        assert detail["adapter"]["provenance"]["base_model"] == "Qwen/Qwen3-8B"
        assert detail["eval_set"]["id"] == _training_loop_entry(cli_doc, "eval_set")["id"]
        assert [e["id"] for e in detail["eval_runs"]] == [fx["eval_run_doc"]["eval_run_id"]]
        assert [e["id"] for e in detail["eval_reports"]] == [fx["report_doc"]["report_id"]]
        assert [e["id"] for e in detail["gates"]] == [fx["applied"]["gate"]["gate_id"]]
        assert detail["validation"] == {"valid": True, "errors": []}

        r = client.get("/api/v1/obs/training-loop/adapters/active", headers=_HEADERS)
        assert r.status_code == 200, r.text
        active = r.json()
        assert active["schema"] == "bench-observation-training-loop-active-adapter.v1"
        assert active["index_digest"] == cli_doc["index_digest"]
        assert active["adapter_id"] == adapter_id
        assert active["adapter_digest"] == fx["run_doc"]["adapter"]["adapter_digest"]
        assert active["run_id"] == run_id
        assert active["job_id"] == fx["run_doc"]["job_id"]
        assert active["gate_id"] == fx["applied"]["gate"]["gate_id"]
        assert active["eval_report_id"] == fx["report_doc"]["report_id"]
        assert set(active["provenance"]) == set(obs_loop.ADAPTER_PROVENANCE_KEYS) | {
            "adapter_manifest_digest"
        }
        assert active["provenance"]["base_model_revision"] == "rev-eval-runner"
        assert active["provenance"]["adapter_manifest_digest"] == fx["run_doc"]["adapter_manifest_digest"]
        assert active["validation"] == {"valid": True, "errors": []}

        r = client.get("/api/v1/obs/training-loop/adapters", headers=_HEADERS)
        assert r.status_code == 200, r.text
        adapters_body = r.json()
        assert adapters_body["schema"] == "bench-observation-training-loop-adapters.v1"
        assert adapters_body["index_digest"] == cli_doc["index_digest"]
        assert adapters_body["active_adapter_id"] == adapter_id
        listed = [item["adapter_id"] for item in adapters_body["adapters"]]
        assert listed == sorted(listed) == [adapter_id]
        item = adapters_body["adapters"][0]
        for key in (
            "adapter_id",
            "adapter_digest",
            "run_id",
            "job_id",
            "package_id",
            "dataset_id",
            "eval_report_id",
            "gate_id",
            "base_model",
            "base_model_revision",
            "tokenizer",
            "tokenizer_revision",
            "adapter_format",
            "peft_config",
            "adapter_manifest_digest",
            "digest",
            "validation",
        ):
            assert key in item, key
        assert item["validation"]["valid"] is True

    assert _training_loop_tree(root) == before


def test_training_loop_api_errors_405_env_per_request(tmp_path, monkeypatch):
    import shutil

    fx = _training_loop_index_fixture(tmp_path / "fx")
    root = fx["root"]
    run_id = fx["run_doc"]["run_id"]

    _training_loop_api_env(monkeypatch, None)
    app = create_kernel_app()

    def _no_db():
        raise AssertionError("training-loop endpoints must not touch the bench_obs database")

    app.dependency_overrides[obs_api.get_obs_db] = _no_db
    paths = [
        "/api/v1/obs/training-loop",
        f"/api/v1/obs/training-loop/runs/{run_id}",
        "/api/v1/obs/training-loop/adapters/active",
        "/api/v1/obs/training-loop/adapters",
    ]

    with TestClient(app) as client:
        # unset env → 503 TRAINING_LOOP_ROOT_UNCONFIGURED for all 4 endpoints
        for path in paths:
            r = client.get(path, headers=_HEADERS)
            assert r.status_code == 503, (path, r.text)
            detail = r.json()["detail"]
            assert set(detail) == {"code", "message"}
            assert detail["code"] == "TRAINING_LOOP_ROOT_UNCONFIGURED"
            assert detail["message"]

        # empty / whitespace env → same
        monkeypatch.setenv("BENCH_OBS_TRAINING_LOOP_ROOT", "   ")
        for path in paths:
            r = client.get(path, headers=_HEADERS)
            assert r.status_code == 503
            assert r.json()["detail"]["code"] == "TRAINING_LOOP_ROOT_UNCONFIGURED"

        # nonexistent path / regular file → 503 TRAINING_LOOP_ROOT_NOT_FOUND
        monkeypatch.setenv("BENCH_OBS_TRAINING_LOOP_ROOT", str(tmp_path / "does-not-exist"))
        for path in paths:
            r = client.get(path, headers=_HEADERS)
            assert r.status_code == 503
            assert r.json()["detail"]["code"] == "TRAINING_LOOP_ROOT_NOT_FOUND"
        not_a_dir = tmp_path / "not-a-dir.json"
        not_a_dir.write_text("{}", encoding="utf-8")
        monkeypatch.setenv("BENCH_OBS_TRAINING_LOOP_ROOT", str(not_a_dir))
        for path in paths:
            r = client.get(path, headers=_HEADERS)
            assert r.status_code == 503
            assert r.json()["detail"]["code"] == "TRAINING_LOOP_ROOT_NOT_FOUND"

        # configured → 200; env read per request inside the same app
        monkeypatch.setenv("BENCH_OBS_TRAINING_LOOP_ROOT", str(root))
        assert client.get(paths[0], headers=_HEADERS).status_code == 200
        assert client.get(paths[1], headers=_HEADERS).status_code == 200
        monkeypatch.delenv("BENCH_OBS_TRAINING_LOOP_ROOT")
        assert client.get(paths[0], headers=_HEADERS).status_code == 503
        monkeypatch.setenv("BENCH_OBS_TRAINING_LOOP_ROOT", str(root))
        assert client.get(paths[0], headers=_HEADERS).status_code == 200

        # unknown run → 404 TRAINING_LOOP_RUN_NOT_FOUND
        r = client.get("/api/v1/obs/training-loop/runs/obs-run-does-not-exist", headers=_HEADERS)
        assert r.status_code == 404
        detail = r.json()["detail"]
        assert set(detail) == {"code", "message"}
        assert detail["code"] == "TRAINING_LOOP_RUN_NOT_FOUND"
        assert detail["message"]

        # methods other than GET → 405 with Allow: GET
        for path in paths:
            for method in ("post", "put", "patch", "delete"):
                r = getattr(client, method)(path, headers=_HEADERS)
                assert r.status_code == 405, (method, path, r.status_code)
                assert "GET" in r.headers.get("allow", "")
        write_routes = [
            route
            for route in app.routes
            if str(getattr(route, "path", "")).startswith("/api/v1/obs/training-loop")
            and (set(getattr(route, "methods", set()) or set()) - {"GET", "HEAD"})
        ]
        assert write_routes == []

        # unauthorized requests keep existing 401/403 semantics
        r = client.get(paths[0])
        assert r.status_code in (401, 403)
        r = client.get(paths[0], headers={**_HEADERS, "x-cloud-gateway-secret": "wrong"})
        assert r.status_code in (401, 403)

        # no registry → active 404 TRAINING_LOOP_ACTIVE_ADAPTER_NOT_FOUND, adapters still 200
        empty_root = tmp_path / "empty-root"
        empty_root.mkdir()
        monkeypatch.setenv("BENCH_OBS_TRAINING_LOOP_ROOT", str(empty_root))
        r = client.get("/api/v1/obs/training-loop/adapters/active", headers=_HEADERS)
        assert r.status_code == 404
        assert r.json()["detail"]["code"] == "TRAINING_LOOP_ACTIVE_ADAPTER_NOT_FOUND"
        r = client.get("/api/v1/obs/training-loop/adapters", headers=_HEADERS)
        assert r.status_code == 200
        assert r.json()["adapters"] == []
        assert r.json()["active_adapter_id"] is None
        r = client.get("/api/v1/obs/training-loop", headers=_HEADERS)
        assert r.status_code == 200
        assert r.json()["summary"]["total"] == 0

        # invalid run still returns 200 with validation.valid=false
        bad_root = tmp_path / "invalid-run-root"
        shutil.copytree(root, bad_root)
        _training_loop_rewrite_json(
            bad_root / "run-run" / "training_run.json",
            lambda doc: doc.__setitem__("status", "failed"),
        )
        monkeypatch.setenv("BENCH_OBS_TRAINING_LOOP_ROOT", str(bad_root))
        r = client.get(f"/api/v1/obs/training-loop/runs/{run_id}", headers=_HEADERS)
        assert r.status_code == 200, r.text
        body = r.json()
        assert body["validation"]["valid"] is False
        assert "RUN_STATUS_INVALID" in [error["code"] for error in body["validation"]["errors"]]


def test_training_loop_api_active_adapter_missing_and_mismatch(tmp_path, monkeypatch):
    import shutil

    fx = _training_loop_index_fixture(tmp_path / "fx")
    root = fx["root"]
    adapter_id = fx["applied"]["adapter"]["adapter_id"]

    _training_loop_api_env(monkeypatch, root)
    app = create_kernel_app()

    def _no_db():
        raise AssertionError("training-loop endpoints must not touch the bench_obs database")

    app.dependency_overrides[obs_api.get_obs_db] = _no_db

    # (a) active pointer exists but its adapter record is missing → 200 invalid
    missing_root = tmp_path / "active-record-missing"
    shutil.copytree(root, missing_root)
    (missing_root / "registry" / "adapters" / f"{adapter_id}.json").unlink()
    monkeypatch.setenv("BENCH_OBS_TRAINING_LOOP_ROOT", str(missing_root))
    with TestClient(app) as client:
        r = client.get("/api/v1/obs/training-loop/adapters/active", headers=_HEADERS)
        assert r.status_code == 200, r.text
        body = r.json()
        assert body["adapter_id"] == adapter_id
        assert body["validation"]["valid"] is False
        codes = [error["code"] for error in body["validation"]["errors"]]
        assert "ACTIVE_ADAPTER_RECORD_MISSING" in codes
        r = client.get("/api/v1/obs/training-loop/adapters", headers=_HEADERS)
        assert r.status_code == 200
        listed = r.json()
        assert listed["active_adapter_id"] == adapter_id
        assert listed["adapters"] == []

    # (b) active pointer disagrees with the adapter record → 200 invalid ACTIVE_ADAPTER_MISMATCH
    mismatch_root = tmp_path / "active-record-mismatch"
    shutil.copytree(root, mismatch_root)
    _training_loop_rewrite_json(
        mismatch_root / "registry" / "active.json",
        lambda doc: doc.__setitem__("adapter_digest", "0" * 64),
    )
    monkeypatch.setenv("BENCH_OBS_TRAINING_LOOP_ROOT", str(mismatch_root))
    with TestClient(app) as client:
        r = client.get("/api/v1/obs/training-loop/adapters/active", headers=_HEADERS)
        assert r.status_code == 200, r.text
        body = r.json()
        assert body["validation"]["valid"] is False
        errors = body["validation"]["errors"]
        assert any(
            error["code"] == "ACTIVE_ADAPTER_MISMATCH"
            and error.get("field") == "adapter_digest"
            for error in errors
        )
# ---------------------------------------------------------------------------
# us-ability-training-loop-pipeline: run-training-pipeline end-to-end contract
# ---------------------------------------------------------------------------

from src.bench.obs import training_pipeline as obs_pipeline


def _training_pipeline_write_script(path, lines):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    header = "import hashlib, json, os, pathlib, sys"
    path.write_text("\n".join([header] + lines + [""]), encoding="utf-8")
    return path


def _training_pipeline_trainer_script(tmp_path, *, name="trainer", control_path=None, log_path=None):
    lines = []
    if log_path is not None:
        lines.append(
            f"with open({str(log_path)!r}, 'a', encoding='utf-8') as handle:\n    handle.write('trainer\\n')"
        )
    if control_path is not None:
        lines += [
            f"control_file = pathlib.Path({str(control_path)!r})",
            "control = json.loads(control_file.read_text(encoding='utf-8')) if control_file.exists() else {'mode': 'ok'}",
            "if control.get('mode') == 'fail':",
            "    sys.stderr.write('fixture trainer failing\\n')",
            "    raise SystemExit(int(control.get('exit_code', 1)))",
        ]
    lines += [
        "job = json.loads(pathlib.Path(os.environ['BENCH_OBS_JOB_FILE']).read_text(encoding='utf-8'))",
        "adapter = pathlib.Path(os.environ['BENCH_OBS_ADAPTER_DIR'])",
        "payload = {'job_id': job['job_id'], 'package': job['package'], 'config_hash': job['config_hash'], 'seed': job['seed']}",
        "canonical = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(',', ':'))",
        "adapter.joinpath('adapter.json').write_text(canonical + '\\n', encoding='utf-8')",
        "adapter.joinpath('weights.bin').write_bytes(hashlib.sha256(canonical.encode()).digest() * 4)",
        "cfg = job.get('config') or {}",
        "adapter_manifest = {",
        "    'schema': 'bench-observation-adapter-manifest.v1',",
        "    'base_model': cfg.get('base_model'),",
        "    'base_model_revision': cfg.get('base_model_revision'),",
        "    'adapter_format': cfg.get('adapter_format'),",
        "    'tokenizer': cfg.get('tokenizer'),",
        "    'tokenizer_revision': cfg.get('tokenizer_revision'),",
        "    'peft_config': None,",
        "}",
        "adapter.joinpath('adapter_manifest.json').write_text(json.dumps(adapter_manifest, ensure_ascii=False, indent=2, sort_keys=True) + '\\n', encoding='utf-8')",
    ]
    return _training_pipeline_write_script(tmp_path / f"pipeline_{name}.py", lines)


def _training_pipeline_evaluator_script(tmp_path, *, name="evaluator", control_path=None, log_path=None):
    lines = []
    if log_path is not None:
        lines.append(
            f"with open({str(log_path)!r}, 'a', encoding='utf-8') as handle:\n    handle.write('evaluator\\n')"
        )
    if control_path is not None:
        lines += [
            f"control_file = pathlib.Path({str(control_path)!r})",
            "control = json.loads(control_file.read_text(encoding='utf-8')) if control_file.exists() else {'mode': 'ok'}",
            "if control.get('mode') == 'fail':",
            "    sys.stderr.write('fixture evaluator failing\\n')",
            "    raise SystemExit(int(control.get('exit_code', 1)))",
        ]
    lines += [
        "rows = [json.loads(line) for line in pathlib.Path(os.environ['BENCH_OBS_EVAL_SET_FILE']).read_text(encoding='utf-8').splitlines() if line.strip()]",
        "out = pathlib.Path(os.environ['BENCH_OBS_RESULTS_FILE'])",
        "out.write_text(''.join(json.dumps({'sample_key': row['sample_key'], 'metrics': {'accuracy': 1.0, 'faithfulness': 0.8}}, ensure_ascii=False, sort_keys=True) + '\\n' for row in rows), encoding='utf-8')",
    ]
    return _training_pipeline_write_script(tmp_path / f"pipeline_{name}.py", lines)


def _training_pipeline_config(path, *, seed=42):
    path = Path(path)
    path.write_text(
        json.dumps(
            {
                "base_model": "Qwen/Qwen3-8B",
                "base_model_revision": "rev-2026-12-30",
                "adapter_format": "peft-lora",
                "seed": seed,
                "hyperparameters": {"epochs": 1, "lr": 0.0001},
            },
            ensure_ascii=False,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    return path


def _training_pipeline_gate_config(path, *, min_accuracy=0.5):
    path = Path(path)
    path.write_text(
        json.dumps(
            {"metrics": {"accuracy": {"min": min_accuracy}}, "min_samples_per_ability": 1},
            ensure_ascii=False,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    return path


def _training_pipeline_control(path, *, mode="ok", exit_code=None):
    payload = {"mode": mode}
    if exit_code is not None:
        payload["exit_code"] = exit_code
    Path(path).write_text(json.dumps(payload) + "\n", encoding="utf-8")


def _training_pipeline_cli(repo_root, args):
    import subprocess
    import sys

    return subprocess.run(
        [sys.executable, "scripts/bench_obs.py", *args],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )


def _training_pipeline_run_args(
    package_dir,
    *,
    config,
    eval_set,
    trainer_cmd,
    evaluator_cmd,
    gate,
    registry,
    out,
):
    return [
        "run-training-pipeline",
        "--package",
        str(package_dir),
        "--config",
        str(config),
        "--eval-set",
        str(eval_set),
        "--trainer-command",
        trainer_cmd,
        "--evaluator-command",
        evaluator_cmd,
        "--gate",
        str(gate),
        "--registry",
        str(registry),
        "--out",
        str(out),
    ]


def _training_pipeline_parse_error(stderr):
    for line in reversed([line for line in stderr.splitlines() if line.strip()]):
        prefix = "run-training-pipeline: "
        if line.startswith(prefix):
            return json.loads(line[len(prefix) :])
    return None


def _training_pipeline_snapshot(root):
    """Recursive {relative_path: [sha256, mtime_ns]} for regular files."""
    root = Path(root)
    snapshot = {}
    if not root.exists():
        return snapshot
    if root.is_file():
        stat = root.stat()
        return {"": [hashlib.sha256(root.read_bytes()).hexdigest(), stat.st_mtime_ns]}
    for path in sorted(root.rglob("*")):
        if path.is_file() and not path.is_symlink():
            stat = path.stat()
            snapshot[path.relative_to(root).as_posix()] = [
                hashlib.sha256(path.read_bytes()).hexdigest(),
                stat.st_mtime_ns,
            ]
    return snapshot


def _training_pipeline_tree(root):
    return {rel: entry[0] for rel, entry in _training_pipeline_snapshot(root).items()}


def _training_pipeline_seed_registry(tmp_path, package_dir, *, gate_pass_path):
    """Register an existing active adapter A using only pre-existing commands."""
    eval_seed_dir = tmp_path / "eval-frozen-seed"
    obs_loop.export_eval_set(package_dir, eval_seed_dir)
    rows = [
        json.loads(line)
        for line in (eval_seed_dir / "eval_set.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    results_path = tmp_path / "seed-results.jsonl"
    results_path.write_text(
        "".join(
            json.dumps(
                {"sample_key": row["sample_key"], "metrics": {"accuracy": 1.0, "faithfulness": 0.8}},
                ensure_ascii=False,
                sort_keys=True,
            )
            + "\n"
            for row in rows
        ),
        encoding="utf-8",
    )
    config = {
        "base_model": "Qwen/Qwen3-8B",
        "base_model_revision": "rev-2026-12-30",
        "adapter_format": "peft-lora",
        "seed": 7,
    }
    job_dir = tmp_path / "seed-job"
    obs_loop.build_training_job(package_dir, config, job_dir)
    adapter_dir = tmp_path / "seed-adapter"
    adapter_dir.mkdir(parents=True, exist_ok=True)
    (adapter_dir / "adapter.json").write_text(
        obs_loop._canonical_json({"adapter": "active-a", "seed": 7}) + "\n", encoding="utf-8"
    )
    (adapter_dir / "weights.bin").write_bytes(hashlib.sha256(b"weights-active-a-7").digest() * 2)
    adapter_manifest = {
        "schema": obs_loop.ADAPTER_MANIFEST_SCHEMA,
        "base_model": config["base_model"],
        "base_model_revision": config["base_model_revision"],
        "adapter_format": config["adapter_format"],
        "tokenizer": None,
        "tokenizer_revision": None,
        "peft_config": None,
    }
    (adapter_dir / "adapter_manifest.json").write_text(
        json.dumps(adapter_manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    run_dir = tmp_path / "seed-run"
    run = obs_loop.run_training_job(job_dir, adapter_dir=adapter_dir, out_dir=run_dir)
    report_path = tmp_path / "seed-report.json"
    obs_loop.build_eval_report(run_dir, eval_seed_dir, results_path, report_path)
    registry = tmp_path / "registry"
    applied = obs_loop.apply_adapter_gate(
        registry,
        run_dir,
        report_path,
        gate_pass_path,
        out_path=tmp_path / "seed-gate-result.json",
    )
    assert applied["passed"] is True
    return {
        "eval_seed_dir": eval_seed_dir,
        "run": run,
        "run_dir": run_dir,
        "registry": registry,
        "active_id": run["adapter"]["adapter_id"],
    }


def _training_pipeline_sha_hex(value):
    return isinstance(value, str) and len(value) == 64 and all(ch in "0123456789abcdef" for ch in value)


def _training_pipeline_manifest_keys():
    return {
        "schema",
        "pipeline_id",
        "status",
        "failed_stage",
        "error",
        "input_digest",
        "package_id",
        "dataset_id",
        "package_manifest_sha256",
        "job_id",
        "config_hash",
        "run_id",
        "adapter_id",
        "adapter_digest",
        "eval_set_digest",
        "eval_set_manifest_sha256",
        "eval_run_id",
        "report_id",
        "gate_id",
        "active_before",
        "active_after",
        "inputs",
        "stages",
        "policy",
    }


def _training_pipeline_expected_stage_digest(stage_dir, names):
    file_hashes = {
        name: hashlib.sha256((Path(stage_dir) / name).read_bytes()).hexdigest() for name in names
    }
    canonical = json.dumps(
        file_hashes, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _training_pipeline_stage_files():
    return {
        "prepare": ["training_job.json"],
        "train": ["training_run.json"],
        "eval_set": ["eval_set.jsonl", "eval_set_manifest.json"],
        "eval": ["eval_run.json", "eval_report.json"],
        "gate": ["gate_result.json"],
    }


def _training_pipeline_fixture(tmp_path, *, seed_registry=True):
    import shlex
    import sys

    package_dir = _heldout_eval_write_package(tmp_path / "pkg", _heldout_eval_default_splits())
    gate_pass = _training_pipeline_gate_config(tmp_path / "gate-pass.json")
    seed_info = None
    if seed_registry:
        seed_info = _training_pipeline_seed_registry(tmp_path, package_dir, gate_pass_path=gate_pass)
        registry = seed_info["registry"]
    else:
        registry = tmp_path / "registry"
    config = _training_pipeline_config(tmp_path / "config-main.json", seed=42)
    trainer = _training_pipeline_trainer_script(tmp_path)
    evaluator = _training_pipeline_evaluator_script(tmp_path)
    return {
        "package_dir": package_dir,
        "gate_pass": gate_pass,
        "seed_info": seed_info,
        "registry": registry,
        "config": config,
        "trainer_cmd": shlex.join([sys.executable, str(trainer)]),
        "evaluator_cmd": shlex.join([sys.executable, str(evaluator)]),
    }


def test_training_pipeline_happy_path_binds_stages_and_rerun_is_unchanged(tmp_path):
    import shlex
    import sys

    repo_root = Path(__file__).resolve().parents[1]
    fixture = _training_pipeline_fixture(tmp_path)
    package_dir = fixture["package_dir"]
    gate_pass = fixture["gate_pass"]
    registry = fixture["registry"]
    seed_info = fixture["seed_info"]
    active_a = seed_info["active_id"]
    active_a_doc = json.loads((registry / "active.json").read_text(encoding="utf-8"))
    config = fixture["config"]
    eval_dir = tmp_path / "eval-new"
    out = tmp_path / "out-main"
    invocation_log = tmp_path / "pipeline-invocations.log"
    trainer_log = _training_pipeline_trainer_script(
        tmp_path, name="trainer_log", log_path=invocation_log
    )
    evaluator_log = _training_pipeline_evaluator_script(
        tmp_path, name="evaluator_log", log_path=invocation_log
    )
    trainer_cmd = shlex.join([sys.executable, str(trainer_log)])
    evaluator_cmd = shlex.join([sys.executable, str(evaluator_log)])

    args = _training_pipeline_run_args(
        package_dir,
        config=config,
        eval_set=eval_dir,
        trainer_cmd=trainer_cmd,
        evaluator_cmd=evaluator_cmd,
        gate=gate_pass,
        registry=registry,
        out=out,
    )
    result = _training_pipeline_cli(repo_root, args)
    assert result.returncode == 0, result.stderr
    stdout_doc = json.loads(result.stdout)
    assert stdout_doc["unchanged"] is False

    manifest_path = out / "pipeline_manifest.json"
    raw = manifest_path.read_bytes()
    manifest = json.loads(raw.decode("utf-8"))
    assert raw == (json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode(
        "utf-8"
    )
    assert "unchanged" not in manifest
    assert {**manifest, "unchanged": False} == stdout_doc
    assert set(manifest.keys()) == _training_pipeline_manifest_keys()
    assert len(manifest) == 24
    assert manifest["schema"] == obs_pipeline.PIPELINE_MANIFEST_SCHEMA
    assert manifest["status"] == "completed"
    assert manifest["failed_stage"] is None and manifest["error"] is None
    assert _training_pipeline_sha_hex(manifest["input_digest"])
    assert len(manifest["pipeline_id"]) == len("obs-pipeline-") + 16
    assert manifest["pipeline_id"].startswith("obs-pipeline-")
    pid_tail = manifest["pipeline_id"][len("obs-pipeline-") :]
    assert len(pid_tail) == 16 and all(ch in "0123456789abcdef" for ch in pid_tail)

    def _canon(value):
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))

    def _sha(text):
        return hashlib.sha256(text.encode("utf-8")).hexdigest()

    # Independent recomputation of the deterministic formulas (REQ-PIPELINE-08).
    canonical_config, _config_hash, _seed = obs_loop._validate_training_config(
        json.loads(config.read_text(encoding="utf-8"))
    )
    expected_config_hash = _sha(_canon(canonical_config))
    expected_trainer_digest = _sha(_canon(shlex.split(trainer_cmd)))
    expected_evaluator_digest = _sha(_canon(shlex.split(evaluator_cmd)))
    normalized_gate = obs_loop._validate_gate_config(
        json.loads(gate_pass.read_text(encoding="utf-8"))
    )
    expected_gate_digest = _sha(_canon(normalized_gate))
    expected_inputs = {
        "package_dir": str(package_dir.resolve()),
        "config_path": str(config.resolve()),
        "gate_path": str(gate_pass.resolve()),
        "registry_dir": str(registry.resolve()),
        "eval_set_dir": str(eval_dir.resolve()),
        "trainer_command_digest": expected_trainer_digest,
        "evaluator_command_digest": expected_evaluator_digest,
        "gate_config_digest": expected_gate_digest,
    }
    assert manifest["inputs"] == expected_inputs
    assert len(manifest["inputs"]) == 8
    binding = {
        "schema": "bench-observation-training-pipeline-inputs.v1",
        "package_id": manifest["package_id"],
        "dataset_id": manifest["dataset_id"],
        "package_manifest_sha256": manifest["package_manifest_sha256"],
        "config_hash": expected_config_hash,
        **expected_inputs,
    }
    expected_input_digest = _sha(_canon(binding))
    assert manifest["input_digest"] == expected_input_digest
    assert manifest["pipeline_id"] == "obs-pipeline-" + expected_input_digest[:16]

    # Bindings mirror the stage artifacts.
    job = json.loads((out / "prepare" / "training_job.json").read_text(encoding="utf-8"))
    run = json.loads((out / "train" / "training_run.json").read_text(encoding="utf-8"))
    eval_run = json.loads((out / "eval" / "eval_run.json").read_text(encoding="utf-8"))
    eval_report = json.loads((out / "eval" / "eval_report.json").read_text(encoding="utf-8"))
    gate_result = json.loads((out / "gate" / "gate_result.json").read_text(encoding="utf-8"))
    eval_manifest = json.loads(
        (eval_dir / "eval_set_manifest.json").read_text(encoding="utf-8")
    )
    assert manifest["package_id"] == job["package"]["package_id"]
    assert manifest["dataset_id"] == job["package"]["dataset_id"]
    assert manifest["package_manifest_sha256"] == job["package"]["package_manifest_sha256"]
    assert manifest["job_id"] == job["job_id"]
    assert manifest["config_hash"] == job["config_hash"] == run["config_hash"] == expected_config_hash
    assert manifest["run_id"] == run["run_id"]
    assert manifest["adapter_id"] == run["adapter"]["adapter_id"]
    assert manifest["adapter_digest"] == run["adapter"]["adapter_digest"]
    assert manifest["eval_set_digest"] == eval_report["eval_set_digest"]
    assert manifest["eval_set_digest"] == eval_run["eval_set_digest"]
    assert manifest["eval_set_digest"] == eval_manifest["eval_set"]["digest"]
    assert manifest["eval_set_manifest_sha256"] == hashlib.sha256(
        (eval_dir / "eval_set_manifest.json").read_bytes()
    ).hexdigest()
    assert manifest["eval_run_id"] == eval_run["eval_run_id"]
    assert manifest["report_id"] == eval_run["report_id"] == eval_report["report_id"]
    assert manifest["gate_id"] == gate_result["gate_id"]
    assert manifest["eval_run_id"] == eval_run["eval_run_id"]

    # Stages: fixed statuses, canonical dirs, independently recomputed digests.
    stage_dirs = {
        "prepare": out / "prepare",
        "train": out / "train",
        "eval_set": eval_dir,
        "eval": out / "eval",
        "gate": out / "gate",
    }
    expected_statuses = {
        "prepare": "completed",
        "train": "completed",
        "eval_set": "exported",
        "eval": "completed",
        "gate": "passed",
    }
    assert set(manifest["stages"].keys()) == set(stage_dirs.keys())
    for stage, names in _training_pipeline_stage_files().items():
        entry = manifest["stages"][stage]
        assert set(entry.keys()) == {"status", "dir", "digest"}
        assert entry["status"] == expected_statuses[stage]
        assert entry["dir"] == str(stage_dirs[stage].resolve())
        assert entry["digest"] == _training_pipeline_expected_stage_digest(stage_dirs[stage], names)

    # Active projection / promotion / audit chain.
    assert manifest["active_before"] == obs_loop._active_projection(active_a_doc)
    active_after_doc = json.loads((registry / "active.json").read_text(encoding="utf-8"))
    assert manifest["active_after"] == obs_loop._active_projection(active_after_doc)
    assert manifest["active_after"]["adapter_id"] == manifest["adapter_id"] != active_a
    assert manifest["active_after"]["eval_report_id"] == manifest["report_id"]
    assert manifest["active_after"]["gate_id"] == manifest["gate_id"]
    assert manifest["active_after"]["run_id"] == manifest["run_id"]
    audit = [
        json.loads(line)
        for line in (registry / "audit.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert [event["seq"] for event in audit] == list(range(1, len(audit) + 1))
    assert audit[-1]["event"] == "adapter_promoted"
    assert audit[-1]["previous_adapter_id"] == active_a
    assert audit[-1]["adapter_id"] == manifest["adapter_id"]
    assert obs_loop.validate_adapter_registry(registry)["valid"] is True
    # Frozen eval export is deterministic: same bytes as the seed export of the package.
    assert (eval_dir / "eval_set.jsonl").read_bytes() == (
        seed_info["eval_seed_dir"] / "eval_set.jsonl"
    ).read_bytes()
    assert (eval_dir / "eval_set_manifest.json").read_bytes() == (
        seed_info["eval_seed_dir"] / "eval_set_manifest.json"
    ).read_bytes()

    out_snapshot = _training_pipeline_snapshot(out)
    registry_snapshot = _training_pipeline_snapshot(registry)
    invocation_lines = invocation_log.read_text(encoding="utf-8").splitlines()
    assert invocation_lines.count("trainer") == 1
    assert invocation_lines.count("evaluator") == 1

    # Idempotent re-run on the same OUT: unchanged=true and nothing rewritten.
    rerun = _training_pipeline_cli(repo_root, args)
    assert rerun.returncode == 0, rerun.stderr
    rerun_doc = json.loads(rerun.stdout)
    assert rerun_doc["unchanged"] is True
    assert {key: value for key, value in rerun_doc.items() if key != "unchanged"} == manifest
    assert _training_pipeline_snapshot(out) == out_snapshot
    assert _training_pipeline_snapshot(registry) == registry_snapshot
    assert invocation_log.read_text(encoding="utf-8").splitlines() == invocation_lines


def test_training_pipeline_eval_set_export_reuse_mismatch_and_tamper(tmp_path):
    import shlex
    import shutil
    import sys

    repo_root = Path(__file__).resolve().parents[1]
    fixture = _training_pipeline_fixture(tmp_path)
    package_dir = fixture["package_dir"]
    registry = fixture["registry"]
    config = fixture["config"]
    gate_pass = fixture["gate_pass"]
    trainer_cmd = fixture["trainer_cmd"]
    evaluator_cmd = fixture["evaluator_cmd"]
    eval_dir = tmp_path / "eval-shared"
    registry_seed_backup = tmp_path / "registry-seed-backup"
    shutil.copytree(registry, registry_seed_backup)

    out1 = tmp_path / "out-1"
    args1 = _training_pipeline_run_args(
        package_dir,
        config=config,
        eval_set=eval_dir,
        trainer_cmd=trainer_cmd,
        evaluator_cmd=evaluator_cmd,
        gate=gate_pass,
        registry=registry,
        out=out1,
    )
    result1 = _training_pipeline_cli(repo_root, args1)
    assert result1.returncode == 0, result1.stderr
    manifest1 = json.loads((out1 / "pipeline_manifest.json").read_text(encoding="utf-8"))
    assert manifest1["stages"]["eval_set"]["status"] == "exported"
    assert manifest1["status"] == "completed"
    eval_tree = _training_pipeline_tree(eval_dir)
    assert set(eval_tree) == {"eval_set.jsonl", "eval_set_manifest.json"}

    # Existing DIR for the same package: validated, bytes untouched, same input binding.
    # Restore the seeded registry to its pre-OUT1 state at the same path (same registry_dir input).
    shutil.rmtree(registry)
    shutil.copytree(registry_seed_backup, registry)
    out2 = tmp_path / "out-2"
    args2 = _training_pipeline_run_args(
        package_dir,
        config=config,
        eval_set=eval_dir,
        trainer_cmd=trainer_cmd,
        evaluator_cmd=evaluator_cmd,
        gate=gate_pass,
        registry=registry,
        out=out2,
    )
    result2 = _training_pipeline_cli(repo_root, args2)
    assert result2.returncode == 0, result2.stderr
    manifest2 = json.loads((out2 / "pipeline_manifest.json").read_text(encoding="utf-8"))
    assert manifest2["status"] == "completed"
    assert manifest2["stages"]["eval_set"]["status"] == "validated"
    assert manifest2["pipeline_id"] == manifest1["pipeline_id"]
    assert manifest2["input_digest"] == manifest1["input_digest"]
    assert manifest2["eval_set_digest"] == manifest1["eval_set_digest"]
    assert manifest2["stages"]["eval_set"]["digest"] == manifest1["stages"]["eval_set"]["digest"]
    assert manifest2["stages"]["eval_set"]["dir"] == str(eval_dir.resolve())
    assert manifest2["active_before"]["adapter_id"] == fixture["seed_info"]["active_id"]
    assert manifest2["active_after"]["adapter_id"] == manifest2["adapter_id"]
    assert _training_pipeline_tree(eval_dir) == eval_tree

    # EVAL_SET_PACKAGE_MISMATCH: foreign ownership is refused without touching DIR or registry.
    eval_foreign = tmp_path / "eval-foreign"
    shutil.copytree(eval_dir, eval_foreign)
    foreign_manifest_path = eval_foreign / "eval_set_manifest.json"
    foreign_doc = json.loads(foreign_manifest_path.read_text(encoding="utf-8"))
    foreign_doc["package_id"] = "obs-pkg-foreign-owner"
    foreign_manifest_path.write_text(
        json.dumps(foreign_doc, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    foreign_snapshot = _training_pipeline_snapshot(eval_foreign)
    registry_snapshot = _training_pipeline_snapshot(registry)
    out3 = tmp_path / "out-3"
    args3 = _training_pipeline_run_args(
        package_dir,
        config=config,
        eval_set=eval_foreign,
        trainer_cmd=trainer_cmd,
        evaluator_cmd=evaluator_cmd,
        gate=gate_pass,
        registry=registry,
        out=out3,
    )
    result3 = _training_pipeline_cli(repo_root, args3)
    assert result3.returncode == 1
    error3 = _training_pipeline_parse_error(result3.stderr)
    assert error3 is not None and error3["code"] == "EVAL_SET_PACKAGE_MISMATCH"
    manifest3 = json.loads((out3 / "pipeline_manifest.json").read_text(encoding="utf-8"))
    assert manifest3["status"] == "failed"
    assert manifest3["failed_stage"] == "eval_set"
    assert manifest3["error"]["code"] == "EVAL_SET_PACKAGE_MISMATCH"
    assert manifest3["error"]["details"]["mismatched"] == ["package_id"]
    assert manifest3["stages"]["prepare"]["status"] == "completed"
    assert manifest3["stages"]["train"]["status"] == "completed"
    assert manifest3["stages"]["eval_set"]["status"] == "failed"
    assert manifest3["stages"]["eval_set"]["digest"] is None
    assert manifest3["stages"]["eval_set"]["dir"] == str(eval_foreign.resolve())
    for later in ("eval", "gate"):
        assert manifest3["stages"][later] == {"status": "pending", "dir": None, "digest": None}
    assert not (out3 / "eval").exists()
    assert not (out3 / "gate").exists()
    assert _training_pipeline_snapshot(eval_foreign) == foreign_snapshot
    assert _training_pipeline_snapshot(registry) == registry_snapshot

    # Tampered eval set content: validate-eval-set fails closed without overwriting DIR.
    eval_tampered = tmp_path / "eval-tampered"
    shutil.copytree(eval_dir, eval_tampered)
    rows = (eval_tampered / "eval_set.jsonl").read_text(encoding="utf-8").splitlines()
    row_doc = json.loads(rows[0])
    row_doc["response"] = "tampered-response"
    rows[0] = json.dumps(row_doc, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    (eval_tampered / "eval_set.jsonl").write_text("\n".join(rows) + "\n", encoding="utf-8")
    tampered_snapshot = _training_pipeline_snapshot(eval_tampered)
    out4 = tmp_path / "out-4"
    args4 = _training_pipeline_run_args(
        package_dir,
        config=config,
        eval_set=eval_tampered,
        trainer_cmd=trainer_cmd,
        evaluator_cmd=evaluator_cmd,
        gate=gate_pass,
        registry=registry,
        out=out4,
    )
    result4 = _training_pipeline_cli(repo_root, args4)
    assert result4.returncode == 1
    manifest4 = json.loads((out4 / "pipeline_manifest.json").read_text(encoding="utf-8"))
    assert manifest4["status"] == "failed"
    assert manifest4["failed_stage"] == "eval_set"
    assert manifest4["error"]["code"] in {"EVAL_SET_INVALID", "EVAL_SET_LEAKAGE"}
    assert "failed_checks" in manifest4["error"]["details"]
    assert "errors" in manifest4["error"]["details"]
    assert manifest4["stages"]["eval_set"]["status"] == "failed"
    assert manifest4["stages"]["eval_set"]["digest"] is None
    assert not (out4 / "eval").exists() and not (out4 / "gate").exists()
    assert _training_pipeline_snapshot(eval_tampered) == tampered_snapshot
    assert _training_pipeline_snapshot(registry) == registry_snapshot


def test_training_pipeline_fail_fast_trainer_evaluator_and_resume(tmp_path):
    import shlex
    import sys

    repo_root = Path(__file__).resolve().parents[1]
    package_dir = _heldout_eval_write_package(tmp_path / "pkg", _heldout_eval_default_splits())
    gate_pass = _training_pipeline_gate_config(tmp_path / "gate-pass.json")
    seed_info = _training_pipeline_seed_registry(tmp_path, package_dir, gate_pass_path=gate_pass)
    registry = seed_info["registry"]
    active_a = seed_info["active_id"]
    config = _training_pipeline_config(tmp_path / "config-main.json", seed=42)
    trainer_control = tmp_path / "trainer-control.json"
    evaluator_control = tmp_path / "evaluator-control.json"
    trainer = _training_pipeline_trainer_script(tmp_path, control_path=trainer_control)
    evaluator = _training_pipeline_evaluator_script(tmp_path, control_path=evaluator_control)
    trainer_cmd = shlex.join([sys.executable, str(trainer)])
    evaluator_cmd = shlex.join([sys.executable, str(evaluator)])
    registry_snapshot = _training_pipeline_snapshot(registry)

    # 1. Trainer exits non-zero: fail-fast at train, no later artifacts, registry untouched.
    _training_pipeline_control(trainer_control, mode="fail", exit_code=3)
    eval_dir = tmp_path / "eval-fail"
    out = tmp_path / "out-resume"
    args = _training_pipeline_run_args(
        package_dir,
        config=config,
        eval_set=eval_dir,
        trainer_cmd=trainer_cmd,
        evaluator_cmd=evaluator_cmd,
        gate=gate_pass,
        registry=registry,
        out=out,
    )
    failed = _training_pipeline_cli(repo_root, args)
    assert failed.returncode == 1
    failed_manifest = json.loads((out / "pipeline_manifest.json").read_text(encoding="utf-8"))
    assert failed_manifest["status"] == "failed"
    assert failed_manifest["failed_stage"] == "train"
    assert failed_manifest["error"]["code"] == "TRAINER_FAILED"
    assert failed_manifest["error"]["details"]["exit_code"] == 3
    assert failed_manifest["stages"]["prepare"]["status"] == "completed"
    assert _training_pipeline_sha_hex(failed_manifest["stages"]["prepare"]["digest"])
    assert failed_manifest["stages"]["train"]["status"] == "failed"
    assert failed_manifest["stages"]["train"]["digest"] is None
    assert failed_manifest["stages"]["train"]["dir"] == str((out / "train").resolve())
    for stage in ("eval_set", "eval", "gate"):
        assert failed_manifest["stages"][stage] == {"status": "pending", "dir": None, "digest": None}
    assert failed_manifest["run_id"] is None and failed_manifest["adapter_id"] is None
    assert failed_manifest["eval_set_digest"] is None and failed_manifest["gate_id"] is None
    assert failed_manifest["active_before"] is None and failed_manifest["active_after"] is None
    failed_job = json.loads((out / "prepare" / "training_job.json").read_text(encoding="utf-8"))
    assert failed_manifest["package_id"] == failed_job["package"]["package_id"]
    assert _training_pipeline_parse_error(failed.stderr)["code"] == "TRAINER_FAILED"
    assert not (out / "train" / "training_run.json").exists()
    assert not (out / "eval").exists() and not (out / "gate").exists()
    assert not eval_dir.exists()
    assert _training_pipeline_snapshot(registry) == registry_snapshot
    prepare_before = _training_pipeline_snapshot(out)["prepare/training_job.json"]
    failed_pipeline_id = failed_manifest["pipeline_id"]

    # 2. Resume with the same inputs after the trainer recovers: prepare is reused.
    _training_pipeline_control(trainer_control, mode="ok", exit_code=None)
    resumed = _training_pipeline_cli(repo_root, args)
    assert resumed.returncode == 0, resumed.stderr
    resumed_doc = json.loads(resumed.stdout)
    assert resumed_doc["unchanged"] is False
    resumed_manifest = json.loads((out / "pipeline_manifest.json").read_text(encoding="utf-8"))
    assert resumed_manifest["status"] == "completed"
    assert resumed_manifest["pipeline_id"] == failed_pipeline_id
    assert resumed_manifest["stages"]["train"]["status"] == "completed"
    assert _training_pipeline_snapshot(out)["prepare/training_job.json"] == prepare_before
    assert eval_dir.exists()
    for stage, names in _training_pipeline_stage_files().items():
        stage_dir = eval_dir if stage == "eval_set" else out / stage
        assert resumed_manifest["stages"][stage]["digest"] == _training_pipeline_expected_stage_digest(
            stage_dir, names
        )
    assert resumed_manifest["active_before"]["adapter_id"] == active_a
    assert resumed_manifest["active_after"]["adapter_id"] == resumed_manifest["adapter_id"] != active_a
    audit = [
        json.loads(line)
        for line in (registry / "audit.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert [event["seq"] for event in audit] == list(range(1, len(audit) + 1))
    promoted = [event for event in audit if event["event"] == "adapter_promoted"]
    assert len(promoted) == 1 and promoted[0]["previous_adapter_id"] == active_a
    adapter_records = sorted((registry / "adapters").glob("*.json"))
    assert len(adapter_records) == 2  # seed A + pipeline adapter, no duplicates
    assert obs_loop.validate_adapter_registry(registry)["valid"] is True
    out_snapshot = _training_pipeline_snapshot(out)
    registry_after_success = _training_pipeline_snapshot(registry)

    # Successful re-run is unchanged and writes nothing.
    unchanged = _training_pipeline_cli(repo_root, args)
    assert unchanged.returncode == 0, unchanged.stderr
    assert json.loads(unchanged.stdout)["unchanged"] is True
    assert _training_pipeline_snapshot(out) == out_snapshot
    assert _training_pipeline_snapshot(registry) == registry_after_success

    # 3. Evaluator exits non-zero: fail-fast at eval, no gate artifacts, registry untouched.
    _training_pipeline_control(evaluator_control, mode="fail", exit_code=4)
    config_eval = _training_pipeline_config(tmp_path / "config-eval.json", seed=43)
    eval_dir2 = tmp_path / "eval-fail-2"
    out2 = tmp_path / "out-eval-fail"
    args2 = _training_pipeline_run_args(
        package_dir,
        config=config_eval,
        eval_set=eval_dir2,
        trainer_cmd=trainer_cmd,
        evaluator_cmd=evaluator_cmd,
        gate=gate_pass,
        registry=registry,
        out=out2,
    )
    eval_failed = _training_pipeline_cli(repo_root, args2)
    assert eval_failed.returncode == 1
    eval_failed_manifest = json.loads((out2 / "pipeline_manifest.json").read_text(encoding="utf-8"))
    assert eval_failed_manifest["status"] == "failed"
    assert eval_failed_manifest["failed_stage"] == "eval"
    assert eval_failed_manifest["error"]["code"] == "EVALUATOR_FAILED"
    assert eval_failed_manifest["error"]["details"]["exit_code"] == 4
    assert eval_failed_manifest["stages"]["prepare"]["status"] == "completed"
    assert eval_failed_manifest["stages"]["train"]["status"] == "completed"
    assert eval_failed_manifest["stages"]["eval_set"]["status"] in {"exported", "validated"}
    assert eval_failed_manifest["stages"]["eval"]["status"] == "failed"
    assert eval_failed_manifest["stages"]["eval"]["digest"] is None
    assert eval_failed_manifest["stages"]["gate"] == {"status": "pending", "dir": None, "digest": None}
    assert eval_failed_manifest["report_id"] is None and eval_failed_manifest["gate_id"] is None
    assert not (out2 / "eval" / "eval_run.json").exists()
    assert not (out2 / "eval" / "eval_report.json").exists()
    assert not (out2 / "gate").exists()
    assert _training_pipeline_snapshot(registry) == registry_after_success

    # Resume after evaluator recovers: prior stages reused, exactly one new audit/record.
    _training_pipeline_control(evaluator_control, mode="ok", exit_code=None)
    trainer_before = _training_pipeline_snapshot(out2)["train/training_run.json"]
    eval_dir2_before = _training_pipeline_snapshot(eval_dir2)
    eval_resumed = _training_pipeline_cli(repo_root, args2)
    assert eval_resumed.returncode == 0, eval_resumed.stderr
    assert json.loads(eval_resumed.stdout)["unchanged"] is False
    eval_resumed_manifest = json.loads((out2 / "pipeline_manifest.json").read_text(encoding="utf-8"))
    assert eval_resumed_manifest["status"] == "completed"
    assert _training_pipeline_snapshot(out2)["train/training_run.json"] == trainer_before
    assert _training_pipeline_snapshot(eval_dir2) == eval_dir2_before
    audit_after_resume = [
        json.loads(line)
        for line in (registry / "audit.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert len(audit_after_resume) == len(audit) + 1
    assert [event["seq"] for event in audit_after_resume] == list(range(1, len(audit_after_resume) + 1))
    assert audit_after_resume[-1]["event"] == "adapter_promoted"
    assert audit_after_resume[-1]["previous_adapter_id"] == resumed_manifest["adapter_id"]
    assert audit_after_resume[-1]["adapter_id"] == eval_resumed_manifest["adapter_id"]
    assert len(sorted((registry / "adapters").glob("*.json"))) == 3
    assert obs_loop.validate_adapter_registry(registry)["valid"] is True


def test_training_pipeline_gate_blocked_keeps_active_and_audits_once(tmp_path):
    repo_root = Path(__file__).resolve().parents[1]
    fixture = _training_pipeline_fixture(tmp_path)
    package_dir = fixture["package_dir"]
    registry = fixture["registry"]
    seed_info = fixture["seed_info"]
    active_a = seed_info["active_id"]
    config = fixture["config"]
    trainer_cmd = fixture["trainer_cmd"]
    evaluator_cmd = fixture["evaluator_cmd"]
    gate_blocked = _training_pipeline_gate_config(tmp_path / "gate-block.json", min_accuracy=1.5)

    eval_dir = tmp_path / "eval-blocked"
    out = tmp_path / "out-blocked"
    args = _training_pipeline_run_args(
        package_dir,
        config=config,
        eval_set=eval_dir,
        trainer_cmd=trainer_cmd,
        evaluator_cmd=evaluator_cmd,
        gate=gate_blocked,
        registry=registry,
        out=out,
    )
    blocked = _training_pipeline_cli(repo_root, args)
    assert blocked.returncode == 1
    doc = json.loads(blocked.stdout)
    assert doc["unchanged"] is False
    manifest = json.loads((out / "pipeline_manifest.json").read_text(encoding="utf-8"))
    assert manifest["status"] == "gate_blocked"
    assert manifest["failed_stage"] is None and manifest["error"] is None
    assert manifest["stages"]["prepare"]["status"] == "completed"
    assert manifest["stages"]["train"]["status"] == "completed"
    assert manifest["stages"]["eval"]["status"] == "completed"
    assert manifest["stages"]["gate"]["status"] == "blocked"
    assert _training_pipeline_sha_hex(manifest["stages"]["gate"]["digest"])
    assert manifest["active_before"]["adapter_id"] == active_a
    assert manifest["active_after"] == manifest["active_before"]
    gate_result = json.loads((out / "gate" / "gate_result.json").read_text(encoding="utf-8"))
    assert gate_result["passed"] is False
    assert gate_result["reasons"]
    assert manifest["gate_id"] == gate_result["gate_id"]
    stderr_error = _training_pipeline_parse_error(blocked.stderr)
    assert stderr_error["code"] == "GATE_BLOCKED"
    assert stderr_error["details"]["gate_id"] == manifest["gate_id"]
    active_doc = json.loads((registry / "active.json").read_text(encoding="utf-8"))
    assert active_doc["adapter_id"] == active_a
    audit = [
        json.loads(line)
        for line in (registry / "audit.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert [event["seq"] for event in audit] == list(range(1, len(audit) + 1))
    blocked_events = [
        event
        for event in audit
        if event["event"] == "promotion_blocked" and event.get("gate_id") == manifest["gate_id"]
    ]
    assert len(blocked_events) == 1

    out_snapshot = _training_pipeline_snapshot(out)
    registry_snapshot = _training_pipeline_snapshot(registry)
    rerun = _training_pipeline_cli(repo_root, args)
    assert rerun.returncode == 1
    rerun_doc = json.loads(rerun.stdout)
    assert rerun_doc["unchanged"] is True
    assert {key: value for key, value in rerun_doc.items() if key != "unchanged"} == manifest
    assert _training_pipeline_snapshot(out) == out_snapshot
    assert _training_pipeline_snapshot(registry) == registry_snapshot
    audit_after = [
        json.loads(line)
        for line in (registry / "audit.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert audit_after == audit
    blocked_after = [
        event
        for event in audit_after
        if event["event"] == "promotion_blocked" and event.get("gate_id") == manifest["gate_id"]
    ]
    assert len(blocked_after) == 1


def test_training_pipeline_input_change_tamper_and_manifest_invalid(tmp_path):
    import shutil

    repo_root = Path(__file__).resolve().parents[1]
    fixture = _training_pipeline_fixture(tmp_path)
    package_dir = fixture["package_dir"]
    registry = fixture["registry"]
    config = fixture["config"]
    gate_pass = fixture["gate_pass"]
    trainer_cmd = fixture["trainer_cmd"]
    evaluator_cmd = fixture["evaluator_cmd"]
    eval_dir = tmp_path / "eval-main"
    out = tmp_path / "out-main"
    args = _training_pipeline_run_args(
        package_dir,
        config=config,
        eval_set=eval_dir,
        trainer_cmd=trainer_cmd,
        evaluator_cmd=evaluator_cmd,
        gate=gate_pass,
        registry=registry,
        out=out,
    )
    first = _training_pipeline_cli(repo_root, args)
    assert first.returncode == 0, first.stderr
    out_snapshot = _training_pipeline_snapshot(out)
    registry_snapshot = _training_pipeline_snapshot(registry)
    eval_snapshot = _training_pipeline_snapshot(eval_dir)
    manifest_path = out / "pipeline_manifest.json"
    manifest_bytes = manifest_path.read_bytes()

    def _assert_rejected(result, code, expected_rc=1):
        assert result.returncode == expected_rc
        error = _training_pipeline_parse_error(result.stderr)
        assert error is not None, result.stderr
        assert error["code"] == code, error

    # Changed input (config seed): PIPELINE_INPUT_CHANGED without overwriting anything.
    config_changed = _training_pipeline_config(tmp_path / "config-changed.json", seed=99)
    changed_args = _training_pipeline_run_args(
        package_dir,
        config=config_changed,
        eval_set=eval_dir,
        trainer_cmd=trainer_cmd,
        evaluator_cmd=evaluator_cmd,
        gate=gate_pass,
        registry=registry,
        out=out,
    )
    changed = _training_pipeline_cli(repo_root, changed_args)
    _assert_rejected(changed, "PIPELINE_INPUT_CHANGED")
    assert changed.stdout.strip() == ""
    assert _training_pipeline_snapshot(out) == out_snapshot
    assert _training_pipeline_snapshot(registry) == registry_snapshot
    assert _training_pipeline_snapshot(eval_dir) == eval_snapshot

    # Tampered stage artifacts: PIPELINE_ARTIFACT_TAMPERED without overwriting anything.
    tamper_cases = [
        ("eval/eval_report.json", b"\n"),
        ("train/training_run.json", b" "),
        ("train/adapter/weights.bin", b"!"),
    ]
    for relative, suffix in tamper_cases:
        target = out / relative
        original = target.read_bytes()
        original_times = target.stat()
        try:
            target.write_bytes(original + suffix)
            tampered_snapshot = _training_pipeline_snapshot(out)
            tampered = _training_pipeline_cli(repo_root, args)
            _assert_rejected(tampered, "PIPELINE_ARTIFACT_TAMPERED")
            assert tampered.stdout.strip() == ""
            assert manifest_path.read_bytes() == manifest_bytes
            assert _training_pipeline_snapshot(out) == tampered_snapshot
            assert _training_pipeline_snapshot(registry) == registry_snapshot
        finally:
            target.write_bytes(original)
            os.utime(target, ns=(original_times.st_atime_ns, original_times.st_mtime_ns))
    assert _training_pipeline_snapshot(out) == out_snapshot

    # Invalid existing manifest: PIPELINE_MANIFEST_INVALID without overwriting the file.
    manifest_times = manifest_path.stat()
    for bad_manifest in (b"{not-json", json.dumps({"schema": "other.v1"}).encode("utf-8")):
        try:
            manifest_path.write_bytes(bad_manifest)
            invalid = _training_pipeline_cli(repo_root, args)
            _assert_rejected(invalid, "PIPELINE_MANIFEST_INVALID")
            assert manifest_path.read_bytes() == bad_manifest
            assert _training_pipeline_snapshot(registry) == registry_snapshot
        finally:
            manifest_path.write_bytes(manifest_bytes)
            os.utime(manifest_path, ns=(manifest_times.st_atime_ns, manifest_times.st_mtime_ns))
    assert _training_pipeline_snapshot(out) == out_snapshot

    # Tampered package: PACKAGE_INVALID on re-run, OUT and registry untouched.
    pkg_copy = tmp_path / "pkg-copy"
    shutil.copytree(package_dir, pkg_copy)
    registry_d = tmp_path / "registry-d"
    eval_dir_d = tmp_path / "eval-d"
    out_d = tmp_path / "out-d"
    args_d = _training_pipeline_run_args(
        pkg_copy,
        config=config,
        eval_set=eval_dir_d,
        trainer_cmd=trainer_cmd,
        evaluator_cmd=evaluator_cmd,
        gate=gate_pass,
        registry=registry_d,
        out=out_d,
    )
    seeded = _training_pipeline_cli(repo_root, args_d)
    assert seeded.returncode == 0, seeded.stderr
    out_d_snapshot = _training_pipeline_snapshot(out_d)
    registry_d_snapshot = _training_pipeline_snapshot(registry_d)
    split_path = pkg_copy / "splits" / "test.jsonl"
    split_path.write_bytes(split_path.read_bytes() + b'{"tampered": true}\n')
    tampered_pkg = _training_pipeline_cli(repo_root, args_d)
    _assert_rejected(tampered_pkg, "PACKAGE_INVALID")
    assert tampered_pkg.stdout.strip() == ""
    assert _training_pipeline_snapshot(out_d) == out_d_snapshot
    assert _training_pipeline_snapshot(registry_d) == registry_d_snapshot


def test_training_pipeline_preflight_validation_order_and_exit_codes(tmp_path):
    import shlex
    import sys

    repo_root = Path(__file__).resolve().parents[1]
    package_dir = _heldout_eval_write_package(tmp_path / "pkg", _heldout_eval_default_splits())
    gate_pass = _training_pipeline_gate_config(tmp_path / "gate-pass.json")
    config = _training_pipeline_config(tmp_path / "config-main.json", seed=42)
    trainer = _training_pipeline_trainer_script(tmp_path)
    evaluator = _training_pipeline_evaluator_script(tmp_path)
    trainer_cmd = shlex.join([sys.executable, str(trainer)])
    evaluator_cmd = shlex.join([sys.executable, str(evaluator)])
    registry = tmp_path / "registry"
    out = tmp_path / "out-preflight"
    base = _training_pipeline_run_args(
        package_dir,
        config=config,
        eval_set=tmp_path / "eval-preflight",
        trainer_cmd=trainer_cmd,
        evaluator_cmd=evaluator_cmd,
        gate=gate_pass,
        registry=registry,
        out=out,
    )

    def _assert_preflight_failure(result, code, expected_rc):
        assert result.returncode == expected_rc, (result.returncode, result.stderr)
        assert result.stdout.strip() == ""
        error = _training_pipeline_parse_error(result.stderr)
        assert error is not None and error["code"] == code, (error, result.stderr)
        assert not out.exists()
        assert not registry.exists()

    # argparse usage error: missing required option / unknown option -> exit 2, no files.
    missing_gate = []
    skip_next = False
    for token in base:
        if skip_next:
            skip_next = False
            continue
        if token == "--gate":
            skip_next = True
            continue
        missing_gate.append(token)
    result = _training_pipeline_cli(repo_root, missing_gate)
    assert result.returncode == 2 and result.stdout.strip() == ""
    assert not out.exists()
    result = _training_pipeline_cli(repo_root, [*base, "--unknown-flag", "x"])
    assert result.returncode == 2 and result.stdout.strip() == ""
    assert not out.exists()

    # CONFIG_INVALID (exit 2) wins over a bad gate and bad commands.
    missing_config = tmp_path / "does-not-exist" / "config.json"
    result = _training_pipeline_cli(
        repo_root,
        _training_pipeline_run_args(
            package_dir,
            config=missing_config,
            eval_set=tmp_path / "eval-preflight",
            trainer_cmd="   ",
            evaluator_cmd=evaluator_cmd,
            gate=tmp_path / "missing-gate.json",
            registry=registry,
            out=out,
        ),
    )
    _assert_preflight_failure(result, "CONFIG_INVALID", 2)
    bad_config = tmp_path / "bad-config.json"
    bad_config.write_text("{not-json", encoding="utf-8")
    result = _training_pipeline_cli(
        repo_root,
        _training_pipeline_run_args(
            package_dir,
            config=bad_config,
            eval_set=tmp_path / "eval-preflight",
            trainer_cmd=trainer_cmd,
            evaluator_cmd=evaluator_cmd,
            gate=gate_pass,
            registry=registry,
            out=out,
        ),
    )
    _assert_preflight_failure(result, "CONFIG_INVALID", 2)

    # GATE_CONFIG_INVALID (exit 2) wins over bad commands and bad package.
    bad_gate = tmp_path / "bad-gate.json"
    bad_gate.write_text("[]\n", encoding="utf-8")
    result = _training_pipeline_cli(
        repo_root,
        _training_pipeline_run_args(
            tmp_path / "missing-package",
            config=config,
            eval_set=tmp_path / "eval-preflight",
            trainer_cmd="",
            evaluator_cmd=evaluator_cmd,
            gate=bad_gate,
            registry=registry,
            out=out,
        ),
    )
    _assert_preflight_failure(result, "GATE_CONFIG_INVALID", 2)
    semantic_gate = tmp_path / "semantic-gate.json"
    semantic_gate.write_text(json.dumps({"metrics": {"accuracy": "high"}}), encoding="utf-8")
    result = _training_pipeline_cli(
        repo_root,
        _training_pipeline_run_args(
            package_dir,
            config=config,
            eval_set=tmp_path / "eval-preflight",
            trainer_cmd=trainer_cmd,
            evaluator_cmd=evaluator_cmd,
            gate=semantic_gate,
            registry=registry,
            out=out,
        ),
    )
    _assert_preflight_failure(result, "GATE_CONFIG_INVALID", 2)

    # USAGE (exit 2) for empty/unparseable commands wins over a missing package.
    for trainer_value, evaluator_value in (
        ("   ", evaluator_cmd),
        (trainer_cmd, ""),
        ('python "unterminated', evaluator_cmd),
    ):
        result = _training_pipeline_cli(
            repo_root,
            _training_pipeline_run_args(
                tmp_path / "missing-package",
                config=config,
                eval_set=tmp_path / "eval-preflight",
                trainer_cmd=trainer_value,
                evaluator_cmd=evaluator_value,
                gate=gate_pass,
                registry=registry,
                out=out,
            ),
        )
        _assert_preflight_failure(result, "USAGE", 2)

    # Package admission failures (exit 1): missing and not-ready packages.
    result = _training_pipeline_cli(
        repo_root,
        _training_pipeline_run_args(
            tmp_path / "missing-package",
            config=config,
            eval_set=tmp_path / "eval-preflight",
            trainer_cmd=trainer_cmd,
            evaluator_cmd=evaluator_cmd,
            gate=gate_pass,
            registry=registry,
            out=out,
        ),
    )
    _assert_preflight_failure(result, "PACKAGE_MISSING", 1)
    not_ready_pkg = _heldout_eval_write_package(
        tmp_path / "pkg-not-ready", _heldout_eval_default_splits(), readiness="draft"
    )
    result = _training_pipeline_cli(
        repo_root,
        _training_pipeline_run_args(
            not_ready_pkg,
            config=config,
            eval_set=tmp_path / "eval-preflight",
            trainer_cmd=trainer_cmd,
            evaluator_cmd=evaluator_cmd,
            gate=gate_pass,
            registry=registry,
            out=out,
        ),
    )
    _assert_preflight_failure(result, "PACKAGE_NOT_READY", 1)

# ---------------------------------------------------------------------------
# Multi-report eval robustness (eval suite + stability gate)
# ---------------------------------------------------------------------------


def _eval_robustness_cli(*args, repo_root=None):
    import subprocess
    import sys

    repo_root = repo_root or Path(__file__).resolve().parents[1]
    return subprocess.run(
        [sys.executable, "scripts/bench_obs.py", *[str(item) for item in args]],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )


def _eval_robustness_canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _eval_robustness_sha(value):
    return hashlib.sha256(_eval_robustness_canonical(value).encode("utf-8")).hexdigest()


def _eval_robustness_ability_key(row):
    ability_id = row["ability_id"]
    version = row.get("ability_version")
    if version is None or (isinstance(version, str) and not version.strip()):
        return ability_id
    return f"{ability_id}@{version}"


def _eval_robustness_build_reports(tmp_path, fixture, weights, *, name="r", omit_ability=None):
    eval_dir = Path(fixture["eval_dir"])
    rows = [
        json.loads(line)
        for line in (eval_dir / "eval_set.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    report_paths = []
    for index, weight in enumerate(weights):
        payloads = []
        for row in rows:
            ability = _eval_robustness_ability_key(row)
            if omit_ability is not None and ability == omit_ability:
                continue
            payloads.append({"sample_key": row["sample_key"], "metrics": {"accuracy": weight}})
        results_path = tmp_path / f"{name}-{index}-results.jsonl"
        results_path.write_text(
            "".join(
                json.dumps(payload, ensure_ascii=False, sort_keys=True) + "\n"
                for payload in payloads
            ),
            encoding="utf-8",
        )
        report_path = tmp_path / f"{name}-{index}-report.json"
        obs_loop.build_eval_report(
            fixture["run_dir"], fixture["eval_dir"], results_path, report_path
        )
        report_paths.append(report_path)
    return report_paths


def _eval_robustness_make_suite(tmp_path, fixture, weights, *, name="suite", omit_ability=None):
    report_paths = _eval_robustness_build_reports(
        tmp_path, fixture, weights, name=name, omit_ability=omit_ability
    )
    out_dir = tmp_path / f"{name}-out"
    obs_loop.aggregate_eval_reports(
        fixture["run_dir"], fixture["eval_dir"], report_paths, out_dir
    )
    return {
        "report_paths": report_paths,
        "suite_path": out_dir / "eval_suite.json",
        "suite": json.loads((out_dir / "eval_suite.json").read_text(encoding="utf-8")),
    }


def _eval_robustness_write_gate(tmp_path, name, config):
    path = tmp_path / f"{name}.json"
    path.write_text(
        json.dumps(config, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8"
    )
    return path


def _eval_robustness_resign_suite(suite, **updates):
    doc = json.loads(json.dumps(suite))
    doc.update(updates)
    body = {
        key: value for key, value in doc.items() if key not in ("suite_id", "suite_digest")
    }
    suite_id, suite_digest = obs_loop._eval_suite_identity(body)
    doc["suite_id"] = suite_id
    doc["suite_digest"] = suite_digest
    return doc


def _eval_robustness_audit(registry):
    path = Path(registry) / "audit.jsonl"
    if not path.exists():
        return []
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def _eval_robustness_copy_tree(src, dst):
    import shutil

    shutil.copytree(src, dst)
    return Path(dst)


def test_eval_robustness_aggregate_suite_stats_determinism_and_missing(tmp_path):
    repo_root = Path(__file__).resolve().parents[1]
    fx = _eval_runner_fixture(tmp_path / "fx", seed=42)
    report_paths = _eval_robustness_build_reports(tmp_path, fx, [0.7, 0.8, 0.9], name="full")
    report_docs = [json.loads(path.read_text(encoding="utf-8")) for path in report_paths]

    out_a = tmp_path / "suite-a"
    out_b = tmp_path / "suite-b"
    res_a = _eval_robustness_cli(
        "aggregate-eval-reports",
        "--run",
        fx["run_dir"],
        "--eval-set",
        fx["eval_dir"],
        "--reports",
        *report_paths,
        "--out",
        out_a,
        repo_root=repo_root,
    )
    assert res_a.returncode == 0, res_a.stderr
    payload_a = json.loads(res_a.stdout)
    suite_path_a = out_a / "eval_suite.json"
    assert payload_a["suite_path"] == str(suite_path_a.resolve())
    raw_a = suite_path_a.read_bytes()
    suite_a = json.loads(raw_a.decode("utf-8"))
    assert {key: value for key, value in payload_a.items() if key != "suite_path"} == suite_a

    res_b = _eval_robustness_cli(
        "aggregate-eval-reports",
        "--run",
        fx["run_dir"],
        "--eval-set",
        fx["eval_dir"],
        "--reports",
        report_paths[2],
        report_paths[0],
        report_paths[1],
        "--out",
        out_b,
        repo_root=repo_root,
    )
    assert res_b.returncode == 0, res_b.stderr
    raw_b = (out_b / "eval_suite.json").read_bytes()
    assert raw_b == raw_a

    assert suite_a["schema"] == obs_loop.EVAL_SUITE_SCHEMA
    assert set(suite_a.keys()) == set(obs_loop.EVAL_SUITE_TOP_LEVEL_KEYS)
    assert len(suite_a) == 17
    assert suite_a["report_count"] == 3
    assert suite_a["sample_count"] == 3
    run_doc = fx["run_doc"]
    assert suite_a["run_id"] == run_doc["run_id"]
    assert suite_a["job_id"] == run_doc["job_id"]
    assert suite_a["adapter_id"] == run_doc["adapter"]["adapter_id"]
    assert suite_a["adapter_digest"] == run_doc["adapter"]["adapter_digest"]
    assert suite_a["package_id"] == run_doc["package"]["package_id"]
    assert suite_a["dataset_id"] == run_doc["package"]["dataset_id"]
    assert suite_a["package_manifest_sha256"] == run_doc["package"]["package_manifest_sha256"]
    first_report = report_docs[0]
    assert suite_a["eval_set_digest"] == first_report["eval_set"]["digest"]
    assert suite_a["eval_set_manifest_sha256"] == first_report["eval_set"]["manifest_sha256"]

    report_ids = [item["report_id"] for item in suite_a["reports"]]
    assert report_ids == sorted(report_ids)
    digest_by_id = {doc["report_id"]: _eval_robustness_sha(doc) for doc in report_docs}
    for item in suite_a["reports"]:
        assert set(item.keys()) == set(obs_loop.EVAL_SUITE_REPORT_KEYS)
        assert item["report_digest"] == digest_by_id[item["report_id"]]
        assert item["sample_count"] == 3
        assert item["result_count"] == 3
        assert item["missing_sample_count"] == 0
        assert item["missing_sample_keys"] == []

    body = {key: value for key, value in suite_a.items() if key not in ("suite_id", "suite_digest")}
    expected_suite_id = (
        "obs-suite-"
        + hashlib.sha256(_eval_robustness_canonical(body).encode("utf-8")).hexdigest()[:16]
    )
    assert suite_a["suite_id"] == expected_suite_id
    expected_digest = hashlib.sha256(
        _eval_robustness_canonical({**body, "suite_id": expected_suite_id}).encode("utf-8")
    ).hexdigest()
    assert suite_a["suite_digest"] == expected_digest

    raw_text = raw_a.decode("utf-8")
    assert str(tmp_path) not in raw_text
    assert "timestamp" not in raw_text
    assert "generated_at" not in suite_a

    ability_names = ["ability-alpha@1.0.0", "local-ops-smoke@1.0.0", "local-ops-smoke@1.0.1"]
    assert sorted(suite_a["overall"].keys()) == ["accuracy"]
    assert sorted(suite_a["by_ability"].keys()) == ability_names
    expected_stat_keys = set(obs_loop.EVAL_SUITE_STAT_KEYS)
    for scope_stats in [
        suite_a["overall"]["accuracy"],
        *[suite_a["by_ability"][ability]["metrics"]["accuracy"] for ability in ability_names],
    ]:
        assert set(scope_stats.keys()) == expected_stat_keys
        assert scope_stats["n_reports"] == 3
        assert scope_stats["mean"] == 0.8
        assert scope_stats["sample_stddev"] == 0.1
        assert scope_stats["ci_low"] == 0.686839
        assert scope_stats["ci_high"] == 0.913161
        assert scope_stats["missing"] == 0
        assert scope_stats["null"] == 0
        assert scope_stats["absent"] == 0
    assert suite_a["overall"]["accuracy"]["n"] == 9
    for ability in ability_names:
        assert suite_a["by_ability"][ability]["samples"] == 1
        assert suite_a["by_ability"][ability]["metrics"]["accuracy"]["n"] == 3

    fx_missing = _eval_runner_fixture(tmp_path / "fx-missing", seed=42)
    omitted_ability = "local-ops-smoke@1.0.1"
    missing_paths = _eval_robustness_build_reports(
        tmp_path, fx_missing, [0.7, 0.8, 0.9], name="missing", omit_ability=omitted_ability
    )
    missing_out = tmp_path / "suite-missing"
    obs_loop.aggregate_eval_reports(
        fx_missing["run_dir"], fx_missing["eval_dir"], missing_paths, missing_out
    )
    suite_missing = json.loads((missing_out / "eval_suite.json").read_text(encoding="utf-8"))
    assert omitted_ability in suite_missing["by_ability"]
    assert suite_missing["by_ability"][omitted_ability]["samples"] == 1
    assert suite_missing["by_ability"][omitted_ability]["metrics"]["accuracy"] == {
        "n_reports": 0,
        "mean": None,
        "sample_stddev": None,
        "ci_low": None,
        "ci_high": None,
        "missing": 3,
        "null": 0,
        "absent": 0,
        "n": 0,
    }
    omitted_report = json.loads(missing_paths[0].read_text(encoding="utf-8"))
    assert omitted_report["missing_sample_count"] == 1
    assert len(omitted_report["missing_sample_keys"]) == 1
    for item in suite_missing["reports"]:
        assert item["missing_sample_count"] == 1
        assert item["missing_sample_keys"] == omitted_report["missing_sample_keys"]

    single_out = tmp_path / "suite-single"
    obs_loop.aggregate_eval_reports(fx["run_dir"], fx["eval_dir"], report_paths[:1], single_out)
    suite_single = json.loads((single_out / "eval_suite.json").read_text(encoding="utf-8"))
    assert suite_single["report_count"] == 1
    single_stat = suite_single["overall"]["accuracy"]
    assert single_stat["n_reports"] == 1
    assert single_stat["mean"] == 0.7
    assert single_stat["sample_stddev"] is None
    assert single_stat["ci_low"] is None
    assert single_stat["ci_high"] is None
    assert single_stat["missing"] == 0

    capture_script = _eval_runner_capture_script(tmp_path, "robustness_capture")
    capture_file = tmp_path / "robustness-capture.json"
    eval_out = tmp_path / "run-eval-out"
    obs_loop.run_eval(
        fx["run_dir"],
        fx["eval_dir"],
        _eval_runner_command(capture_script, capture_file),
        "robustness-evaluator",
        eval_out,
    )
    run_eval_report_path = eval_out / "eval_report.json"
    run_eval_doc = json.loads(run_eval_report_path.read_text(encoding="utf-8"))
    assert "eval_run_id" in run_eval_doc
    run_eval_out = tmp_path / "suite-run-eval"
    obs_loop.aggregate_eval_reports(
        fx["run_dir"], fx["eval_dir"], [run_eval_report_path], run_eval_out
    )
    suite_from_run_eval = json.loads((run_eval_out / "eval_suite.json").read_text(encoding="utf-8"))
    assert suite_from_run_eval["reports"][0]["report_id"] == run_eval_doc["report_id"]
    assert suite_from_run_eval["reports"][0]["report_digest"] == _eval_robustness_sha(run_eval_doc)


def test_eval_robustness_aggregate_rejects_mismatch_duplicate_and_invalid_inputs(tmp_path):
    repo_root = Path(__file__).resolve().parents[1]
    fx = _eval_runner_fixture(tmp_path / "fx", seed=42)
    report_paths = _eval_robustness_build_reports(tmp_path, fx, [0.7, 0.8], name="neg")
    base_doc = json.loads(report_paths[0].read_text(encoding="utf-8"))

    mutations = {
        "run_id": lambda doc: doc.__setitem__("run_id", "obs-run-wrong"),
        "adapter_id": lambda doc: doc.__setitem__("adapter_id", "obs-adapter-wrong"),
        "adapter_digest": lambda doc: doc.__setitem__("adapter_digest", "0" * 64),
        "package_id": lambda doc: doc.__setitem__("package_id", "obs-pkg-wrong"),
        "dataset_id": lambda doc: doc.__setitem__("dataset_id", "obs-dataset-wrong"),
        "package_manifest_sha256": lambda doc: doc.__setitem__("package_manifest_sha256", "0" * 64),
        "eval_set_digest": lambda doc: doc.__setitem__("eval_set_digest", "0" * 64),
        "eval_set.digest": lambda doc: doc["eval_set"].__setitem__("digest", "0" * 64),
        "eval_set_manifest_sha256": lambda doc: doc.__setitem__("eval_set_manifest_sha256", "0" * 64),
    }
    for index, (field, mutate) in enumerate(mutations.items()):
        doc = json.loads(json.dumps(base_doc))
        mutate(doc)
        tampered = tmp_path / f"tampered-{index}.json"
        tampered.write_text(json.dumps(doc, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
        out_dir = tmp_path / f"out-mismatch-{index}"
        res = _eval_robustness_cli(
            "aggregate-eval-reports",
            "--run",
            fx["run_dir"],
            "--eval-set",
            fx["eval_dir"],
            "--reports",
            report_paths[0],
            tampered,
            "--out",
            out_dir,
            repo_root=repo_root,
        )
        assert res.returncode == 1, (field, res.stderr)
        assert "EVAL_SUITE_MISMATCH" in res.stderr, (field, res.stderr)
        assert not (out_dir / "eval_suite.json").exists()

    existing_out = tmp_path / "out-existing"
    existing_out.mkdir(parents=True, exist_ok=True)
    sentinel = existing_out / "eval_suite.json"
    sentinel.write_bytes(b"keep-existing-suite-bytes")
    tampered_doc = json.loads(json.dumps(base_doc))
    tampered_doc["run_id"] = "obs-run-wrong"
    tampered = tmp_path / "tampered-existing.json"
    tampered.write_text(json.dumps(tampered_doc, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
    res = _eval_robustness_cli(
        "aggregate-eval-reports",
        "--run",
        fx["run_dir"],
        "--eval-set",
        fx["eval_dir"],
        "--reports",
        tampered,
        "--out",
        existing_out,
        repo_root=repo_root,
    )
    assert res.returncode == 1 and "EVAL_SUITE_MISMATCH" in res.stderr
    assert sentinel.read_bytes() == b"keep-existing-suite-bytes"

    duplicate_out = tmp_path / "out-duplicate"
    res = _eval_robustness_cli(
        "aggregate-eval-reports",
        "--run",
        fx["run_dir"],
        "--eval-set",
        fx["eval_dir"],
        "--reports",
        report_paths[0],
        report_paths[0],
        "--out",
        duplicate_out,
        repo_root=repo_root,
    )
    assert res.returncode == 1 and "EVAL_SUITE_INVALID" in res.stderr
    assert not (duplicate_out / "eval_suite.json").exists()
    copy_report = tmp_path / "report-copy.json"
    copy_report.write_text(report_paths[0].read_text(encoding="utf-8"), encoding="utf-8")
    res = _eval_robustness_cli(
        "aggregate-eval-reports",
        "--run",
        fx["run_dir"],
        "--eval-set",
        fx["eval_dir"],
        "--reports",
        report_paths[0],
        copy_report,
        "--out",
        duplicate_out,
        repo_root=repo_root,
    )
    assert res.returncode == 1 and "EVAL_SUITE_INVALID" in res.stderr

    bad_json = tmp_path / "bad.json"
    bad_json.write_text("{not-json", encoding="utf-8")
    non_object = tmp_path / "non-object.json"
    non_object.write_text("[1, 2]\n", encoding="utf-8")
    wrong_schema = tmp_path / "wrong-schema.json"
    wrong_schema_doc = json.loads(json.dumps(base_doc))
    wrong_schema_doc["schema"] = "other-schema.v1"
    wrong_schema.write_text(json.dumps(wrong_schema_doc) + "\n", encoding="utf-8")
    bad_shape = tmp_path / "bad-shape.json"
    bad_shape_doc = json.loads(json.dumps(base_doc))
    del bad_shape_doc["metrics"]
    bad_shape.write_text(json.dumps(bad_shape_doc) + "\n", encoding="utf-8")
    invalid_reports = [
        ("missing", tmp_path / "does-not-exist.json"),
        ("bad_json", bad_json),
        ("non_object", non_object),
        ("wrong_schema", wrong_schema),
        ("bad_shape", bad_shape),
    ]
    for label, bad_path in invalid_reports:
        out_dir = tmp_path / f"out-invalid-{label}"
        res = _eval_robustness_cli(
            "aggregate-eval-reports",
            "--run",
            fx["run_dir"],
            "--eval-set",
            fx["eval_dir"],
            "--reports",
            report_paths[0],
            bad_path,
            "--out",
            out_dir,
            repo_root=repo_root,
        )
        assert res.returncode == 2, (label, res.stderr)
        assert "EVAL_REPORT_INVALID" in res.stderr, (label, res.stderr)
        assert not (out_dir / "eval_suite.json").exists()

    not_frozen = tmp_path / "not-frozen"
    not_frozen.mkdir()
    res = _eval_robustness_cli(
        "aggregate-eval-reports",
        "--run",
        fx["run_dir"],
        "--eval-set",
        not_frozen,
        "--reports",
        report_paths[0],
        "--out",
        tmp_path / "out-eval-set",
        repo_root=repo_root,
    )
    assert res.returncode == 2 and "EVAL_SET_INVALID" in res.stderr
    assert not (tmp_path / "out-eval-set" / "eval_suite.json").exists()

    res = _eval_robustness_cli(
        "aggregate-eval-reports",
        "--run",
        tmp_path / "missing-run",
        "--eval-set",
        fx["eval_dir"],
        "--reports",
        report_paths[0],
        "--out",
        tmp_path / "out-run",
        repo_root=repo_root,
    )
    assert res.returncode == 1 and "RUN_MISSING" in res.stderr
    assert not (tmp_path / "out-run" / "eval_suite.json").exists()

    res = _eval_robustness_cli(
        "aggregate-eval-reports",
        "--run",
        fx["run_dir"],
        "--eval-set",
        fx["eval_dir"],
        "--reports",
        "--out",
        tmp_path / "out-empty",
        repo_root=repo_root,
    )
    assert res.returncode == 2
    with pytest.raises(obs_loop.TrainingLoopError) as exc:
        obs_loop.aggregate_eval_reports(
            fx["run_dir"], fx["eval_dir"], [], tmp_path / "out-empty-fn"
        )
    assert exc.value.code == "USAGE"


def test_eval_robustness_gate_stability_config_validation(tmp_path):
    repo_root = Path(__file__).resolve().parents[1]
    fx = _eval_runner_fixture(tmp_path / "fx", seed=42)
    report_paths = _eval_robustness_build_reports(tmp_path, fx, [0.8], name="cfg")
    report_doc = json.loads(report_paths[0].read_text(encoding="utf-8"))
    metrics = {"accuracy": {"min": 0.5}}

    normalized = obs_loop._validate_gate_config(
        {
            "metrics": metrics,
            "min_samples_per_ability": 1,
            "stability": {"min_repeats": 2, "min_ci_low": 0.6},
        }
    )
    assert normalized == {
        "metrics": {"accuracy": {"min": 0.5}},
        "min_samples_per_ability": 1,
        "stability": {"min_repeats": 2, "min_ci_low": 0.6},
    }
    assert obs_loop._validate_gate_config({"metrics": metrics})["stability"] is None
    assert obs_loop._validate_gate_config({"metrics": metrics, "stability": {}})["stability"] == {
        "min_repeats": None,
        "min_ci_low": None,
    }
    assert obs_loop._validate_gate_config(
        {"metrics": metrics, "stability": {"min_repeats": 0}}
    )["stability"] == {"min_repeats": 0, "min_ci_low": None}
    assert obs_loop._validate_gate_config(
        {"metrics": metrics, "stability": {"min_ci_low": 0.6}}
    )["stability"] == {"min_repeats": None, "min_ci_low": 0.6}

    invalid_stability = [
        "yes",
        [],
        None,
        3,
        {"unknown": 1},
        {"min_repeats": -1},
        {"min_repeats": 1.5},
        {"min_repeats": True},
        {"min_repeats": "2"},
        {"min_ci_low": float("nan")},
        {"min_ci_low": float("inf")},
        {"min_ci_low": -float("inf")},
        {"min_ci_low": "0.6"},
        {"min_ci_low": True},
    ]
    for stability in invalid_stability:
        with pytest.raises(obs_loop.TrainingLoopError) as exc:
            obs_loop._validate_gate_config({"metrics": metrics, "stability": stability})
        assert exc.value.code == "GATE_CONFIG_INVALID", stability
        with pytest.raises(obs_loop.TrainingLoopError) as exc2:
            obs_loop.evaluate_adapter_gate(
                report_doc, {"metrics": metrics, "stability": stability}
            )
        assert exc2.value.code == "GATE_CONFIG_INVALID"

    for bad in [
        {"metrics": {}},
        {"metrics": {"accuracy": {"min": 0.9, "max": 0.1}}},
        {"metrics": metrics, "min_samples_per_ability": -1},
        {"metrics": metrics, "min_samples_per_ability": True},
        {"metrics": metrics, "min_samples_per_ability": 1.5},
    ]:
        with pytest.raises(obs_loop.TrainingLoopError) as exc:
            obs_loop._validate_gate_config(bad)
        assert exc.value.code == "GATE_CONFIG_INVALID"

    gate_path = tmp_path / "gate-invalid-stability.json"
    gate_path.write_text(
        json.dumps(
            {
                "metrics": metrics,
                "min_samples_per_ability": 1,
                "stability": {"min_repeats": -2},
            }
        )
        + "\n",
        encoding="utf-8",
    )
    registry = tmp_path / "registry-invalid"
    res = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        registry,
        "--run",
        fx["run_dir"],
        "--report",
        report_paths[0],
        "--gate",
        gate_path,
        repo_root=repo_root,
    )
    assert res.returncode == 2, res.stderr
    assert "GATE_CONFIG_INVALID" in res.stderr
    assert not registry.exists()

    gate_cfg = {"metrics": metrics, "min_samples_per_ability": 1, "stability": {"min_repeats": 1}}
    gate = obs_loop.evaluate_adapter_gate(report_doc, gate_cfg)
    assert gate["passed"] is True
    assert gate["config"] == gate_cfg


def test_eval_robustness_gate_suite_reasons_order_and_baseline(tmp_path):
    fx = _eval_runner_fixture(tmp_path / "fx", seed=42)
    suite_info = _eval_robustness_make_suite(tmp_path, fx, [0.7, 0.8, 0.9], name="gate")
    suite = suite_info["suite"]
    abilities = sorted(suite["by_ability"])
    base_metrics = {"accuracy": {"min": 0.5}}
    ok_cfg = {
        "metrics": base_metrics,
        "min_samples_per_ability": 1,
        "stability": {"min_repeats": 3, "min_ci_low": 0.65},
    }
    gate = obs_loop.evaluate_adapter_gate(suite, ok_cfg)
    assert gate["passed"] is True
    assert gate["reasons"] == []
    assert gate["config"] == ok_cfg
    assert gate["report_id"] is None
    assert gate["suite_id"] == suite["suite_id"]
    assert gate["suite_digest"] == suite["suite_digest"]
    assert set(gate.keys()) == {
        "schema",
        "gate_id",
        "passed",
        "reasons",
        "checks",
        "config",
        "report_id",
        "suite_id",
        "suite_digest",
        "adapter_id",
        "adapter_digest",
        "package_id",
        "dataset_id",
        "baseline_report_id",
        "policy",
    }

    equality_gate = obs_loop.evaluate_adapter_gate(
        suite,
        {
            "metrics": base_metrics,
            "min_samples_per_ability": 1,
            "stability": {"min_repeats": 3, "min_ci_low": 0.686839},
        },
    )
    assert equality_gate["passed"] is True
    strict_gate = obs_loop.evaluate_adapter_gate(
        suite,
        {
            "metrics": base_metrics,
            "min_samples_per_ability": 1,
            "stability": {"min_ci_low": 0.68684},
        },
    )
    assert strict_gate["passed"] is False
    ci_reasons = [reason for reason in strict_gate["reasons"] if reason["code"] == "ci_low_below_min"]
    assert [reason["scope"] for reason in ci_reasons] == ["overall", *[f"ability:{a}" for a in abilities]]
    for reason in ci_reasons:
        assert reason["metric"] == "accuracy"
        assert reason["value"] == 0.686839
        assert reason["threshold"] == 0.68684
        assert reason["message"]

    repeats_gate = obs_loop.evaluate_adapter_gate(
        suite,
        {
            "metrics": base_metrics,
            "min_samples_per_ability": 1,
            "stability": {"min_repeats": 4},
        },
    )
    assert repeats_gate["passed"] is False
    assert len(repeats_gate["reasons"]) == 1
    repeat_reason = repeats_gate["reasons"][0]
    assert {
        key: repeat_reason[key]
        for key in ("code", "scope", "metric", "value", "threshold")
    } == {
        "code": "insufficient_repeats",
        "scope": "suite",
        "metric": None,
        "value": 3,
        "threshold": 4,
    }
    assert repeat_reason["message"]
    single_info = _eval_robustness_make_suite(tmp_path, fx, [0.7], name="single")
    single_gate = obs_loop.evaluate_adapter_gate(
        single_info["suite"],
        {
            "metrics": base_metrics,
            "min_samples_per_ability": 1,
            "stability": {"min_repeats": 2},
        },
    )
    assert single_gate["reasons"][0]["value"] == 1

    report_doc = json.loads(Path(suite_info["report_paths"][0]).read_text(encoding="utf-8"))
    legacy_repeat_gate = obs_loop.evaluate_adapter_gate(
        report_doc,
        {
            "metrics": base_metrics,
            "min_samples_per_ability": 1,
            "stability": {"min_repeats": 2},
        },
    )
    assert legacy_repeat_gate["reasons"][0]["code"] == "insufficient_repeats"
    assert legacy_repeat_gate["reasons"][0]["value"] == 1
    assert legacy_repeat_gate["reasons"][0]["scope"] == "suite"
    assert legacy_repeat_gate["reasons"][0]["metric"] is None
    legacy_ci_gate = obs_loop.evaluate_adapter_gate(
        report_doc,
        {
            "metrics": base_metrics,
            "min_samples_per_ability": 1,
            "stability": {"min_ci_low": 0.5},
        },
    )
    assert [r["code"] for r in legacy_ci_gate["reasons"]] == ["ci_low_below_min"] * (1 + len(abilities))
    assert all(r["value"] is None and r["threshold"] == 0.5 for r in legacy_ci_gate["reasons"])
    assert [r["scope"] for r in legacy_ci_gate["reasons"]] == [
        "overall",
        *[f"ability:{a}" for a in abilities],
    ]

    composite_cfg = {
        "metrics": {"accuracy": {"min": 0.85}, "faithfulness": {"min": 0.5}},
        "min_samples_per_ability": 2,
        "stability": {"min_repeats": 4, "min_ci_low": 0.9},
    }
    composite = obs_loop.evaluate_adapter_gate(suite, composite_cfg)
    seq = [(r["code"], r["scope"], r["metric"]) for r in composite["reasons"]]
    expected = [
        ("below_min", "overall", "accuracy"),
        ("metric_missing", "overall", "faithfulness"),
    ]
    for ability in abilities:
        expected.extend(
            [
                ("ability_min_samples", f"ability:{ability}", None),
                ("below_min", f"ability:{ability}", "accuracy"),
                ("ability_metric_missing", f"ability:{ability}", "faithfulness"),
            ]
        )
    expected.append(("insufficient_repeats", "suite", None))
    for metric in ["accuracy", "faithfulness"]:
        expected.append(("ci_low_below_min", "overall", metric))
        for ability in abilities:
            expected.append(("ci_low_below_min", f"ability:{ability}", metric))
    assert seq == expected
    assert composite["passed"] is False
    assert all(
        set(check.keys()) == {"scope", "metric", "passed", "rules", "value"}
        for check in composite["checks"]
    )
    assert composite["checks"][0]["value"] == 0.8
    assert composite["checks"][1]["value"] is None

    above_gate = obs_loop.evaluate_adapter_gate(
        suite, {"metrics": {"accuracy": {"max": 0.75}}, "min_samples_per_ability": 1}
    )
    assert [r["code"] for r in above_gate["reasons"]] == ["above_max"] * (1 + len(abilities))
    assert above_gate["reasons"][0]["value"] == 0.8

    baseline_fx = _eval_runner_fixture(tmp_path / "fx-baseline", seed=43)
    baseline_info = _eval_robustness_make_suite(tmp_path, baseline_fx, [0.9], name="baseline")
    baseline_suite = baseline_info["suite"]
    assert baseline_suite["eval_set_digest"] == suite["eval_set_digest"]
    drop_gate = obs_loop.evaluate_adapter_gate(
        suite,
        {"metrics": {"accuracy": {"max_drop": 0.05}}, "min_samples_per_ability": 1},
        baseline_report=baseline_suite,
    )
    assert drop_gate["passed"] is False
    drop_reasons = [r for r in drop_gate["reasons"] if r["code"] == "drop_exceeds"]
    assert len(drop_reasons) == 1 + len(abilities)
    assert drop_reasons[0]["value"] == 0.8
    assert drop_reasons[0]["baseline"] == 0.9
    assert drop_gate["baseline_report_id"] == baseline_suite["suite_id"]
    drop_ok = obs_loop.evaluate_adapter_gate(
        suite,
        {"metrics": {"accuracy": {"max_drop": 0.15}}, "min_samples_per_ability": 1},
        baseline_report=baseline_suite,
    )
    assert drop_ok["passed"] is True

    mismatched_baseline = _eval_robustness_resign_suite(baseline_suite, eval_set_digest="0" * 64)
    with pytest.raises(obs_loop.TrainingLoopError) as exc:
        obs_loop.evaluate_adapter_gate(
            suite,
            {"metrics": base_metrics, "min_samples_per_ability": 1},
            baseline_report=mismatched_baseline,
        )
    assert exc.value.code == "BASELINE_EVAL_SET_MISMATCH"
    with pytest.raises(obs_loop.TrainingLoopError) as exc:
        obs_loop.evaluate_adapter_gate(
            suite,
            {"metrics": base_metrics, "min_samples_per_ability": 1},
            baseline_report={"schema": "nope"},
        )
    assert exc.value.code == "EVAL_REPORT_INVALID"
    broken_baseline = json.loads(json.dumps(baseline_suite))
    broken_baseline["suite_digest"] = "0" * 64
    with pytest.raises(obs_loop.TrainingLoopError) as exc:
        obs_loop.evaluate_adapter_gate(
            suite,
            {"metrics": base_metrics, "min_samples_per_ability": 1},
            baseline_report=broken_baseline,
        )
    assert exc.value.code == "EVAL_SUITE_INVALID"


def test_eval_robustness_apply_gate_suite_promotion_registry_and_idempotency(tmp_path):
    repo_root = Path(__file__).resolve().parents[1]
    fx = _eval_runner_fixture(tmp_path / "fx", seed=42)
    suite_info = _eval_robustness_make_suite(tmp_path, fx, [0.7, 0.8, 0.9], name="promote")
    suite_path = suite_info["suite_path"]
    suite = suite_info["suite"]
    gate_config = {
        "metrics": {"accuracy": {"min": 0.5}},
        "min_samples_per_ability": 1,
        "stability": {"min_repeats": 3, "min_ci_low": 0.65},
    }
    gate_path = _eval_robustness_write_gate(tmp_path, "gate-promote", gate_config)
    registry = tmp_path / "registry"
    gate_out = tmp_path / "gate-out.json"
    res = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        registry,
        "--run",
        fx["run_dir"],
        "--report",
        suite_path,
        "--gate",
        gate_path,
        "--out",
        gate_out,
        repo_root=repo_root,
    )
    assert res.returncode == 0, res.stderr
    payload = json.loads(res.stdout)
    assert payload["passed"] is True
    assert payload["applied"] is True
    gate_doc = json.loads(gate_out.read_text(encoding="utf-8"))
    assert gate_doc == payload["gate"]
    gate_doc_file = registry / "gates" / f"{gate_doc['gate_id']}.json"
    assert gate_doc_file.exists()
    assert gate_doc_file.read_bytes() == gate_out.read_bytes()
    assert set(gate_doc.keys()) == {
        "schema",
        "gate_id",
        "passed",
        "reasons",
        "checks",
        "config",
        "report_id",
        "suite_id",
        "suite_digest",
        "adapter_id",
        "adapter_digest",
        "package_id",
        "dataset_id",
        "baseline_report_id",
        "policy",
    }
    assert gate_doc["report_id"] is None
    assert gate_doc["suite_id"] == suite["suite_id"]
    assert gate_doc["suite_digest"] == suite["suite_digest"]
    assert gate_doc["config"] == gate_config
    assert gate_doc["reasons"] == []
    assert gate_doc["baseline_report_id"] is None
    assert gate_doc["policy"] == obs_loop.ADAPTER_GATE_POLICY
    suite_gate_core = {
        "schema": obs_loop.ADAPTER_GATE_RESULT_SCHEMA,
        "report_id": None,
        "adapter_id": suite["adapter_id"],
        "adapter_digest": suite["adapter_digest"],
        "package_id": suite["package_id"],
        "dataset_id": suite["dataset_id"],
        "baseline_report_id": None,
        "config": gate_config,
        "reasons": [],
        "suite_id": suite["suite_id"],
        "suite_digest": suite["suite_digest"],
    }
    expected_gate_id = (
        "obs-gate-"
        + hashlib.sha256(_eval_robustness_canonical(suite_gate_core).encode("utf-8")).hexdigest()[:16]
    )
    assert gate_doc["gate_id"] == expected_gate_id

    suite_copy = registry / "eval-suites" / f"{suite['suite_id']}.json"
    assert suite_copy.exists()
    assert _eval_robustness_canonical(json.loads(suite_copy.read_text(encoding="utf-8"))) == _eval_robustness_canonical(suite)
    assert not (registry / "eval-reports").exists() or not list((registry / "eval-reports").glob("*.json"))

    adapter_id = suite["adapter_id"]
    record = json.loads((registry / "adapters" / f"{adapter_id}.json").read_text(encoding="utf-8"))
    assert record["eval_report_id"] == suite["suite_id"]
    assert record["eval_report_digest"] == _eval_robustness_sha(suite)
    assert record["suite_digest"] == suite["suite_digest"]
    assert record["gate_passed"] is True
    assert record["gate_id"] == gate_doc["gate_id"]

    active = json.loads((registry / "active.json").read_text(encoding="utf-8"))
    assert active["eval_report_id"] == suite["suite_id"]
    assert active["suite_digest"] == suite["suite_digest"]
    assert active["adapter_id"] == adapter_id

    audit = _eval_robustness_audit(registry)
    assert len(audit) == 1
    assert audit[0]["event"] == "adapter_registered"
    assert audit[0]["suite_digest"] == suite["suite_digest"]
    assert audit[0]["eval_report_id"] == suite["suite_id"]
    assert audit[0]["rollback_basis"] is None

    status_res = _eval_robustness_cli("adapter-status", "--registry", registry, repo_root=repo_root)
    assert status_res.returncode == 0, status_res.stderr
    status = json.loads(status_res.stdout)
    assert status["valid"] is True
    assert status["active"]["suite_digest"] == suite["suite_digest"]
    assert status["active"]["eval_report_id"] == suite["suite_id"]

    validate_res = _eval_robustness_cli("validate-adapter-registry", "--registry", registry, repo_root=repo_root)
    assert validate_res.returncode == 0, validate_res.stderr
    validation = json.loads(validate_res.stdout)
    assert validation["valid"] is True
    checks = {check["name"]: check["ok"] for check in validation["checks"]}
    assert checks[f"adapter_suite_digest_matches:{adapter_id}"] is True
    assert checks["active_suite_digest_matches"] is True
    names = [check["name"] for check in validation["checks"]]
    assert (
        names.index(f"adapter_eval_report_digest:{adapter_id}")
        < names.index(f"adapter_suite_digest_matches:{adapter_id}")
        < names.index(f"adapter_gate_passed:{adapter_id}")
    )
    assert (
        names.index("active_eval_report_matches")
        < names.index("active_suite_digest_matches")
        < names.index("active_provenance_matches")
    )

    active_bytes = (registry / "active.json").read_bytes()
    audit_count = len(audit)
    repeat_res = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        registry,
        "--run",
        fx["run_dir"],
        "--report",
        suite_path,
        "--gate",
        gate_path,
        "--out",
        gate_out,
        repo_root=repo_root,
    )
    assert repeat_res.returncode == 0, repeat_res.stderr
    repeated = json.loads(repeat_res.stdout)
    assert repeated["unchanged"] is True
    assert repeated["applied"] is True
    assert repeated["audit_event"] is None
    assert (registry / "active.json").read_bytes() == active_bytes
    assert len(_eval_robustness_audit(registry)) == audit_count

    conflict_suite_reg = _eval_robustness_copy_tree(registry, tmp_path / "registry-suite-conflict")
    (conflict_suite_reg / "eval-suites" / f"{suite['suite_id']}.json").write_text(
        json.dumps({"tampered": True}) + "\n", encoding="utf-8"
    )
    conflict_res = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        conflict_suite_reg,
        "--run",
        fx["run_dir"],
        "--report",
        suite_path,
        "--gate",
        gate_path,
        repo_root=repo_root,
    )
    assert conflict_res.returncode == 1, conflict_res.stderr
    assert "EVAL_SUITE_CONFLICT" in conflict_res.stderr

    conflict_gate_reg = _eval_robustness_copy_tree(registry, tmp_path / "registry-gate-conflict")
    (conflict_gate_reg / "gates" / f"{gate_doc['gate_id']}.json").write_text(
        json.dumps({"tampered": True}) + "\n", encoding="utf-8"
    )
    conflict_gate_res = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        conflict_gate_reg,
        "--run",
        fx["run_dir"],
        "--report",
        suite_path,
        "--gate",
        gate_path,
        repo_root=repo_root,
    )
    assert conflict_gate_res.returncode == 1, conflict_gate_res.stderr
    assert "GATE_RECORD_CONFLICT" in conflict_gate_res.stderr

    fx2 = _eval_runner_fixture(tmp_path / "fx2", seed=43)
    suite2_info = _eval_robustness_make_suite(tmp_path, fx2, [0.82, 0.84, 0.86], name="promote2")
    suite2 = suite2_info["suite"]
    res2 = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        registry,
        "--run",
        fx2["run_dir"],
        "--report",
        suite2_info["suite_path"],
        "--gate",
        gate_path,
        repo_root=repo_root,
    )
    assert res2.returncode == 0, res2.stderr
    payload2 = json.loads(res2.stdout)
    assert payload2["passed"] is True
    assert payload2["audit_event"]["event"] == "adapter_promoted"
    assert payload2["audit_event"]["suite_digest"] == suite2["suite_digest"]
    active2 = json.loads((registry / "active.json").read_text(encoding="utf-8"))
    assert active2["adapter_id"] == suite2["adapter_id"]
    assert active2["suite_digest"] == suite2["suite_digest"]

    rollback_res = _eval_robustness_cli(
        "rollback-adapter",
        "--registry",
        registry,
        "--to",
        adapter_id,
        "--reason",
        "rollback-suite",
        repo_root=repo_root,
    )
    assert rollback_res.returncode == 0, rollback_res.stderr
    rollback = json.loads(rollback_res.stdout)
    assert rollback["active"]["suite_digest"] == suite["suite_digest"]
    assert rollback["active"]["eval_report_id"] == suite["suite_id"]
    assert rollback["audit_event"]["event"] == "adapter_rolled_back"
    assert rollback["audit_event"]["suite_digest"] == suite["suite_digest"]
    validate_after = obs_loop.validate_adapter_registry(registry)
    assert validate_after["valid"] is True


def test_eval_robustness_apply_gate_suite_rejections_and_legacy_report_compat(tmp_path):
    repo_root = Path(__file__).resolve().parents[1]
    fx = _eval_runner_fixture(tmp_path / "fx", seed=42)
    full_info = _eval_robustness_make_suite(tmp_path, fx, [0.7, 0.8, 0.9], name="rejfull")
    full_suite = full_info["suite"]
    abilities = sorted(full_suite["by_ability"])

    def apply_and_expect(label, suite_path, gate_config, registry=None, expect_exit=1, out_name=None):
        gate_path = _eval_robustness_write_gate(tmp_path, f"gate-{label}", gate_config)
        reg = registry or (tmp_path / f"registry-{label}")
        out_path = tmp_path / f"{out_name or label}-out.json"
        res = _eval_robustness_cli(
            "apply-eval-gate",
            "--registry",
            reg,
            "--run",
            fx["run_dir"],
            "--report",
            suite_path,
            "--gate",
            gate_path,
            "--out",
            out_path,
            repo_root=repo_root,
        )
        assert res.returncode == expect_exit, (label, res.stderr, res.stdout[:400])
        return res, reg, gate_path, out_path

    single_info = _eval_robustness_make_suite(tmp_path, fx, [0.7], name="rej-single")
    single_gate_cfg = {
        "metrics": {"accuracy": {"min": 0.5}},
        "min_samples_per_ability": 1,
        "stability": {"min_repeats": 3, "min_ci_low": 0.65},
    }
    res, reg, gate_path, out_path = apply_and_expect(
        "insufficient-repeats", single_info["suite_path"], single_gate_cfg
    )
    payload = json.loads(res.stdout)
    assert payload["passed"] is False
    assert payload["applied"] is False
    reasons = payload["gate"]["reasons"]
    repeats = [r for r in reasons if r["code"] == "insufficient_repeats"]
    assert len(repeats) == 1
    assert {key: repeats[0][key] for key in ("code", "scope", "metric", "value", "threshold")} == {
        "code": "insufficient_repeats",
        "scope": "suite",
        "metric": None,
        "value": 1,
        "threshold": 3,
    }
    assert any(r["code"] == "ci_low_below_min" for r in reasons)
    assert reasons.index(repeats[0]) < next(
        i for i, r in enumerate(reasons) if r["code"] == "ci_low_below_min"
    )
    assert not (reg / "active.json").exists()
    assert not (reg / "adapters").exists() or not list((reg / "adapters").glob("*.json"))
    audit = _eval_robustness_audit(reg)
    assert len(audit) == 1
    assert audit[0]["event"] == "promotion_blocked"
    assert audit[0]["gate_id"] == payload["gate"]["gate_id"]
    assert audit[0]["eval_report_id"] == single_info["suite"]["suite_id"]
    assert audit[0]["suite_digest"] == single_info["suite"]["suite_digest"]
    assert audit[0]["preserved_active"] is None
    assert audit[0]["rollback_basis"] is None
    assert audit[0]["reasons"] == reasons
    assert (reg / "eval-suites" / f"{single_info['suite']['suite_id']}.json").exists()
    assert (reg / "gates" / f"{payload['gate']['gate_id']}.json").exists()
    assert json.loads(out_path.read_text(encoding="utf-8")) == payload["gate"]
    res_repeat, _, _, _ = apply_and_expect(
        "insufficient-repeats",
        single_info["suite_path"],
        single_gate_cfg,
        registry=reg,
        out_name="insufficient-repeats-repeat",
    )
    assert len(_eval_robustness_audit(reg)) == 1

    res, reg, _, _ = apply_and_expect(
        "ability-min-samples",
        full_info["suite_path"],
        {"metrics": {"accuracy": {"min": 0.5}}, "min_samples_per_ability": 2},
    )
    payload = json.loads(res.stdout)
    assert payload["passed"] is False
    min_reasons = [r for r in payload["gate"]["reasons"] if r["code"] == "ability_min_samples"]
    assert [(r["scope"], r["value"], r["threshold"]) for r in min_reasons] == [
        (f"ability:{a}", 1, 2) for a in abilities
    ]
    assert not (reg / "active.json").exists()

    res, reg, _, _ = apply_and_expect(
        "metric-missing",
        full_info["suite_path"],
        {
            "metrics": {"accuracy": {"min": 0.5}, "faithfulness": {"min": 0.5}},
            "min_samples_per_ability": 1,
        },
    )
    payload = json.loads(res.stdout)
    assert [(r["code"], r["scope"], r["metric"]) for r in payload["gate"]["reasons"]] == [
        ("metric_missing", "overall", "faithfulness")
    ] + [("ability_metric_missing", f"ability:{a}", "faithfulness") for a in abilities]

    res, reg, _, _ = apply_and_expect(
        "ci-low",
        full_info["suite_path"],
        {
            "metrics": {"accuracy": {"min": 0.5}},
            "min_samples_per_ability": 1,
            "stability": {"min_ci_low": 0.75},
        },
    )
    payload = json.loads(res.stdout)
    assert [
        (r["code"], r["scope"], r["metric"], r["value"], r["threshold"])
        for r in payload["gate"]["reasons"]
    ] == [
        ("ci_low_below_min", "overall", "accuracy", 0.686839, 0.75),
        *[
            ("ci_low_below_min", f"ability:{a}", "accuracy", 0.686839, 0.75)
            for a in abilities
        ],
    ]
    assert not (reg / "active.json").exists()

    pass_registry = tmp_path / "registry-promoted"
    pass_gate = {
        "metrics": {"accuracy": {"min": 0.5}},
        "min_samples_per_ability": 1,
        "stability": {"min_repeats": 3, "min_ci_low": 0.65},
    }
    pass_gate_path = _eval_robustness_write_gate(tmp_path, "gate-promoted", pass_gate)
    pass_res = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        pass_registry,
        "--run",
        fx["run_dir"],
        "--report",
        full_info["suite_path"],
        "--gate",
        pass_gate_path,
        repo_root=repo_root,
    )
    assert pass_res.returncode == 0, pass_res.stderr
    active_bytes = (pass_registry / "active.json").read_bytes()
    audit_before = len(_eval_robustness_audit(pass_registry))
    reject_gate = {
        "metrics": {"accuracy": {"min": 0.5}},
        "min_samples_per_ability": 1,
        "stability": {"min_ci_low": 0.75},
    }
    reject_gate_path = _eval_robustness_write_gate(tmp_path, "gate-reject-after-active", reject_gate)
    reject_res = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        pass_registry,
        "--run",
        fx["run_dir"],
        "--report",
        full_info["suite_path"],
        "--gate",
        reject_gate_path,
        repo_root=repo_root,
    )
    assert reject_res.returncode == 1
    reject_payload = json.loads(reject_res.stdout)
    assert reject_payload["passed"] is False
    assert reject_payload["active"] == json.loads(active_bytes.decode("utf-8"))
    assert (pass_registry / "active.json").read_bytes() == active_bytes
    audit_after = _eval_robustness_audit(pass_registry)
    assert len(audit_after) == audit_before + 1
    blocked = audit_after[-1]
    assert blocked["event"] == "promotion_blocked"
    assert blocked["eval_report_id"] == full_suite["suite_id"]
    assert blocked["suite_digest"] == full_suite["suite_digest"]
    expected_projection = obs_loop._active_projection(json.loads(active_bytes.decode("utf-8")))
    assert blocked["preserved_active"] == expected_projection
    assert blocked["rollback_basis"] == expected_projection
    assert "suite_digest" not in expected_projection
    assert len(expected_projection) == 12

    invalid_suite_docs = {
        "digest": {**full_suite, "suite_digest": "0" * 64},
        "report_count": _eval_robustness_resign_suite(full_suite, report_count=2),
    }
    broken_overall = json.loads(json.dumps(full_suite))
    del broken_overall["overall"]
    invalid_suite_docs["missing_overall"] = broken_overall
    for index, (label, doc) in enumerate(invalid_suite_docs.items()):
        path = tmp_path / f"invalid-suite-{index}.json"
        path.write_text(
            json.dumps(doc, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8"
        )
        gate_path = _eval_robustness_write_gate(
            tmp_path,
            f"gate-invalid-suite-{label}",
            {"metrics": {"accuracy": {"min": 0.5}}, "min_samples_per_ability": 1},
        )
        reg = tmp_path / f"registry-invalid-suite-{index}"
        res = _eval_robustness_cli(
            "apply-eval-gate",
            "--registry",
            reg,
            "--run",
            fx["run_dir"],
            "--report",
            path,
            "--gate",
            gate_path,
            repo_root=repo_root,
        )
        assert res.returncode == 1, (label, res.stderr)
        assert "EVAL_SUITE_INVALID" in res.stderr, (label, res.stderr)
        assert not reg.exists()

    binding_mutations = {
        "run_id": "obs-run-other",
        "job_id": "obs-job-other",
        "adapter_id": "obs-adapter-other",
        "adapter_digest": "0" * 64,
        "package_id": "obs-pkg-other",
        "dataset_id": "obs-dataset-other",
        "package_manifest_sha256": "0" * 64,
    }
    for field, value in binding_mutations.items():
        doc = _eval_robustness_resign_suite(full_suite, **{field: value})
        path = tmp_path / f"mismatch-suite-{field}.json"
        path.write_text(
            json.dumps(doc, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8"
        )
        gate_path = _eval_robustness_write_gate(
            tmp_path,
            f"gate-mismatch-{field}",
            {"metrics": {"accuracy": {"min": 0.5}}, "min_samples_per_ability": 1},
        )
        reg = tmp_path / f"registry-mismatch-{field}"
        res = _eval_robustness_cli(
            "apply-eval-gate",
            "--registry",
            reg,
            "--run",
            fx["run_dir"],
            "--report",
            path,
            "--gate",
            gate_path,
            repo_root=repo_root,
        )
        assert res.returncode == 1, (field, res.stderr)
        assert "EVAL_SUITE_MISMATCH" in res.stderr, (field, res.stderr)
        assert not reg.exists()

    report_path = Path(full_info["report_paths"][0])
    report_doc = json.loads(report_path.read_text(encoding="utf-8"))
    legacy_gate_config = {"metrics": {"accuracy": {"min": 0.5}}, "min_samples_per_ability": 1}
    legacy_gate_path = _eval_robustness_write_gate(tmp_path, "legacy-gate", legacy_gate_config)
    legacy_registry = tmp_path / "legacy-registry"
    legacy_out = tmp_path / "legacy-gate-out.json"
    res = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        legacy_registry,
        "--run",
        fx["run_dir"],
        "--report",
        report_path,
        "--gate",
        legacy_gate_path,
        "--out",
        legacy_out,
        repo_root=repo_root,
    )
    assert res.returncode == 0, res.stderr
    legacy_payload = json.loads(res.stdout)
    legacy_gate = legacy_payload["gate"]
    assert set(legacy_gate.keys()) == {
        "schema",
        "gate_id",
        "passed",
        "reasons",
        "checks",
        "config",
        "report_id",
        "adapter_id",
        "adapter_digest",
        "package_id",
        "dataset_id",
        "baseline_report_id",
        "policy",
    }
    assert "suite_id" not in legacy_gate and "suite_digest" not in legacy_gate
    assert legacy_gate["report_id"] == report_doc["report_id"]
    assert legacy_gate["config"] == legacy_gate_config
    legacy_core = {
        "schema": obs_loop.ADAPTER_GATE_RESULT_SCHEMA,
        "report_id": report_doc["report_id"],
        "adapter_id": report_doc["adapter_id"],
        "adapter_digest": report_doc["adapter_digest"],
        "package_id": report_doc["package_id"],
        "dataset_id": report_doc["dataset_id"],
        "baseline_report_id": None,
        "config": legacy_gate_config,
        "reasons": [],
    }
    assert legacy_gate["gate_id"] == (
        "obs-gate-"
        + hashlib.sha256(_eval_robustness_canonical(legacy_core).encode("utf-8")).hexdigest()[:16]
    )
    legacy_record = json.loads(
        (legacy_registry / "adapters" / f"{report_doc['adapter_id']}.json").read_text(
            encoding="utf-8"
        )
    )
    assert "suite_digest" not in legacy_record
    assert legacy_record["eval_report_id"] == report_doc["report_id"]
    assert legacy_record["eval_report_digest"] == _eval_robustness_sha(report_doc)
    legacy_active = json.loads((legacy_registry / "active.json").read_text(encoding="utf-8"))
    assert "suite_digest" not in legacy_active
    assert legacy_active["eval_report_id"] == report_doc["report_id"]
    legacy_audit = _eval_robustness_audit(legacy_registry)
    assert len(legacy_audit) == 1 and "suite_digest" not in legacy_audit[0]
    assert (legacy_registry / "eval-reports" / f"{report_doc['report_id']}.json").exists()
    assert not (legacy_registry / "eval-suites").exists()
    legacy_validation = obs_loop.validate_adapter_registry(legacy_registry)
    assert legacy_validation["valid"] is True
    assert not any("suite_digest" in check["name"] for check in legacy_validation["checks"])
    legacy_active_bytes = (legacy_registry / "active.json").read_bytes()
    legacy_audit_count = len(legacy_audit)
    repeat_legacy = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        legacy_registry,
        "--run",
        fx["run_dir"],
        "--report",
        report_path,
        "--gate",
        legacy_gate_path,
        repo_root=repo_root,
    )
    assert repeat_legacy.returncode == 0, repeat_legacy.stderr
    repeat_payload = json.loads(repeat_legacy.stdout)
    assert repeat_payload["unchanged"] is True
    assert repeat_payload["applied"] is True
    assert repeat_payload["audit_event"] is None
    assert (legacy_registry / "active.json").read_bytes() == legacy_active_bytes
    assert len(_eval_robustness_audit(legacy_registry)) == legacy_audit_count


def test_eval_robustness_registry_tools_rollback_baseline_and_index_compat(tmp_path):
    repo_root = Path(__file__).resolve().parents[1]
    fx = _eval_runner_fixture(tmp_path / "fx", seed=42)
    suite_info = _eval_robustness_make_suite(tmp_path, fx, [0.7, 0.8, 0.9], name="reg")
    suite = suite_info["suite"]
    gate_config = {
        "metrics": {"accuracy": {"min": 0.5}},
        "min_samples_per_ability": 1,
        "stability": {"min_repeats": 3, "min_ci_low": 0.65},
    }
    gate_path = _eval_robustness_write_gate(tmp_path, "reg-gate", gate_config)
    registry = tmp_path / "registry"
    applied = obs_loop.apply_adapter_gate(registry, fx["run_dir"], suite_info["suite_path"], gate_path)
    assert applied["passed"] is True
    adapter_id = suite["adapter_id"]

    bad_record_reg = _eval_robustness_copy_tree(registry, tmp_path / "registry-bad-record")
    record_path = bad_record_reg / "adapters" / f"{adapter_id}.json"
    record_doc = json.loads(record_path.read_text(encoding="utf-8"))
    record_doc["suite_digest"] = "0" * 64
    record_path.write_text(
        json.dumps(record_doc, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    bad_validation = obs_loop.validate_adapter_registry(bad_record_reg)
    assert bad_validation["valid"] is False
    assert f"adapter_suite_digest_matches:{adapter_id}" in bad_validation["failed_checks"]

    bad_active_reg = _eval_robustness_copy_tree(registry, tmp_path / "registry-bad-active")
    active_path = bad_active_reg / "active.json"
    active_doc = json.loads(active_path.read_text(encoding="utf-8"))
    active_doc["suite_digest"] = "0" * 64
    active_path.write_text(
        json.dumps(active_doc, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    bad_active_validation = obs_loop.validate_adapter_registry(bad_active_reg)
    assert bad_active_validation["valid"] is False
    assert "active_suite_digest_matches" in bad_active_validation["failed_checks"]
    status_bad = _eval_robustness_cli("adapter-status", "--registry", bad_active_reg, repo_root=repo_root)
    assert status_bad.returncode == 1
    with pytest.raises(obs_loop.TrainingLoopError) as exc:
        obs_loop.resolve_active_adapter(bad_active_reg, tmp_path / "bad-active-adapter.json")
    assert exc.value.code == "ACTIVE_ADAPTER_PROVENANCE_MISMATCH"

    corrupt_reg = _eval_robustness_copy_tree(registry, tmp_path / "registry-corrupt-suite")
    suite_copy_path = corrupt_reg / "eval-suites" / f"{suite['suite_id']}.json"
    suite_copy_doc = json.loads(suite_copy_path.read_text(encoding="utf-8"))
    suite_copy_doc["overall"]["accuracy"]["mean"] = 0.99
    suite_copy_path.write_text(
        json.dumps(suite_copy_doc, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    corrupt_validation = obs_loop.validate_adapter_registry(corrupt_reg)
    assert corrupt_validation["valid"] is False
    assert f"adapter_eval_report_digest:{adapter_id}" in corrupt_validation["failed_checks"]
    assert f"adapter_suite_digest_matches:{adapter_id}" in corrupt_validation["failed_checks"]

    fx2 = _eval_runner_fixture(tmp_path / "fx2", seed=43)
    suite2_info = _eval_robustness_make_suite(tmp_path, fx2, [0.82, 0.84, 0.86], name="reg2")
    applied2 = obs_loop.apply_adapter_gate(registry, fx2["run_dir"], suite2_info["suite_path"], gate_path)
    assert applied2["passed"] is True
    assert obs_loop.validate_adapter_registry(registry)["valid"] is True
    rolled = obs_loop.rollback_adapter(registry, to_adapter_id=adapter_id, reason="suite-rollback")
    assert rolled["active"]["suite_digest"] == suite["suite_digest"]
    assert rolled["audit_event"]["suite_digest"] == suite["suite_digest"]
    assert obs_loop.validate_adapter_registry(registry)["valid"] is True

    resolved_out = tmp_path / "active_adapter.json"
    resolved_res = _eval_robustness_cli(
        "resolve-active-adapter", "--registry", registry, "--out", resolved_out, repo_root=repo_root
    )
    assert resolved_res.returncode == 0, resolved_res.stderr
    resolved = json.loads(resolved_out.read_text(encoding="utf-8"))
    assert set(resolved.keys()) == {
        "schema",
        "adapter_id",
        "adapter_digest",
        "run_id",
        "adapter_dir",
        "base_model",
        "base_model_revision",
        "tokenizer",
        "tokenizer_revision",
        "adapter_format",
        "peft_config",
        "adapter_manifest_digest",
        "verified_files_digest",
    }
    assert resolved["adapter_id"] == adapter_id

    index_root = tmp_path / "index-root"
    index_root.mkdir()
    _eval_robustness_copy_tree(registry, index_root / "registry")
    idx_out1 = tmp_path / "idx1.json"
    idx_out2 = tmp_path / "idx2.json"
    res_idx1 = _training_loop_index_cli(index_root, idx_out1)
    assert res_idx1.returncode == 0, res_idx1.stderr
    res_idx2 = _training_loop_index_cli(index_root, idx_out2)
    assert res_idx2.returncode == 0, res_idx2.stderr
    assert idx_out1.read_bytes() == idx_out2.read_bytes()
    index_doc = json.loads(idx_out1.read_text(encoding="utf-8"))
    assert index_doc["schema"] == "bench-observation-training-loop-index.v1"
    assert index_doc["index_digest"] == _training_loop_index_digest(index_doc)
    assert not any(entry["kind"] == "unknown" for entry in index_doc["artifacts"])
    for entry in index_doc["artifacts"]:
        assert not any("eval-suites" in path for path in entry["paths"])
    suite_copy_files = list((index_root / "registry" / "eval-suites").glob("*.json"))
    assert len(suite_copy_files) == 2
    registry_entry = _training_loop_entry(index_doc, "registry")
    assert registry_entry["validation"]["valid"] is True

    baseline_fx = _eval_runner_fixture(tmp_path / "fx-baseline", seed=44)
    baseline_info = _eval_robustness_make_suite(tmp_path, baseline_fx, [0.9], name="baseline")
    baseline_suite = baseline_info["suite"]
    baseline_path = tmp_path / "baseline-suite.json"
    baseline_path.write_text(
        json.dumps(baseline_suite, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    fresh_reg = tmp_path / "registry-baseline"
    drop_gate_path = _eval_robustness_write_gate(
        tmp_path,
        "gate-drop",
        {"metrics": {"accuracy": {"min": 0.5, "max_drop": 0.05}}, "min_samples_per_ability": 1},
    )
    drop_res = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        fresh_reg,
        "--run",
        fx["run_dir"],
        "--report",
        suite_info["suite_path"],
        "--gate",
        drop_gate_path,
        "--baseline-report",
        baseline_path,
        repo_root=repo_root,
    )
    assert drop_res.returncode == 1, drop_res.stderr
    drop_payload = json.loads(drop_res.stdout)
    assert drop_payload["gate"]["baseline_report_id"] == baseline_suite["suite_id"]
    assert any(r["code"] == "drop_exceeds" for r in drop_payload["gate"]["reasons"])
    drop_ok_gate_path = _eval_robustness_write_gate(
        tmp_path,
        "gate-drop-ok",
        {"metrics": {"accuracy": {"min": 0.5, "max_drop": 0.15}}, "min_samples_per_ability": 1},
    )
    drop_ok_reg = tmp_path / "registry-baseline-ok"
    drop_ok_res = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        drop_ok_reg,
        "--run",
        fx["run_dir"],
        "--report",
        suite_info["suite_path"],
        "--gate",
        drop_ok_gate_path,
        "--baseline-report",
        baseline_path,
        repo_root=repo_root,
    )
    assert drop_ok_res.returncode == 0, drop_ok_res.stderr
    drop_ok_payload = json.loads(drop_ok_res.stdout)
    assert drop_ok_payload["gate"]["baseline_report_id"] == baseline_suite["suite_id"]
    assert drop_ok_payload["passed"] is True

    mismatch_baseline_path = tmp_path / "baseline-suite-mismatch.json"
    mismatch_baseline_path.write_text(
        json.dumps(
            _eval_robustness_resign_suite(baseline_suite, eval_set_digest="0" * 64),
            ensure_ascii=False,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    res = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        tmp_path / "registry-baseline-mismatch",
        "--run",
        fx["run_dir"],
        "--report",
        suite_info["suite_path"],
        "--gate",
        drop_gate_path,
        "--baseline-report",
        mismatch_baseline_path,
        repo_root=repo_root,
    )
    assert res.returncode == 1 and "BASELINE_EVAL_SET_MISMATCH" in res.stderr
    bad_baseline_path = tmp_path / "baseline-bad-schema.json"
    bad_baseline_path.write_text(json.dumps({"schema": "nope"}) + "\n", encoding="utf-8")
    res = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        tmp_path / "registry-baseline-bad",
        "--run",
        fx["run_dir"],
        "--report",
        suite_info["suite_path"],
        "--gate",
        drop_gate_path,
        "--baseline-report",
        bad_baseline_path,
        repo_root=repo_root,
    )
    assert res.returncode == 2 and "EVAL_REPORT_INVALID" in res.stderr
    broken_baseline = json.loads(json.dumps(baseline_suite))
    broken_baseline["suite_digest"] = "0" * 64
    broken_baseline_path = tmp_path / "baseline-broken-suite.json"
    broken_baseline_path.write_text(
        json.dumps(broken_baseline, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8"
    )
    res = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        tmp_path / "registry-baseline-broken",
        "--run",
        fx["run_dir"],
        "--report",
        suite_info["suite_path"],
        "--gate",
        drop_gate_path,
        "--baseline-report",
        broken_baseline_path,
        repo_root=repo_root,
    )
    assert res.returncode == 1 and "EVAL_SUITE_INVALID" in res.stderr

    auto_reg = tmp_path / "registry-auto-baseline"
    promoted = obs_loop.apply_adapter_gate(auto_reg, fx["run_dir"], suite_info["suite_path"], gate_path)
    assert promoted["passed"] is True
    candidate_fx = _eval_runner_fixture(tmp_path / "fx-candidate", seed=45)
    candidate_info = _eval_robustness_make_suite(tmp_path, candidate_fx, [0.5, 0.6, 0.7], name="candidate")
    auto_drop_gate = _eval_robustness_write_gate(
        tmp_path,
        "gate-auto-drop",
        {"metrics": {"accuracy": {"max_drop": 0.05}}, "min_samples_per_ability": 1},
    )
    auto_res = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        auto_reg,
        "--run",
        candidate_fx["run_dir"],
        "--report",
        candidate_info["suite_path"],
        "--gate",
        auto_drop_gate,
        repo_root=repo_root,
    )
    assert auto_res.returncode == 1, auto_res.stderr
    auto_payload = json.loads(auto_res.stdout)
    assert auto_payload["gate"]["baseline_report_id"] == suite["suite_id"]
    assert any(r["code"] == "drop_exceeds" and r["scope"] == "overall" for r in auto_payload["gate"]["reasons"])

    missing_baseline_reg = _eval_robustness_copy_tree(auto_reg, tmp_path / "registry-auto-missing")
    (missing_baseline_reg / "eval-suites" / f"{suite['suite_id']}.json").unlink()
    res = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        missing_baseline_reg,
        "--run",
        candidate_fx["run_dir"],
        "--report",
        candidate_info["suite_path"],
        "--gate",
        auto_drop_gate,
        repo_root=repo_root,
    )
    assert res.returncode == 1 and "REGISTRY_INVALID" in res.stderr
    wrong_schema_reg = _eval_robustness_copy_tree(auto_reg, tmp_path / "registry-auto-wrong-schema")
    (wrong_schema_reg / "eval-suites" / f"{suite['suite_id']}.json").write_text(
        json.dumps({"schema": "wrong"}) + "\n", encoding="utf-8"
    )
    res = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        wrong_schema_reg,
        "--run",
        candidate_fx["run_dir"],
        "--report",
        candidate_info["suite_path"],
        "--gate",
        auto_drop_gate,
        repo_root=repo_root,
    )
    assert res.returncode == 1 and "REGISTRY_INVALID" in res.stderr

    legacy_reg = tmp_path / "registry-legacy-baseline"
    baseline_report_path = _eval_robustness_build_reports(tmp_path, fx, [0.9], name="legacy-base")[0]
    baseline_report_doc = json.loads(baseline_report_path.read_text(encoding="utf-8"))
    legacy_promote_gate = _eval_robustness_write_gate(
        tmp_path,
        "gate-legacy-promote",
        {"metrics": {"accuracy": {"min": 0.5}}, "min_samples_per_ability": 1},
    )
    legacy_promoted = obs_loop.apply_adapter_gate(
        legacy_reg, fx["run_dir"], baseline_report_path, legacy_promote_gate
    )
    assert legacy_promoted["passed"] is True
    assert "suite_digest" not in legacy_promoted["adapter"]
    legacy_drop_res = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        legacy_reg,
        "--run",
        candidate_fx["run_dir"],
        "--report",
        candidate_info["suite_path"],
        "--gate",
        auto_drop_gate,
        repo_root=repo_root,
    )
    assert legacy_drop_res.returncode == 1, legacy_drop_res.stderr
    legacy_drop_payload = json.loads(legacy_drop_res.stdout)
    assert legacy_drop_payload["gate"]["baseline_report_id"] == baseline_report_doc["report_id"]
    assert any(r["code"] == "drop_exceeds" and r["scope"] == "overall" for r in legacy_drop_payload["gate"]["reasons"])
    legacy_missing_reg = _eval_robustness_copy_tree(legacy_reg, tmp_path / "registry-legacy-missing-report")
    (legacy_missing_reg / "eval-reports" / f"{baseline_report_doc['report_id']}.json").unlink()
    res = _eval_robustness_cli(
        "apply-eval-gate",
        "--registry",
        legacy_missing_reg,
        "--run",
        candidate_fx["run_dir"],
        "--report",
        candidate_info["suite_path"],
        "--gate",
        auto_drop_gate,
        repo_root=repo_root,
    )
    assert res.returncode == 1 and "REGISTRY_INVALID" in res.stderr

    legacy_rollback_reg = tmp_path / "registry-legacy-rollback"
    leg_a = _eval_runner_fixture(tmp_path / "leg-a", seed=42)
    leg_a_report = _eval_robustness_build_reports(tmp_path, leg_a, [0.8], name="leg-a")[0]
    leg_a_promoted = obs_loop.apply_adapter_gate(legacy_rollback_reg, leg_a["run_dir"], leg_a_report, legacy_promote_gate)
    assert leg_a_promoted["passed"] is True
    leg_a_id = leg_a_promoted["adapter"]["adapter_id"]
    leg_b = _eval_runner_fixture(tmp_path / "leg-b", seed=43)
    leg_b_report = _eval_robustness_build_reports(tmp_path, leg_b, [0.9], name="leg-b")[0]
    leg_b_promoted = obs_loop.apply_adapter_gate(legacy_rollback_reg, leg_b["run_dir"], leg_b_report, legacy_promote_gate)
    assert leg_b_promoted["passed"] is True
    legacy_rolled = obs_loop.rollback_adapter(legacy_rollback_reg, to_adapter_id=leg_a_id, reason="legacy-rollback")
    assert "suite_digest" not in legacy_rolled["active"]
    assert "suite_digest" not in legacy_rolled["audit_event"]
    assert legacy_rolled["active"]["eval_report_id"] == json.loads(leg_a_report.read_text(encoding="utf-8"))["report_id"]
    assert obs_loop.validate_adapter_registry(legacy_rollback_reg)["valid"] is True


# ---------------------------------------------------------------------------
# Production readiness preset: explicit thresholds, label coverage, split audit
# ---------------------------------------------------------------------------

_PRODUCTION_READINESS_ABILITIES = (
    "prod-ability-alpha",
    "prod-ability-beta",
    "prod-ability-gamma",
    "prod-ability-delta",
)


def _production_readiness_ability_outcomes():
    outcomes = []
    for ability in ("prod-ability-alpha", "prod-ability-beta"):
        outcomes.extend([(ability, "passed")] * 30)
    outcomes.extend(
        ("prod-ability-gamma", "passed" if i < 25 else "unavailable") for i in range(30)
    )
    outcomes.extend(
        ("prod-ability-delta", "passed" if i < 16 else "unavailable") for i in range(30)
    )
    return outcomes


def _production_readiness_spawn(i: int, ability_id: str, outcome_status: str):
    prompt = f"Production readiness fixture task {i:03d} for {ability_id}"
    response = f"Production readiness fixture response {i:03d}"
    digest = hashlib.sha256(ability_id.encode("utf-8")).hexdigest()
    return {
        "spawn_execution_id": f"spawn-prod-{i:03d}",
        "task_id": f"task-prod-{i:03d}",
        "bucket": "2026-12-30",
        "created_at": "2026-12-30T00:00:00.000000Z",
        "task_input": {"prompt": prompt, "acceptance": None},
        "execution_transcript": {
            "entries": [{"prompt": prompt, "response": response}],
            "truncated": False,
        },
        "execution_evidence": {"evidence": [], "ledger": [], "truncated": False},
        "training_group": {
            "group_key": f"task:task-prod-{i:03d}",
            "group_key_basis": "task_id",
        },
        "content_fingerprint": {
            "task_input_sha256": hashlib.sha256(
                f"task-input-{i:03d}".encode("utf-8")
            ).hexdigest(),
            "prompt_sha256": hashlib.sha256(prompt.encode("utf-8")).hexdigest(),
        },
        "ability_attribution": {
            "schema": "bench-observation-ability-attribution.v1",
            "primary_ability": {
                "ability_id": ability_id,
                "version": "1.0.0",
                "digest": digest,
            },
            "scope": "single_ability",
            "attributable": True,
            "ability_versions": [f"{ability_id}@1.0.0"],
        },
        "abilities": [
            {"ability_id": ability_id, "version": "1.0.0", "digest": digest}
        ],
        "ability_count": 1,
        "ability_domains": ["production-fixture"],
        "ability_lineage_families": ["lineage:prod-fixture@1.0.0"],
        "harness": "probe-fixture",
        "mode": "spawn",
        "outcome": {"status": outcome_status, "scope": "task", "source": "probe.fixture"},
        "training_sample": {
            "tier": "complete",
            "single_ability": True,
            "flags": [],
            "outcome_status": (
                outcome_status if outcome_status in ("passed", "failed") else "unknown"
            ),
        },
        "training_eligibility": {"eligible": True, "exclusion_reasons": []},
        "training_signals": {"tokens": None, "cost": None, "latency_ms": None},
    }


def _production_readiness_fixture(outcomes=None, seed_prefix="prod-ready-fixture"):
    outcomes = outcomes or _production_readiness_ability_outcomes()
    basis = "task_input"
    seed = None
    spawns = []
    for k in range(1, 500):
        candidate = f"{seed_prefix}-{k}"
        spawns = [
            _production_readiness_spawn(i, ability_id, status)
            for i, (ability_id, status) in enumerate(outcomes)
        ]
        components, meta = obs_export._split_group_components(spawns, basis)
        counts = {"train": 0, "validation": 0, "test": 0}
        split_infos = []
        for spawn in spawns:
            group_key = spawn["training_group"]["group_key"]
            info = obs_export._training_split(
                spawn,
                candidate,
                0.8,
                0.1,
                0.1,
                split_basis=basis,
                split_group_key=components[group_key],
            )
            split_infos.append(info)
            counts[info["split"]] += 1
        if all(counts[name] >= 10 for name in counts):
            seed = candidate
            for spawn, info in zip(spawns, split_infos):
                spawn["training_split"] = info
            break
    assert seed is not None
    rows = [obs_export._training_row(spawn) for spawn in spawns]
    return {
        "seed": seed,
        "basis": basis,
        "ratios": (0.8, 0.1, 0.1),
        "spawns": spawns,
        "rows": rows,
        "meta": meta,
    }


def _production_readiness_write_export(
    root,
    fixture,
    *,
    spawns=None,
    rows=None,
    split_manifest="auto",
    manifest_mutator=None,
):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    spawns = fixture["spawns"] if spawns is None else spawns
    rows = fixture["rows"] if rows is None else rows
    files = {}
    digest = {}
    counts = {}
    for file_key, digest_key, count_key in (
        ("records", "records_jsonl", "records"),
        ("decisions", "decisions_jsonl", "decisions"),
        ("decision_summaries", "decision_summaries_jsonl", "decision_summaries"),
        ("ability_snapshots", "ability_snapshots_jsonl", "ability_snapshots"),
        ("ability_lineage", "ability_lineage_jsonl", "ability_lineage"),
    ):
        name = f"{file_key}.jsonl"
        (root / name).write_text("", encoding="utf-8")
        files[file_key] = name
        digest[digest_key] = hashlib.sha256(b"").hexdigest()
        counts[count_key] = 0
    spawn_text, spawn_sha = obs_export._jsonl_digest(spawns)
    (root / "spawn_executions.jsonl").write_text(spawn_text, encoding="utf-8")
    files["spawn_executions"] = "spawn_executions.jsonl"
    digest["spawn_executions_jsonl"] = spawn_sha
    counts["spawn_executions"] = len(spawns)
    row_text, row_sha = obs_export._jsonl_digest(rows)
    (root / "training_rows.jsonl").write_text(row_text, encoding="utf-8")
    files["training_rows"] = "training_rows.jsonl"
    digest["training_rows_jsonl"] = row_sha
    counts["training_rows"] = len(rows)
    manifest = {
        "schema": obs_export.TRAINING_MANIFEST_SCHEMA,
        "contract_version": {"export_contract": "v16"},
        "dataset_id": f"obs-train-{fixture['seed']}",
        "generated_at": "2026-12-30T00:00:00Z",
        "tenant_id": "default",
        "filters": {
            "split_seed": fixture["seed"],
            "split_basis": fixture["basis"],
            "train_ratio": fixture["ratios"][0],
            "validation_ratio": fixture["ratios"][1],
            "test_ratio": fixture["ratios"][2],
            "min_rows_per_split": 1,
        },
        "files": files,
        "digest": digest,
        "counts": counts,
        "training_leakage": obs_export._training_leakage_summary(rows),
        "normalized_leakage": obs_export._normalized_leakage_summary(rows),
        "length_profile": obs_export._training_length_profile(rows),
        "agentic_projection": obs_export._agentic_projection_summary(rows),
        "split_coverage": obs_export._split_coverage_summary(rows, 1),
    }
    if split_manifest == "auto":
        manifest["split_manifest"] = obs_export._split_manifest(
            spawns,
            fixture["seed"],
            fixture["ratios"][0],
            fixture["ratios"][1],
            fixture["ratios"][2],
            split_basis=fixture["basis"],
            split_components=fixture["meta"],
        )
    elif split_manifest is not None:
        manifest["split_manifest"] = split_manifest
    if manifest_mutator is not None:
        manifest_mutator(manifest)
    (root / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return manifest


def _production_readiness_check(report, name):
    for check in report["checks"]:
        if check["name"] == name:
            return check
    raise AssertionError(f"missing readiness check {name}")


def _production_readiness_smoke9():
    outcomes = [
        ("prod-ability-alpha", "passed"),
        ("prod-ability-alpha", "passed"),
        ("prod-ability-alpha", "passed"),
        ("prod-ability-alpha", "passed"),
        ("prod-ability-alpha", "passed"),
        ("prod-ability-beta", "unavailable"),
        ("prod-ability-beta", "unavailable"),
        ("prod-ability-gamma", "unavailable"),
        ("prod-ability-delta", "unavailable"),
    ]
    smoke_spawns = [
        _production_readiness_spawn(i, aid, st) for i, (aid, st) in enumerate(outcomes)
    ]
    basis = "prompt"
    components, meta = obs_export._split_group_components(smoke_spawns, basis)
    for spawn in smoke_spawns:
        gk = spawn["training_group"]["group_key"]
        spawn["training_split"] = obs_export._training_split(
            spawn,
            "prod-smoke-fixture-1",
            0.8,
            0.1,
            0.1,
            split_basis=basis,
            split_group_key=components[gk],
        )
    return {
        "seed": "prod-smoke-fixture-1",
        "basis": basis,
        "ratios": (0.8, 0.1, 0.1),
        "spawns": smoke_spawns,
        "rows": [obs_export._training_row(spawn) for spawn in smoke_spawns],
        "meta": meta,
    }


def test_production_readiness_ready_export_and_thresholds(tmp_path):
    fixture = _production_readiness_fixture()
    ready_dir = tmp_path / "ready120"
    _production_readiness_write_export(ready_dir, fixture)
    validation = obs_export.validate_training_export(ready_dir)
    assert validation["valid"] is True, validation["failed_checks"]
    assert validation["warnings"] == []

    legacy = obs_export.assess_training_readiness(ready_dir)
    assert legacy["status"] == "ready"
    assert legacy["policy"]["preset"] == "sft-ready"
    legacy_thresholds = legacy["policy"]["thresholds"]
    assert legacy_thresholds["eligible_rows_minimum"] == 1
    assert legacy_thresholds["split_minimum_rows"] == 1
    assert legacy_thresholds["samples_per_ability_minimum"] is None
    assert legacy_thresholds["labeled_outcomes_per_ability_minimum"] is None
    assert legacy_thresholds["outcome_coverage_ratio_minimum"] is None
    assert legacy_thresholds["sources"]["eligible_rows_minimum"] == "preset:sft-ready"
    assert (
        legacy_thresholds["sources"]["split_minimum_rows"]
        == "manifest.split_coverage.minimum_rows_per_split"
    )
    assert legacy_thresholds["sources"]["samples_per_ability_minimum"] is None

    report = obs_export.assess_training_readiness(ready_dir, preset="production")
    assert report["status"] == "ready"
    assert report["ready"] is True
    assert report["failed_blockers"] == []
    policy = report["policy"]
    assert policy["preset"] == "production"
    thresholds = policy["thresholds"]
    assert thresholds["eligible_rows_minimum"] == 100
    assert thresholds["split_minimum_rows"] == 10
    assert thresholds["samples_per_ability_minimum"] == 20
    assert thresholds["labeled_outcomes_per_ability_minimum"] == 10
    assert thresholds["outcome_coverage_ratio_minimum"] == 0.8
    assert thresholds["sources"] == {
        "eligible_rows_minimum": "preset:production",
        "split_minimum_rows": "preset:production",
        "samples_per_ability_minimum": "preset:production",
        "labeled_outcomes_per_ability_minimum": "preset:production",
        "outcome_coverage_ratio_minimum": "preset:production",
    }
    manifest = json.loads((ready_dir / "manifest.json").read_text(encoding="utf-8"))
    assert policy["split_seed"] == manifest["split_manifest"]["seed"]
    assert policy["split_basis"] == manifest["split_manifest"]["basis"]
    assert policy["min_samples_per_ability"] == 20
    assert policy["min_labeled_outcomes_per_ability"] == 10
    assert policy["min_outcome_coverage_ratio"] == 0.8

    coverage = report["label_coverage"]
    assert coverage["rows_total"] == 120
    assert coverage["rows_with_labeled_outcome"] == 101
    assert coverage["rows_unavailable_outcome"] == 19
    assert coverage["rows_missing_outcome"] == 0
    assert coverage["outcome_coverage_ratio"] == pytest.approx(101 / 120)
    assert coverage["outcome_status_counts"] == {"passed": 101, "unavailable": 19}
    by_ability = coverage["by_ability"]
    assert set(by_ability) == {
        f"{ability}@1.0.0" for ability in _PRODUCTION_READINESS_ABILITIES
    }
    assert {key: entry["sample_count"] for key, entry in by_ability.items()} == {
        f"{ability}@1.0.0": 30 for ability in _PRODUCTION_READINESS_ABILITIES
    }
    assert {key: entry["labeled_outcomes"] for key, entry in by_ability.items()} == {
        "prod-ability-alpha@1.0.0": 30,
        "prod-ability-beta@1.0.0": 30,
        "prod-ability-gamma@1.0.0": 25,
        "prod-ability-delta@1.0.0": 16,
    }

    split_audit = report["split_audit"]
    assert split_audit["recomputes"] is True
    assert split_audit["reason"] is None
    assert split_audit["source"] == "manifest.split_manifest"
    assert split_audit["mismatch_count"] == 0
    assert split_audit["spawns_checked"] == 120
    assert split_audit["rows_checked"] == 120
    assert split_audit["declared_spawn_by_split"] == split_audit["recomputed_spawn_by_split"]
    assert split_audit["declared_spawn_by_split"] == manifest["split_manifest"]["sample_counts"]
    assert split_audit["declared_row_by_split"] == split_audit["recomputed_row_by_split"]
    assert split_audit["declared_row_by_split"] == report["summary"]["by_split"]
    assert split_audit["leakage"] == report["summary"]["leakage"]
    for split_name in ("train", "validation", "test"):
        assert split_audit["recomputed_row_by_split"][split_name] >= 10

    split_check = _production_readiness_check(report, "split_assignment_recomputes")
    assert split_check["severity"] == "blocker"
    assert split_check["passed"] is True
    assert split_check["detail"]["recomputes"] is True
    assert split_check["detail"]["mismatch_count"] == 0
    samples_check = _production_readiness_check(report, "samples_per_ability_minimum")
    assert samples_check["passed"] is True
    assert samples_check["detail"]["minimum"] == 20
    assert samples_check["detail"]["source"] == "preset:production"
    assert samples_check["detail"]["ability_count"] == 4
    assert samples_check["detail"]["failing_abilities"] == []
    labeled_check = _production_readiness_check(
        report, "labeled_outcomes_per_ability_minimum"
    )
    assert labeled_check["passed"] is True
    assert labeled_check["detail"]["minimum"] == 10
    assert labeled_check["detail"]["failing_abilities"] == []
    coverage_check = _production_readiness_check(report, "outcome_coverage_below_min")
    assert coverage_check["passed"] is True
    assert coverage_check["detail"]["minimum"] == 0.8
    assert coverage_check["detail"]["rows_with_labeled_outcome"] == 101
    assert coverage_check["detail"]["rows_unavailable_outcome"] == 19


def test_production_readiness_smoke_blocked_and_package_refuses(tmp_path):
    smoke_fixture = _production_readiness_smoke9()
    smoke_dir = tmp_path / "smoke9"
    _production_readiness_write_export(smoke_dir, smoke_fixture)
    validation = obs_export.validate_training_export(smoke_dir)
    assert validation["valid"] is True, validation["failed_checks"]

    legacy = obs_export.assess_training_readiness(smoke_dir)
    assert legacy["status"] == "ready"
    assert legacy["failed_blockers"] == []
    split_legacy_check = _production_readiness_check(
        legacy, "split_assignment_recomputes"
    )
    assert split_legacy_check["severity"] == "informational"
    assert split_legacy_check["passed"] is True
    assert legacy["policy"]["split_seed"] == "prod-smoke-fixture-1"
    assert legacy["policy"]["split_basis"] == "prompt"

    report = obs_export.assess_training_readiness(smoke_dir, preset="production")
    assert report["status"] == "blocked"
    assert report["ready"] is False
    assert report["failed_blockers"] == [
        "eligible_rows_minimum",
        "split_minimum_rows",
        "samples_per_ability_minimum",
        "labeled_outcomes_per_ability_minimum",
        "outcome_coverage_below_min",
    ]
    thresholds = report["policy"]["thresholds"]
    assert thresholds["eligible_rows_minimum"] == 100
    assert thresholds["split_minimum_rows"] == 10
    assert thresholds["samples_per_ability_minimum"] == 20
    assert thresholds["labeled_outcomes_per_ability_minimum"] == 10
    assert thresholds["outcome_coverage_ratio_minimum"] == 0.8
    assert report["policy"]["split_seed"] == "prod-smoke-fixture-1"
    assert report["policy"]["split_basis"] == "prompt"
    coverage = report["label_coverage"]
    assert coverage["rows_total"] == 9
    assert coverage["rows_with_labeled_outcome"] == 5
    assert coverage["rows_unavailable_outcome"] == 4
    assert coverage["rows_missing_outcome"] == 0
    assert coverage["outcome_coverage_ratio"] == pytest.approx(5 / 9)
    assert coverage["outcome_status_counts"] == {"passed": 5, "unavailable": 4}
    assert coverage["by_ability"]["prod-ability-alpha@1.0.0"]["labeled_outcomes"] == 5
    assert coverage["by_ability"]["prod-ability-beta@1.0.0"]["labeled_outcomes"] == 0
    split_audit = report["split_audit"]
    assert split_audit["recomputes"] is True
    assert split_audit["mismatch_count"] == 0
    assert split_audit["declared_row_by_split"] == report["summary"]["by_split"]
    assert split_audit["declared_spawn_by_split"] == split_audit["recomputed_spawn_by_split"]
    assert split_audit["leakage"] == report["summary"]["leakage"]

    samples_detail = _production_readiness_check(
        report, "samples_per_ability_minimum"
    )["detail"]
    failing_samples = {item["ability"]: item for item in samples_detail["failing_abilities"]}
    assert set(failing_samples) == {
        "prod-ability-alpha@1.0.0",
        "prod-ability-beta@1.0.0",
        "prod-ability-gamma@1.0.0",
        "prod-ability-delta@1.0.0",
    }
    assert {key: item["sample_count"] for key, item in failing_samples.items()} == {
        "prod-ability-alpha@1.0.0": 5,
        "prod-ability-beta@1.0.0": 2,
        "prod-ability-gamma@1.0.0": 1,
        "prod-ability-delta@1.0.0": 1,
    }
    labeled_detail = _production_readiness_check(
        report, "labeled_outcomes_per_ability_minimum"
    )["detail"]
    failing_labeled = {
        item["ability"]: item for item in labeled_detail["failing_abilities"]
    }
    assert set(failing_labeled) == {
        "prod-ability-alpha@1.0.0",
        "prod-ability-beta@1.0.0",
        "prod-ability-gamma@1.0.0",
        "prod-ability-delta@1.0.0",
    }
    assert failing_labeled["prod-ability-alpha@1.0.0"]["labeled_outcomes"] == 5
    assert failing_labeled["prod-ability-alpha@1.0.0"]["shortfall"] == 5
    assert failing_labeled["prod-ability-beta@1.0.0"]["labeled_outcomes"] == 0
    assert failing_labeled["prod-ability-beta@1.0.0"]["minimum"] == 10
    assert failing_labeled["prod-ability-beta@1.0.0"]["shortfall"] == 10

    import subprocess
    import sys

    repo_root = Path(__file__).resolve().parent.parent
    refused_out = tmp_path / "refused-package"
    refused = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "package-export",
            "--dir",
            str(smoke_dir),
            "--out",
            str(refused_out),
            "--require-ready",
            "--readiness-preset",
            "production",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert refused.returncode == 2, refused.stderr
    assert "not training-ready" in refused.stderr
    for blocker in (
        "eligible_rows_minimum",
        "split_minimum_rows",
        "samples_per_ability_minimum",
        "labeled_outcomes_per_ability_minimum",
        "outcome_coverage_below_min",
    ):
        assert blocker in refused.stderr
    assert not refused_out.exists()

    legacy_out = tmp_path / "legacy-package"
    legacy_pkg = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "package-export",
            "--dir",
            str(smoke_dir),
            "--out",
            str(legacy_out),
            "--require-ready",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert legacy_pkg.returncode == 0, legacy_pkg.stderr
    pkg_manifest = json.loads(
        (legacy_out / "package_manifest.json").read_text(encoding="utf-8")
    )
    assert pkg_manifest["readiness"]["policy"]["preset"] == "sft-ready"
    assert pkg_manifest["readiness"]["thresholds"]["eligible_rows_minimum"] == 1
    assert pkg_manifest["readiness"]["thresholds"]["samples_per_ability_minimum"] is None


def test_production_readiness_label_coverage_exact_counts(tmp_path):
    fixture = _production_readiness_fixture()
    rows = [json.loads(json.dumps(row)) for row in fixture["rows"]]
    for row in rows[:10]:
        row["_original_status"] = json.loads(json.dumps(row.get("outcome")))
    rows[0]["outcome"] = None
    rows[1]["outcome"] = None
    rows[2]["outcome"] = None
    rows[3]["outcome"] = {}
    rows[4]["outcome"] = {}
    rows[5]["outcome"] = {}
    rows[6]["outcome"] = {"status": ""}
    rows[7]["outcome"] = {"status": ""}
    rows[8]["outcome"] = {"status": "unknown"}
    rows[9]["outcome"] = {"status": "unknown"}
    for row in rows:
        row.pop("_original_status", None)
    mutant_dir = tmp_path / "mixed-outcomes"
    _production_readiness_write_export(mutant_dir, fixture, rows=rows)
    assert obs_export.validate_training_export(mutant_dir)["valid"] is True

    report = obs_export.assess_training_readiness(mutant_dir, preset="production")
    assert report["status"] == "blocked"
    coverage = report["label_coverage"]
    assert coverage["rows_total"] == 120
    assert coverage["rows_with_labeled_outcome"] == 91
    assert coverage["rows_unavailable_outcome"] == 21
    assert coverage["rows_missing_outcome"] == 8
    assert coverage["outcome_coverage_ratio"] == pytest.approx(91 / 120)
    assert coverage["outcome_status_counts"] == {
        "missing": 8,
        "passed": 91,
        "unknown": 2,
        "unavailable": 19,
    }
    assert "failed" not in coverage["outcome_status_counts"]
    alpha = coverage["by_ability"]["prod-ability-alpha@1.0.0"]
    assert alpha["sample_count"] == 30
    assert alpha["labeled_outcomes"] == 20
    assert alpha["unavailable_outcomes"] == 2
    assert alpha["missing_outcomes"] == 8
    assert alpha["outcome_coverage_ratio"] == pytest.approx(20 / 30)
    assert report["failed_blockers"] == ["outcome_coverage_below_min"]
    detail = _production_readiness_check(report, "outcome_coverage_below_min")["detail"]
    assert detail["rows_with_labeled_outcome"] == 91
    assert detail["rows_unavailable_outcome"] == 21
    assert detail["rows_missing_outcome"] == 8
    assert detail["minimum"] == 0.8

    # Fewer than 10 labeled outcomes for delta -> named ability in blocker detail.
    fixture2 = _production_readiness_fixture()
    rows2 = [json.loads(json.dumps(row)) for row in fixture2["rows"]]
    delta_labeled_seen = 0
    for row in rows2:
        if (
            row["ability"]["ability_id"] == "prod-ability-delta"
            and row["outcome"]["status"] == "passed"
            and delta_labeled_seen < 8
        ):
            row["outcome"] = {"status": "unavailable"}
            delta_labeled_seen += 1
    assert delta_labeled_seen == 8
    delta_dir = tmp_path / "delta-shortfall"
    _production_readiness_write_export(delta_dir, fixture2, rows=rows2)
    assert obs_export.validate_training_export(delta_dir)["valid"] is True
    delta_report = obs_export.assess_training_readiness(delta_dir, preset="production")
    assert delta_report["status"] == "blocked"
    assert delta_report["failed_blockers"] == [
        "labeled_outcomes_per_ability_minimum",
        "outcome_coverage_below_min",
    ]
    delta_coverage = delta_report["label_coverage"]
    assert delta_coverage["rows_with_labeled_outcome"] == 93
    assert delta_coverage["rows_unavailable_outcome"] == 27
    assert delta_coverage["outcome_status_counts"] == {"passed": 93, "unavailable": 27}
    delta_check = _production_readiness_check(
        delta_report, "labeled_outcomes_per_ability_minimum"
    )
    assert delta_check["severity"] == "blocker"
    assert delta_check["passed"] is False
    assert delta_check["detail"]["failing_abilities"] == [
        {
            "ability": "prod-ability-delta@1.0.0",
            "ability_id": "prod-ability-delta",
            "version": "1.0.0",
            "sample_count": 30,
            "labeled_outcomes": 8,
            "minimum": 10,
            "shortfall": 2,
        }
    ]
    delta_ability = delta_coverage["by_ability"]["prod-ability-delta@1.0.0"]
    assert delta_ability["labeled_outcomes"] == 8
    assert delta_ability["unavailable_outcomes"] == 22
    assert delta_ability["sample_count"] == 30


def test_production_readiness_explicit_overrides(tmp_path):
    fixture = _production_readiness_fixture()
    ready_dir = tmp_path / "ready120"
    _production_readiness_write_export(ready_dir, fixture)

    stricter = obs_export.assess_training_readiness(
        ready_dir,
        preset="production",
        min_samples_per_ability=40,
        min_labeled_outcomes_per_ability=31,
        min_outcome_coverage_ratio=0.9,
    )
    assert stricter["status"] == "blocked"
    assert stricter["failed_blockers"] == [
        "samples_per_ability_minimum",
        "labeled_outcomes_per_ability_minimum",
        "outcome_coverage_below_min",
    ]
    policy = stricter["policy"]
    assert policy["min_samples_per_ability"] == 40
    assert policy["min_labeled_outcomes_per_ability"] == 31
    assert policy["min_outcome_coverage_ratio"] == 0.9
    thresholds = policy["thresholds"]
    assert thresholds["samples_per_ability_minimum"] == 40
    assert thresholds["labeled_outcomes_per_ability_minimum"] == 31
    assert thresholds["outcome_coverage_ratio_minimum"] == 0.9
    assert thresholds["sources"]["samples_per_ability_minimum"] == "policy_override"
    assert (
        thresholds["sources"]["labeled_outcomes_per_ability_minimum"]
        == "policy_override"
    )
    assert thresholds["sources"]["outcome_coverage_ratio_minimum"] == "policy_override"
    assert thresholds["sources"]["eligible_rows_minimum"] == "preset:production"
    assert thresholds["sources"]["split_minimum_rows"] == "preset:production"

    samples_detail = _production_readiness_check(
        stricter, "samples_per_ability_minimum"
    )["detail"]
    assert samples_detail["minimum"] == 40
    assert samples_detail["source"] == "policy_override"
    assert len(samples_detail["failing_abilities"]) == 4
    assert all(item["shortfall"] == 10 for item in samples_detail["failing_abilities"])
    labeled_detail = _production_readiness_check(
        stricter, "labeled_outcomes_per_ability_minimum"
    )["detail"]
    assert labeled_detail["minimum"] == 31
    assert labeled_detail["source"] == "policy_override"
    assert len(labeled_detail["failing_abilities"]) == 4
    coverage_detail = _production_readiness_check(
        stricter, "outcome_coverage_below_min"
    )["detail"]
    assert coverage_detail["minimum"] == 0.9
    assert coverage_detail["source"] == "policy_override"
    assert coverage_detail["ratio"] == pytest.approx(101 / 120)

    # Relaxing explicit thresholds on a labeled-shortfall export changes the verdict
    # without fabricating labels or converting unavailable outcomes.
    fixture2 = _production_readiness_fixture()
    rows2 = [json.loads(json.dumps(row)) for row in fixture2["rows"]]
    mutated = 0
    for row in rows2:
        if (
            row["ability"]["ability_id"] == "prod-ability-delta"
            and row["outcome"]["status"] == "passed"
            and mutated < 8
        ):
            row["outcome"] = {"status": "unavailable"}
            mutated += 1
    blocked_dir = tmp_path / "delta-blocked"
    _production_readiness_write_export(blocked_dir, fixture2, rows=rows2)
    relaxed = obs_export.assess_training_readiness(
        blocked_dir,
        preset="production",
        min_labeled_outcomes_per_ability=8,
        min_outcome_coverage_ratio=0.77,
    )
    assert relaxed["status"] == "ready"
    assert relaxed["failed_blockers"] == []
    assert relaxed["policy"]["thresholds"]["sources"] == {
        "eligible_rows_minimum": "preset:production",
        "split_minimum_rows": "preset:production",
        "samples_per_ability_minimum": "preset:production",
        "labeled_outcomes_per_ability_minimum": "policy_override",
        "outcome_coverage_ratio_minimum": "policy_override",
    }
    assert relaxed["policy"]["thresholds"]["labeled_outcomes_per_ability_minimum"] == 8
    assert relaxed["policy"]["thresholds"]["outcome_coverage_ratio_minimum"] == 0.77
    assert relaxed["label_coverage"]["rows_with_labeled_outcome"] == 93
    assert relaxed["label_coverage"]["rows_unavailable_outcome"] == 27
    assert relaxed["label_coverage"]["outcome_status_counts"] == {
        "passed": 93,
        "unavailable": 27,
    }
    delta_ability = relaxed["label_coverage"]["by_ability"]["prod-ability-delta@1.0.0"]
    assert delta_ability["labeled_outcomes"] == 8
    assert delta_ability["unavailable_outcomes"] == 22

    # REQ-PRODREADY-05 worked example: API and CLI agree for 0.5/5/10 overrides.
    import subprocess
    import sys

    api_ok = obs_export.assess_training_readiness(
        ready_dir,
        preset="production",
        min_outcome_coverage_ratio=0.5,
        min_labeled_outcomes_per_ability=5,
        min_samples_per_ability=10,
    )
    repo_root = Path(__file__).resolve().parent.parent
    cli_ok = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "assess-export",
            "--dir",
            str(ready_dir),
            "--preset",
            "production",
            "--min-outcome-coverage-ratio",
            "0.5",
            "--min-labeled-outcomes-per-ability",
            "5",
            "--min-samples-per-ability",
            "10",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_ok.returncode == 0, cli_ok.stderr
    cli_ok_payload = json.loads(cli_ok.stdout)
    assert api_ok["status"] == "ready" == cli_ok_payload["status"]
    assert api_ok["failed_blockers"] == [] == cli_ok_payload["failed_blockers"]
    expected_thresholds = api_ok["policy"]["thresholds"]
    assert cli_ok_payload["policy"]["thresholds"] == expected_thresholds
    assert expected_thresholds["outcome_coverage_ratio_minimum"] == 0.5
    assert expected_thresholds["labeled_outcomes_per_ability_minimum"] == 5
    assert expected_thresholds["samples_per_ability_minimum"] == 10
    assert expected_thresholds["sources"]["outcome_coverage_ratio_minimum"] == "policy_override"
    assert expected_thresholds["sources"]["labeled_outcomes_per_ability_minimum"] == "policy_override"
    assert expected_thresholds["sources"]["samples_per_ability_minimum"] == "policy_override"
    assert expected_thresholds["sources"]["eligible_rows_minimum"] == "preset:production"
    assert expected_thresholds["sources"]["split_minimum_rows"] == "preset:production"
    assert cli_ok_payload["label_coverage"] == api_ok["label_coverage"]


def test_production_readiness_threshold_validation(tmp_path):
    fixture = _production_readiness_fixture()
    ready_dir = tmp_path / "ready120"
    _production_readiness_write_export(ready_dir, fixture)
    missing = tmp_path / "missing-export"
    with pytest.raises(ValueError, match="min_samples_per_ability"):
        obs_export.assess_training_readiness(
            missing, preset="production", min_samples_per_ability=-1
        )
    with pytest.raises(ValueError, match="min_samples_per_ability"):
        obs_export.assess_training_readiness(
            ready_dir, preset="production", min_samples_per_ability=True
        )
    with pytest.raises(ValueError, match="min_labeled_outcomes_per_ability"):
        obs_export.assess_training_readiness(
            ready_dir, preset="production", min_labeled_outcomes_per_ability=-1
        )
    with pytest.raises(ValueError, match="min_outcome_coverage_ratio"):
        obs_export.assess_training_readiness(
            ready_dir, preset="production", min_outcome_coverage_ratio=1.5
        )
    with pytest.raises(ValueError, match="min_outcome_coverage_ratio"):
        obs_export.assess_training_readiness(
            ready_dir, preset="production", min_outcome_coverage_ratio=-0.1
        )
    with pytest.raises(ValueError, match="min_outcome_coverage_ratio"):
        obs_export.assess_training_readiness(
            ready_dir, preset="production", min_outcome_coverage_ratio=True
        )
    with pytest.raises(ValueError, match="preset must be one of"):
        obs_export.assess_training_readiness(ready_dir, preset="production-typo")
    zero_bound = obs_export.assess_training_readiness(
        ready_dir,
        preset="production",
        min_samples_per_ability=0,
        min_labeled_outcomes_per_ability=0,
        min_outcome_coverage_ratio=0,
    )
    assert zero_bound["status"] == "ready"
    one_bound = obs_export.assess_training_readiness(
        ready_dir,
        preset="production",
        min_outcome_coverage_ratio=1,
    )
    assert one_bound["status"] == "blocked"
    assert one_bound["failed_blockers"] == ["outcome_coverage_below_min"]
    one_detail = _production_readiness_check(one_bound, "outcome_coverage_below_min")["detail"]
    assert one_detail["minimum"] == 1.0
    assert one_detail["ratio"] == pytest.approx(101 / 120)

    empty_fixture = {
        "seed": "prod-empty-fixture",
        "basis": "task_input",
        "ratios": (0.8, 0.1, 0.1),
        "spawns": [],
        "rows": [],
        "meta": {},
    }
    empty_dir = tmp_path / "empty-export"
    _production_readiness_write_export(empty_dir, empty_fixture)
    empty_report = obs_export.assess_training_readiness(empty_dir, preset="production")
    assert empty_report["status"] == "blocked"
    assert empty_report["label_coverage"]["rows_total"] == 0
    assert empty_report["label_coverage"]["outcome_coverage_ratio"] is None
    empty_check = _production_readiness_check(empty_report, "outcome_coverage_below_min")
    assert empty_check["passed"] is False
    assert empty_check["detail"]["ratio"] is None
    assert empty_check["detail"]["rows_total"] == 0


def test_production_readiness_label_coverage_ability_key_fallback():
    rows = [
        {"ability": {"ability_id": "a", "version": "1"}, "outcome": {"status": "passed"}},
        {"ability": {"ability_id": "b"}, "outcome": {"status": "failed"}},
        {"ability": {}, "outcome": None},
        {"ability": {"ability_id": "  ", "version": ""}, "outcome": {"status": "unknown"}},
    ]
    coverage = obs_export._build_label_coverage(rows)
    assert coverage["rows_total"] == 4
    assert coverage["rows_with_labeled_outcome"] == 2
    assert coverage["rows_unavailable_outcome"] == 1
    assert coverage["rows_missing_outcome"] == 1
    assert coverage["outcome_coverage_ratio"] == 0.5
    assert coverage["outcome_status_counts"] == {
        "failed": 1,
        "missing": 1,
        "passed": 1,
        "unknown": 1,
    }
    assert list(coverage["by_ability"]) == ["<unattributed>", "a@1", "b"]
    unattributed = coverage["by_ability"]["<unattributed>"]
    assert unattributed["ability_id"] is None
    assert unattributed["version"] is None
    assert unattributed["sample_count"] == 2
    assert unattributed["labeled_outcomes"] == 0
    assert unattributed["unavailable_outcomes"] == 1
    assert unattributed["missing_outcomes"] == 1
    assert unattributed["outcome_coverage_ratio"] == 0
    assert coverage["by_ability"]["a@1"]["labeled_outcomes"] == 1
    assert coverage["by_ability"]["b"]["ability_id"] == "b"
    assert coverage["by_ability"]["b"]["version"] is None
    assert coverage["by_ability"]["b"]["labeled_outcomes"] == 1
    # Per-ability buckets reconcile with top-level counts.
    assert sum(item["sample_count"] for item in coverage["by_ability"].values()) == 4
    assert sum(item["labeled_outcomes"] for item in coverage["by_ability"].values()) == 2
    assert sum(item["unavailable_outcomes"] for item in coverage["by_ability"].values()) == 1
    assert sum(item["missing_outcomes"] for item in coverage["by_ability"].values()) == 1


def test_production_readiness_split_assignment_audit(tmp_path):
    fixture = _production_readiness_fixture()
    # Spawn declared split mismatch: pushed into another split but recomputes elsewhere.
    spawns = json.loads(json.dumps(fixture["spawns"]))
    original_split = spawns[0]["training_split"]["split"]
    wrong_split = "validation" if original_split != "validation" else "test"
    spawns[0]["training_split"]["split"] = wrong_split
    rows = [obs_export._training_row(spawn) for spawn in spawns]
    mismatch_dir = tmp_path / "split-mismatch"
    _production_readiness_write_export(
        mismatch_dir, fixture, spawns=spawns, rows=rows
    )
    assert obs_export.validate_training_export(mismatch_dir)["valid"] is True
    mismatch_report = obs_export.assess_training_readiness(
        mismatch_dir, preset="production"
    )
    assert mismatch_report["status"] == "blocked"
    assert mismatch_report["failed_blockers"] == ["split_assignment_recomputes"]
    audit = mismatch_report["split_audit"]
    assert audit["recomputes"] is False
    assert audit["reason"] == "mismatch"
    assert audit["spawn_mismatch_count"] == 1
    assert audit["row_mismatch_count"] == 1
    assert audit["mismatch_count"] == 2
    assert audit["declared_spawn_by_split"][wrong_split] == (
        audit["recomputed_spawn_by_split"][wrong_split] + 1
    )
    assert {item["kind"] for item in audit["mismatches"]} == {"spawn", "row"}
    spawn_mismatch = next(
        item for item in audit["mismatches"] if item["kind"] == "spawn"
    )
    assert spawn_mismatch["sample_key"] == "spawn-prod-000"
    assert spawn_mismatch["declared_split"] == wrong_split
    assert spawn_mismatch["recomputed_split"] == original_split
    assert (
        spawn_mismatch["recomputed_split_group_key"]
        == spawns[0]["training_group"]["group_key"]
    )
    check = _production_readiness_check(mismatch_report, "split_assignment_recomputes")
    assert check["severity"] == "blocker"
    assert check["passed"] is False
    assert check["detail"]["reason"] == "mismatch"
    assert check["detail"]["mismatch_count"] == 2
    assert len(check["detail"]["mismatches"]) == 2

    # Row-only split tamper: spawn side stays clean, row side fails recompute.
    fixture_row = _production_readiness_fixture()
    rows_only = [json.loads(json.dumps(row)) for row in fixture_row["rows"]]
    rows_only[0]["split"] = "validation" if rows_only[0]["split"] != "validation" else "test"
    row_only_dir = tmp_path / "split-row-only-mismatch"
    _production_readiness_write_export(row_only_dir, fixture_row, rows=rows_only)
    row_only_task = obs_export.assess_training_readiness(
        row_only_dir, preset="production"
    )
    row_only_audit = row_only_task["split_audit"]
    assert row_only_audit["recomputes"] is False
    assert row_only_audit["reason"] == "mismatch"
    assert row_only_audit["spawn_mismatch_count"] == 0
    assert row_only_audit["row_mismatch_count"] == 1
    assert row_only_audit["mismatch_count"] == 1
    assert row_only_audit["mismatches"][0]["kind"] == "row"
    assert "split_assignment_recomputes" in row_only_task["failed_blockers"]

    # Declared split_group_key mismatch on spawn + row.
    fixture2 = _production_readiness_fixture()
    spawns2 = json.loads(json.dumps(fixture2["spawns"]))
    spawns2[0]["training_split"]["split_group_key"] = "wrong-component"
    rows2 = [obs_export._training_row(spawn) for spawn in spawns2]
    component_dir = tmp_path / "split-component-mismatch"
    _production_readiness_write_export(
        component_dir, fixture2, spawns=spawns2, rows=rows2
    )
    assert obs_export.validate_training_export(component_dir)["valid"] is True
    component_report = obs_export.assess_training_readiness(
        component_dir, preset="production"
    )
    assert component_report["status"] == "blocked"
    assert component_report["failed_blockers"] == ["split_assignment_recomputes"]
    component_audit = component_report["split_audit"]
    assert component_audit["reason"] == "mismatch"
    assert component_audit["spawn_mismatch_count"] == 1
    assert component_audit["row_mismatch_count"] == 1
    assert component_audit["mismatch_count"] == 2
    assert {
        item["kind"] for item in component_audit["mismatches"]
    } == {"spawn", "row"}
    for item in component_audit["mismatches"]:
        assert item["declared_split_group_key"] == "wrong-component"
        assert item["recomputed_split_group_key"] == spawns2[0]["training_group"]["group_key"]
        assert item["declared_split"] == item["recomputed_split"]

    # Legacy export without manifest split config (seed/basis/ratios missing).
    fixture3 = _production_readiness_fixture()
    legacy_dir = tmp_path / "split-config-missing"
    _production_readiness_write_export(
        legacy_dir,
        fixture3,
        split_manifest=None,
        manifest_mutator=lambda manifest: manifest.pop("filters", None),
    )
    assert obs_export.validate_training_export(legacy_dir)["valid"] is True
    legacy_report = obs_export.assess_training_readiness(legacy_dir, preset="production")
    legacy_audit = legacy_report["split_audit"]
    assert legacy_audit["split_seed"] is None
    assert legacy_audit["split_basis"] is None
    assert legacy_audit["ratios"] is None
    assert legacy_audit["source"] == "missing"
    assert legacy_audit["recomputes"] is False
    assert legacy_audit["reason"] == "split_manifest_missing"
    assert legacy_report["failed_blockers"] == ["split_assignment_recomputes"]
    sft_legacy = obs_export.assess_training_readiness(legacy_dir)
    assert sft_legacy["status"] == "ready"
    sft_check = _production_readiness_check(sft_legacy, "split_assignment_recomputes")
    assert sft_check["severity"] == "informational"
    assert sft_check["passed"] is False

    # Unsupported split basis.
    fixture4 = _production_readiness_fixture()
    bad_basis_dir = tmp_path / "split-basis-unsupported"
    _production_readiness_write_export(
        bad_basis_dir,
        fixture4,
        manifest_mutator=lambda manifest: manifest["split_manifest"].__setitem__(
            "basis", "bogus-basis"
        ),
    )
    bad_basis_report = obs_export.assess_training_readiness(
        bad_basis_dir, preset="production"
    )
    bad_basis_audit = bad_basis_report["split_audit"]
    assert bad_basis_audit["recomputes"] is False
    assert bad_basis_audit["reason"] == "unsupported_split_basis"
    assert bad_basis_audit["split_basis"] == "bogus-basis"
    assert "split_assignment_recomputes" in bad_basis_report["failed_blockers"]

    # Missing group_key on a row (priority over mismatch).
    fixture5 = _production_readiness_fixture()
    rows5 = [json.loads(json.dumps(row)) for row in fixture5["rows"]]
    rows5[0]["group_key"] = None
    missing_gk_dir = tmp_path / "split-group-key-missing"
    _production_readiness_write_export(missing_gk_dir, fixture5, rows=rows5)
    missing_gk_report = obs_export.assess_training_readiness(
        missing_gk_dir, preset="production"
    )
    missing_gk_audit = missing_gk_report["split_audit"]
    assert missing_gk_audit["recomputes"] is False
    assert missing_gk_audit["reason"] == "missing_group_key"
    assert "split_assignment_recomputes" in missing_gk_report["failed_blockers"]

    # Missing spawn file is handled as an empty spawn list (no new errors entry).
    fixture6 = _production_readiness_fixture()
    no_spawns_dir = tmp_path / "spawn-file-missing"
    _production_readiness_write_export(no_spawns_dir, fixture6)
    (no_spawns_dir / "spawn_executions.jsonl").unlink()
    no_spawns_report = obs_export.assess_training_readiness(
        no_spawns_dir, preset="production"
    )
    assert no_spawns_report["errors"] == []
    no_spawns_audit = no_spawns_report["split_audit"]
    assert no_spawns_audit["spawns_checked"] == 0
    assert no_spawns_audit["rows_checked"] == 120
    assert no_spawns_audit["recomputes"] is False
    assert no_spawns_audit["reason"] == "missing_group_key"
    assert "split_assignment_recomputes" in no_spawns_report["failed_blockers"]


def test_production_readiness_compact_and_package_integration(tmp_path):
    fixture = _production_readiness_fixture()
    ready_dir = tmp_path / "ready120"
    _production_readiness_write_export(ready_dir, fixture)
    full = obs_export.assess_training_readiness(ready_dir, preset="production")
    compact = obs_export._compact_readiness_report(full)
    assert set(compact) == {
        "schema",
        "policy",
        "status",
        "ready",
        "blocked",
        "failed_blockers",
        "warnings_count",
        "thresholds",
    }
    assert compact["thresholds"] == full["policy"]["thresholds"]
    assert compact["thresholds"] == {
        "eligible_rows_minimum": 100,
        "split_minimum_rows": 10,
        "samples_per_ability_minimum": 20,
        "labeled_outcomes_per_ability_minimum": 10,
        "outcome_coverage_ratio_minimum": 0.8,
        "sources": {
            "eligible_rows_minimum": "preset:production",
            "split_minimum_rows": "preset:production",
            "samples_per_ability_minimum": "preset:production",
            "labeled_outcomes_per_ability_minimum": "preset:production",
            "outcome_coverage_ratio_minimum": "preset:production",
        },
    }
    assert "label_coverage" not in compact
    assert "split_audit" not in compact

    pkg_dir = tmp_path / "production-package"
    pkg = obs_export.build_training_package(
        ready_dir, pkg_dir, require_ready=True, readiness_preset="production"
    )
    readiness = pkg["manifest"]["readiness"]
    assert readiness["policy"]["preset"] == "production"
    assert readiness["status"] == "ready"
    assert readiness["failed_blockers"] == []
    assert readiness["thresholds"] == compact["thresholds"]
    validated = obs_export.validate_training_package(pkg_dir)
    assert validated["valid"] is True, validated.get("failed_checks")

    legacy_pkg_dir = tmp_path / "legacy-package"
    legacy_pkg = obs_export.build_training_package(ready_dir, legacy_pkg_dir)
    legacy_readiness = legacy_pkg["manifest"]["readiness"]
    assert legacy_readiness["policy"]["preset"] == "sft-ready"
    assert legacy_readiness["status"] == "ready"
    assert legacy_readiness["thresholds"]["eligible_rows_minimum"] == 1
    assert legacy_readiness["thresholds"]["samples_per_ability_minimum"] is None
    assert obs_export.validate_training_package(legacy_pkg_dir)["valid"] is True

    smoke_fixture = _production_readiness_smoke9()
    smoke_dir = tmp_path / "smoke9"
    _production_readiness_write_export(smoke_dir, smoke_fixture)
    refused_dir = tmp_path / "production-refused"
    with pytest.raises(ValueError) as excinfo:
        obs_export.build_training_package(
            smoke_dir, refused_dir, require_ready=True, readiness_preset="production"
        )
    message = str(excinfo.value)
    for blocker in (
        "eligible_rows_minimum",
        "split_minimum_rows",
        "samples_per_ability_minimum",
        "labeled_outcomes_per_ability_minimum",
        "outcome_coverage_below_min",
    ):
        assert blocker in message
    assert not refused_dir.exists()
    with pytest.raises(ValueError, match="preset must be one of"):
        obs_export.build_training_package(
            ready_dir, tmp_path / "bad-preset", readiness_preset="bogus"
        )
    assert not (tmp_path / "bad-preset").exists()

    import subprocess
    import sys

    repo_root = Path(__file__).resolve().parent.parent
    cli = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "assess-export",
            "--dir",
            str(ready_dir),
            "--preset",
            "production",
            "--min-outcome-coverage-ratio",
            "0.9",
            "--min-samples-per-ability",
            "30",
            "--min-labeled-outcomes-per-ability",
            "10",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli.returncode == 1, cli.stderr
    cli_payload = json.loads(cli.stdout)
    assert cli_payload["status"] == "blocked"
    assert cli_payload["failed_blockers"] == ["outcome_coverage_below_min"]
    cli_thresholds = cli_payload["policy"]["thresholds"]
    assert cli_thresholds["outcome_coverage_ratio_minimum"] == 0.9
    assert cli_thresholds["samples_per_ability_minimum"] == 30
    assert cli_thresholds["labeled_outcomes_per_ability_minimum"] == 10
    assert cli_thresholds["sources"]["outcome_coverage_ratio_minimum"] == "policy_override"
    assert cli_thresholds["sources"]["samples_per_ability_minimum"] == "policy_override"
    assert (
        cli_thresholds["sources"]["labeled_outcomes_per_ability_minimum"]
        == "policy_override"
    )

    bad_out = tmp_path / "should-not-write.json"
    cli_bad_threshold = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "assess-export",
            "--dir",
            str(ready_dir),
            "--preset",
            "production",
            "--min-samples-per-ability",
            "-1",
            "--out",
            str(bad_out),
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_bad_threshold.returncode == 2
    assert "assess-export:" in cli_bad_threshold.stderr
    assert "min_samples_per_ability" in cli_bad_threshold.stderr
    assert not bad_out.exists()

    cli_bad_preset = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "package-export",
            "--dir",
            str(ready_dir),
            "--out",
            str(tmp_path / "bad-preset-pkg"),
            "--readiness-preset",
            "unknown",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_bad_preset.returncode == 2
    assert not (tmp_path / "bad-preset-pkg").exists()

    cli_help = subprocess.run(
        [sys.executable, "scripts/bench_obs.py", "package-export", "--help"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_help.returncode == 0
    assert "--readiness-preset" in cli_help.stdout
    assert "production" in cli_help.stdout

    cli_prod_pkg_dir = tmp_path / "cli-production-package"
    cli_pkg = subprocess.run(
        [
            sys.executable,
            "scripts/bench_obs.py",
            "package-export",
            "--dir",
            str(ready_dir),
            "--out",
            str(cli_prod_pkg_dir),
            "--require-ready",
            "--readiness-preset",
            "production",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_pkg.returncode == 0, cli_pkg.stderr
    cli_pkg_manifest = json.loads(
        (cli_prod_pkg_dir / "package_manifest.json").read_text(encoding="utf-8")
    )
    assert cli_pkg_manifest["readiness"]["policy"]["preset"] == "production"
    assert cli_pkg_manifest["readiness"]["thresholds"]["eligible_rows_minimum"] == 100
    assert cli_pkg_manifest["readiness"]["thresholds"]["outcome_coverage_ratio_minimum"] == 0.8

def test_collect_work_sanitizes_nul_in_transcript_json(temp_db):
    conn = temp_db["conn"]
    dsn = temp_db["dsn"]
    at_ms = int(datetime(2026, 12, 20, 4, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
    now_ms = at_ms + 3_600_000
    with psycopg.connect(dsn) as src:
        with src.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS fleet")
            cur.execute(
                "CREATE TABLE IF NOT EXISTS fleet.work_records "
                "(seq bigint primary key, kind text, task_id text, at bigint, json json)"
            )
            cur.execute(
                "CREATE TABLE IF NOT EXISTS fleet.work_tasks "
                "(id text primary key, space text, state text, updated_at bigint, json json)"
            )
            cur.execute(
                "INSERT INTO fleet.work_records (seq, kind, task_id, at, json) VALUES (%s,%s,%s,%s,%s)",
                (
                    1,
                    "transcript",
                    "task-nul-1",
                    at_ms,
                    json.dumps({"text": "bad\u0000char", "nested": {"tool_output": "abc\u0000def"}}),
                ),
            )
        src.commit()
    result = collect_work(conn, work_dsn=dsn + "?schema=fleet", tenant_id="finddata", days=30, now_ms=now_ms)
    conn.commit()
    assert result["health"] == {"status": "ok", "gaps": []}
    assert result["facts"]["produced"] == 1
    with conn.cursor() as cur:
        cur.execute("SELECT payload FROM obs_fact_events WHERE tenant_id = %s AND fact_id = %s", ("finddata", "work:record:1"))
        payload = cur.fetchone()["payload"]
    assert payload["record"]["text"] == "badchar"
    assert payload["record"]["nested"]["tool_output"] == "abcdef"
