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
import pytest
from fastapi.testclient import TestClient
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from src.bench.obs import catalog as obs_catalog
from src.bench.obs import export as obs_export
from src.bench.obs import query as obs_query
from src.bench.obs import store
from src.bench.obs.collectors.facet_metrics import collect_facet_metrics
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

    # Second run without source changes: no duplicate facts, snapshots unchanged.
    facts_before = store.count_facts(conn, "finddata")
    result2 = _collect(temp_db, days=3, end_date="2026-12-20")
    conn.commit()
    assert store.count_facts(conn, "finddata") == facts_before == 13
    assert result2["facts"]["produced"] == {}
    assert result2["snapshots"]["inserted"] == 0
    assert result2["snapshots"]["unchanged"] == 123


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
        assert r.json()["status"] == "ok"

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


def test_collect_pack_agent_reuses_report_and_marks_null_unavailable(temp_db, monkeypatch):
    from src.bench.obs.collectors import pack_agent as pack_agent_collector

    pack_catalog = (
        Path(__file__).resolve().parents[1]
        / "src/bench/obs/catalogs/pack-observation-v1.yaml"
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
