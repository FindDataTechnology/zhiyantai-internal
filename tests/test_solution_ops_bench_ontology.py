"""Tests for the anonymous solution-ops read models of bench / data-ontology."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from src.solution import bench_ontology


class _Cursor:
    def __init__(self, rows):
        self._rows = list(rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)


class _FakeDb:
    """Routes each SQL string to a canned row list by substring."""

    def __init__(self, responses):
        self._responses = responses
        self.executed = []

    def execute(self, sql, params=None):
        self.executed.append(sql)
        for key, rows in self._responses.items():
            if key in sql:
                return _Cursor(rows)
        raise AssertionError(f"unexpected query: {sql}")


def _bench_db():
    now = datetime.now(timezone.utc)
    latest = (now - timedelta(days=1)).isoformat()
    return _FakeDb(
        {
            "COUNT(*) FILTER (WHERE outcome = 'pass')": [[7, 0, 16, 5]],
            "SELECT outcome, created_at::text": [("pass", latest)],
            "COUNT(*)::int, MAX(created_at)": [[23, latest, 1]],
            "FROM domains WHERE archived_at IS NULL": [[10]],
            "JOIN ontology_publications": [[10]],
        }
    )


def test_bench_ops_projects_real_eval_facts():
    out = bench_ontology.collect_bench_ops(_bench_db())
    assert out["schema"] == "solution-ops/v1"
    assert out["domain"] == "bench"
    assert out["available"] is True
    assert out["evaluation"]["status"] == "pass"
    by_id = {c["id"]: c for c in out["evaluation"]["checks"]}
    assert by_id["eval_runs_recorded"]["detail"] == "law_bench 共 23 条评测运行"
    assert by_id["recent_eval_activity"]["ok"] is True
    assert by_id["latest_run_outcome"]["ok"] is True
    assert by_id["domain_coverage"]["detail"].startswith("5 个领域")
    assert out["monitoring"]["status"] == "pass"
    metrics = {m["id"]: m["value"] for m in out["metrics"]}
    assert metrics["eval_runs_total"] == 23
    assert "svc.cluster.local" not in str(out)


def test_bench_ops_reports_real_failure_when_no_recent_eval():
    old = (datetime.now(timezone.utc) - timedelta(days=90)).isoformat()
    db = _FakeDb(
        {
            "COUNT(*) FILTER (WHERE outcome = 'pass')": [[7, 1, 15, 5]],
            "SELECT outcome, created_at::text": [("fail", old)],
            "COUNT(*)::int, MAX(created_at)": [[23, old, 0]],
            "FROM domains WHERE archived_at IS NULL": [[10]],
            "JOIN ontology_publications": [[10]],
        }
    )
    out = bench_ontology.collect_bench_ops(db)
    assert out["evaluation"]["status"] == "fail"
    assert out["monitoring"]["status"] == "fail"
    by_id = {c["id"]: c for c in out["evaluation"]["checks"]}
    assert by_id["recent_eval_activity"]["ok"] is False
    assert by_id["latest_run_outcome"]["ok"] is False


def test_data_ontology_ops_projects_publications_and_stale_domains():
    now = datetime.now(timezone.utc)
    fresh = now - timedelta(days=1)
    old = now - timedelta(days=45)
    db = _FakeDb(
        {
            "FROM domains WHERE archived_at IS NULL": [[10]],
            "DISTINCT ON (p.domain_id)": [
                ("legal", 2, old, {"entities": [1, 2], "relationships": [1]}),
                ("video-metrics", 1, fresh, {"entities": [1, 2, 3], "relationships": []}),
            ] * 5,
            "FROM asset_publications": [[2, 2]],
        }
    )
    out = bench_ontology.collect_data_ontology_ops(db)
    assert out["domain"] == "data-ontology"
    # 10 distinct domains published == 10 active domains -> covered.
    by_id = {c["id"]: c for c in out["evaluation"]["checks"]}
    assert by_id["ontology_published"]["ok"] is True
    assert by_id["ontology_assets"]["ok"] is True
    assert by_id["latest_publication_fresh"]["ok"] is True
    # Stale signal must name the domain whose publication is > 30 days old.
    signals = {s["id"]: s for s in out["monitoring"]["signals"]}
    assert signals["ontology_freshness_all"]["ok"] is False
    assert "legal" in signals["ontology_freshness_all"]["detail"]
    assert out["monitoring"]["status"] == "fail"
    metrics = {m["id"]: m["value"] for m in out["metrics"]}
    assert metrics["ontology_entities_total"] == 25
    assert metrics["ontology_relations_total"] == 5
    assert metrics["ontology_stale_domains"] == 5


def test_solution_ops_routes_exempt_but_not_metrics():
    from src.web.auth import deps as auth_deps

    assert auth_deps._is_exempt("/api/solution/legal/ops")
    assert auth_deps._is_exempt("/api/solution/bench/ops")
    assert auth_deps._is_exempt("/api/solution/data-ontology/ops")
    assert not auth_deps._is_exempt("/api/solution/bench/metrics")
