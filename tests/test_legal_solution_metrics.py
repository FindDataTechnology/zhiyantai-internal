"""Tests for legal solution metrics, verification checklist, and dashboard route."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from src.solution import legal


def _fresh_report(now: datetime, *, case_ndcg: float = 0.62) -> dict:
    generated = (now - timedelta(days=1)).isoformat()
    return {
        "generated_at": generated,
        "source_sha": "abc1234",
        "core": {
            "metric": "ndcg@10",
            "macro": round((case_ndcg + 1.0 + 1.0) / 3, 4),
            "per_domain": {"case": case_ndcg, "guide": 1.0, "law": 1.0},
        },
        "baseline": {
            "domains": {
                "case": {"ndcg10": 0.6207},
                "guide": {"ndcg10": 1.0},
                "law": {"ndcg10": 1.0},
            }
        },
        "golden": {"total": 24},
    }


def _fake_quality_metrics() -> dict:
    return {
        "grounding": {"value": 0.6, "numerator": 6, "denominator": 10, "how": "g"},
        "evidence": {"value": 0.95, "numerator": 19, "denominator": 20, "how": "e"},
        "referential": {"value": 1.0, "numerator": 5, "denominator": 5, "how": "r"},
        "review_lag": {"value": 2.0, "over_threshold": False, "how": "lag"},
        "key_hygiene": {"value": 0.0, "numerator": 0, "denominator": 10, "how": "k"},
        "judge": {"value": None, "probed": False, "how": "未实探"},
        "crosswalk": {"value": 0.6, "numerator": 3, "denominator": 5, "how": "c"},
        "template": {"value": 1.0, "how": "t"},
    }


def test_quality_status_mapping():
    from src.bench import quality

    metrics = _fake_quality_metrics()
    assert legal._quality_status("grounding", metrics["grounding"], quality) == "ok"
    assert legal._quality_status("crosswalk", metrics["crosswalk"], quality) == "ok"
    assert legal._quality_status("judge", metrics["judge"], quality) == "unknown"
    bad = dict(metrics["crosswalk"], value=0.1)
    assert legal._quality_status("crosswalk", bad, quality) == "fail"
    lag = {"value": 48.0, "over_threshold": True}
    assert legal._quality_status("review_lag", lag, quality) == "warn"
    assert legal._quality_display("review_lag", lag) == "48.0 小时"
    assert legal._quality_display("judge", metrics["judge"]) == "未实探"
    assert legal._quality_status("review_lag", {"value": None, "pending": 0, "over_threshold": False}, quality) == "ok"
    assert legal._quality_display("review_lag", {"value": None, "pending": 0}) == "0 条待确认"


def test_summarize_cronjobs_uses_latest_owned_job():
    raw = {
        "namespace": "law-bench",
        "cronjobs": [
            {
                "metadata": {"name": "bench-consumer-probe"},
                "spec": {"schedule": "20 7 * * *", "timeZone": "Asia/Shanghai"},
                "status": {
                    "lastScheduleTime": "2026-12-24T23:20:00Z",
                    "lastSuccessfulTime": "2026-12-25T21:29:15Z",
                },
            }
        ],
        "jobs": [
            {
                "metadata": {
                    "name": "old-failed",
                    "ownerReferences": [{"kind": "CronJob", "name": "bench-consumer-probe"}],
                },
                "status": {"failed": 1, "startTime": "2026-12-24T23:20:00Z"},
            },
            {
                "metadata": {
                    "name": "manual-ok",
                    "ownerReferences": [{"kind": "CronJob", "name": "bench-consumer-probe"}],
                },
                "status": {
                    "succeeded": 1,
                    "startTime": "2026-12-25T21:27:44Z",
                    "completionTime": "2026-12-25T21:29:15Z",
                },
            },
        ],
    }
    out = legal.summarize_cronjobs(raw)
    assert out["available"] is True
    assert out["status"] == "ok"
    item = out["items"][0]
    assert item["latest_job"]["name"] == "manual-ok"
    assert item["status"] == "ok"
    assert item["last_successful_time"] == "2026-12-25T21:29:15Z"
    # No raw data (outside cluster) stays unavailable instead of pretending healthy.
    off = legal.summarize_cronjobs(None, "RuntimeError: not in cluster")
    assert off["available"] is False
    assert off["status"] == "unknown"


def test_summarize_retrieval_fresh_ok_and_drop_fail():
    now = datetime(2026, 12, 26, tzinfo=timezone.utc)
    summary = legal.summarize_retrieval(_fresh_report(now), now=now)
    assert summary["available"] is True
    assert summary["status"] == "ok"
    assert summary["stale"] is False
    assert summary["violations"] == []

    old = _fresh_report(now)
    old["generated_at"] = (now - timedelta(days=45)).isoformat()
    stale = legal.summarize_retrieval(old, now=now)
    assert stale["stale"] is True
    assert stale["status"] == "warn"
    assert "超过 30 天" in stale["note"] or "已 45.0 天" in stale["note"]

    dropped = legal.summarize_retrieval(_fresh_report(now, case_ndcg=0.5), now=now)
    assert dropped["status"] == "fail"
    assert dropped["violations"]


def test_collect_workbench_counts_and_citations(seeded_db):
    conn = seeded_db
    conn.execute(
        "INSERT INTO ws_matters (id, title, owner, status) VALUES ('mt1', '测试事项', 'u1', 'open')"
    )
    conn.execute(
        "INSERT INTO ws_materials (id, matter_id, filename, size_bytes, sha256, text_status) "
        "VALUES ('mm1', 'mt1', 'a.txt', 3, 'abc', 'extracted')"
    )
    cites = [
        {"citation": "《民法典》第一条", "verdict": "ok"},
        {"citation": "某案例", "verdict": "warn"},
    ]
    conn.execute(
        "INSERT INTO ws_runs (id, matter_id, kind, status, citations) "
        "VALUES ('r1', 'mt1', 'verify', 'done', %s::jsonb)",
        (json.dumps(cites, ensure_ascii=False),),
    )
    conn.commit()

    out = legal.collect_workbench(conn)
    assert out["available"] is True
    assert out["matters"]["total"] == 1
    assert out["materials"]["extracted"] == 1
    assert out["runs"]["done"] == 1
    assert out["citations"] == {"total": 2, "ok": 1, "warn": 1, "fail": 0, "unverified": 0}


def test_collect_legal_metrics_builds_attention_snapshot(seeded_db, monkeypatch):
    now = datetime.now(timezone.utc)
    monkeypatch.setattr(
        legal,
        "collect_domain_quality",
        lambda conn, domain_key="legal", probed=None: {
            "domain": {"key": "legal", "name": "法律域", "path": "legal"},
            "status": "fail",
            "counts": {"ok": 6, "warn": 1, "fail": 1, "unknown": 0},
            "metrics": [
                {
                    "id": "crosswalk",
                    "label": "映射覆盖率",
                    "value": 0.0002,
                    "display": "0.02%",
                    "target": "≥ 50%",
                    "status": "fail",
                    "how": "h",
                }
            ],
            "note": "",
        },
    )
    observations = {
        "health": [
            {"id": "law-workbench", "label": "良律工作台", "group": "核心服务", "status": "ok", "url": "u", "http_status": 200, "latency_ms": 1, "note": ""},
            {"id": "token-gateway", "label": "统一模型网关", "group": "依赖", "status": "fail", "url": "https://token/health", "http_status": 503, "latency_ms": 1, "note": "HTTP 503"},
        ],
        "retrieval_raw": _fresh_report(now),
        "retrieval_error": "",
        "retrieval_url": legal.DEFAULT_RETRIEVAL_REPORT_URL,
        "judge_probed": {"ok": False, "status": 503, "detail": "HTTP 503"},
        "cronjobs_raw": {
            "namespace": "law-bench",
            "cronjobs": [
                {
                    "metadata": {"name": "bench-consumer-probe"},
                    "spec": {"schedule": "20 7 * * *", "timeZone": "Asia/Shanghai"},
                    "status": {"lastSuccessfulTime": "2026-12-25T21:29:15Z"},
                }
            ],
            "jobs": [
                {
                    "metadata": {
                        "name": "manual-ok",
                        "ownerReferences": [{"kind": "CronJob", "name": "bench-consumer-probe"}],
                    },
                    "status": {"succeeded": 1, "completionTime": "2026-12-25T21:29:15Z"},
                }
            ],
        },
        "cronjobs_error": "",
    }
    out = legal.collect_legal_metrics(seeded_db, observations=observations)
    assert out["schema"] == "legal-solution-metrics/v1"
    checks = {c["id"]: c for c in out["verification"]["checks"]}
    assert checks["legal_domain_quality"]["status"] == "fail"
    assert checks["workbench_usage"]["status"] == "warn"
    assert checks["llm_upstream"]["status"] == "blocked"
    assert checks["retrieval_eval"]["status"] == "pass"
    assert checks["cronjobs_health"]["status"] == "pass"
    assert out["cronjobs"]["status"] == "ok"
    assert out["overall"]["status"] == "attention"
    assert out["kpis"][0]["value"] == "1/1"


def test_solution_page_and_api_route(app_client, monkeypatch):
    from src.web.routes import solution as solution_routes

    payload = {
        "schema": "legal-solution-metrics/v1",
        "solution": "legal",
        "title": "法律领域解决方案",
        "as_of": "2026-12-26T12:00:00+08:00",
        "overall": {"status": "attention", "checks": {"pass": 1, "warn": 1}},
        "health": [
            {"id": "law-workbench", "label": "良律工作台", "group": "核心服务", "url": "http://x/healthz", "http_status": 200, "latency_ms": 2, "status": "ok", "note": ""}
        ],
        "kpis": [
            {"id": "services", "label": "核心服务健康", "value": "1/1", "status": "ok", "hint": "h"}
        ],
        "workbench": {
            "available": True,
            "note": "",
            "matters": {"total": 0, "open": 0, "archived": 0},
            "materials": {"total": 0, "extracted": 0, "unavailable": 0, "empty": 0},
            "runs": {"total": 0, "done": 0, "failed": 0, "active": 0, "by_kind": []},
            "citations": {"total": 0, "ok": 0, "warn": 0, "fail": 0, "unverified": 0},
            "skills": {"total": 0, "shared": 0},
        },
        "pipeline": {"total_runs": 0, "all_pass_count": 0, "avg_pass_rate": 0.0, "distinct_types": 0, "last_run_at": None},
        "domain_quality": {
            "domain": {"key": "legal", "name": "法律域", "path": "legal"},
            "status": "ok",
            "counts": {"ok": 8, "warn": 0, "fail": 0, "unknown": 0},
            "metrics": [],
            "note": "",
        },
        "retrieval": {
            "available": True,
            "status": "ok",
            "metric": "ndcg@10",
            "macro": 0.8736,
            "per_domain": {"case": 0.62, "guide": 1.0, "law": 1.0},
            "golden": {"total": 24, "by_domain": {"case": 10, "guide": 4, "law": 10}},
            "generated_at": "2026-12-25T00:00:00+00:00",
            "source_sha": "abc1234",
            "age_days": 1.0,
            "stale": False,
            "note": "ok",
        },
        "verification": {
            "checks": [
                {"id": "service_health", "label": "核心服务探针", "status": "pass", "detail": "ok", "evidence": "health[]"}
            ]
        },
        "links": {
            "workbench": "/workspace",
            "domain_team": "/d/legal/team",
            "pipeline_dashboard": "/dashboard",
            "retrieval_report": "https://bench.finddatatech.cloud/reports/legal-retrieval/",
        },
        "caveats": ["c1"],
    }
    monkeypatch.setattr(
        solution_routes.legal_solution,
        "collect_legal_metrics",
        lambda conn, observations=None: payload,
    )
    r = app_client.get("/solution")
    assert r.status_code == 200
    assert "法律领域解决方案" in r.text
    assert "验证体系" in r.text
    r2 = app_client.get("/api/solution/legal/metrics")
    assert r2.status_code == 200
    assert r2.json()["schema"] == "legal-solution-metrics/v1"
    # FACET 的 pack 看板走匿名 ops 上游；它与 metrics 同源但已脱敏，不应 401。
    r3 = app_client.get("/api/solution/legal/ops")
    assert r3.status_code == 200
    ops = r3.json()
    assert ops["schema"] == "solution-ops/v1"
    assert ops["domain"] == "serious-text"
    assert ops["evaluation"]["checks"][0]["id"] == "service_health"
    assert "http://x/healthz" not in r3.text


def test_solution_routes_registered_and_auth_gated():
    from fastapi.testclient import TestClient
    from src.web.app import create_app

    app = create_app()
    client = TestClient(app)
    # 不能靠 app.routes 直查路径（FastAPI 新版 include_router 走惰性 _IncludedRouter）；
    # 匿名请求返回 401（而非 404）即证明路由已挂载且受统一鉴权保护。
    assert client.get("/solution").status_code == 401
    assert client.get("/api/solution/legal/metrics").status_code == 401
    # 匿名 FACET ops 上游必须绕过统一鉴权（只返回脱敏聚合读数）。
    from src.web.auth import deps as auth_deps

    assert auth_deps._is_exempt("/api/solution/legal/ops")
    assert not auth_deps._is_exempt("/api/solution/legal/metrics")


def test_solution_probes_use_zhiyantai_internal_services():
    from src.solution import legal

    probes = {p["id"]: p for p in legal.SERVICE_PROBES}
    assert legal.DEFAULT_K8S_NAMESPACE == "zhiyantai"
    assert probes["law-workbench"]["url"] == "http://zhiyantai:8010/healthz"
    assert probes["law-workbench-mcp"]["target"] == "zhiyantai-mcp:80"
    assert probes["law-workbench-mcp"]["url"] == "tcp://zhiyantai-mcp:80"


def test_llm_upstream_check_requires_real_chat_probe():
    from src.solution import legal

    health = [
        {"id": "law-workbench", "label": "良律工作台", "group": "核心服务", "status": "ok"},
        {
            "id": "token-gateway",
            "label": "统一模型网关",
            "group": "依赖",
            "status": "ok",
            "url": "https://token/health",
            "http_status": 200,
            "note": "",
        },
    ]
    kwargs = {
        "workbench": {},
        "domain_quality": {"domain": None, "metrics": []},
        "retrieval": {},
        "cronjobs": {},
    }
    failed = {
        c["id"]: c
        for c in legal._build_checks(
            health,
            judge_probed={
                "ok": False,
                "status": 429,
                "detail": "HTTP 429: Upstream account queue full",
            },
            **kwargs,
        )
    }
    assert failed["llm_upstream"]["status"] == "blocked"
    assert "HTTP 429" in failed["llm_upstream"]["detail"]

    passed = {
        c["id"]: c
        for c in legal._build_checks(
            health,
            judge_probed={"ok": True, "status": 200, "detail": ""},
            **kwargs,
        )
    }
    assert passed["llm_upstream"]["status"] == "pass"
    assert "chat/completions" in passed["llm_upstream"]["detail"]

    timed_out = {
        c["id"]: c
        for c in legal._build_checks(
            health,
            judge_probed={"ok": False, "status": None, "detail": "TimeoutError: timed out"},
            **kwargs,
        )
    }
    assert timed_out["llm_upstream"]["status"] == "blocked"
    assert "HTTP None" not in timed_out["llm_upstream"]["detail"]
    assert "请求失败" in timed_out["llm_upstream"]["detail"]


def test_workbench_usage_requires_a_completed_run():
    from src.solution import legal

    health = [
        {"id": "law-workbench", "label": "良律工作台", "group": "核心服务", "status": "ok"},
    ]
    base = {
        "available": True,
        "matters": {"total": 1},
        "runs": {"total": 1, "done": 0, "failed": 1, "active": 0},
        "citations": {"total": 0},
    }
    kwargs = {
        "judge_probed": {"ok": True, "status": 200, "detail": ""},
        "domain_quality": {"metrics": []},
        "retrieval": {},
        "cronjobs": {},
    }
    failed_only = {c["id"]: c for c in legal._build_checks(health, workbench=base, **kwargs)}
    assert failed_only["workbench_usage"]["status"] == "warn"
    assert "尚无成功运行" in failed_only["workbench_usage"]["detail"]
    assert "失败 1" in failed_only["workbench_usage"]["detail"]

    done = {**base, "runs": {"total": 2, "done": 1, "failed": 1, "active": 0}}
    has_done = {c["id"]: c for c in legal._build_checks(health, workbench=done, **kwargs)}
    assert has_done["workbench_usage"]["status"] == "pass"
    assert "成功 1" in has_done["workbench_usage"]["detail"]


def test_collect_legal_ops_projects_metrics_and_scrubs_internal_urls():
    from src.solution import legal

    metrics = {
        "as_of": "2026-12-27T02:30:00+08:00",
        "overall": {"status": "attention", "checks": {"pass": 3, "fail": 1, "blocked": 1}},
        "health": [
            {
                "id": "law-workbench",
                "label": "良律工作台",
                "group": "核心服务",
                "status": "ok",
                "url": "http://zhiyantai:8010/healthz",
                "http_status": 200,
                "latency_ms": 4,
                "note": "",
            },
            {
                "id": "token-gateway",
                "label": "统一模型网关",
                "group": "依赖",
                "status": "ok",
                "url": "https://token.finddatatech.cloud/health",
                "http_status": 200,
                "latency_ms": 30,
                "note": "",
            },
        ],
        "workbench": {
            "available": True,
            "matters": {"total": 1},
            "runs": {"total": 1, "done": 0, "failed": 1, "active": 0},
            "citations": {"total": 0},
        },
        "domain_quality": {
            "status": "fail",
            "counts": {"ok": 6, "warn": 0, "fail": 1, "unknown": 0},
            "metrics": [
                {"id": "judge", "label": "裁判可用性", "display": "0/1", "value": 0, "status": "fail"},
                {"id": "grounding", "label": "事实落地", "display": "0.95", "value": 0.95, "status": "ok"},
            ],
        },
        "retrieval": {"available": True, "status": "ok", "macro": 0.8736},
        "cronjobs": {
            "available": True,
            "counts": {"ok": 2, "warn": 3, "fail": 0},
            "items": [{"name": f"cj-{i}"} for i in range(5)],
        },
        "verification": {
            "checks": [
                {"id": "service_health", "label": "核心服务探针", "status": "pass", "detail": "5/5 ok"},
                {"id": "domain_quality", "label": "法律域质量", "status": "fail", "detail": "judge 失败"},
                {"id": "llm_upstream", "label": "真实 LLM 上游", "status": "blocked", "detail": "HTTP 429"},
            ]
        },
    }
    ops = legal.collect_legal_ops(metrics)
    assert ops["schema"] == "solution-ops/v1"
    assert ops["domain"] == "serious-text"
    assert ops["evaluation"]["status"] == "fail"
    assert ops["evaluation"]["counts"]["blocked"] == 1
    assert [c["ok"] for c in ops["evaluation"]["checks"]] == [True, False, False]
    assert ops["monitoring"]["status"] == "fail"
    signal_ids = {s["id"] for s in ops["monitoring"]["signals"]}
    assert "service:law-workbench" in signal_ids
    assert "quality:judge" in signal_ids
    by_id = {m["id"]: m for m in ops["metrics"]}
    assert by_id["core_services"]["value"] == "1/1"
    assert by_id["domain_quality"]["value"] == "6/7"
    assert by_id["workbench_runs"]["value"] == "0/1"
    assert by_id["workbench_runs"]["status"] == "warn"
    assert by_id["cronjobs"]["value"] == "2/5"
    assert by_id["llm_upstream"]["value"] == "blocked"
    dumped = json.dumps(ops, ensure_ascii=False)
    assert "http://zhiyantai:8010" not in dumped
    assert "zhiyantai:8010" not in dumped
    assert "token.finddatatech.cloud/health" not in dumped