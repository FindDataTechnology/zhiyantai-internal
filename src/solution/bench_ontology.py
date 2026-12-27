"""知验台「基准（bench）」与「数据本体（data-ontology）」solution-ops 读面。

两份读面都只读 law_bench PostgreSQL 的发布/评测聚合，不触发 LLM、不改库、
不输出任何实体正文或内部地址。供 FACET 领域解决方案页经匿名上游消费。
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any

CST = timezone(timedelta(hours=8))
FRESH_DAYS = 30
RECENT_DAYS = 30


def _now() -> datetime:
    return datetime.now(CST)


def _iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(CST).isoformat(timespec="seconds")


def _as_dt(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    try:
        text = str(value).strip().replace("Z", "+00:00")
        dt = datetime.fromisoformat(text)
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except Exception:
        return None


def _decode_manifest(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8", "replace")
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, dict) else {}
        except Exception:
            return {}
    return {}


def _status_from_checks(checks: list[dict[str, Any]]) -> str:
    statuses = [str(c.get("status") or "unknown") for c in checks]
    if "fail" in statuses:
        return "fail"
    if any(s in ("warn", "blocked", "unknown") for s in statuses):
        return "warn"
    return "pass" if statuses and all(s == "pass" for s in statuses) else "unknown"


def _check(cid: str, label: str, ok: bool, detail: str, *, status: str | None = None) -> dict[str, Any]:
    return {
        "id": cid,
        "label": label,
        "ok": bool(ok),
        "status": status or ("pass" if ok else "fail"),
        "detail": detail,
    }


def _row_value(row: Any, key: str, index: int) -> Any:
    """Read a column from either a dict_row (production psycopg) or a tuple (tests)."""
    if row is None:
        return None
    if isinstance(row, dict):
        if key in row:
            return row[key]
        values = list(row.values())
        return values[index] if index < len(values) else None
    return row[index]


def _fetch_bench_facts(db: Any) -> dict[str, Any]:
    cur = db.execute(
        "SELECT COUNT(*)::int AS total, MAX(created_at)::text AS latest, "
        "COUNT(*) FILTER (WHERE created_at ~ '^[0-9]{4}-' AND created_at::timestamptz >= NOW() - (%s)::interval)::int AS recent "
        "FROM eval_runs",
        (f"{RECENT_DAYS} days",),
    )
    row = cur.fetchone()
    total = int(_row_value(row, "total", 0) or 0)
    latest_raw = _row_value(row, "latest", 1)
    recent = int(_row_value(row, "recent", 2) or 0)
    latest = _as_dt(latest_raw)

    cur = db.execute(
        "SELECT COUNT(*) FILTER (WHERE outcome = 'pass')::int AS passed, "
        "COUNT(*) FILTER (WHERE outcome = 'fail')::int AS failed, "
        "COUNT(*) FILTER (WHERE outcome IS NULL)::int AS unrecorded, "
        "COUNT(DISTINCT rubric_domain_id)::int AS covered_domains "
        "FROM eval_runs"
    )
    row = cur.fetchone()
    passed = int(_row_value(row, "passed", 0) or 0)
    failed = int(_row_value(row, "failed", 1) or 0)
    unrecorded = int(_row_value(row, "unrecorded", 2) or 0)
    covered_domains = int(_row_value(row, "covered_domains", 3) or 0)

    cur = db.execute(
        "SELECT outcome, created_at::text FROM eval_runs ORDER BY created_at::timestamptz DESC NULLS LAST LIMIT 1"
    )
    latest_row = cur.fetchone()
    latest_outcome = _row_value(latest_row, "outcome", 0) if latest_row else None
    latest_outcome_at = _as_dt(_row_value(latest_row, "created_at", 1)) if latest_row else None

    cur = db.execute(
        "SELECT COUNT(*)::int AS active_domains FROM domains WHERE archived_at IS NULL"
    )
    active_domains = int(_row_value(cur.fetchone(), "active_domains", 0) or 0)

    cur = db.execute(
        "SELECT COUNT(DISTINCT d.id)::int AS published_domains FROM domains d "
        "JOIN ontology_publications p ON p.domain_id = d.id "
        "WHERE d.archived_at IS NULL"
    )
    published_domains = int(_row_value(cur.fetchone(), "published_domains", 0) or 0)

    return {
        "total": total,
        "latest": latest,
        "recent": recent,
        "passed": passed,
        "failed": failed,
        "unrecorded": unrecorded,
        "covered_domains": covered_domains,
        "latest_outcome": latest_outcome,
        "latest_outcome_at": latest_outcome_at,
        "active_domains": active_domains,
        "published_domains": published_domains,
    }


def _fetch_ontology_facts(db: Any) -> dict[str, Any]:
    cur = db.execute(
        "SELECT COUNT(*)::int AS active_domains FROM domains WHERE archived_at IS NULL"
    )
    active_domains = int(_row_value(cur.fetchone(), "active_domains", 0) or 0)

    cur = db.execute(
        "SELECT DISTINCT ON (p.domain_id) d.key AS key, p.version AS version, "
        "p.published_at AS published_at, p.manifest AS manifest "
        "FROM ontology_publications p JOIN domains d ON d.id = p.domain_id "
        "WHERE d.archived_at IS NULL "
        "ORDER BY p.domain_id, p.version DESC"
    )
    rows = cur.fetchall() or []
    now = _now()
    latest_published: datetime | None = None
    stale: list[str] = []
    entities = 0
    relations = 0
    domains_with_publication = 0
    for row in rows:
        key = _row_value(row, "key", 0)
        _version = _row_value(row, "version", 1)
        published_at = _row_value(row, "published_at", 2)
        manifest = _row_value(row, "manifest", 3)
        dt = _as_dt(published_at)
        if dt is None:
            continue
        domains_with_publication += 1
        if latest_published is None or dt > latest_published:
            latest_published = dt
        if (now - dt).total_seconds() > FRESH_DAYS * 86400:
            stale.append(str(key))
        decoded = _decode_manifest(manifest)
        entities += len(decoded.get("entities") or [])
        relations += len(decoded.get("relationships") or decoded.get("relations") or [])

    cur = db.execute(
        "SELECT COUNT(*)::int AS asset_rows, COUNT(DISTINCT asset_kind)::int AS asset_kinds FROM asset_publications"
    )
    arow = cur.fetchone()
    asset_rows = int(_row_value(arow, "asset_rows", 0) or 0)
    asset_kinds = int(_row_value(arow, "asset_kinds", 1) or 0)

    return {
        "active_domains": active_domains,
        "published_domains": domains_with_publication,
        "latest_published": latest_published,
        "stale_domains": sorted(stale),
        "entities": entities,
        "relations": relations,
        "asset_rows": asset_rows,
        "asset_kinds": asset_kinds,
        "now": now,
    }


def _envelope(
    *,
    domain: str,
    title: str,
    source: str,
    checks: list[dict[str, Any]],
    signals: list[dict[str, Any]],
    metrics: list[dict[str, Any]],
    honesty: list[str],
    generated_at: datetime,
) -> dict[str, Any]:
    eval_status = _status_from_checks(checks)
    counts = {"pass": 0, "warn": 0, "fail": 0, "unknown": 0}
    for c in checks:
        st = str(c.get("status") or "unknown")
        counts[st if st in counts else "unknown"] += 1
    passed = counts["pass"]
    mon_status = "fail" if any(not s.get("ok") for s in signals) else ("pass" if signals else "unknown")
    return {
        "schema": "solution-ops/v1",
        "domain": domain,
        "solution": domain,
        "title": title,
        "generated_at": _iso(generated_at),
        "available": True,
        "evaluation": {
            "available": True,
            "status": eval_status,
            "source": source,
            "summary": f"{passed}/{len(checks)} 项检查通过（{counts['warn']} warn / {counts['fail']} fail）",
            "counts": counts,
            "checks": checks,
        },
        "monitoring": {
            "available": True,
            "status": mon_status,
            "source": source,
            "generated_at": _iso(generated_at),
            "signals": signals,
        },
        "metrics": metrics,
        "honesty": honesty,
    }


def collect_bench_ops(db: Any) -> dict[str, Any]:
    facts = _fetch_bench_facts(db)
    now = _now()
    latest_age_days = (
        round((now - facts["latest"]).total_seconds() / 86400, 1)
        if facts["latest"] is not None
        else None
    )
    latest_outcome_at = _as_dt(facts["latest_outcome_at"])
    outcome_detail = (
        f"最近一次评测 outcome={facts['latest_outcome'] or '未记录'}"
        + (f"（{_iso(latest_outcome_at)}）" if latest_outcome_at else "")
    )
    recent_ok = facts["recent"] > 0
    checks = [
        _check(
            "eval_runs_recorded",
            "评测批次已入账",
            facts["total"] > 0,
            f"law_bench 共 {facts['total']} 条评测运行",
        ),
        _check(
            "recent_eval_activity",
            "近 30 天存在评测活动",
            recent_ok,
            f"近 {RECENT_DAYS} 天 {facts['recent']} 次；最近一次 {_iso(facts['latest']) or '无'}",
        ),
        _check(
            "latest_run_outcome",
            "最近一次评测有明确结论",
            facts["latest_outcome"] == "pass",
            outcome_detail,
        ),
        _check(
            "domain_coverage",
            "评测覆盖领域数",
            facts["covered_domains"] >= 3,
            f"{facts['covered_domains']} 个领域已有评测运行（阈值 ≥ 3）",
        ),
    ]
    signals = [
        {
            "id": "eval_freshness",
            "label": "评测活动新鲜度",
            "ok": latest_age_days is not None and latest_age_days <= 14,
            "detail": f"最近一次 {latest_age_days} 天前" if latest_age_days is not None else "暂无评测运行",
        },
        {
            "id": "eval_outcomes",
            "label": "评测结论分布",
            "ok": facts["failed"] == 0 and facts["passed"] > 0,
            "detail": f"{facts['passed']} pass / {facts['failed']} fail / {facts['unrecorded']} 未记录 outcome",
        },
        {
            "id": "ontology_published",
            "label": "已发布本体覆盖",
            "ok": facts["active_domains"] > 0 and facts["published_domains"] == facts["active_domains"],
            "detail": f"{facts['published_domains']}/{facts['active_domains']} 个在册领域已发布本体",
        },
    ]
    metrics = [
        {
            "id": "eval_runs_total",
            "label": "评测运行总数",
            "value": facts["total"],
            "status": "pass" if facts["total"] > 0 else "fail",
            "threshold": "≥ 1 条评测运行",
            "source": "law_bench.eval_runs",
        },
        {
            "id": "eval_runs_recent",
            "label": f"近 {RECENT_DAYS} 天评测运行",
            "value": facts["recent"],
            "status": "pass" if recent_ok else "warn",
            "threshold": f"≥ 1 次 / {RECENT_DAYS} 天",
            "source": "law_bench.eval_runs",
        },
        {
            "id": "eval_pass_outcomes",
            "label": "评测结论 pass / fail",
            "value": f"{facts['passed']}/{facts['failed']}",
            "status": "pass" if facts["passed"] > 0 and facts["failed"] == 0 else "warn",
            "threshold": "存在 pass 且无 fail 记录",
            "source": "law_bench.eval_runs.outcome",
        },
        {
            "id": "bench_domains_covered",
            "label": "已有评测运行的领域",
            "value": facts["covered_domains"],
            "status": "pass" if facts["covered_domains"] >= 3 else "warn",
            "threshold": "≥ 3 个领域",
            "source": "law_bench.eval_runs.rubric_domain_id",
        },
    ]
    return _envelope(
        domain="bench",
        title="基准（知验台 / bench）· FACET solution ops",
        source="zhiyantai:bench-solution-ops",
        checks=checks,
        signals=signals,
        metrics=metrics,
        honesty=[
            "读数直接聚合自 law_bench 的 eval_runs / domains / ontology_publications 表；未实探的项不记为通过",
            "匿名读面不返回实体正文、内部地址与凭据",
        ],
        generated_at=now,
    )


def collect_data_ontology_ops(db: Any) -> dict[str, Any]:
    facts = _fetch_ontology_facts(db)
    now = facts["now"]
    latest = facts["latest_published"]
    latest_age_days = round((now - latest).total_seconds() / 86400, 1) if latest else None
    stale = facts["stale_domains"]
    checks = [
        _check(
            "domains_registered",
            "本体领域已登记",
            facts["active_domains"] > 0,
            f"{facts['active_domains']} 个在册（未归档）领域",
        ),
        _check(
            "ontology_published",
            "在册领域均已发布本体",
            facts["active_domains"] > 0 and facts["published_domains"] == facts["active_domains"],
            f"{facts['published_domains']}/{facts['active_domains']} 个领域有已发布本体快照",
        ),
        _check(
            "ontology_assets",
            "本体资产（rubric / fact）已发布",
            facts["asset_kinds"] > 0,
            f"{facts['asset_rows']} 条资产发布，覆盖 {facts['asset_kinds']} 类资产",
        ),
        _check(
            "latest_publication_fresh",
            "最近本体发布新鲜",
            latest_age_days is not None and latest_age_days <= 14,
            f"最近发布 {latest_age_days} 天前" if latest_age_days is not None else "暂无本体发布",
        ),
    ]
    signals = [
        {
            "id": "ontology_freshness_all",
            "label": "全部在册领域本体新鲜度（≤ 30 天）",
            "ok": len(stale) == 0,
            "detail": "全部 ≤ 30 天" if not stale else f"{len(stale)} 个领域超过 30 天未发布：{', '.join(stale)}",
        },
        {
            "id": "ontology_entity_scale",
            "label": "最新本体实体规模",
            "ok": facts["entities"] > 0,
            "detail": f"{facts['entities']} 个实体、{facts['relations']} 条关系（按各域最新版本汇总）",
        },
        {
            "id": "latest_publication_age",
            "label": "最近本体发布时间",
            "ok": latest_age_days is not None and latest_age_days <= FRESH_DAYS,
            "detail": _iso(latest) or "暂无发布",
        },
    ]
    metrics = [
        {
            "id": "ontology_active_domains",
            "label": "在册本体领域",
            "value": facts["active_domains"],
            "status": "pass" if facts["active_domains"] > 0 else "fail",
            "threshold": "≥ 1 个未归档领域",
            "source": "law_bench.domains",
        },
        {
            "id": "ontology_published_domains",
            "label": "已发布本体的领域",
            "value": f"{facts['published_domains']}/{facts['active_domains']}",
            "status": "pass" if facts["published_domains"] == facts["active_domains"] and facts["active_domains"] > 0 else "fail",
            "threshold": "全部在册领域已发布",
            "source": "law_bench.ontology_publications",
        },
        {
            "id": "ontology_entities_total",
            "label": "最新本体实体数（各域最新版本合计）",
            "value": facts["entities"],
            "status": "pass" if facts["entities"] > 0 else "warn",
            "threshold": "≥ 1 个实体",
            "source": "law_bench.ontology_publications.manifest",
        },
        {
            "id": "ontology_relations_total",
            "label": "最新本体关系数",
            "value": facts["relations"],
            "status": "info",
            "threshold": "展示口径",
            "source": "law_bench.ontology_publications.manifest",
        },
        {
            "id": "ontology_stale_domains",
            "label": "超过 30 天未发布的领域",
            "value": len(stale),
            "status": "pass" if not stale else "fail",
            "threshold": "0 个陈旧领域",
            "source": "law_bench.ontology_publications.published_at",
        },
    ]
    return _envelope(
        domain="data-ontology",
        title="数据本体（ontology / legal KG）· FACET solution ops",
        source="zhiyantai:data-ontology-solution-ops",
        checks=checks,
        signals=signals,
        metrics=metrics,
        honesty=[
            "读数直接聚合自 law_bench 的 domains / ontology_publications / asset_publications 表；只输出计数与时间，不返回实体正文",
            "陈旧领域按 30 天阈值如实标记；匿名读面不返回内部地址与凭据",
        ],
        generated_at=now,
    )
