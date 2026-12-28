#!/usr/bin/env python3
"""Generate the bench_obs solution-ops catalog (reuses existing solution-ops builders)."""

from __future__ import annotations

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "src/bench/obs/catalogs/solution-ops-observation-v1.yaml"

DOMAINS = {
    "facet": {
        "metrics": [
            ("facet_packs", "Pack 总数"),
            ("facet_pack_versions", "Pack 版本数"),
            ("facet_versions_30d", "近 30 天发布版本"),
            ("facet_subscriptions", "活跃订阅"),
            ("facet_mcp_servers", "启用 MCP server"),
            ("facet_skills", "技能总数"),
        ]
    },
    "serious-social": {
        "metrics": [
            ("social_rooms", "房间数"),
            ("social_members", "成员数"),
            ("social_messages", "消息数"),
            ("social_messages_7d", "近 7 天消息"),
            ("social_meetings", "会议数"),
        ]
    },
    "yizuo-platform": {
        "metrics": [
            ("platform_rooms", "房间数"),
            ("platform_messages", "消息数"),
            ("platform_messages_7d", "近 7 天消息"),
            ("platform_meetings", "会议数"),
        ]
    },
    "marketing": {
        "metrics": [
            ("marketing_events_total", "营销事件总数"),
            ("marketing_events_7d", "近 7 天事件"),
            ("marketing_page_views", "page_view"),
            ("marketing_cta_clicks", "cta_click"),
            ("marketing_bookings", "booking_converted"),
        ]
    },
    "wanxing": {
        "metrics": [
            ("wanxing_workloads_live", "在役工作负载"),
            ("wanxing_workloads_online", "在线工作负载"),
            ("wanxing_calls_total", "累计调用"),
            ("wanxing_turns_24h", "近 24h 回合"),
            ("wanxing_errors_24h", "近 24h 错误"),
            ("wanxing_alerts", "运行告警"),
        ]
    },
    "investment-research": {"metrics": []},
}

COUNT_FIELDS = [
    ("checks_pass", "检查通过数"),
    ("checks_warn", "检查告警数"),
    ("checks_fail", "检查失败数"),
    ("checks_blocked", "检查阻塞数"),
    ("signals_pass", "信号通过数"),
    ("signals_warn", "信号告警数"),
    ("signals_fail", "信号失败数"),
    ("signals_blocked", "信号阻塞数"),
]


def _def(metric_id, title, domain, description, unit="count"):
    return {
        "id": metric_id,
        "version": 1,
        "title": title,
        "description": description,
        "owner": {"domain_id": "solution_ops", "workspace_id": "solution-ops", "owner": "platform-team"},
        "status": "active",
        "kind": "metric",
        "unit": unit,
        "population": f"{domain} solution-ops/v1 报告（复用现有 domain-ops builder，不重算口径）",
        "numerator": "报告中的原始数值字段（或 evaluation/monitoring counts 对应状态计数）",
        "denominator": {"description": "无分母（读数型运维指标）"},
        "exclusions": [
            {
                "code": "upstream_unavailable",
                "reason": "源端点返回非 200/available=false 时只写 unavailable 与 gap，不伪造 0。",
            }
        ],
        "null_policy": {
            "when": "源端点不可达或报告 available=false",
            "result": "value=null，quality.status=unavailable，并记录 gap",
        },
        "dimensions": [
            "window_date",
            "domain",
            "timezone",
            "evaluation_status",
            "monitoring_status",
            "generated_at",
            "source",
        ],
        "freshness": {"cadence": "1d", "max_lag_minutes": 1440},
        "evaluator": "src.bench.obs.evaluators.solution_ops:compute_solution_ops_snapshots",
        "decision_use": {
            "supports": [
                f"观察 {domain} 域的现有 solution-ops 健康状态与趋势",
                "把各域既有运维检查/信号接入 bench_obs 统一时间轴，而不另起一套口径",
            ]
        },
        "aliases": [],
    }


def main():
    defs = []
    for domain, spec in DOMAINS.items():
        for mid, title in spec["metrics"]:
            defs.append(
                _def(
                    f"solution_ops.{domain}.{mid}",
                    title,
                    domain,
                    f"{domain} 既有 solution-ops/v1 报告指标 {mid}（值来自 build*Ops / domain builder 输出）。",
                )
            )
        for field, title in COUNT_FIELDS:
            defs.append(
                _def(
                    f"solution_ops.{domain}.{field}",
                    title,
                    domain,
                    f"{domain} 既有 solution-ops/v1 报告 evaluation/monitoring counts.{field} / 对应状态计数；无记录时为 0（报告内部 counts 为 0）。",
                )
            )
    payload = {
        "schema": "bench-observation-catalog/v1",
        "catalog_id": "solution-ops-observation",
        "catalog_release_id": "solution-ops-observation-v1",
        "version": "1",
        "published_by": "zhiyantai-observation",
        "description": "Solution-ops observation catalog: reuses existing facet self-ops + 5 platform domain solution-ops builders; 6 domains, numeric report metrics + evaluation/monitoring counts.",
        "definitions": defs,
    }
    OUT.write_text(yaml.safe_dump(payload, allow_unicode=True, sort_keys=False, width=120), encoding="utf-8")
    print(f"wrote {OUT} with {len(defs)} definitions across {len(DOMAINS)} domains")


if __name__ == "__main__":
    main()