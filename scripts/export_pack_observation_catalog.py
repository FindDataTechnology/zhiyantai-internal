#!/usr/bin/env python3
"""Generate the bench_obs pack/agent observation catalog.

Covers pack monitoring declarations, pack usage/subagent usage, cost/billing
tables and the 12 baseline Agent monitoring adapter metrics plus event/alert
counts. Values are dereferenced from FACET's `/api/solution/pack-monitoring/ops`
report at collect time; no metric formula is re-implemented here.
"""

from __future__ import annotations

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "src/bench/obs/catalogs/pack-observation-v2.yaml"

METRICS = [
    # (id, title, unit, description)
    ("monitoring_declared_packs", "声明监控的 Pack 数", "count", "最新发布版本声明 monitoring 段的 Pack 数量。"),
    ("monitoring_anomaly_criteria_total", "监控异常判据总数", "count", "所有声明监控 Pack 的 anomaly_criteria 条数合计。"),
    ("monitoring_invalid_packs", "监控声明校验失败的 Pack 数", "count", "monitoring 段未通过 lib/monitoring-spec.js 校验的 Pack 数。"),
    ("monitoring_validation_errors_total", "监控声明校验错误数", "count", "所有 Pack 监控声明校验错误合计。"),
    ("monitoring_high_severity_packs", "默认高严重级声明的 Pack 数", "count", "escalate.severity_default=high 的 Pack 数。"),
    ("monitoring_executable_rules_total", "可执行异常规则数", "count", "monitoring.rules 与结构化 anomaly_criteria 编译出的可执行规则数；prose-only 声明为 0 并记录 no_executable_rules。"),
    ("monitoring_rules_triggered", "已触发的 Pack 异常规则数", "count", "pack-monitoring 规则引擎近 24h 报告求值命中的规则数；不可用规则不计为触发。"),
    ("monitoring_rules_unavailable", "无法求值的 Pack 异常规则数", "count", "规则指标缺失或值为 null/quality 非 ok 的规则数（具名 gap，不伪造 ok）。"),
    ("usage_turns_total", "窗口内 Pack/Agent 回合数", "count", "近 24h main.pack_usage_events 的真实 Agent 回合行数（ACP 回合写入）。"),
    ("usage_success_rate", "回合成功率", "ratio", "outcome 为 done/ok/success/completed 的回合占比；无回合时 no_denominator。"),
    ("usage_error_rate", "回合失败率", "ratio", "outcome 为 error/failed/failure 的回合占比；无回合时 no_denominator。"),
    ("usage_avg_duration_ms", "回合平均耗时（ms）", "ms", "近 24h pack_usage_events.duration_ms 平均值；无回合时 no_denominator。"),
    ("usage_active_packs", "活跃 Pack 数", "count", "近 24h 有使用记录的 distinct pack_id 数。"),
    ("usage_active_agents", "活跃 Agent/Harness 数", "count", "近 24h 有使用记录的 distinct agent_id 数。"),
    ("usage_tokens_total", "回合 token 总量", "token", "近 24h pack_usage_events 带 token 样本合计；无样本时 unavailable 并记录 no_usage_token_samples，不伪造 0。"),
    ("usage_cost_usd_total", "回合估算成本合计（USD）", "usd", "近 24h pack_usage_events 价格表估算成本合计（cost_usd，含 cost_basis）；无样本时 unavailable 并记录 no_usage_cost_samples。"),
    ("subagent_turns_total", "子 Agent 使用事件数", "count", "近 24h main.subagent_usage_events 行数。"),
    ("subagent_tokens_total", "子 Agent token 总量", "token", "近 24h subagent_usage_events token 合计；无事件时 no_denominator。"),
    ("task_cost_usd_total", "任务成本合计（USD）", "usd", "task_flows.task_costs 合计；无行时 unavailable 并记录 gap。"),
    ("billing_snapshot_users", "有余额快照的用户数", "count", "packs.billing_snapshots 中每用户最新快照计数。"),
    ("billing_balance_usd_total", "当前余额合计（每用户最新快照，USD）", "usd", "packs.billing_snapshots 每用户最新余额合计。"),
    ("agent_heartbeat_seconds", "Agent 心跳距今（秒）", "seconds", "MonitoringAdapter 输出；近 24h 无 lifecycle 事件时 unavailable。"),
    ("agent_turn_duration_p50_ms", "回合耗时 P50（ms）", "ms", "MonitoringAdapter 回合耗时 P50；无样本时 no_denominator。"),
    ("agent_tokens_per_turn_avg", "每回合平均 token", "token", "MonitoringAdapter 回合 token 均值；无样本时 no_denominator。"),
    ("agent_error_rate_5m", "近 5 分钟 Agent 错误率", "ratio", "MonitoringAdapter 5 分钟错误率；无事件时 unavailable。"),
    ("agent_memory_write_rate", "记忆写入事件数（24h 重放窗口）", "count", "memory.operation.page_written 事件计数（24h 重放窗口）。"),
    ("agent_memory_read_rate", "记忆读取事件数（24h 重放窗口）", "count", "memory.operation.page_read 事件计数（24h 重放窗口）。"),
    ("agent_handoff_latency_p95_s", "交接延迟 P95（秒）", "seconds", "memory.operation.handoff_claimed 交接延迟 P95；无样本时 no_denominator。"),
    ("agent_task_queue_depth", "任务队列深度", "count", "MonitoringAdapter 队列深度；无 Agent 事件时 unavailable。"),
    ("agent_task_completion_rate_5m", "近 5 分钟任务完成率", "ratio", "MonitoringAdapter 5 分钟任务完成率。"),
    ("agent_task_failure_rate_5m", "近 5 分钟任务失败率", "ratio", "MonitoringAdapter 5 分钟任务失败率。"),
    ("agent_memory_usage_ratio", "记忆配额使用率", "ratio", "需要显式上报 usageBytes 与配额；未配置时 unavailable，不写假 0。"),
    ("agent_pending_distill_count", "待蒸馏条目数", "count", "需要显式上报 pendingDistill gauge；未上报时 unavailable。"),
    ("agent_alerts_fired_24h", "近 24h 触发告警数", "count", "facet_monitoring.agent_alerts 中近 24h 记录数。"),
    ("agent_events_24h", "近 24h Agent 事件数", "count", "facet_monitoring.agent_events 中近 24h 记录数。"),
]


def _def(metric_id, title, unit, description):
    full_id = f"pack.{metric_id}"
    return {
        "id": full_id,
        "version": 1,
        "title": title,
        "description": description,
        "owner": {"domain_id": "pack_agent", "workspace_id": "pack-monitoring", "owner": "platform-team"},
        "status": "active",
        "kind": "metric",
        "unit": unit,
        "population": "FACET /api/solution/pack-monitoring/ops 的 solution-ops/v1 报告（复用 facet 监控/用量/成本表，不重算口径）",
        "numerator": "报告中的原始数值字段（null 表示源不可用或无分母，不转成 0）",
        "denominator": {
            "description": "比率/均值指标使用报告给出的分子分母语义；无样本时 quality=no_denominator" if unit in {"ratio", "ms", "token", "seconds", "usd"} else "无分母（读数型运维指标）"
        },
        "exclusions": [
            {
                "code": "upstream_unavailable",
                "reason": "源端点返回非 200/available=false 时只写 unavailable 与 gap，不伪造 0。",
            }
        ],
        "null_policy": {
            "when": "源指标值为 null（无样本/无配置/无台账）",
            "result": "value=null，quality.status 按源 status 映射为 no_denominator 或 unavailable，并记录 gap",
        },
        "dimensions": [
            "window_date",
            "timezone",
            "metric_status",
            "generated_at",
            "source",
        ],
        "freshness": {"cadence": "1d", "max_lag_minutes": 1440},
        "evaluator": "src.bench.obs.evaluators.pack_agent:compute_pack_agent_snapshots",
        "decision_use": {
            "supports": [
                "观察 Pack 监控声明质量、Pack/Agent 使用量、成本台账与 Agent 运行时健康",
                "把 FACET 本地第一手 Agent 回合与 Pack 使用数据接入 bench_obs 统一时间轴",
            ]
        },
        "aliases": [],
    }


def main():
    payload = {
        "schema": "bench-observation-catalog/v1",
        "catalog_id": "pack-observation",
        "catalog_release_id": "pack-observation-v2",
        "version": "2",
        "published_by": "zhiyantai-observation",
        "description": (
            "Pack/Agent observation catalog: reuses FACET pack monitoring declarations, "
            "pack/subagent usage events, cost/billing tables and MonitoringAdapter baseline metrics."
        ),
        "definitions": [_def(*m) for m in METRICS],
    }
    OUT.write_text(yaml.safe_dump(payload, allow_unicode=True, sort_keys=False), encoding="utf-8")
    print(f"wrote {OUT.relative_to(ROOT)} with {len(payload['definitions'])} definitions")


if __name__ == "__main__":
    main()