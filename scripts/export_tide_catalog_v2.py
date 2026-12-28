#!/usr/bin/env python3
"""Generate the full Tide observation catalog (41 daily + 23 rolling batch fields)."""

from __future__ import annotations

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
V1 = ROOT / "src/bench/obs/catalogs/tide-observation-v1.yaml"
OUT = ROOT / "src/bench/obs/catalogs/tide-observation-v2.yaml"

DAILY = [
    ("done_merges", "Merge 完成事件数", "窗口内 task_id 以 --merge 结尾的 done 事件数。", "cards", "非 merge done 事件与 merge done 事件分列，不混入真实产出。", "无分母（计数型指标）", "merge_cards", "keep", "false", "识别合并事件是否被误计入产能"),
    ("done_cards_aligned", "同刻对齐完成卡数", "完整自然日桶内按完整日窗对齐的完成卡数（bench_obs 只收完整日，因此等于 done_cards）。", "cards", "完整自然日 done 事件（非 merge）。", "无分母（计数型指标）", "partial_day", "write zero", "false", "与 done_cards 对照，避免把部分日产能当完整日"),
    ("queue_wait_p50", "Queue 等待中位数", "完成卡从 ledger created_at 到首次 >=60s claim 开始的中位分钟数。", "minutes", "有 >=1 条 >=60s claim 且 created_at 可用的完成卡。", "无分母（中位数）", "invalid_timing", "null unavailable", "false", "定位派发前排队是否是吞吐瓶颈"),
    ("exec_p50", "执行中位数", "完成卡从首次 claim 开始到末次 claim 关闭的中位分钟数（仅 >=60s claim）。", "minutes", "有 >=1 条 >=60s claim 的完成卡。", "无分母（中位数）", "invalid_timing", "null unavailable", "false", "判断单卡执行耗时是否恶化"),
    ("gate_wait_p50", "Gate 等待中位数", "完成卡从末次 claim 关闭到该任务首次 gate_settled 的中位分钟数。", "minutes", "有 >=60s claim 且窗口内有 gate 的完成卡。", "无分母（中位数）", "missing_gate", "null unavailable", "false", "识别 CI/门禁等待是否拉长周期"),
    ("cycle_p50", "Cycle 中位数", "完成卡从 ledger created_at 到 done 事件的中位分钟数（仅 >=60s claim 的卡）。", "minutes", "有 >=60s claim 且 created_at <= done 的完成卡。", "无分母（中位数）", "invalid_cycle", "null unavailable", "false", "观察端到端交付周期"),
    ("cycle_cards", "Cycle 可评卡数", "window.cycle 样本的完成卡数。", "cards", "有 >=60s claim 且 created_at <= done 的完成卡。", "无分母（计数型指标）", "noop_only", "write zero", "false", "判断周期中位数样本是否足够"),
    ("gate_infra_red", "基础设施红 Gate 数", "verdict 非 pass 且 ci check 为 unknown/fail 的 gate 事件数。", "gates", "window 内 gate_settled 事件。", "无分母（计数型指标）", "infra_red_share", "write zero", "false", "区分代码失败与基础设施失败"),
    ("gate_code_fail", "代码失败 Gate 数", "verdict 非 pass 且 ci check 非 unknown/fail 的 gate 事件数。", "gates", "window 内 gate_settled 事件。", "无分母（计数型指标）", "infra_red_share", "write zero", "false", "指导真实代码修复"),
    ("gate_pass_raw", "Gate 原始通过率", "gate_pass / gate_total * 100，保留 1 位小数。", "percent", "window 内 gate_settled 事件。", "gate_total 计数", "infra_red_share", "null no_denominator", "false", "与 gate_pass_code 对照评估基础设施干扰"),
    ("gate_infra_red_share", "基础设施红 Gate 占比", "gate_infra_red / gate_total * 100，保留 1 位小数。", "percent", "window 内 gate_settled 事件。", "gate_total 计数", "infra_red_share", "null no_denominator", "false", "量化 CI 基础设施问题占比"),
    ("session_p50_min", "会话时长中位数", "窗口内 opened 的合法会话（closed_at 为空按 now）时长中位数（分钟）。", "minutes", "window 内 opened 且 closed>=opened 的 session_budget。", "无分母（中位数）", "invalid_session_bounds", "null unavailable", "false", "观察会话时长是否异常拉长"),
    ("stale_reap_pct", "Stale Reap 会话占比", "stale_reap / sessions * 100，保留 1 位小数。", "percent", "window 内合法 session_budget。", "sessions 计数", "other_close_reason", "null no_denominator", "false", "判断会话回收异常比例"),
    ("stale_reap_minutes", "Stale Reap 分钟数", "window 内 stale_reap 会话时长总和（分钟，保留 1 位）。", "minutes", "window 内 opened 且 close_reason=stale_reap 的合法会话。", "无分母（计数型指标）", "other_close_reason", "write zero", "false", "量化被回收会话浪费的时间"),
    ("stale_reap_minutes_pct", "Stale Reap 时长占比", "stale_reap_minutes / harness_minutes * 100，保留 1 位小数。", "percent", "window 内合法 session_budget 的时长。", "harness_minutes", "invalid_session_bounds", "null no_denominator", "false", "量化无效会话对槽时的占比"),
    ("harness_minutes", "Harness 会话分钟数", "窗口内合法会话时长总和，四舍五入为整数分钟。", "minutes", "window 内合法 session_budget。", "无分母（计数型指标）", "invalid_session_bounds", "write zero", "false", "作为槽位利用率分子"),
    ("harness_min_per_done", "每完成卡 Harness 分钟", "harness_minutes / done_cards，四舍五入整数。", "minutes/card", "同一自然日的 harness_minutes 与 done_cards。", "harness_minutes", "done_cards=0 或 invalid_session_bounds", "null no_denominator", "false", "判断单卡槽时成本"),
    ("claims", "Claim 数", "按 started_at 落桶的已关闭 claim 数。", "claims", "window 内 started 的 closed claim。", "无分母（计数型指标）", "invalid_claim_bounds", "write zero", "false", "观察认领次数与 noop 占比"),
    ("noop_claims", "No-op Claim 数", "关闭时长 < 60 秒的 claim 数。", "claims", "window 内 started 的合法 claim。", "无分母（计数型指标）", "invalid_claim_bounds", "write zero", "false", "识别无效 claim"),
    ("noop_minutes", "No-op Claim 分钟数", "关闭时长 < 60 秒 claim 的分钟总和（保留 1 位）。", "minutes", "window 内 started 的合法 claim。", "无分母（计数型指标）", "invalid_claim_bounds", "write zero", "false", "量化无效 claim 的耗时"),
    ("invalid_claims", "非法 Claim 数", "closed_at < started_at 的脏 claim 数（仅计数、不入时长）。", "claims", "window 内 started 的 claim。", "无分母（计数型指标）", "clean_claim_bounds", "write zero", "false", "暴露并发写覆盖等数据质量问题"),
    ("noop_pct", "No-op Claim 占比", "noop_claims / claims * 100，保留 1 位小数。", "percent", "window 内合法 claim。", "claims 计数", "invalid_claim_bounds", "null no_denominator", "false", "判断认领有效率"),
    ("refusals", "预算拒绝数", "session_budget_refusals 中 at 落桶的记录数。", "refusals", "window 内 session_budget_refusals。", "无分母（计数型指标）", "out_of_window", "write zero", "false", "判断会话预算是否经常拒绝"),
    ("ci_pending_cards", "CI 冻结卡数", "窗口内 task.skip_ci_pending 事件按 task_id 去重计数。", "cards", "window 内 task.skip_ci_pending 事件。", "无分母（计数型指标）", "duplicate_events", "write zero", "false", "解释完成卡下降的外部阻塞"),
    ("forced_closed_cards", "强制关波卡数", "窗口内 task.wave_forced_closed 事件按 task_id 去重计数。", "cards", "window 内 task.wave_forced_closed 事件。", "无分母（计数型指标）", "duplicate_events", "write zero", "false", "解释外部强制收口对产出的影响"),
    ("attributed_cards", "归因完成卡数", "当天完成且存在合法会话的卡数（按任务全部会话归因）。", "cards", "window 内完成的非 merge 卡。", "无分母（计数型指标）", "no_sessions", "write zero", "false", "判断归因成本样本是否足够"),
    ("attributed_session_minutes", "归因会话分钟数", "当天完成卡对应的全部合法会话分钟（保留 1 位）。", "minutes", "window 内完成且存在合法会话的卡。", "无分母（计数型指标）", "no_sessions", "write zero", "false", "按完成卡归因真实槽时"),
    ("attributed_stale_reap_minutes", "归因 Stale 分钟数", "归因会话中 stale_reap 的分钟数（保留 1 位）。", "minutes", "window 内完成卡归因会话。", "无分母（计数型指标）", "other_close_reason", "write zero", "false", "按完成卡归因无效槽时"),
    ("attributed_stale_reap_pct", "归因 Stale 占比", "attributed_stale_reap_minutes / attributed_session_minutes * 100，保留 1 位小数。", "percent", "window 内完成卡归因会话。", "attributed_session_minutes", "no_sessions", "null no_denominator", "false", "判断归因成本中无效占比"),
    ("slot_util_pct", "槽位利用率", "harness_minutes / (18 * 1440) * 100，保留 1 位小数。", "percent", "完整自然日 18 槽位目标与合法会话。", "18 * 1440 槽位分钟", "invalid_session_bounds", "write zero", "false", "观察 18 槽位泵利用率"),
    ("slot_hours_per_card", "槽位小时/完成卡", "harness_minutes / 60 / done_cards，保留 2 位小数。", "hours/card", "同一自然日的 harness_minutes 与 done_cards。", "done_cards 计数", "zero_done_cards", "null no_denominator", "false", "观察总槽时成本"),
    ("effective_slot_hours_per_card", "有效槽位小时/完成卡", "max(0, harness_minutes - stale_reap_minutes) / 60 / done_cards，保留 2 位小数。", "hours/card", "同一自然日的 harness_minutes、stale_reap_minutes 与 done_cards。", "done_cards 计数", "zero_done_cards", "null no_denominator", "false", "剔除 stale 回收后的有效成本"),
]

BATCH = [
    ("window_days", "批指标窗口天数", "滚动窗口天数（Tide eval v2 batch_metrics.window_days，通常 7）。", "days", "Tide eval v2 滚动批指标窗口。", "无分母（读数型指标）", "rolling_window", "write zero", "false", "确认批指标的滚动窗口口径"),
    ("intra_change_concurrency", "批内并发度", "同一 change 内非 merge 卡 claim 区间的时间加权并发（Σ n·dt / ∪dt）。", "concurrency", "7d 滚动窗口内 change 作用域卡 claim。", "无分母（读数型指标）", "fixture_task", "null unavailable", "false", "观察 change 内并行程度"),
    ("intra_change_parallel_share", "批内并行时间占比", "同一 change 内并发 >=2 的时间占活跃时间比例（%）。", "percent", "7d 滚动窗口内 change 作用域卡 claim。", "无分母（读数型指标）", "fixture_task", "null unavailable", "false", "观察批内并行时间占比"),
    ("intra_change_active_changes", "批内活跃 Change 数", "窗口内有非 merge 卡 claim 的 change 数。", "changes", "7d 滚动窗口内 change 作用域卡 claim。", "无分母（计数型指标）", "fixture_task", "write zero", "false", "判断批内活跃 change 样本量"),
    ("landing_wait_share_p50", "落地等待占比 P50", "merge 卡等待最后一张非 merge 卡 done 的时长 / change cycle 的中位数（%）。", "percent", "7d 滚动窗口内有 merge done 的 change。", "无分母（中位数）", "no_merge_done", "null unavailable", "false", "定位落地等待是否拖慢交付"),
    ("landing_wait_weighted_share", "加权落地等待占比", "Σ落地等待时长 / Σchange cycle（%）。", "percent", "7d 滚动窗口内有 merge done 的 change。", "无分母（读数型指标）", "no_merge_done", "null unavailable", "false", "评估落地等待总体占比"),
    ("landing_wait_p50_min", "落地等待 P50（分钟）", "merge 卡落地等待时长中位数（分钟）。", "minutes", "7d 滚动窗口内有 merge done 的 change。", "无分母（中位数）", "no_merge_done", "null unavailable", "false", "观察落地等待绝对时长"),
    ("landing_wait_p90_min", "落地等待 P90（分钟）", "merge 卡落地等待时长 P90（分钟）。", "minutes", "7d 滚动窗口内有 merge done 的 change。", "无分母（分位数）", "no_merge_done", "null unavailable", "false", "观察长尾落地等待"),
    ("landing_wait_n", "落地等待样本数", "可评估落地等待的 change 数。", "changes", "7d 滚动窗口内有 merge done 的 change。", "无分母（计数型指标）", "no_merge_done", "write zero", "false", "判断落地等待样本是否足够"),
    ("merge_backlog_cards", "积压 Merge 卡数", "窗口内未完成且在等待 merge 的卡数。", "cards", "7d 滚动窗口内未 done 的 merge 卡。", "无分母（计数型指标）", "done_merge_cards", "write zero", "false", "识别 merge 积压"),
    ("merge_backlog_hours", "积压 Merge 小时数", "未完成 merge 卡等待小时数总和。", "hours", "7d 滚动窗口内未 done 的 merge 卡。", "无分母（读数型指标）", "done_merge_cards", "null unavailable", "false", "量化 merge 积压时长"),
    ("ci_collateral_wait_hours", "CI 连带冻结小时数", "CI 冻结卡导致的等待小时数总和。", "hours", "7d 滚动窗口内 CI 冻结卡。", "无分母（读数型指标）", "no_ci_skip", "null unavailable", "false", "量化 CI 冻结影响"),
    ("ci_wait_ongoing_hours", "进行中 CI 等待小时数", "当前仍处于 CI 等待状态的卡等待小时数总和。", "hours", "7d 滚动窗口内 CI 等待卡。", "无分母（读数型指标）", "no_ci_skip", "null unavailable", "false", "观察仍在等待的 CI 阻塞"),
    ("ci_wait_cards", "CI 等待卡数", "窗口内经历 CI 等待的卡数。", "cards", "7d 滚动窗口内 CI 等待卡。", "无分母（计数型指标）", "no_ci_skip", "write zero", "false", "观察 CI 阻塞规模"),
    ("ci_skip_events", "CI 跳过事件数", "窗口内 task.skip_ci_pending 事件数。", "events", "7d 滚动窗口内 task.skip_ci_pending 事件。", "无分母（计数型指标）", "out_of_window", "write zero", "false", "观察 CI 冻结频率"),
    ("ci_skip_cards", "CI 跳过卡数", "窗口内 task.skip_ci_pending 事件按 task_id 去重计数。", "cards", "7d 滚动窗口内 task.skip_ci_pending 事件。", "无分母（计数型指标）", "duplicate_events", "write zero", "false", "观察受影响卡数"),
    ("rework_settled_ratio", "返工结算比例", "窗口内 rework 结算与总结算的比例。", "ratio", "7d 滚动窗口内 task_events 结算事件。", "总结算事件数", "no_settled_events", "null unavailable", "false", "观察返工占比"),
    ("rework_claim_share", "返工 Claim 占比", "claimed.mode=rework 的 claim 占全部 claim 比例。", "percent", "7d 滚动窗口内 task_claims。", "claim 总数", "no_claims", "null unavailable", "false", "观察返工认领占比"),
    ("rework_slot_share", "返工槽位占比", "pull-slots 日志中 rework 模式运行时长占全部运行时长比例。", "percent", "7d 滚动窗口内 pull-slots 运行记录。", "全部运行时长", "no_pull_slots", "null unavailable", "false", "观察返工占用槽位比例"),
    ("forced_closed_events", "强制关波事件数", "窗口内 task.wave_forced_closed 事件数。", "events", "7d 滚动窗口内 task.wave_forced_closed 事件。", "无分母（计数型指标）", "out_of_window", "write zero", "false", "观察强制关波频率"),
    ("forced_closed_cards", "强制关波卡数", "窗口内 task.wave_forced_closed 事件按 task_id 去重计数。", "cards", "7d 滚动窗口内 task.wave_forced_closed 事件。", "无分母（计数型指标）", "duplicate_events", "write zero", "false", "观察强制关波影响卡数"),
    ("stale_reap_slot_hours", "Stale 回收槽位小时", "窗口内 stale_reap 会话占用的槽位小时数。", "hours", "7d 滚动窗口内 stale_reap 会话。", "无分母（读数型指标）", "other_close_reason", "null unavailable", "false", "量化无效槽位浪费"),
    ("stale_reap_slot_share", "Stale 回收槽位占比", "窗口内 stale_reap 槽位小时占全部槽位小时比例。", "percent", "7d 滚动窗口内合法会话。", "全部槽位小时", "invalid_session_bounds", "null unavailable", "false", "观察无效槽位比例"),
]


def _definition(metric_id, title, description, unit, population, numerator, denominator, exclusions_code, null_when, null_result, decision, aliases=None, cadence="1d", dimensions=None):
    return {
        "id": metric_id,
        "version": 1,
        "title": title,
        "description": description,
        "owner": {"domain_id": "tide", "team": "tide"},
        "status": "active",
        "kind": "metric",
        "unit": unit,
        "population": population,
        "numerator": numerator,
        "denominator": {"description": denominator},
        "exclusions": [{"code": exclusions_code, "reason": f"excluded by {exclusions_code} policy in Tide eval v2 / bench_obs evaluator"}],
        "null_policy": {"when": null_when, "result": null_result},
        "dimensions": dimensions or ["window_date", "timezone"],
        "freshness": {"cadence": cadence, "max_lag_minutes": 1440 if cadence == "1d" else 10080},
        "evaluator": "src.bench.obs.evaluators.tide:compute_tide_snapshots",
        "decision_use": {"supports": [decision]},
        "aliases": aliases or [],
    }


def main():
    base = yaml.safe_load(V1.read_text(encoding="utf-8"))
    existing = {d["id"]: d for d in base["definitions"]}
    out = [existing[metric_id] for metric_id in [
        "tide.done_cards", "tide.sessions", "tide.sessions_per_done_card",
        "retro.gate_total", "retro.gate_pass", "retro.gate_pass_code",
        "tide.stale_reap", "tide.eval.slot_hours_per_card_attributed",
        "tide.eval.slot_hours_per_card_attributed_effective",
    ]]
    daily_ids = {
        "done_merges": "tide.done_merges",
        "done_cards_aligned": "tide.done_cards_aligned",
        "queue_wait_p50": "tide.queue_wait_p50",
        "exec_p50": "tide.exec_p50",
        "gate_wait_p50": "tide.gate_wait_p50",
        "cycle_p50": "tide.cycle_p50",
        "cycle_cards": "tide.cycle_cards",
        "gate_infra_red": "tide.gate_infra_red",
        "gate_code_fail": "tide.gate_code_fail",
        "gate_pass_raw": "tide.gate_pass_raw",
        "gate_infra_red_share": "tide.gate_infra_red_share",
        "session_p50_min": "tide.session_p50_min",
        "stale_reap_pct": "tide.stale_reap_pct",
        "stale_reap_minutes": "tide.stale_reap_minutes",
        "stale_reap_minutes_pct": "tide.stale_reap_minutes_pct",
        "harness_minutes": "tide.harness_minutes",
        "harness_min_per_done": "tide.harness_min_per_done",
        "claims": "tide.claims",
        "noop_claims": "tide.noop_claims",
        "noop_minutes": "tide.noop_minutes",
        "invalid_claims": "tide.invalid_claims",
        "noop_pct": "tide.noop_pct",
        "refusals": "tide.refusals",
        "ci_pending_cards": "tide.ci_pending_cards",
        "forced_closed_cards": "tide.forced_closed_cards",
        "attributed_cards": "tide.attributed_cards",
        "attributed_session_minutes": "tide.attributed_session_minutes",
        "attributed_stale_reap_minutes": "tide.attributed_stale_reap_minutes",
        "attributed_stale_reap_pct": "tide.attributed_stale_reap_pct",
        "slot_util_pct": "tide.slot_util_pct",
        "slot_hours_per_card": "tide.slot_hours_per_card",
        "effective_slot_hours_per_card": "tide.effective_slot_hours_per_card",
    }
    assert len(daily_ids) == 32
    median_fields = {"queue_wait_p50", "exec_p50", "gate_wait_p50", "cycle_p50", "session_p50_min"}
    ratio_fields = {
        "sessions_per_done", "gate_pass_raw", "gate_pass_code", "gate_infra_red_share",
        "stale_reap_pct", "stale_reap_minutes_pct", "harness_min_per_done", "noop_pct",
        "attributed_stale_reap_pct", "slot_hours_per_card_attributed",
        "slot_hours_per_card_attributed_effective", "slot_hours_per_card",
        "effective_slot_hours_per_card", "slot_util_pct",
    }
    for row in DAILY:
        field, title, desc, unit, pop, denom, excl, _null_when, _null_result, decision = row
        d = _definition(daily_ids[field], title, desc, unit, pop, f"{field} 的分子口径见描述", denom, excl, "", "", decision, aliases=[field])
        if field in median_fields:
            d["null_policy"] = {"when": "窗口内无有效样本", "result": "value=null，quality.status=unavailable，并记录 gap"}
        elif field in ratio_fields:
            d["null_policy"] = {"when": "分母 <= 0 或不可用", "result": "value=null，quality.status=no_denominator，并记录 gap"}
        else:
            d["null_policy"] = {"when": "窗口内无样本/事件", "result": "写数值 0（计数为零是已知事实）"}
        out.append(d)
    assert len(out) == 41
    for row in BATCH:
        field, title, desc, unit, pop, denom, excl, _null_when, _null_result, decision = row
        metric_id = f"tide.batch.{field}"
        d = _definition(
            metric_id, title, desc, unit, pop, f"{field} 的分子口径见描述", denom, excl, "", "",
            decision, aliases=[field], cadence="1d", dimensions=["window_date", "window_days", "window_start", "window_end", "as_of", "timezone"],
        )
        d["null_policy"] = {"when": "Tide eval v2 源快照为 null 或滚动块不可用", "result": "value=null，quality.status=unavailable，并记录 gap"} if field != "window_days" else {"when": "窗口配置缺失", "result": "value=null，quality.status=unavailable，并记录 gap"}
        d["evaluator"] = "src.bench.obs.evaluators.tide:compute_tide_batch_snapshots"
        d["freshness"]["max_lag_minutes"] = 1440
        out.append(d)

    payload = {
        "schema": "bench-observation-catalog/v1",
        "catalog_id": "tide-observation",
        "catalog_release_id": "tide-observation-v2",
        "version": "2",
        "published_by": "zhiyantai-observation",
        "description": "Tide full observation catalog: 41 natural-day tide-eval/v2 fields from bench_obs facts + 23 rolling-7d batch_metrics fields reused from tide_eval_v2_snapshots.",
        "definitions": out,
    }
    OUT.write_text(yaml.safe_dump(payload, allow_unicode=True, sort_keys=False, width=120), encoding="utf-8")
    print(f"wrote {OUT} with {len(out)} definitions")


if __name__ == "__main__":
    main()