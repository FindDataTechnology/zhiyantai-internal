---
stories:
  - us-bench-obs-unified-fact-snapshot
  - us-bench-obs-ontology-metric-defs
  - us-bench-obs-verdict-ledger-bridge
  - us-bench-obs-health-replay
---

# Change: add-bench-observation

## Why

Tide、FACET、协作（collab）与解决方案域（solution-ops）目前各自维护指标目录、事件口径与快照：四套目录（`facet-metric-ontology/v1` 62 条、`tide-eval/v2` 日/批字段、`collab-metric-catalog/v1` 35 条、`solution-ops/v1` 5 域）并存，存储落点、刷新节奏、空值/样本量语义不一致；同一概念在多个目录重复定义，`tide_eval_v2_snapshots` 还按 bucket 覆盖历史，`collab_metric_snapshots` 无定时采集且混存 catalog v4–v7。结果是指标能展示却不能可靠指导迭代，也无法跨域审计“这个数字按什么口径、从哪张表、哪个版本算出来”。

知验台已经是本体、领域模板、域资产创作/评审/发布、评测结论台账与领域运行台账的基础设施。统一观测内核归知验台，FACET/Tide 作为生产者与消费者接入，避免在 FACET 侧另造第二套内核。

**本 change 只做 P0：蓝图/契约/目录映射与跨仓接线，不改任何业务写路径、不建表、不启动采集、不切读面。** 运行时、首域 dogfood 与扩展分别由后续 change 承载。

## Stories

- `us-bench-obs-unified-fact-snapshot` — 统一结构化观测事实信封与 append-only 指标快照（独立 `bench_obs` 库，口径可解释、可重放）。
- `us-bench-obs-ontology-metric-defs` — 在知验台域资产中定义指标/检查（单位、总体、分子/分母、排除项、空值策略、维度、owner、版本），发布 catalog release 并绑定采集 digest。
- `us-bench-obs-verdict-ledger-bridge` — 观测检查复用 `eval-verdict-ledger` 门/三态/基线口径，不另造 verdict 存储。
- `us-bench-obs-health-replay` — 采集运行时健康（定义-产出、维度覆盖、新鲜度、drift、源对账）、重放/回填与分级 trace 保留。
- `us-bench-obs-facet-consumer` — FACET/Tide 薄消费面与旧源表迁移映射（本仓零公式、双跑对拍、开关切换；见 FACET 仓 `facet-bench-observation-consumer`）。

## What Changes

- 新增 `docs/bench-observation-contract.md`：冻结 P0 契约（归属/不变量、`bench_obs` 表边界、`obs.fact/v1` 信封、`MetricDefinition`/catalog release、`obs.snapshot/v1` append-only、`eval-verdict-ledger` 桥接、采集健康与重放、trace 分级与隐私、新域接入模型、P0–P3 边界）。
- 新增 `docs/bench-observation-catalog-map.yaml`：逐目录映射与清账（`facet-metric-ontology/v1`、`tide-eval/v2`、`tide-retro`、`legacy tide_metric_snapshots`、`collab-metric-catalog/v1`、`solution-ops/v1`）以及现有 PG 源表盘点、空表缺口、P1/P2 目标域优先级。
- 新增本 OpenSpec change 的 `design.md` 与 `specs/bench-observation/spec.md`，锁住统一观测能力的产品契约（P0 只交契约，不把实现写成已完成）。
- 不修改：`src/bench/*`、`src/web/*`、`knowledge_units`、Tide/FACET 任何写路径、现有快照表的写入任务；不运行采集；不创建 `bench_obs` 实例/表；不切任何读面。
- 后续 change（不在本 change 内）：`bench-observation-runtime`（P1）、`bench-observation-expand`（P2）、`bench-observation-enterprise`（P3）。

## Non-goals

- 不把观测事实当成本体 KU 灌入 `knowledge_units`；不占用 `observation` 模板层（那是外部 `fd-open-data-protocol` 词表）。
- 不新建第二套 verdict/门/三态；不扩 `eval-verdict-ledger` 的门闭集。
- 不在 P0 新建看板页面：后续看板归 FACET pack（沿 `facet-domain-dashboard-pack-owned-ops-upstream`），本仓只提供同源读面/API/MCP。
- 不要求高量 Agent 对话/工具 span 默认落库；B 层默认关闭/采样/短 TTL。
- 不在 cheap 集群内保存备份/冷归档。

## Impact

- 文档：`docs/bench-observation-contract.md`、`docs/bench-observation-catalog-map.yaml`、`openspec/changes/add-bench-observation/*`。
- 跨仓：`paas-tide:product-blueprints/bench-observation.yaml` 登记 4 条知验台 story 与 1 条 FACET 消费 story；`paas-tide:openspec/changes/facet-bench-observation-consumer` 为 FACET 侧消费/映射载体。
- 能力规格：新增 `bench-observation` 能力（P0 契约；运行时实现见后续 change）。
- 不改任何现有代码与线上行为；P0 验收以文档/映射/OpenSpec 校验与跨仓关系机检为准。