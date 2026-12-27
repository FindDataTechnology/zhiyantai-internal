---
stories:
  - us-bench-obs-unified-fact-snapshot
  - us-bench-obs-ontology-metric-defs
  - us-bench-obs-health-replay
  - us-bench-obs-facet-consumer
---

# Change: bench-observation-runtime

## Why

P0 已冻结统一观测契约（`docs/bench-observation-contract.md`）。本期把契约落到可运行的 P1：独立 `bench_obs` 库/role、契约校验器、append-only 事实与快照存储、Tide 首域采集器/评估器/健康检查/重建、统一读面 `/api/v1/obs/*` 与同源 MCP 工具；并在 FACET 侧接薄客户端（响应契约校验 + 读面开关，默认关闭）。目标是让「口径定义一次、人类读面与 Agent 同源同值、分母为 0 不写 0」从文档变成可实测的运行时。

## Stories

- `us-bench-obs-unified-fact-snapshot` — 独立 `bench_obs` 库、幂等 DDL、`obs.fact/v1` 校验与 append-only 事实/快照（revision 递增）。
- `us-bench-obs-ontology-metric-defs` — Tide 观测指标目录作为 seed catalog release 发布，README/CLI/MCP 读取同一份定义与 digest。
- `us-bench-obs-health-replay` — Tide 采集器 checkpoint、源对账、late arrival 检测、健康状态、从事实重建快照。
- `us-bench-obs-facet-consumer` — FACET 薄客户端 + 读面开关；P1 完成 30 天回填与对拍报告。

## What Changes

- 新增 `src/bench/obs/`：`contracts.py`（obs.fact/v1、catalog、snapshot 校验与 canonical digest）、`store.py`（`bench_obs` role/database bootstrap、幂等 DDL、append-only facts/snapshots、checkpoints、health）、`catalog.py` + `catalogs/tide-observation-v1.yaml`（9 个 Tide 指标定义）、`evaluators/tide.py`（从 obs facts 复刻 `tide-eval-v2` 公式与 JS rounding）、`collectors/tide.py`（源表→事实→快照、增量 checkpoint、rebuild）、`query.py`（统一读面查询）。
- 新增 `scripts/bench_obs.py` CLI（`bootstrap-schema` / `publish-catalog` / `collect` / `rebuild` / `query` / `definitions` / `health` / `validate-catalog`）。
- 新增 kernel 路由 `src/web/routes/obs_api.py`（`/api/v1/obs/definitions|snapshots|timeline|compare|health|catalog-release`）并挂入 `KERNEL_ROUTERS`；沿用 kernel `content:read` scope 与 gateway 认证。
- 新增 5 个同源只读 MCP 工具：`obs_definitions`、`obs_snapshot`、`obs_health`、`obs_compare`、`obs_catalog`（`fd-coding-law-bench-mcp`），并更新 annotations、`tool-surface.json`（`observation` 内部面，71 工具）与注册测试。
- 新增测试：`tests/test_bench_obs_contracts.py`、`tests/test_bench_obs_runtime.py`（临时 PG 集成 + kernel API）。
- Dogfood：本地 5432 共享 PG 上创建 `bench_obs` role/database，30 天（2026-11-28..2026-12-27）回填 55,954 条事实、270 条最新快照；与 Tide legacy `tide_eval_v2_snapshots` 对拍 `2026-12-18..2026-12-27` 90/90 点完全一致；全重叠 `2026-12-16..2026-12-27` 96/108，差异仅来自 12-16/17 legacy 快照为陈旧历史捕获（当前 Tide 源重算与 bench_obs 一致），详见 `docs/bench-observation-dogfood.md`。
- 不包含：`eval-verdict-ledger` 桥接落库、域工作区 authoring UI 深度绑定（P1 先以 seed YAML 发布 catalog release）、P2 collab/solution-ops 扩展、P3 多租户 RLS/保留删除/旧采集停机。这些保持 P2/P3 计划，不在本 change 声称完成。

## Impact

- 代码：`src/bench/obs/*`、`src/web/routes/obs_api.py`、`src/web/kernel_routes.py`、`scripts/bench_obs.py`、`fd-coding-law-bench-mcp/src/.../tools/obs.py`、annotations/server、`tool-surface.json`、tests。
- 本地数据：`127.0.0.1:5432` 的 `bench_obs` role 与 `bench_obs` database（逻辑隔离；同机仍单 PG 实例）。
- 文档：`docs/bench-observation-dogfood.md`、本 change、P0 tasks 2.1 勾选。
- 线上：未部署集群/注册表；读面开关默认关闭，FACET 旧路径不受影响。