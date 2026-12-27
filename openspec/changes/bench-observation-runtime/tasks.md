# Tasks

## 1. P1 runtime（本 change）

- [x] 1.1 `bench_obs` role/database + 幂等 DDL（`store.bootstrap_role_and_database`、`store.ensure_schema`）并在本地 5432 实测创建
- [x] 1.2 契约校验器与 canonical digest（`src/bench/obs/contracts.py`；obs.fact/v1、catalog、snapshot、no_denominator 约束）
- [x] 1.3 seed catalog release（`src/bench/obs/catalogs/tide-observation-v1.yaml`，9 个定义，digest `ff7829aca362b0d13261606de94597956f1f8ff482f244aef59586a13391f9a0`）并发布到 `bench_obs`
- [x] 1.4 append-only fact/snapshot store、签名去重、checkpoint、health（`src/bench/obs/store.py`、`collectors/tide.py`）
- [x] 1.5 Tide evaluator 复刻 `tide-eval-v2` 公式 + JS rounding（`src/bench/obs/evaluators/tide.py`）
- [x] 1.6 CLI `scripts/bench_obs.py`：bootstrap-schema / publish-catalog / collect / rebuild / query / definitions / health / validate-catalog
- [x] 1.7 kernel 读面 `/api/v1/obs/*` 挂 `KERNEL_ROUTERS`（`src/web/routes/obs_api.py`），响应带 definition_version/window/sample_count/quality/source
- [x] 1.8 MCP 5 个同源只读工具（`obs_definitions`/`obs_snapshot`/`obs_health`/`obs_compare`/`obs_catalog`）+ annotations + `tool-surface.json`（71 工具，observation internal）
- [x] 1.9 测试：`tests/test_bench_obs_contracts.py` + `tests/test_bench_obs_runtime.py`（9 passed）；MCP 注册/服务测试（5 passed）；`selfcheck_surface.py` 通过
- [x] 1.10 本地 dogfood：30 天回填 55,954 事实 / 270 快照；增量重跑 0 新事实 / 270 unchanged；健康 ok
- [x] 1.11 双跑对拍：`2026-12-18..2026-12-27` 90/90 通过；完整重叠 `2026-12-16..2026-12-27` 96/108，12 处为 legacy 陈旧快照（12-16/17），当前 Tide 源重算与 bench_obs 一致；报告落盘 `docs/bench-observation-dogfood.md` + `paas-tide:docs/bench-observation-dual-run-*.json`
- [x] 1.12 运行 `openspec validate bench-observation-runtime --strict` 并记录结果

## 2. P1 FACET 侧（同轮，见 `paas-tide:openspec/changes/facet-bench-observation-client`）

- [x] 2.1 薄客户端 `lib/bench-obs-client.js`（响应契约校验 + fail-closed safe wrappers）
- [x] 2.2 读面开关 `lib/bench-obs-read-switch.js`（默认 legacy，`BENCH_OBS_READ_GROUPS=tide_eval_v2` 启用；失败不静默回退）
- [x] 2.3 双跑脚本 `scripts/bench-obs-dual-run.mjs` + 测试 `scripts/bench-obs-client.test.mjs`（5 passed）
- [ ] 2.4 读面默认切换/停写 legacy：待团队确认全量对拍策略（当前开关默认关闭，legacy 写入未停）

## 3. 后续（不在本 change）

- [ ] 3.1 `eval-verdict-ledger` 桥接与域工作区 authoring 绑定（P1 之后）
- [ ] 3.2 P2 `bench-observation-expand`：collab 35 指标、solution-ops 5 域、平台 host/facet、成本/token、空表补齐
- [ ] 3.3 P3 `bench-observation-enterprise`：多租户 RLS/保留删除、旧采集停用归档、集群部署

## Validation

- `pytest tests/test_bench_obs_contracts.py tests/test_bench_obs_runtime.py -q` → 9 passed
- `pytest fd-coding-law-bench-mcp/tests/test_tools_registration.py fd-coding-law-bench-mcp/tests/test_server.py -q` → 5 passed
- `scripts/selfcheck_surface.py` → manifest 71 / runtime 71 / annotations 71 ✓
- `node --test scripts/bench-obs-client.test.mjs` → 5 passed
- 本地 kernel API 8110 实测 `/api/v1/obs/health`、`/definitions`、`/snapshots` 200；MCP Client 实测同值
- `openspec validate bench-observation-runtime --strict` → 见交付说明