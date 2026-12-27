# Bench Observation P1 Dogfood — Tide First Domain

日期：2026-12-28（Asia/Shanghai）
工作树：`zhiyantai-internal`（本仓）+ `paas-tide`（薄客户端/双跑）

## 1. 落地对象

- 本地 PostgreSQL `127.0.0.1:5432`：新建 role `bench_obs`、database `bench_obs`（同实例逻辑隔离，未新开 PG 实例）。
- 表：`obs_catalog_releases`、`obs_fact_events`、`obs_metric_snapshots`、`obs_metric_snapshots_latest`（view）、`obs_ingest_checkpoints`、`obs_collector_health`。
- Catalog：`tide-observation-v1`，9 个定义（Tide / retro 日指标），digest：
  `ff7829aca362b0d13261606de94597956f1f8ff482f244aef59586a13391f9a0`。
- 采集器：`tide`（task_events / session_budget open / close 三类事实），checkpoint + late arrival 检测 + 源对账 + health。

## 2. 30 天回填结果

命令：

```bash
cd /Users/chengsishi/finddata/zhiyantai-internal-obs-p0-wt
PYTHONPATH=. /Users/chengsishi/finddata/law-bench-internal/.venv/bin/python scripts/bench_obs.py bootstrap-schema
PYTHONPATH=. /Users/chengsishi/finddata/law-bench-internal/.venv/bin/python scripts/bench_obs.py publish-catalog
PYTHONPATH=. /Users/chengsishi/finddata/law-bench-internal/.venv/bin/python scripts/bench_obs.py collect \
  --tide-dsn postgresql://chengsishi@127.0.0.1:5432/tide --days 30 --to 2026-12-27
```

结果：

- 范围：`2026-11-28` .. `2026-12-27`（30 个完整自然日，Asia/Shanghai）
- 源行：task_events 8,889；session_budget opened 23,531；closed 23,534
- 事实：55,954 条
  - `task.done` 1,314；`task.gate_settled` 1,520；`task.skip_ci_pending` 4,650；`task.wave_forced_closed` 1,405
  - `tide.session_opened` 23,531；`tide.session_closed` 23,534
- 快照：270 条（30 天 × 9 定义）全部 revision 1 写入
- health：`status=ok`，`declared_dimensions=[task_events, session_budget]`，`produced_dimensions` 一致，`gaps=[]`

幂等重跑：

- 第二次 `collect --days 30 --to 2026-12-27`：`facts.produced={}`、`source_rows_seen` 全 0、`facts_total_after=55,954`、`snapshots.inserted=0`、`unchanged=270`、耗时约 3.8s。
- health 最新 run 仍 `ok`、`gaps=[]`、`late_arrival_detected=false`。

## 3. 双跑对拍（bench_obs API vs Tide legacy snapshots）

本地启动 kernel API：

```bash
cd /Users/chengsishi/finddata/zhiyantai-internal-obs-p0-wt
AUTH_MODE=facet FACET_GATEWAY_SECRET=local-obs-secret \
BENCH_OBS_DATABASE_URL=postgresql://bench_obs@127.0.0.1:5432/bench_obs PYTHONPATH=. \
/Users/chengsishi/finddata/law-bench-internal/.venv/bin/python -m uvicorn src.web.kernel_app:app --host 127.0.0.1 --port 8110
```

FACET 侧：

```bash
cd /Users/chengsishi/finddata/paas-tide-obs-p0-wt
node scripts/bench-obs-dual-run.mjs --from 2026-12-18 --to 2026-12-27 \
  --api http://127.0.0.1:8110 --gateway-secret local-obs-secret \
  --email owner@example.com --groups admin \
  --tide-dsn postgresql://chengsishi@127.0.0.1:5432/tide \
  --out docs/bench-observation-dual-run-2026-12-18_2026-12-27.json
```

### 3.1 稳定窗口：90/90 完全一致

- 范围：`2026-12-18..2026-12-27`，10 个 bucket × 9 指标 = 90 点
- 结果：`compared_points=90, matched_points=90, mismatched_points=0, passed=true`
- 覆盖字段：`done_cards / sessions / sessions_per_done / gate_total / gate_pass / gate_pass_code / stale_reap / slot_hours_per_card_attributed / slot_hours_per_card_attributed_effective`
- 报告落盘：`paas-tide:docs/bench-observation-dual-run-2026-12-18_2026-12-27.json`

### 3.2 完整重叠：96/108，12 处差异均为 legacy 陈旧快照

- 范围：`2026-12-16..2026-12-27`，12 bucket × 9 = 108 点
- 结果：`matched=96, mismatched=12, missing=0`
- 差异只落在 `2026-12-16`、`2026-12-17` 两天（各 6 点），其余 10 天 90 点全对。
- 原因证据：
  - legacy 快照 `taken_at`：2026-12-16 为 `2026-12-23T15:51:12Z`，2026-12-17 更早；之后源表补齐了 `at` 回填到这两天的 done/gate 事件；
  - legacy 12-16/17 payload 没有 `attributed_*` 字段（legacy 快照生成早于归因字段/公式加入）；
  - 用当前 Tide 源表按同一口径重算：
    - 2026-12-16：done=177、gate_total=238、attributed_cards=127、attributed_minutes=18880.4、stale_minutes=0.0；bench_obs = done 177、gate 238、attributed 127 / 18880.4 / 0.0（slot_hours=2.48、effective=2.48）
    - 2026-12-17：done=53、gate_total=82、attributed_cards=43、attributed_minutes=4117.6、stale_minutes=34.6；bench_obs = done 53、gate 82、attributed 43 / 4117.6 / 34.6（slot_hours=1.6、effective=1.58）
  - 因此 12 处差异是「legacy 历史快照陈旧 / 缺少新字段」，不是 bench_obs 计算偏差。
- 报告落盘：`paas-tide:docs/bench-observation-dual-run-2026-12-16_2026-12-27.json`

## 4. 统一读面与 MCP 实测

- HTTP API（带 gateway headers）：
  - `GET /api/v1/obs/health` → 200，`status=ok`，1 collector（tide），facts_written=55,954
  - `GET /api/v1/obs/definitions?domain=tide` → 200，catalog `tide-observation-v1`，9 定义，digest 同上
  - `GET /api/v1/obs/snapshots?definition=tide.done_cards&from=2026-12-20&to=2026-12-20` → 200，`value=80.0`，含 `definition_version`、`window`、`sample_count`、`quality`、`source`
  - 未带认证 headers 请求 → 401/403（kernel `content:read` scope）
- MCP 实测（`fastmcp.Client`）：
  - `obs_definitions(domain="tide")` → 9 定义、同 digest
  - `obs_snapshot(definition="tide.done_cards", from_date="2026-12-20", to_date="2026-12-20")` → `value=80.0`、`definition_version=1`、`quality.status=ok`，带 `window`/`source`
  - `obs_health(tenant="finddata")` → `status=ok`，1 collector
- 结论：人类 API 与 Agent MCP 同源同值（共用 `src/bench/obs/query.py`）。

## 5. 自动化测试

| 命令 | 结果 |
| --- | --- |
| `pytest tests/test_bench_obs_contracts.py tests/test_bench_obs_runtime.py -q` | 9 passed |
| `pytest fd-coding-law-bench-mcp/tests/test_tools_registration.py fd-coding-law-bench-mcp/tests/test_server.py -q` | 5 passed |
| `scripts/selfcheck_surface.py` | manifest 71 / runtime 71 / annotations 71，✓ |
| `node --test scripts/bench-obs-client.test.mjs` | 5 passed |
| `openspec validate bench-observation-runtime --strict` | 通过（见交付说明） |

## 6. 边界与后续

- 本机已可运行完整 P1 链路（bootstrap → publish → collect → query/API/MCP → FACET client/dual-run）。
- 未部署集群/注册表；`bench_obs` 仅在本地 5432；`tool-surface.json` 的 observation 内部工具尚未在现网注册表重采。
- FACET 读面开关默认 `legacy`（`BENCH_OBS_READ_GROUPS` 未设置）；按 FACET P0 spec，12 处 legacy 陈旧差异已具名落盘并阻断全量切换，未停写 legacy 快照。待团队确认「以当前 Tide 源重算为准 / 重新生成 legacy 快照」的策略后再切默认读面并停写 legacy。
- 未包含：`eval-verdict-ledger` 桥接落库、域工作区 authoring UI 深度绑定、P2 collab 35 指标 / solution-ops 5 域 / 平台运维指标、P3 多租户 RLS / 保留删除 / 旧采集停用。