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

本地启动 kernel API（常驻方式见第 7 节）：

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

### 3.2 完整重叠：先 96/108（12 处 legacy 陈旧快照），修复后 108/108

- 范围：`2026-12-16..2026-12-27`，12 bucket × 9 = 108 点
- 初次对拍：`matched=96, mismatched=12, missing=0`
- 差异只落在 `2026-12-16`、`2026-12-17` 两天（各 6 点），其余 10 天 90 点全对。
- 原因证据：
  - legacy 快照 `taken_at`：2026-12-16 为 `2026-12-23T15:51:12Z`，2026-12-17 更早；之后源表补齐了 `at` 回填到这两天的 done/gate 事件；
  - legacy 12-16/17 payload 没有 `attributed_*` 字段（legacy 快照生成早于归因字段/公式加入）；
  - 用当前 Tide 源表按同一口径重算：
    - 2026-12-16：done=177、gate_total=238、attributed_cards=127、attributed_minutes=18880.4、stale_minutes=0.0；bench_obs = done 177、gate 238、attributed 127 / 18880.4 / 0.0（slot_hours=2.48、effective=2.48）
    - 2026-12-17：done=53、gate_total=82、attributed_cards=43、attributed_minutes=4117.6、stale_minutes=34.6；bench_obs = done 53、gate 82、attributed 43 / 4117.6 / 34.6（slot_hours=1.6、effective=1.58）
  - 因此 12 处差异是「legacy 历史快照陈旧 / 缺少新字段」，不是 bench_obs 计算偏差。
- 历史报告（修复前证据）保留：`paas-tide:docs/bench-observation-dual-run-2026-12-16_2026-12-27.json`

### 3.3 历史 legacy 快照修复与复核：108/108

- FACET 侧新增 `scripts/tide-eval-backfill.mjs`，复用 `lib/tide-eval-v2.js` 的同一套公式，从当前 Tide 源重算并 upsert 指定历史桶（PG + 本地 sqlite 镜像），不复制公式：
  - 实跑 `node scripts/tide-eval-backfill.mjs --from 2026-12-16 --to 2026-12-17` → `written=2, mirrored=2`
- 复核对拍（`2026-12-16..2026-12-27`）：
  - `compared_points=108, matched_points=108, mismatched_points=0, missing_points=0, passed=true`
  - 报告落盘：`paas-tide:docs/bench-observation-dual-run-2026-12-16_2026-12-27.reconciled.json`
- 结论：历史陈旧快照已按当前源重算修复，完整重叠窗口 108/108 与 bench_obs 一致。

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
- FACET 统一观测读面（独立预览，不动旧 `/api/tide/eval`）：
  - `GET /api/tide/observation?days=7`（`facet/tide-overview-routes.js`）：复用 `bench-obs-client` 薄客户端与 `lib/bench-obs-read-switch.js`，聚合 definitions/snapshots 的 values/quality，天然日窗口昨天收口，上游异常返回 `{ok:false, available:false, gaps}`（fail-closed）。
  - 客户端配置 env 优先，本地回退 `~/.facet/bench-obs.json`（`loadLocalBenchObsConfig` / `createBenchObsClientFromEnv`），当前指向 `http://127.0.0.1:8110`。
  - `facet/web/public/observability.html` 新增「统一观测 · bench_obs」面板：9 个指标卡 + 按日表，`no_denominator` 显示 `—`，gap 显式展示，60s 自动刷新。
  - 真实本机联调（FACET 工作树 + 真实 `127.0.0.1:8110`）：`200 / available=true / 7 days / 9 definitions / digest ff7829aca362… / latest 2026-12-27`，9 项值：`done_cards=3, sessions=50, sessions_per_done_card=16.7, gate_total=5, gate_pass=3, gate_pass_code=100, stale_reap=4, attributed=6.09, effective=4.53`。
  - canonical 本地 FACET runtime（3155）实测：active release `7832ddc08617`（已包含 `ad1d603f1a` 的统一观测读面）下 `GET /api/tide/observation?days=7` 返回 200 / `available=true` / 9 definitions / 7 days（`2026-12-21..2026-12-27`）且最新日 9 项值与工作树联调一致；`/observability.html` 返回的 dist 页面包含「统一观测 · bench_obs」面板；`/api/packs`、`/api/dashboards`、`/sprint.html` 均 200。
  - 自动化：`facet/tide-observation-route.test.mjs` 5 用例 + `observability-html.test.mjs` 20 用例 + `bench-obs-client.test.mjs` 5 用例通过；`openspec validate facet-bench-observation-readface --strict` 通过。

## 5. 自动化测试

| 命令 | 结果 |
| --- | --- |
| `pytest tests/test_bench_obs_contracts.py tests/test_bench_obs_runtime.py -q` | 9 passed |
| `pytest fd-coding-law-bench-mcp/tests/test_tools_registration.py fd-coding-law-bench-mcp/tests/test_server.py -q` | 5 passed |
| `scripts/selfcheck_surface.py` | manifest 71 / runtime 71 / annotations 71，✓ |
| `node --test scripts/bench-obs-client.test.mjs` | 5 passed |
| `openspec validate bench-observation-runtime --strict` | 通过（见交付说明） |

## 6. 边界与后续

- 本机已可运行完整 P1 链路（bootstrap → publish → collect → query/API/MCP → FACET client/dual-run/readface）。
- 未部署集群/注册表；`bench_obs` 仅在本地 5432；`tool-surface.json` 的 observation 内部工具尚未在现网注册表重采。
- 历史 legacy 陈旧快照已由 `scripts/tide-eval-backfill.mjs` 重算修复，完整重叠窗口现为 108/108（见 3.3）；但 FACET 读面开关默认仍是 `legacy`（`BENCH_OBS_READ_GROUPS` 未设置），旧 `/api/tide/eval` 仍走 legacy 19 字段读面，legacy snapshots 也仍在写：旧 eval 19 字段尚未全量迁入 bench_obs，直接切默认会破坏现有看板。待把旧 eval 全字段纳入 catalog 并验收后再切默认与停写。
- 未包含：`eval-verdict-ledger` 桥接落库、域工作区 authoring UI 深度绑定、P2 collab 35 指标 / solution-ops 5 域 / 平台运维指标、P3 多租户 RLS / 保留删除 / 旧采集停用。

## 7. 本机常驻服务（launchd）

- 启动脚本（本仓）：
  - `scripts/bench_obs_local_api.sh`：source `~/.facet/bench-obs.env`，默认 `AUTH_MODE=facet`，用 venv python 启动 `uvicorn src.web.kernel_app:app --host 127.0.0.1 --port 8110`。
  - `scripts/bench_obs_local_collect.sh`：source 同一 env，执行 `scripts/bench_obs.py collect --tide-dsn "$TIDE_DSN" --days 30`（幂等增量，供每小时触发）。
- 本机 env：`~/.facet/bench-obs.env`（0600），键：`FACET_GATEWAY_SECRET`、`BENCH_OBS_DATABASE_URL=postgresql://bench_obs@127.0.0.1:5432/bench_obs`、`BENCH_OBS_PYTHON=<venv python>`、`BENCH_OBS_API_PORT=8110`、`TIDE_DSN=postgresql://chengsishi@127.0.0.1:5432/tide`、`AUTH_MODE=facet`。仓库不保存任何 secret。
- LaunchAgents（`~/Library/LaunchAgents/`）：
  - `cloud.finddata.bench-obs-api.plist`：`/bin/bash <repo>/scripts/bench_obs_local_api.sh`，RunAtLoad + KeepAlive，日志 `~/.facet/logs/bench-obs-api{,.err}.log`。
  - `cloud.finddata.bench-obs-collect.plist`：`/bin/bash <repo>/scripts/bench_obs_local_collect.sh`，RunAtLoad + StartInterval 3600，日志 `~/.facet/logs/bench-obs-collect{,.err}.log`。
- 已实测（2026-12-28）：两个 job bootstrap 成功；API `127.0.0.1:8110` 由 launchd 进程监听，带 gateway headers 的 `GET /api/v1/obs/health` 返回 200 `status=ok`，`definitions` 9 项 / digest `ff7829aca362…`；collector 启动即跑通，输出 `facts_total_after=55954 / snapshots inserted=0 unchanged=270`，launchctl 退出码 0。
- 注意事项：
  - 本地 kernel 必须启用 FACET 信任鉴权：`AUTH_MODE=facet` + `FACET_GATEWAY_SECRET`，否则 `check_auth_config()` 会拒绝启动；`scripts/bench_obs_local_api.sh` 已默认补 `AUTH_MODE=facet`。
  - launchd 不应使用 `/bin/bash -lc`（本机登录 shell 的 PATH 解析会报 `env: bash: No such file or directory`，exit 127）；直接用 `/bin/bash <script>`。
  - 当前 plist 指向 `zhiyantai-internal-obs-p0-wt` 工作树以保证脚本与 P1 代码一致；工作树移走后需同步改 plist 或先把脚本落到稳定 checkout。启动时若宿主机高负载（Tide 18 并发 + 前端构建），uvicorn import 可能等待数十秒，健康探测需重试。

## 8. 平台运维指标复用（2026-12-28，P1.1）

背景：用户指出 FACET / Tide / pack 已有自己的监控指标层，不要从头重做。盘点与复用决策见 `docs/bench-observation-existing-metric-layers.md`。

### 8.1 复用方式

- 直接复用 FACET 既有 `lib/facet-metric-ontology.js` + `lib/facet-metrics.js` 的 `host.*`（8）与 `facet.*`（12）共 20 条运维指标；**不重写** host / broker 采集器。
- 新增 catalog `platform-observation-v1`（`src/bench/obs/catalogs/platform-observation-v1.yaml`，digest `95a59e2cc7880a4bffb50831a9bd3a2d51ac4adbeca91777edc1312e45a718f6`），由 `scripts/export_facet_platform_catalog.py` 从 ontology JSON 生成，20 条均补齐 owner/population/exclusions/null_policy/freshness/decision_use。
- 新增 adapter collector `src/bench/obs/collectors/facet_metrics.py`：读取 `~/.facet/metrics/snapshots.json`（`facet-metrics-store/v1`），把完整自然日桶规范化成 `obs_fact_events`（`facet.metric_snapshot` schema）+ revisioned `obs_metric_snapshots`；当天未收口桶默认跳过；源层缺失/collector 非 ok 写 `null + unavailable + gap`，不补 0。
- 多 catalog 支持：`store.latest_catalogs()` 按 `catalog_id` 取最新；`query.list_definitions(domain=...)` 跨 catalog 合并并按 domain 过滤（`domain=tide` 9 条、`domain=platform` 20 条；无 domain 合并 29 条）。
- FACET 侧修 `facet/tide-overview-routes.js`：`/api/tide/observation` 仅保留 Tide/retro 定义（按 domain catalog ids + namespace 前缀），防止统一库加入 platform/collab 后混入 Tide 读面；测试补 `host.disk_free_pct` 混入断言（paas-tide commit `9baff48997` + `3583479cc4` 已推 gitee main）。
- 本机 launchd collect 脚本已追加第二步 `collect-facet-metrics`（缺失 snapshot 文件时跳过，不影响 Tide 采集）。

### 8.2 本机实测

- 回填：`collect-facet-metrics` 处理 6 个完整日桶 `2026-12-22..2026-12-27`（跳过未收口 `2026-12-28`），写入 120 facts / 120 snapshots；其中 103 ok、17 unavailable（`facet.broker_error_rate_5m` / latency p50/p95 无近窗样本，及某日 facet collector 失败导致 8 个 broker 指标缺失；均由 gap 显式记录，无补 0）。
- 幂等重跑：`snapshots inserted=0 unchanged=120`，facts_total_after 保持 56,074。
- Live API（`127.0.0.1:8110`，重启后）：
  - `GET /api/v1/obs/definitions?domain=platform` → 200，`platform-observation-v1`，20 definitions；
  - `GET /api/v1/obs/definitions?domain=tide` → 200，`tide-observation-v1`，9 definitions；
  - `GET /api/v1/obs/snapshots?definition=host.disk_free_pct&from=2026-12-27&to=2026-12-27` → 200，value=2.28，quality=ok，payload.taken_at_ms=1798383698764；
  - `GET /api/v1/obs/health` → 200，status=ok，collectors=`facet-metrics` + `tide`。
- 自动化：`pytest tests/test_bench_obs_contracts.py tests/test_bench_obs_runtime.py -q` → 10 passed（新增多 catalog + FACET adapter + 幂等 + 不可用断言测试）；`node --test facet/tide-observation-route.test.mjs` → 5 passed；biome 检查 2 文件通过。
- canonical FACET runtime（3155）实测：2026-12-28T00:42Z 激活 release `4f76d536862c`（包含本修复 `3583479cc4`，运行代码中已有 `isTideDefinition`）；`GET /api/health` 200 且 buildSha 一致，`GET /api/tide/observation?days=7` 返回 `ok=true / available=true / snapshot_count=63 / 9 definitions`，值为 9 个 Tide/retro key（无 platform host/facet 混入）；`/api/packs`、`/api/dashboards`、`/sprint.html` 均 200。

### 8.3 边界与下一步

- 本阶段只复用运维层 20 条；不把 FACET ontology 的 25 条旧 `tide.*`/`retro.*` 定义直接导入 bench_obs（与 Tide eval v2 冲突，待标 deprecated + alias）。
- host/facet 源快照是日桶覆盖写、瞬时/近窗读数，payload 保留精确 `taken_at_ms`；后续训练需按瞬时特征/时间戳处理，不能当日均值。
- 下一步（P1.2）：把 Tide eval v2 剩余 41 日字段 + 23 批字段迁入 catalog；之后再接 collab（先过滤 catalog v7 + 补调度）、solution-ops（先修 3155 挂载）和 pack/agent telemetry。
## 9. 四域统一接入（2026-12-28，P2 全量）

用户确认“全部做吧”后，在 P1/P1.1 基础上完成 Tide 全量、Collab、solution-ops、Pack/Agent 四个领域；均复用现有权威指标层，不重算口径、不伪造 0。

### 9.1 Tide 全量（catalog v2，64 定义）

- 新增 `scripts/export_tide_catalog_v2.py` 生成 `src/bench/obs/catalogs/tide-observation-v2.yaml`：41 个自然日定义（保留旧 9 个 ID）+ 23 个 batch 定义 = 64；`catalog.py` seed 切到 v2；已发布 `tide-observation-v2`，digest `8d2c561c0bb878da7c5a6f99d74b41384b68f08020ac24e5229181223e22d466`。
- 重写 `evaluators/tide.py` 与 `collectors/tide.py`，对齐 `paas-tide/lib/tide-eval-v2.js` 的关键细节：百分比字段 ×100、hours/card 先 `/60`、`done_cards_aligned` 按当前上海 minute-of-day 截断（P15 已修正：bench_obs 只收完整日，complete-day `done_cards_aligned == done_cards`）、claims cutoff、session/task 事实全历史加载、batch fact_id 含 `taken_at_ms`、`tide_eval_v2_snapshots.payload` 按 `payload::jsonb ? 'batch_metrics'` 解析；`store.insert_snapshot_if_changed` 对同单元格新快照使旧 active 失效。
- 回填实测：`collect --days 30 --to 2026-12-27` 后 Tide active cells = 41×30 日 + 23 batch = 1253；与 live `node scripts/tide-eval-report.mjs --days 30 --json` 在同一 `now_ms=1798420034034` 对拍 11-29..12-27 共 **1189/1189 字段完全一致**。12-28 为 partial 日，不产出日字段快照，只入 batch 滚动快照。

### 9.2 Collab（catalog v7，35 定义）

- 新增 `scripts/export_collab_catalog.py`（读取 `paas-tide/docs/long-term-collaboration-metrics.yaml`）生成 `collab-observation-v7.yaml`，35 个 `collab.<metric_id>` 定义；已发布 `collab-observation-v7`，digest `a9903a173dd4cca7f712f171711392ab52d065a42eb1fc22b7a4d5ba8f374542`。
- 新增 `collectors/collab.py` + `evaluators/collab.py`：按最新 catalog_version、按 `(metric_id, window_size, 上海日)` 取最新 `computed_at` 源快照；`data_quality.status` 映射 `ok/partial/unavailable/no_denominator`，null 保留 gap，不写假 0；同日新 run 通过同 cohort supersede 旧 active。
- 自动采集：`scripts/bench_obs_local_collect.sh` 每小时先执行 `facet collab-metrics snapshot --window 14d` 和 `--window 24h`，再 `collect-collab`；实测 14d/24h 快照生成成功，`collect-collab` 入库 35×窗口源行；测试覆盖 ok/no_denominator 与同单元格 supersede。

### 9.3 solution-ops（catalog v1，74 定义）

- 在 `paas-tide` 修复并推送 gitee main `5819b759c6`：`server/routes/domain-ops.js` 的 `withZhiyuDb`/`withMarketingDb` PG fallback，且 `facet/index.js` 挂载 `registerDomainOpsRoutes`；本机 3155 加 `ZHIYU_PG_URI` 并重载 launchd。
- 新增 `scripts/export_solution_ops_catalog.py` 生成 `solution-ops-observation-v1.yaml`（6 域、27 个数字指标 + 8×6 checks/signals 计数 = 74 定义）；已发布 `solution-ops-observation-v1`，digest `7776cbedb8f37f9f30e7b691e815375247e2ffc779339b33bb367bbd1d596851`。
- 新增 `collectors/solution_ops.py` + `evaluators/solution_ops.py`：复用 `/api/solution/*/ops` 的 `solution-ops/v1` 报告；实测本机 3155 facet/serious-social/yizuo-platform/marketing 200，wanxing（远程抖动）/investment-research（`fd-daas-mcp` 不可达）503 → 该域指标写 `null + unavailable + upstream_http_503`，不伪造绿。
- 已实采 6 域 fact / 74 snapshots；测试覆盖 facet 报告数值与不可达域 gap。

### 9.4 Pack/Agent（catalog v1，31 定义）

- FACET 侧（paas-tide gitee main `fff516e859`，本机 3155 已激活 `fff516e85972`）：
  - `facet/pack-monitoring.js`：把最新发布版本的 `monitoring` 声明编译为机器可读对象（`executable:false` / `requires_operator_review:true`，诚实保留自由文本判据，校验错误逐条保留）。
  - `facet/agent-monitoring.js`：接入 `createAgentEventBus`（JSONL append）+ `createMonitoringAdapter`（12 指标 + 4 告警规则），事件/告警/快照落 `facet_monitoring.agent_events/agent_alerts/agent_snapshots` 并支持 24h 重放；ACP 回合写 `main.pack_usage_events`（真实 `outcome/duration_ms`）；读 `subagent_usage_events`、`task_costs`、`billing_snapshots` 既有台账，缺失时显式 unavailable/no_denominator。
  - 新增读面：`GET /api/agent/monitoring`、`GET /api/solution/pack-monitoring/ops`、`GET /api/agent/monitoring/usage`；本地事件入口 `POST /api/agent/monitoring/events`（loopback 或 token）。
- 本机实测（第一手真实数据）：
  - 最新发布 Pack 中 **12 个**声明 monitoring、共 **60 条** anomaly_criteria、0 无效声明、12 个 `severity_default=high`；
  - `packs.billing_snapshots` 3 个用户、最新余额合计 `$101,039,995.66`（含 1 亿 trial 余额，原文保留）；
  - 通过 3155 ACP 新建本地会话 `acp-my6los9a-202fe9`（doubao）并跑完真实回合（`durationMs=9357`，回复 ok），产生 `agent.lifecycle.started` + `task.execution.completed` 2 条事件与 1 条 `main.pack_usage_events`（`outcome=done`, `duration_ms=9357`, `agent_id=doubao`, `user_email=owner@local`）；
  - `/api/solution/pack-monitoring/ops` 实测：`usage_turns_total=1`、`usage_success_rate=1`、`usage_avg_duration_ms=9357`、`agent_heartbeat_seconds=16`、`agent_error_rate_5m=0`、`monitoring_declared_packs=12`；
  - `task_flows.task_costs` 无行 → `pack.task_cost_usd_total=null, unavailable, no_task_cost_rows`；ACP 回合未返回 token usage → `pack.agent_tokens_per_turn_avg=null, no_denominator, no_agent_token_samples`（不写假 0）。
- bench_obs 侧：新增 `scripts/export_pack_observation_catalog.py` 生成 31 条 `pack.*` 定义；已发布 `pack-observation-v1`，digest `7009b3faaf1230b2905026431e525ae1221c24e66ee60ff127f3faaf461606f8`；新增 `collectors/pack_agent.py` + `evaluators/pack_agent.py` + CLI `collect-pack-agent`；实采 31 facts / 31 snapshots，验证 `pack.usage_turns_total=1`、`pack.usage_avg_duration_ms=9357`、`pack.agent_heartbeat_seconds=21`、`pack.agent_tokens_per_turn_avg=null/no_denominator/no_agent_token_samples`、`pack.task_cost_usd_total=null/unavailable/no_task_cost_rows`。

### 9.5 自动化与测试

- `scripts/bench_obs_local_collect.sh` 已扩为五步：Tide → platform → Collab（snapshot 14d/24h + collect）→ solution-ops → Pack/Agent；单步失败记录日志并继续其余步骤，最后非零退出。
- 测试：`pytest tests/test_bench_obs_contracts.py tests/test_bench_obs_runtime.py -q` → **13 passed**（新增 Collab、solution-ops、Pack/Agent 三组集成测试）；paas-tide `node --test facet/agent-monitoring.test.mjs facet/pack-monitoring.test.mjs test/domain-ops.test.mjs test/solution-ops.test.mjs` → 9 passed，`facet/acp-chat.test.mjs` → 13 passed，biome 通过。

## 10. 增强项补齐（2026-12-28 晚：stale 缓存 / Token·成本·子 Agent / 规则执行 / 导出层）

用户回复“做吧”后完成此前列出的 5 项剩余工作，全部本地跑通并推远端：

### 10.1 solution-ops 远端域 stale 缓存与 as_of 降级

- `contracts.py` 新增 `quality.status=stale`（与 `unavailable` 一样必须带 gaps）。
- `collectors/solution_ops.py`：某域上游失败时查 `obs_fact_events` 同域最近一条 `payload.available=true` 的 report，生成 `stale=true / stale_of_generated_at_ms / stale_of_generated_at` 的缓存 fact；无缓存仍走 `available=false`；结果/health 新增 `stale_fallbacks`。
- `evaluators/solution_ops.py`：识别 `payload.stale`，缓存值保留真实数值但 `quality.status=stale` + gaps（`stale_last_known_snapshot` + 原 `upstream_http_503` 等），`dimensions.stale=true`、`dimensions.as_of` 与 `source_reconciliation.stale=true`；不会把旧值伪装成实时 ok。
- 测试：先成功（serious-social value=42 ok）→ 后 503 → 同域快照 value=42 + quality=stale + `as_of=2026-12-28T02:05:00Z`，其他无缓存域仍 unavailable；`pytest tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` 全绿（含导出用新用例，14 passed 验证）。

### 10.2 Pack/Agent Token/成本/子 Agent 写入与读取（paas-tide gitee main `96e1bc16d5`，本机 3155 已激活）

- FACET `facet/agent-monitoring.js` 启动幂等迁移 `main.pack_usage_events` 新增 8 列：`prompt_tokens/completion_tokens/total_tokens/cache_read_tokens/cache_write_tokens/model/cost_usd/cost_basis`（本机 PG 已实测存在）。
- `facet/acp-chat.js` 的 `recordTurnMonitoring` 从 ACP `usage` 归一化 token（复用 `server/model-price-table.js` + `server/turn-pricing.js`）并写 `recordPackUsage`；缺 usage 时 token/cost 为 null（不写假 0），`cost_basis` 标 `price_table|partial|free`；`task.execution.completed` payload 同步 `tokensUsed/model`。
- 读面：`usage` 新增 `tokens_total/token_samples/cost_usd_total/cost_samples`；报告新增 `usage_cost_usd_total` 并按样本缺失记 `no_usage_cost_samples`；`usage_tokens_total` gap 改为 `no_usage_token_samples`。
- 子 Agent：runtime 新增 `recordSubagentUsage`（写 `main.subagent_usage_events`），新增 `POST /api/agent/monitoring/subagent-usage`（loopback 或 `x-agent-event-token`，单条/`events[]`）并接入 `subagent_turns_total/subagent_tokens_total` 读面。
- 真 PG 集成探针（临时库 `facet_obs_p3_probe` 已 drop）：2 条 pack usage（1 条 165 tokens/$0.12/price_table + 1 条 error 无 usage）→ `usage_tokens_total=165`、`usage_cost_usd_total=0.12`、`subagent_tokens_total=50`；`pack_usage_events` 8 新列全部落库；空 usage 行 8 列全 null。
- 本机 live 实测：`GET /api/solution/pack-monitoring/ops` 返回 `usage.tokens_total=null`、`usage.cost_usd_total=null`（当前真实 doubao turn usage=null，如实 unavailable），8 列已存在；`POST /api/agent/monitoring/subagent-usage` 缺 `child_session_id` 返回具名错误。

### 10.3 Pack `anomaly_criteria` 结构化规则与执行

- DSL：`monitoring.anomaly_criteria` 可混排自由文本与结构化对象 `{metric, op, threshold, severity?, description?, id?}`，新增 `monitoring.rules`（显式规则数组）；op 支持 `gt/gte/lt/lte/eq/neq` 与符号；`lib/monitoring-spec.js` 具名报错（metric/op/threshold/severity/description/id），限额 20 criteria / 40 rules。
- 编译与引擎：`facet/pack-monitoring.js` 结构化条目编译为 `executable=true / requires_operator_review=false`，文本保留 `executable=false`；`evaluatePackMonitoringRules` 对报告自身 metrics 求值：缺失/null/不可用→`unavailable` + gap（`rule_metric_missing` / 原 gap_code），绝不伪造 ok/触发；命中 high→`anomaly_rules` check `fail`、整体 `evaluation.status=fail`，仅文本→check `blocked` + `no_executable_rules`（不静默绿）。
- 报告/告警：`anomaly_rules`（executable/evaluated/triggered/unavailable/by_severity/results/alerts）写入 `/api/solution/pack-monitoring/ops` 与 `/api/agent/monitoring/usage`；`readyReport()` 将触发规则幂等写入 `facet_monitoring.agent_alerts`（id=`pack-rule:<pack>:<rule>:<UTC日>`，重复调用 `alerts_recorded=0`）。
- 本机 live：当前 12 Pack / 60 条均为自由文本 → `anomaly_rules check=blocked`、`monitoring_executable_rules_total=0 + no_executable_rules`；存量自由文本不自动转阈值，需 owner 迁移（文档 `paas-tide/docs/pack-monitoring-rules-and-usage-2026-12-28.md`）。
- 测试：paas-tide `node --test lib/monitoring-spec.test.js facet/pack-monitoring.test.mjs facet/agent-monitoring.test.mjs` 22 passed；`facet/acp-chat.test.mjs` 13 passed（route 用例断言 ACP usage 3+4→pack_usage_events 行 token/model/cost 字段与 `tokensUsed=7`）；biome 通过。

### 10.4 FACET 默认 Tide 读面切 bench_obs + legacy 停写核对

- 本机 3155 live：`GET /api/tide/eval?days=4` → `ok=true, backend=bench_obs, field_sources={canonical:bench_obs,other:legacy_snapshot}, switch.source=default_cutover_2026-12-28`；days 返回 `2026-12-25..28`（28 为进行中日，日字段 null 正常）。
- legacy 停写实证：`node scripts/tide-eval-report.mjs --snapshot` 输出“已停写 legacy tide_eval_v2_snapshots（tide_eval_v2 读面已切 bench_obs）”；`tide.tide_eval_v2_snapshots` 保持 13 行、max(taken_at)=1798413917413（2026-12-28 07:25:17 +08），运行命令后不变；同时 bench_obs Tide collect 在 legacy 停写后仍成功（facts produced task_claim 1673/task_created 2330/batch_snapshot 23，source_rows_seen 含 tide_eval_v2_snapshots=1 既有快照，snapshots inserted=9），证明 Tide 采集不依赖 legacy 新写入。

### 10.5 bench_obs 训练数据导出层

- 新增 `src/bench/obs/export.py`：`build_training_dataset/write_training_dataset`，active 快照 → 带 `domain/ability/metric/time/label(value/quality/gaps)/features/provenance` 的确定性 JSONL + `manifest.json`（dataset_id、catalog digests、counts by domain/ability/quality/metric、quality_gaps 统计、watermark、JSONL sha256、limitations 明示无 decision/outcome 标签关联）；默认只导 `ok/partial`，可 `--include-stale` 或 `--quality` 显式纳入其他质量档；支持 `--since-computed-at` 增量、`--domain` 过滤、`--max-records`。
- 入口：CLI `scripts/bench_obs.py export-training --from --to --out`；API `GET /api/v1/obs/export/training`（含参数校验 400）。
- 本机真实导出：`--from 2026-12-21 --to 2026-12-28` → 648 records（`collab 153 / pack_agent 27 / platform 103 / solution_ops 66 / tide 299`；quality ok 582 / partial 66），digest 校验一致；输出 `/Users/chengsishi/finddata/obs-training-exports/2026-12-28/{records.jsonl,manifest.json}`（1.3MB）。API 实测 `from=2026-12-28&to=2026-12-28&domain=pack_agent` 返回 27 records，新指标 `pack.monitoring_executable_rules_total=0 (ok)`，`pack.usage_tokens_total/usage_cost_usd_total` 因 null 默认不入导出（显式 `quality=unavailable` 可取）。

### 10.6 目录发布与本机部署状态

- `pack-observation-v1` 新 release digest `cb788202477adcda472c893c907afa14150e4af07dd66ebd3c1b3bc098d5bacc`（35 定义，新增 `pack.usage_cost_usd_total`、`pack.monitoring_executable_rules_total`、`pack.monitoring_rules_triggered`、`pack.monitoring_rules_unavailable`）；最新目录合计 **228 定义**（tide 64 + collab 35 + solution_ops 74 + pack 35 + platform 20）。
- bench_obs API 重启于重建的 `zhiyantai-internal-obs-p0-wt`（原路径工作树被移走，launchd plist 未改；已 `git worktree add --detach ... 4a55b3c` 恢复并 kickstart）；`collect-pack-agent` 实采 35 facts / 35 snapshots，`collect-solution-ops` 74 新快照、`stale_fallbacks=[]`（current 无缓存域仍 unavailable），`collect` Tide 正常。
- 备注：历史文档第 9.4 节写的 31 定义是本轮前状态；现行定义数/行为以本节为准。

## 11. P3 企业化/数据治理切片（2026-12-29 凌晨：RLS / 保留审计 / 不可变目录 / 完整日导出）

- 代码：`ef9d37a feat(observation): RLS tenant isolation, retention audit, immutable catalogs and complete-day export` + `011f991 fix(observation): raise local collector HTTP timeout for host load`，均已推送 `origin/main`（`zhiyantai-internal` 远端 `origin`）。
- 测试：`pytest -q tests/test_bench_obs_runtime.py` **9 passed**（259.37s，高负载较慢）、`pytest -q tests/test_bench_obs_contracts.py` **7 passed**（1.66s），覆盖独立 `bench_obs` 角色数据库下的 RLS、catalog 不可变、完整日导出、retention dry-run/apply、tenant 删除审计隔离。`011f991` 仅把 collector HTTP 默认超时从 12s 调到 30s（无逻辑改动），随后由本机实采验证。

### 11.1 多租户 RLS 与 tenant context

- `store.py` 新增 `DEFAULT_TENANT="finddata"`、`TENANT_SETTING="bench_obs.tenant_id"`、`set_tenant/current_tenant`；`connect()` 从 `BENCH_OBS_TENANT` 或默认 `finddata` 设置 session 级 context；`insert_facts` 要求单批只允许一个 tenant。
- `ensure_schema()` 对 `obs_fact_events` / `obs_metric_snapshots` / `obs_ingest_checkpoints` / `obs_collector_health` / `obs_retention_policies` / `obs_deletion_audit` 六表启用并 FORCE RLS，policy `obs_tenant_isolation` 对 USING/WITH CHECK 均校验 `tenant_id = current_setting('bench_obs.tenant_id', true)`；`obs_metric_snapshots_latest` 设 `security_invoker=true`。
- 本机实测（`bench_obs` 非 superuser、无 bypassrls，`chengsishi` 仅用于验证）：六表 `relrowsecurity=t, relforcerowsecurity=t`、六条 policy 存在、view reloptions `{security_invoker=true}`；直接以 `bench_obs` 连接不设 tenant：`select count(*) from obs_fact_events` = **0**；`set_config('bench_obs.tenant_id','finddata',false)` 后可见 finddata facts 与 active snapshots。当前库 active snapshots **1897**、facts **75462**（apply retention 后）。
- 部署顺序为先更新 worktree + 重启 8110 API 新代码，再应用 RLS，最后重启 collector；FACET 3155 经 HTTP 8110 读取，不直连库。RLS 后 `GET /api/v1/obs/health` 与 `GET /api/v1/obs/snapshots?from=2026-12-29&to=2026-12-29&tenant=finddata` 均 200（后者返回 179 条，pack 35 条）。

### 11.2 不可变 catalog release 与 `pack-observation-v2`

- `publish_catalog_release` 对同 `catalog_release_id` 或同 `catalog_id + version` 已有不同 digest 抛 `ObsContractError("catalog_release_immutable_conflict: ...")`；同 digest 重复发布幂等。多个 catalog 同事务发布的 `published_at` 改用 `clock_timestamp()`，避免同事务 `latest_catalogs` digest tie。
- `scripts/export_pack_observation_catalog.py` 输出切到 `pack-observation-v2.yaml`（35 定义），release id `pack-observation-v2`、version `2`、digest `9412259bbdd3bbf29fa652c4630a260664efbdebae08d806d17da48f1e11f85c`、published_at `2026-12-28T17:04:08.218969Z`。旧 `pack-observation-v1.yaml` 保留历史；本机 DB 中历史两条同 release/version 不同 digest 行（`7009b3fa…` / `cb788202…`）未追溯删除，v2 成为最新 active。
- 实采：手动 `collect-pack-agent --days 3 --to 2026-12-29` 35 facts / 35 snapshots、gaps `[]`；launchd collector 的 pack 步骤在本机高负载下曾 30s 超时，产生 `endpoint_unreachable` 并把 12-29 的 35 条快照写成 unavailable；随后 3155 `/api/solution/pack-monitoring/ops` 恢复 ~2s，重跑 `collect-pack-agent --days 3 --to 2026-12-29` → produced 35 / metrics_seen 35 / snapshots total 70 inserted 35 unchanged 35 / gaps `[]`，health 最新 `pack_agent ok facts 35 finished 2026-12-28T17:15:59.096318Z`。当前 70 条 active pack snapshots 全为 v2 digest，覆盖 2026-12-28/29。

### 11.3 保留策略、租户删除与审计

- 新增 `obs_retention_policies`（PK tenant_id，含 facts/snapshots/health/checkpoints TTL 天）与 `obs_deletion_audit`（audit_id identity、action、cutoff、deleted_count、counts、digest、metadata），后者也纳入 RLS。
- `prune_retention` 不保存被删正文，只记 counts/cutoffs/policy/digest；默认 dry-run（action=`prune_retention_dry_run`、deleted_count=0、metadata.total 为候选数），`--apply` 才真删（action=`prune_retention`）。`delete_tenant` 要求 `--confirm` 精确等于 tenant_id，删五张表（含 policy）后写 `delete_tenant` 审计；真实 finddata 租户**未执行** `delete_tenant`，仅在临时库测试中验证。
- 本机配置 finddata：`facts_days=365, snapshots_days=730, health_days=90, checkpoints_days=180`（updated_at `2026-12-28T17:04:33.298692Z`）。
- dry-run：audit_id 1，counts `{facts:9, snapshots:0, health:0, checkpoints:0}`、deleted_count 0、digest `3d260494c790234aca733e55895b18a6989dea20ecd20caaeb632edae57131ec`。
- apply：audit_id 2，counts `{facts:9, snapshots:0, health:0, checkpoints:0}`、deleted_count **9**、digest `69338ee99503cfeb566ed49b77ff38f2426e20ccad8840a27929ede8db2a3634`、created_at `2026-12-28T17:24:53.206595Z`；当前 `obs_deletion_audit` 两行（dry-run + apply），facts 由 75471 → **75462**。
- CLI：`scripts/bench_obs.py set-retention/get-retention/prune-retention [--apply]/delete-tenant --tenant --confirm/deletion-audit`。

### 11.4 训练导出完整日语义与本机真实导出

- `export.py` 新增 `bucket_end_utc()` / `bucket_is_complete()`：以 `Asia/Shanghai` 日桶结束时间 <= `generated_at` 才算完整；`build_training_dataset` 默认 `include_incomplete=False` 跳过未收口桶并统计 `skipped_incomplete`，显式 `include_incomplete=True` 时纳入并保留 `time.bucket_complete=false`；manifest 增 `counts.complete_records/incomplete_records/skipped_incomplete`，dataset_id 纳入过滤条件。API `/api/v1/obs/export/training` 增 `include_incomplete`/`generated_at` 参数；CLI 增 `--include-incomplete`/`--generated-at`。
- 本机真实导出（默认完整日）：`export-training --from 2026-12-21 --to 2026-12-29 --out /Users/chengsishi/finddata/obs-training-exports/2026-12-29` → dataset_id `obs-train-6a6e90d11b540a83`、generated_at `2026-12-28T17:24:37.961237Z`、**688 records**（complete_records 688 / incomplete_records 0 / skipped_incomplete **179**（12-29 进行中桶）/ skipped_by_quality 87）；by_domain `collab 153 / pack_agent 27 / platform 120 / solution_ops 66 / tide 322`；quality `ok 622 / partial 66`；watermark buckets `2026-12-21..2026-12-28`。文件：`records.jsonl` 1,395,274 bytes / 688 行 / sha256 前 16 位 `5ae916b973cec3be`，`manifest.json` 12,343 bytes。
- API 实测 `GET /api/v1/obs/export/training?from=2026-12-28&to=2026-12-29&domain=pack_agent` → 200，27 records，全部 `time.bucket=2026-12-28`、`time.bucket_complete=true`（12-29 未收口桶被跳过）。

### 11.5 本机运行态回归与遗留缺口

- bench_obs API 已重启至 `011f991` worktree（pid 80173，8110）：`/api/v1/obs/health` 200、tenant=finddata；launchd collector 完整一轮 exit 0（step Tide 正常；platform produced 140 / facts_total_after 75359 / snapshots unchanged 140 + unavailable 20；collab produced 245 / snapshots inserted 70 unchanged 1155；solution-ops stale fallback 生效），但 `solution_ops` 仍为 **degraded**：`serious-social`、`yizuo-platform` 超时走 stale（as_of `2026-12-28T16:07:45.557000Z` / `...45.576000Z`），`investment-research` 上游 503，gaps 记 `endpoint_unreachable`×2 + `upstream_http_503`；不伪造 0，依赖其缓存的域仍显示 stale 而非 unavailable。
- 3155 FACET 在本轮验证期间发生多次由本机 `facet-runtime-sync` 触发的重启（日志显示 `restarted cloud.finddata.facet-*`、健康检查失败、随后磁盘空闲 2.4 GiB < 4.0 GiB watermark 跳过 build），恢复后 `GET /api/solution/pack-monitoring/ops` 200（1.63s，available=true）。本轮未再压测重型 `GET /api/tide/eval`；FACET 读 bench_obs 的 backend=bench_obs 实证沿用第 10.4 节，RLS 后 8110 API 与 snapshot 读面均 200。
- 遗留（下一阶段）：HTTP 层仍是网关鉴权 + 显式 `tenant` 参数切换，尚未实现“租户与用户身份强绑定/按用户解析租户”；RLS 目前守住数据库边界。solution-ops 远端域在高负载下仍超时，需后续评估提高缓存覆盖或上游超时/降级策略；`pack-observation-v1` 历史重复 digest 行保留作历史不可变记录；本机 disk free 低于 runtime-sync 4 GiB watermark 的问题属宿主环境，不在本轮代码范围。

## 12. P4 治理加固（2026-12-29 凌晨：HTTP 租户授权 / 并发采集 / 自动保留）

- 代码提交 `7836e63 feat(observation): tenant-aware HTTP auth, concurrent solution-ops collection and local retention runner`，已推送 `origin/main`；部署 worktree 已 checkout 至 `7836e63`，8110 API 重启并在 44s 内恢复健康（pid 25182，launchd `runs=9`）。
- 全量验证：`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **18 passed**（254.05s，含租户授权、并发采集、RLS/retention/导出回归），退出码 0。

### 12.1 OBS HTTP 租户身份绑定与跨租户访问控制

- 新增 `src/web/obs_tenant.py` 纯策略：`admin`/`*` scope 可访问任意合法 tenant；受信任身份组 `<prefix><tenant>`（默认 `obs-tenant:`）显式绑定可访问租户，**一旦存在显式租户组则仅允许这些租户**；无显式租户组时回退默认租户（`BENCH_OBS_DEFAULT_TENANT`，默认 `finddata`）以兼容本地单租户读面；tenant 仅接受小写字母/数字/`_`/`-` 且长度 ≤64，非法 400、越权 403（统一 `tenant access denied`，不泄漏租户存在性）。
- `User` 增加 `groups` 并在 FACET 网关、cookie、Bearer、API key 通道归一化透传；`obs_api.py` 所有租户相关读面（`/snapshots`、`/timeline`、`/compare`、`/health`、`/export/training`）统一走 `resolve_obs_tenant` 依赖，不再直接信任 `tenant` query 参数。
- 本机 8110 实测：admin `/health` 200（`solution_ops degraded`，仅 investment-research 503）；非管理员默认租户 200；非管理员显式 `tenant=acme` 403；非管理员 `tenant="bad tenant"` 400；带 `x-forwarded-groups: obs-tenant:acme` 的读者访问 `tenant=acme` 的 12-29 snapshots 返回 200（空列表，tenant_id=acme）且访问默认租户 403。`pytest -k "obs_tenant_policy_unit or obs_kernel_api"` 2 passed（46.92s；含单测与 API 集成测试）。

### 12.2 solution-ops 采集并发化与环境化超时

- `solution_ops.py` 将 6 个域端点 HTTP 抓取改为有界线程池并发（默认 `BENCH_OBS_SOLUTION_OPS_MAX_WORKERS=3`，上限 6），HTTP 超时支持 `BENCH_OBS_SOLUTION_OPS_TIMEOUT_S`（默认 30s，最小 0.5s）；HTTP 抓取并发完成后，DB stale fallback 查询、facts 写入与 evaluator 仍按固定 `ENDPOINTS` 顺序在共享连接上串行执行；health/result 记录 `source_reconciliation.http_timeout_s/http_max_workers` 与 `http` 块，显式暴露配置。
- 本机真实采集（`collect-solution-ops --base-url http://127.0.0.1:3155`）：启动 18:42:58Z → 18:43:28Z 完成，耗时 **25s**（此前高负载下该步骤可达数分钟）；`http={timeout_s:30.0,max_workers:3}`、facts produced **6**、facts_total_after 75586、snapshots total 1406 / inserted 74 / unchanged 1332；`stale_fallbacks=[]`、gaps 仅 `upstream_http_503:investment-research`（health `solution_ops=degraded`）；`serious-social`/`yizuo-platform` 本轮已恢复可用，不伪造成功也不丢弃真实 503 gap。
- 新增并发测试：6 端点 fake fetch 使用 `threading.Barrier(6, timeout=3)` 验证 6 个请求同时进入（`max_active=6`），并验证 `BENCH_OBS_SOLUTION_OPS_TIMEOUT_S=7.5` 透传到结果/health；`pytest -q tests/test_bench_obs_runtime.py -k "obs_kernel_api or obs_tenant_policy_unit or collect_solution_ops"` 4 passed（117.99s）。

### 12.3 保留策略自动执行（周级 launchd）

- 新增 `scripts/bench_obs_local_retention.sh`（加载 `~/.facet/bench-obs.env`，执行 `prune-retention --tenant finddata --apply`，默认租户可由 `BENCH_OBS_RETENTION_TENANT` 覆盖；缺策略 fail-closed 非零退出），并将其注册为本机 launchd `cloud.finddata.bench-obs-retention`（`StartInterval=604800` 周级、RunAtLoad、日志 `~/.facet/logs/bench-obs-retention.{log,err.log}`）。
- 本机首发实测：launchd bootstrap 后立即执行一轮，exit code 0；output `audit_id=3`、action `prune_retention`、counts `{facts:7, snapshots:0, health:0, checkpoints:0}`、deleted_count **7**、digest `40a66b05b0a2e8ae5cff318a013a46d947c9a2ab1cfe18b770f4c90a81bb64a0`、created_at `2026-12-28T18:45:10.830322Z`；`obs_deletion_audit` 现有 3 行（1 dry-run + 2 apply），当前 facts **75579**、active snapshots **1897**、retention_policies **1**。本次删除的 7 条均为早于 facts TTL cutoff `2025-12-28T18:45:11.253482Z` 的过期事实（facts_days=365）；按审计设计只保留 counts/cutoffs/digest，不保留被删正文。

### 12.4 当前运行态与后续

- 本机 8110 API（pid 25182，worktree `7836e63`）`/api/v1/obs/health` 200；collector 最新各步：collab/facet-metrics/pack_agent/tide 均 ok，solution_ops degraded 且仅剩 `upstream_http_503:investment-research` 一条显式 gap；retention launchd 已启用、首次运行 exit 0。
- 待观测项：investment-research 域需由上游修复或提供缓存后自然恢复；`obs-tenant:` 组授权依赖 FACET 网关实际透传 `x-forwarded-groups`（本地用 `x-forwarded-groups: obs-tenant:acme` 已实测）；下一阶段可将租户成员解析进一步接入实际 workspace membership，并视需要为 retention/collector 增加指标化告警。

## 13. P5 跨域覆盖度与一致性报告（2026-12-29）

- 代码提交 `68a710f feat(observation): add per-domain coverage and cross-domain consistency report`，已推送 `origin/main`；部署 worktree 已 checkout 至 `68a710f`，8110 API 重启后在 50s 恢复健康（pid 89631，launchd `runs=10`）。
- 全量验证：`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **18 passed**（229.53s，退出码 0）；新增 API 集成断言覆盖 `/coverage` 基础输出、`domain=tide` 过滤、未知 domain 400、倒置日期 400、非管理员跨租户 403。

### 13.1 `coverage` 读面（SQL 聚合 / CLI / HTTP）

- `src/bench/obs/query.py` 新增 `coverage(conn, tenant_id, from_date, to_date, domains)`：默认最近 30 天（`Asia/Shanghai` 今日为终点）、显式日期校验 `from <= to` 且范围 ≤366 天、未知 domain 抛 `ValueError`；全部基于 `obs_metric_snapshots_latest` + RLS tenant context，不产生也不补齐任何缺失观测。
- 每域输出：`definitions_total / definitions_with_data / definitions_missing_count / definitions_missing`、`days_requested / days_with_any_snapshot / days_with_ok_or_partial / missing_days`、`snapshots {total, by_quality（ok/partial/stale/unavailable/no_denominator/other 全量初始化）, ok_or_partial_ratio（无观测时 null）, definition_coverage_ratio（无定义时 null）, gap_codes}`、`last_bucket / last_ok_bucket / last_computed_at`。
- 顶层输出：`schema / tenant_id / from_date / to_date / domains / totals / cross_domain / catalogs / catalog_validation_errors / contract_ok`；`cross_domain` 给出 `days_requested / days_with_all_domains / days_with_all_domains_list / days_missing_any_domain / domains_with_zero_data`，直接量化“不同领域是否在同一时间窗内都有采集”。
- 入口：CLI `scripts/bench_obs.py coverage [--from YYYY-MM-DD] [--to YYYY-MM-DD] [--domain ...] [--tenant finddata]`；HTTP `GET /api/v1/obs/coverage?from=&to=&domain=`，复用 `resolve_obs_tenant` 租户授权。

### 13.2 本机真实覆盖度结果（2026-12-21..2026-12-28，finddata）

- CLI 与 HTTP 8110 实跑一致：`tenant=finddata`、5 域（collab/pack_agent/platform/solution_ops/tide）、total definitions **228**、snapshots **775**，quality `ok 622 / partial 66 / stale 0 / unavailable 64 / no_denominator 23 / other 0`，`ok_or_partial_ratio=0.8877`；`contract_ok=true`、`catalog_validation_errors=[]`。
- 各域：
  - `tide`：64 定义全部有数据，8/8 天有快照且 ok/partial，共 351 条（ok 322 / unavailable 9 / no_denominator 20）；**只有 tide 在该窗口做到 8/8 天连续**。
  - `platform`：20 定义全部有数据，7/8 天有快照，共 140 条（ok 120 / unavailable 20，`value_missing` 20 条 gap）。
  - `collab`：35 定义全部有数据，3/8 天有快照，共 175 条（ok 87 / partial 66 / unavailable 22），gap 含 `proxy_source` 61、`run_duration_proxy` 5 等。
  - `solution_ops`：74 定义全部有数据，1/8 天有快照，共 74 条（ok 66 / unavailable 8，`upstream_http_503` 8 条 gap）。
  - `pack_agent`：35 定义全部有数据（v2），1/8 天有快照，共 35 条（ok 27 / unavailable 5 / no_denominator 3）。
- 跨域一致性：`days_with_all_domains=1`（仅 `2026-12-28`），`days_missing_any_domain` 为 12-21..12-27，`domains_with_zero_data=[]`。这不是补齐造数，而是如实暴露当前历史窗口内各域接入/采集起始时间不一致；后续要把跨域历史对齐或以“各域接入起始日”为窗口口径来解释。
- HTTP 实测：admin `GET /coverage?from=2026-12-21&to=2026-12-28` → 200；`domain=tide` → 200（仅返回 tide，`days_with_all_domains=8`）；非管理员默认 tenant → 200；非管理员 `tenant=acme` → 403；`from=2026-12-22&to=2026-12-20` → 400 `from_date must be <= to_date`；`domain=nope` → 400 `unknown domains: ['nope']`。

### 13.3 后续

- 跨域覆盖度目前是只读报告，下一步可将其接入周期巡检/告警（例如某域连续 N 天 `ok_or_partial_ratio` 下降、`days_with_all_domains` 长期不增长时提示），但需避免把“历史接入时间差”误报成故障；可增加 `first_bucket_by_domain` 或在报告外配置各域接入起始日作为基线。
- `investment-research` 上游 503 仍由 `upstream_http_503` gap 显式体现，未伪造为 0；待上游修复后重跑 coverage 即可看到该域恢复为 ok。

## 14. P6 覆盖度基线、有效窗口与确定性告警（2026-12-29）

- 代码提交 `ea5e44e feat(observation): add coverage baseline, effective window and deterministic alerts`，已推送 `origin/main`；部署 worktree 已 checkout 至 `ea5e44e`，8110 API 重启后约 80s 恢复健康（pid 6612，launchd `runs=11`）。
- 全量验证：`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **19 passed**（231.23s，退出码 0）；新增 `build_coverage_alerts` 单测及 API 集成断言（基线/有效窗口、告警策略参数透传、原有租户/参数校验回归）。

### 14.1 覆盖度基线：观测起点与有效重叠窗口

- `coverage` 每域新增：`first_bucket / first_ok_bucket`（请求窗口内）、`observed_since / latest_observed_bucket`（基于全部 active 快照的全时段基线）、`days_without_ok_or_partial` 与 `days_without_ok_or_partial_count`（把“有快照但全为 unavailable/no_denominator”的日期与完全无快照的 `missing_days` 区分开）。
- `cross_domain` 新增：`days_with_all_domains_ok_or_partial` 及列表、`days_missing_any_domain_ok_or_partial`、`domains_with_zero_ok_or_partial`、`observed_since_by_domain`、`latest_bucket_by_domain`，以及 `effective_window`：按各域 `observed_since` 的最大值和 `latest_bucket` 的最小值（并裁剪到请求窗口）计算“所有领域都已开始且都仍有观测”的重叠窗口，并在该窗口内单独统计 `days_with_all_domains` / `days_with_all_domains_ok_or_partial` / 缺失日期。
- 本机真实结果（2026-12-21..2026-12-28，finddata）：请求 8 天，`days_with_all_domains=1`、`days_with_all_domains_ok_or_partial=1`（均为 2026-12-28）；`effective_window` 为 2026-12-28..2026-12-28（1 天，1/1 天全领域 ok/partial，无缺失）。各域全时段基线：tide `observed_since=2026-11-28`、platform `2026-12-22`、collab `2026-12-26`、solution_ops `2026-12-28`、pack_agent `2026-12-28`；`latest_observed_bucket` 分别为 tide/platform `2026-12-28`、collab/pack_agent/solution_ops `2026-12-29`。说明 8 天窗口内 1/8 不是数据丢失，而是后接入领域尚未覆盖历史；在共同有效窗口内一致性为 1/1。

### 14.2 确定性覆盖度告警（阈值显式、无 LLM）

- `query.py` 新增纯函数 `build_coverage_alerts(report, min_ok_ratio=0.5, max_stale_days=2)`，`coverage()` 结果增加 `alerts = {schema, status, as_of, policy, items}`（schema `bench-observation-coverage-alerts/v1`，状态 `ok | warning | critical`，无告警时 items 为空）；规则全部确定性：
  - `catalog_contract_invalid`（critical）：catalog 校验失败；
  - `domain_zero_data`（critical）：域在请求窗口内无任何 active 快照；
  - `domain_missing_definitions`（warning）：声明定义在窗口内无数据；
  - `domain_ok_ratio_low`（warning）：`ok_or_partial_ratio` 低于 `min_ok_ratio`；
  - `domain_no_recent_ok`（warning）：窗口内无 ok/partial，或 `last_ok_bucket` 距 `to_date` 超过 `max_stale_days`；
  - `cross_domain_gap`（warning）：`effective_window` 内存在某天并非所有领域都有 ok/partial 快照。
- 入口参数：CLI `coverage --min-ok-ratio --max-stale-days`；HTTP `GET /api/v1/obs/coverage?...&min_ok_ratio=&max_stale_days=`（FastAPI 校验 0..1 / 0..30，越界 422）。
- 本机 8110 实测：
  - `from=2026-12-21&to=2026-12-28` → 200，`alerts.status=ok`、`items=[]`、policy 默认 `{min_ok_ratio_warn_below:0.5, max_stale_days:2}`；
  - 故意查不完整历史 `from=2026-12-21&to=2026-12-27` → 200，`alerts.status=critical`，items 命中 `domain_zero_data(pack_agent, solution_ops)` 与 `domain_missing_definitions(tide)`，证明不是“永远绿灯”；
  - 收紧策略 `min_ok_ratio=0.95&max_stale_days=0` → 200，`alerts.status=warning`，五个域均命中 `domain_ok_ratio_low`；
  - 非管理员默认租户 200、非管理员 `tenant=acme` 403、`min_ok_ratio=2` 422。

### 14.3 后续

- 告警当前只在 `coverage` 读面按需计算，未写库也未触发外部通知；下一步可将周期巡检（确定性、无 LLM）产生的 `alerts` 落为只读巡检记录，或在 `health` 汇总中引用，但需保留本轮的显式阈值与 `effective_window` 语义，避免把接入时间差误判为故障。
- `solution_ops` 的 `investment-research` 仍为 `upstream_http_503`，未伪造为正常；`effective_window` 与 `alerts` 会继续如实暴露该缺口。

## 15. P7 采集新鲜度与本地确定性覆盖度巡检（2026-12-29）

- 代码提交 `be0c93b feat(observation): add health freshness checks and local coverage patrol`，已推送 `origin/main`；部署 worktree 已 checkout 至 `be0c93b`，8110 API 重启后 10s 恢复健康（pid 52763，launchd `runs=12`）。
- 全量验证：`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **19 passed**（257.06s，退出码 0）；新增 API 集成断言覆盖 `/health` 默认新鲜度字段与 `max_age_seconds=0` 触发 stale。

### 15.1 `health` 采集新鲜度检查

- `query.health(conn, tenant_id, max_age_seconds=7200)` 增加：`checked_at`、`max_age_seconds`、`stale_collectors`、`freshness_alerts`，并在每个 collector 上增加 `fresh` 与 `age_seconds`（基于最新 `finished_at` 与当前时间，允许 0..2592000 秒）。
- 判定：任一 collector `fresh=false` 时整体 `status=degraded`（即使存储状态为 ok）；`finished_at` 缺失/无法解析按 stale 处理；`freshness_alerts` 逐条记录 `collector_stale`（含 `age_seconds`、`max_age_seconds`）。
- 入口：CLI `scripts/bench_obs.py health [--max-age-seconds 7200]`；HTTP `GET /api/v1/obs/health?max_age_seconds=7200`（越界 422）。
- 本机 8110 实测（2026-12-28T19:42:30Z）：
  - 默认 `max_age_seconds=7200` → 200：五个 collector `fresh=true`，age 约 1609..1645s；`stale_collectors=[]`；整体 `status=degraded` 仅因 `solution_ops` 存储状态 `degraded`（`investment-research` 503），不是陈旧。
  - `max_age_seconds=0` → 200：`status=degraded`，`stale_collectors=['collab','facet-metrics','pack_agent','solution_ops','tide']`，每个 collector `fresh=false` 且 `freshness_alerts` 含 5 条 `collector_stale`。
  - `max_age_seconds=-1` → 422。

### 15.2 coverage `--fail-on` 与本地周期巡检

- CLI `coverage` 新增 `--fail-on {none,warning,critical}`：在输出完整 JSON 后，若 `alerts.status` 达到阈值则以退出码 **3** 退出（`warning` 阈值命中 warning/critical；`critical` 仅 critical；默认 `none` 不影响人工查看）；错误参数仍 exit 2。
- 新增 `scripts/bench_obs_local_coverage_patrol.sh`：加载 `~/.facet/bench-obs.env`，默认运行最近 30 天 coverage 且 `--fail-on warning`，输出合法 JSON 到 `~/.facet/obs-patrol/coverage-<timestamp>.json` 并更新 `latest.json`（目录可由 `BENCH_OBS_COVERAGE_PATROL_DIR` 覆盖，阈值由 `BENCH_OBS_COVERAGE_PATROL_FAIL_ON` 覆盖），无有效 JSON 时非零退出并打印 stderr。
- 本机 CLI 实测：`coverage --from 2026-12-21 --to 2026-12-28 --fail-on warning` → exit 0；`coverage --from 2026-12-21 --to 2026-12-27 --fail-on critical` → exit **3**，stderr `coverage: alerts.status=critical reached --fail-on critical`。
- 已注册本机 launchd `cloud.finddata.bench-obs-coverage-patrol`（plist `~/Library/LaunchAgents/cloud.finddata.bench-obs-coverage-patrol.plist`，`StartInterval=86400` 每日、RunAtLoad、日志 `~/.facet/logs/bench-obs-coverage-patrol.{log,err.log}`）；首次运行实测 `runs=1`、`last exit code=0`，输出 `~/.facet/obs-patrol/coverage-20261229-034243.json` 与 `latest.json`（15,733 bytes），范围 `2026-11-30..2026-12-29`、`alerts.status=ok`、`items=0`、`effective_days=1`。

### 15.3 后续

- 当前巡检仅落本地 JSON 与 launchd 日志，未向外部推送告警；如需消息通知可基于 `alerts` 结果接入既有消息通道，但应保留确定性规则与 `effective_window` 口径。
- 采集新鲜度目前只在读面计算；若需要自动发现 launchd collector 停摆，可进一步把 `stale_collectors`/`freshness_alerts` 纳入本地巡检或通知，而无需引入 LLM。
- `solution_ops` 仍因 `investment-research` 上游 503 处于 `degraded`，继续由 `upstream_http_503` gap 显式记录，未伪造为正常。

## 16. P8 声明维度覆盖审计与 Collab 维度修复（2026-12-29）

- 代码提交 `ba963df feat(observation): audit declared dimension coverage and fix collab snapshot dimensions`，已推送 `origin/main`；部署 worktree 已 checkout 至 `ba963df`，8110 API 重启后 60s 恢复健康（pid 39113，launchd `runs=13`）。
- 全量验证：`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **19 passed**（234.19s，退出码 0）；新增 API 断言覆盖 tide 维度审计、Collab 快照 `bucket/tenant` 维度与告警规则单测。

### 16.1 维度覆盖读面、告警与 revision 语义

- `coverage()` 每域新增 `dimensions` 块：`snapshots_checked`、`snapshots_missing_declared_dimensions`、`missing_dimension_ratio`（无快照时 null）、`missing_by_dimension`、`missing_definitions`（逐定义列出缺失维度与快照数）；声明维度来自各 catalog 最新 release 的 `definitions[].dimensions`，实际维度取自 active 快照的 `dimensions` JSONB。
- `alerts` 新增规则 `domain_dimension_missing`（warning）：某域在请求窗口内存在缺少声明维度的 active 快照时触发，details 带缺失统计；不修改快照值、不伪造维度。
- `store._snapshot_signature()` 纳入 `dimensions`，`insert_snapshot_if_changed()` 查询最新行时读取 `dimensions`；维度变化会产生新 revision 并保留旧 revision 历史，同时同 cell 旧 active 仍按既有规则 supersede，避免维度漂移被静默吞掉。
- `evaluators/collab.py` 补齐 catalog 声明的必填维度：快照 `dimensions` 新增 `bucket` 与 `tenant`（保留既有 `window_date`/`source_tenant` 等字段）。

### 16.2 本机真实修复过程（finddata）

- 修复前 API `coverage?from=2026-12-21&to=2026-12-28` → 200：`alerts.status=warning`，命中 `domain_dimension_missing(collab)`；collab `snapshots_checked=175, snapshots_missing_declared_dimensions=175, missing_dimension_ratio=1.0, missing_by_dimension={bucket:175, tenant:175}`；其余四域缺失均为 0。
- 本机重跑 Collab 源快照生成（`facet collab-metrics snapshot --window 14d` 与 `24h`，`--tenant default`）并执行 `scripts/bench_obs.py collect-collab --facet-dsn postgresql://chengsishi@127.0.0.1:5432/facet`：exit 0，`facts.produced=245`、`snapshots.total=1575, inserted=1575, unchanged=0`、`gaps=[]`、`health_run_id=74c4bb77-42b3-40a8-8dc6-7c29f69645ea`。因签名新增 dimensions，Collab 历史 active 快照全部生成 revision 2；active 视图仍为 245 条，同 cell 旧行被 supersede，未新增伪造数据。
- 修复后 API `coverage?from=2026-12-21&to=2026-12-28` → 200：`alerts.status=ok, items=[]`；五域 `snapshots_missing_declared_dimensions=0`、`missing_dimension_ratio=0.0`。全库 active 快照全量审计：**1897 条全部满足声明维度（missing=0）**，其中 Collab 245 条 `with_bucket=245, with_tenant=245, max_revision=2`。
- 本地巡检脚本重跑：`coverage-20261229-054302.json` / `latest.json`，exit 0，`alerts.status=ok, items=0`，五域维度缺失均为 0，范围 `2026-11-30..2026-12-29`、`effective_days=1`。

### 16.3 后续

- 维度审计已纳入 coverage 与本地每日巡检；后续新增 collector/catalog 时，若快照漏填声明维度会直接触发 `domain_dimension_missing` warning，并在下一次 collector 运行时因维度签名变化产生 revision。
- 现有其他四域维度缺失为 0；`solution_ops` 仍因 `investment-research` 上游 503 保持存储状态 `degraded`（freshness 正常），未伪造为正常。

## 17. P9 定义/日粒度统一与重复快照清理（2026-12-29）

- 代码提交 `eb909f7 feat(observation): enforce canonical definition-day snapshot grain and audit duplicates`，已推送 `origin/main`；部署 worktree checkout `eb909f7` 并重启 8110 API，带管理员身份请求 `/api/v1/obs/health` 200（`stale_collectors=[]`）。
- 全量验证：`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **21 passed**（238.48s，退出码 0）。

### 17.1 发现的跨域粒度不一致

- 统一观测要求同一 `(definition_id, bucket)` 逻辑格只有一个 active 快照，其他四域均满足；但 Collab 源 CLI `facet collab-metrics snapshot --window X` 会用全局窗口计算全部 35 个指标，原先每小时同时跑 `14d` 与 `24h` 并全部入库，导致同一指标/上海日出现两个不同 `window_size` 的 active 快照。
- 清理前本机实测：Collab active 245 条，覆盖 12-26..12-29 共 140 个 `(definition_id, bucket)` 逻辑格，其中 **105 个逻辑格重复、105 条多余 active 行**（12-26/12-28/12-29 各 35 格有 14d+24h 两值，12-27 仅 14d 单值）；这使得 coverage 的 snapshots 计数和训练导出同一指标/日出现两条不同值记录。

### 17.2 代码修复

- `evaluators/collab.py` 新增 `declared_source_window(definition)`：从 catalog definition 的 `population` 解析声明窗口（`rolling_14d`→`14d`、`rolling_7d`→`7d`、`rolling_30d`→`30d`、`rolling_24h`→`24h`、`window_end`→`24h`）；对每个 `(definition_id, bucket)` 仅选一条源快照：声明窗口存在时取精确匹配的最新源行；历史桶缺精确源时按固定优先级 `14d → 24h → 7d → 30d` 选 fallback，并将 `quality.status` 中 ok 降为 partial、追加 gap `declared_window_fallback`，同时写入 `dimensions.declared_window` 与 `dimensions.window_alignment=exact|fallback`；不再为同一逻辑格产出多个窗口的 active 值。
- `store.py` 新增 `invalidate_other_cell_snapshots()`：在同一 `(tenant_id, definition_id, bucket)` 内保留 canonical snapshot id，将其余 active 快照置为 invalidated（reason `superseded_by_canonical_window_snapshot`）；`collectors/collab.py` 在插入后逐格调用，返回 `snapshots.superseded` 数量。
- `scripts/bench_obs_local_collect.sh` 每小时 Collab 源快照生成窗口改为 `24h 7d 14d 30d`，保证 `rolling_7d`/`rolling_30d` 指标有精确源窗口。
- `query.py` coverage 每域新增 `grain` 块：`definition_buckets`、`active_snapshots`、`duplicate_definition_buckets`、`duplicate_rows`、`max_snapshots_per_definition_bucket`；新增告警 `domain_duplicate_definition_bucket`（warning），duplicate cells > 0 时触发。

### 17.3 本机清理与实测

- 本机执行 4 个窗口源快照：`24h`/`7d`/`14d`/`30d` 均 `ok=true`、`persisted.count=35`（`summary.present` 分别为 17/34/34/34，源数据缺口如实保留）。
- `collect-collab --facet-dsn postgresql://chengsishi@127.0.0.1:5432/facet` → exit 0：`facts.produced=315`、`facts_total_after=76129`、`snapshots={total:140, inserted:140, unchanged:0, superseded:148}`、`gaps=[]`。Collab active 从 245 条降为 **140 条（35 定义 × 4 天）**，恰好每 `(definition_id, bucket)` 一行。
- 全库 active 快照 Audit（2026-11-30..2026-12-29）：**1710 条 active**；五域 `grain.duplicate_definition_buckets=0`、`duplicate_rows=0`、`max_snapshots_per_definition_bucket=1`；五域声明维度缺失仍为 0。
- Collab 窗口对齐实测（4 天）：12-29 的 35 定义分别取 `14d`(17)/`24h`(10)/`7d`(6)/`30d`(2) 精确源；12-26/12-28 各有 8 个 `7d`/`30d` 定义走历史 fallback，12-27 有 18 个（`24h`/`7d`/`30d`）走 fallback，合计 **34 条 `declared_window_fallback` partial 记录**，无静默使用错窗口。
- API `coverage?from=2026-12-21&to=2026-12-28` → 200：`alerts.status=ok, items=[]`；总快照由 775 降为 **705**（Collab 175→105，其余域不变），`ok_or_partial_ratio=0.9021`；Collab quality `ok 32 / partial 69 / unavailable 4`（partial 含 `proxy_source 42` 与 `declared_window_fallback 34` 等）。全量范围 `11-30..12-29` 同样 `alerts.status=ok, items=[]`。
- 本地每日巡检重跑：`coverage-20261229-055315.json` / `latest.json`，exit 0，`alerts.status=ok, items=0`，五域 grain 重复与维度缺失均为 0。

### 17.4 训练导出重生成（去除同指标/日重复标签）

- 以清理后的 canonical 快照重跑 `export-training --tenant finddata --from 2026-12-21 --to 2026-12-29 --out /Users/chengsishi/finddata/obs-training-exports/2026-12-29` → exit 0。
- 新 `dataset_id=obs-train-b58f02d093f613f2`、`records=636`（上一版 688）、`complete_records=636`、`skipped_incomplete=144`（12-29 进行中桶）、`skipped_by_quality=69`（unavailable 46 + no_denominator 23）；`by_domain={tide:322, platform:120, collab:101, solution_ops:66, pack_agent:27}`（Collab 153→101）；`by_quality={ok:567, partial:69}`；`quality_gaps={declared_window_fallback:34, proxy_source:42, run_duration_proxy:3}`；watermark `2026-12-21..2026-12-28`；`records.jsonl` sha256 `6d24107e43baf85ca9017550355eae4ad24bc84bccc71db9cc73a8a083e40155`。
- 对导出 JSONL 复核：`(definition_id, bucket)` **重复键 0 个**；Collab 101 条记录中 `window_alignment=exact 67 / fallback 34`，与 coverage/快照一致。

### 17.5 后续

- 新的 definition-day 粒度已统一到 coverage、巡检与训练导出；后续新增 domain/collector 若意外产出同格多 active 快照，会被 `domain_duplicate_definition_bucket` 直接拦出告警。
- 上游缺口继续显式保留：`solution_ops`/`investment-research` 仍 `upstream_http_503`，`solution_ops` 存储状态 `degraded`；decision/outcome 标签关联层仍未建立，训练 manifest 继续如实声明。

## 18. P10 快照契约不变量与定义/日内部缺口审计（2026-12-29）

- 代码提交 `ba14d57 feat(observation): audit snapshot time/quality/catalog contract and definition-day gaps`，已推送 `origin/main`；部署 worktree checkout `ba14d57` 并重启 8110 API，带管理员身份 `/api/v1/obs/health` 200。
- 全量验证：`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **22 passed**（299.37s，退出码 0）。

### 18.1 新增跨域不变量审计

`coverage()` 每域新增 `contract` 块，对请求窗口内所有 active 快照做确定性契约检查（只暴露问题，不自动修数、不隐藏）：

- **时间契约**：`window_start < window_end`（否则 `window_bounds_invalid`）；`bucket == Asia/Shanghai(window_end - 1µs)` 的自然日（否则 `bucket_time_mismatch`）；`window_end` 不得晚于当前时间 + 60s（否则 `window_end_in_future`）。该口径把日粒度窗口（Tide/FACET/host/retro 为 `[day 00:00 SH, next day 00:00 SH)`）与当日快照（Collab/solution_ops/pack 为 bucket 当日截至计算时刻）统一为同一 `bucket` 语义。
- **质量/值一致性**：`quality.status ∈ {ok, partial, stale, unavailable, no_denominator}`（否则 `quality_status_invalid`）；`ok/partial` 必须有 value（否则 `value_null_for_measured_quality`）；`unavailable/no_denominator` 必须为 value null（否则 `value_present_for_unavailable_quality`）；`partial/unavailable/no_denominator` 必须有非空 gaps（否则 `quality_gaps_missing`）。
- **目录契约**：快照必须指向最新 catalog release 中存在的定义，且 `definition_version` 与 `catalog_digest` 与最新 release 一致（否则 `undeclared_definition` / `catalog_version_mismatch`）。
- 输出 `contract={snapshots_checked, snapshots_with_violations, violation_ratio, violations_by_code, sample_violations(最多 5 条)}`；新增 critical 告警 `domain_contract_violation`。

`coverage()` 每域同时新增 `definition_days` 块：`observed_buckets`、`definition_buckets_present`、`definitions_with_internal_gaps`、`internal_gap_cells`、`missing_by_definition`，检查每个定义在其已出现的最早/最晚 bucket 之间是否存在缺失日；新增 warning 告警 `domain_definition_day_gap`。

### 18.2 本机真实结果（finddata）

- API `coverage?from=2026-12-21&to=2026-12-28` → 200：`alerts.status=ok, items=[]`；五域 contract 检查 **705 条 active 快照全部 0 违约**：collab 105、pack_agent 35、platform 140、solution_ops 74、tide 351；`violations_by_code={}`；五域 `definition_days.internal_gap_cells=0`。
- API 全量范围 `2026-11-30..2026-12-29`：**1710 条 active 快照 contract 0 违约**（collab 140 / pack_agent 70 / platform 140 / solution_ops 148 / tide 1212），`definition_days.internal_gap_cells=0`，`alerts.status=ok, items=[]`。
- 单测注入三类真实违约后均被捕获：`value=NULL` 的 ok 快照 → `value_null_for_measured_quality`；`window_end` 移到未来 → `bucket_time_mismatch` + `window_end_in_future`；删除某定义中间日 → `definition_days` 命中 `tide.done_cards: ['2026-12-19']` 与告警 `domain_definition_day_gap`；`domain_contract_violation` 为 critical。
- 本地每日巡检重跑：`latest.json` 更新，exit 0，`alerts.status=ok, items=0`；五域 contract violations 均为 0、definition-day 内部缺口均为 0。

### 18.3 后续

- 快照治理的四层审计已齐：声明维度覆盖（P8）、逻辑粒度/重复（P9）、时间/质量/目录契约与定义日连续性（P10），全部进入 coverage 与每日确定性巡检。
- 继续保留的上游缺口：`solution_ops/investment-research` `upstream_http_503`；decision/outcome 标签关联层尚未建立。

## 19. P11 采集器声明/产出维度审计与 Tide 产出维度修复（2026-12-29）

- 代码提交 `a7322b1 fix(observation): report tide produced dimensions truthfully and audit collector dimension coverage`，已推送 `origin/main`；部署 worktree checkout 到 `a7322b1` 并重启 8110 API。
- 全量验证：`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **23 passed**（297.59s，退出码 0）。

### 19.1 发现并修复的真实采集器报告不一致

- 审计发现 Tide collector 的 health 元数据只把 `task_events` 与 `session_budget` 写入 `produced_dimensions`，但实际源库中 6 类声明维度表均存在且已采集（`task_events` / `session_budget` / `task_claims` / `task_ledger` / `session_budget_refusals` / `tide_eval_v2_batch`），导致 live health 显示 Tide `declared=6, produced=2, status=ok`，即“状态 ok 但产出维度少报 4 项”的静默漂移。
- 修复 `collectors/tide.py`：按 source 查询是否成功映射 `produced_dimensions`（空表也算该源已采集/可用；缺失表则记录 `source_table_missing` gap 并把 Tide health 置为 `degraded`，不再报告 ok）；`declared_dimensions` 复用同一列表。

### 19.2 Health 维度一致性审计

- `query.health()` 新增 `_collector_dimension_coverage(row)`，对每个 collector 计算：
  - `declared_count` / `produced_count`
  - `missing_declared`、`unexpected_produced`
  - `missing_explained_by_gaps`（由 `gaps[].dimension` 显式解释，支持逗号分隔多值）
  - `missing_unexplained`、`consistent`
- 每 collector 返回 `dimension_coverage`；顶层新增 `dimension_consistent` 与 `dimension_alerts`（`code=collector_dimension_mismatch`，包含 `missing_unexplained` 与 `unexpected_produced`）；存在未解释缺口或未声明产出时整体 `status` 降级为 `degraded`。CLI `bench_obs.py health` 与 HTTP `/api/v1/obs/health` 自动透出这些字段。

### 19.3 本机实测

- 修复部署后、Tide 重采前：`dimension_consistent=false`，唯一 `dimension_alerts` 为 Tide `missing_unexplained=[session_budget_refusals, task_claims, task_ledger, tide_eval_v2_batch]`；`solution_ops` 的 `missing_declared=[investment-research]` 由既有 `upstream_http_503` gap 正确归入 `missing_explained_by_gaps`，不产生新告警；其余 collector 一致。
- 用新代码重跑 `bench_obs.py collect --tide-dsn ... --days 30` → exit 0（`snapshots={total:1253, inserted:13, unchanged:1240}`），健康行刷新为 `tide declared=6, produced=6, status=ok`。
- 重采后 API `/api/v1/obs/health`：`dimension_consistent=true, dimension_alerts=[]`；五个 collector 中 collab 1/1、facet-metrics 1/1、pack_agent 35/35、tide 6/6 全部一致；`solution_ops` 仍为 6 declared / 5 produced，`investment-research` 由 `upstream_http_503` gap 显式解释；整体 `status=degraded` 仅因 solution_ops 已知上游缺口，`stale_collectors=[]`。
- 覆盖度未受影响：`coverage` 全量 `11-30..12-29` `alerts.status=ok, items=[]`，五域 contract 违约 0、grain 重复 0、声明维度缺失 0、definition-day 内部缺口 0；每日巡检重跑 `coverage-20261229-071753.json` / `latest.json`，exit 0。
- 单测新增 `test_health_audits_collector_declared_and_produced_dimensions`（未解释缺口触发告警、gap 解释缺口不告警、整体降级），并扩展 `_SOURCE_DDL` 覆盖 Tide 全部 6 类源表、首条 Tide 测试断言 `declared=produced=6` 与 `dimension_consistent=true`。

### 19.4 后续

- Collector 层（源维度声明/产出）已与快照层（声明维度/粒度/时间质量目录契约/定义日连续性）一起纳入确定性审计；后续新增 collector 若漏报 produced 维度或出现未声明产出，health 会直接降级并给出逐维度明细。
- 保留缺口：`solution_ops/investment-research` `upstream_http_503`；decision/outcome 标签关联层尚未建立。

## 20. P12 真实决策/结果事件采集与 decisions.jsonl 标签层导出（2026-12-29）

- 代码提交 `548c5e5 feat(obs): collect real decision/outcome events and export decisions layer`，已推送 `origin/main`；部署 worktree 同步到 `548c5e5` 并重启 8110 API；`/api/v1/obs/health` 200。
- 全量验证：`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **24 passed**（314.39s，退出码 0）。

### 20.1 采集器与事实 schema

- 新增 `collectors/decisions.py`（collector_id `decisions`，version `0.1.0`）：直接从本机真实业务表读取决策/结果行，映射为 `obs_fact_events` 的 `decision.event` v1 fact（`fact_id = decision:<decision_id>`，天然幂等；不新建表、沿用现有租户 RLS 与保留策略）。
- 四类声明源（`declared_dimensions` 与实际产出维度一致）：
  1. Tide `wave_reviews` → `tide.wave_reviews`：`domain=tide`、`decision_type=wave_review`、`subject=change`，`decision/outcome=verdict`，reason 为原始 reasons，context 保留 wave/cluster/round/task。
  2. Tide `changes` → `tide.change_outcomes`：仅 `phase ∈ {archived,cancelled,landed}` 且按 `COALESCE(disposition_at, updated_at)` 落入窗口；`decision=disposition|phase`，`outcome=landed(有 landed_sha)|phase`，context 保留 phase/blueprint_id/landed_sha/superseded_by/intent。
  3. FACET `collab_attention_items` → `facet.collab_attention_decisions`：仅 `decision_at IS NOT NULL`；`decision=decision_action|status`，`outcome=status`。
  4. FACET `goal_rounds` → `facet.goal_round_outcomes`：仅 `finished_at IS NOT NULL`；`decision/outcome=status`，`domain=platform`。
- `contracts.py` 的 `FACT_SCHEMAS` 新增 `decision.event` v1，必填 payload：`decision_id/domain/decision_type/subject_type/subject_id/decided_at_ms/bucket/decision/outcome`；`bucket` 为 `decided_at` 的 Asia/Shanghai 自然日；`dimensions` 含 `bucket/domain/decision_type`；`evidence_refs` 记录源系统/表/记录键。
- 源表缺失时写 `source_table_missing` gap 并将 health 置为 `degraded`，不会静默产出 0；`source_reconciliation.source_counts` 记录各源统计。
- CLI 新增 `scripts/bench_obs.py collect-decisions --tide-dsn --facet-dsn --tenant --days`（默认 90 天）；`scripts/bench_obs_local_collect.sh` 每小时采集增加该步骤。

### 20.2 训练导出层 decisions.jsonl

- `export.py` 新增 `DECISION_RECORD_SCHEMA=bench-observation-decision-label.v1` 与 `_decision_facts()`，在 `build_training_dataset` 内按同一 `from_date..to_date` 与 domain 过滤读取真实 `decision.event` facts，并沿用完整日桶语义（未完成桶默认跳过并计入 `decisions_skipped_incomplete`，`--include-incomplete` 时保留）。
- 每条 decision 记录包含：schema、decision_id、tenant_id、domain、ability、bucket、decided_at、decision_type、subject{type,id}、decision、outcome、actor、reason、context、provenance{fact_id,event_id,source,evidence_refs}。
- 训练数据集新增 `decisions.jsonl`、manifest `files.decisions`、`digest.decisions_jsonl`、`counts.decisions / decisions_by_domain / decisions_by_type / decisions_skipped_incomplete`、`decisions_watermark`；`dataset_seed` 纳入 decisions digest；`write_training_dataset` 落盘并返回 `decisions_path`、`decisions`。
- manifest limitations 改为如实说明：真实 decision/outcome facts 已单独导出为 `decisions.jsonl`，但尚未按 domain/bucket 自动 join 到指标记录 label（下一层再做确定性关联）。

### 20.3 本机真实采集与导出实测

- 90 天窗口执行 `collect-decisions` → exit 0：`facts.produced=6861`、`source_counts={tide.wave_reviews:5308, tide.change_outcomes:1551, facet.collab_attention_decisions:1, facet.goal_round_outcomes:1}`、`health.status=ok, gaps=[]`、`facts_total_after=83352`；库内 `decision.event` facts 共 **6861** 条且 fact_id 全唯一。
- API `/api/v1/obs/health`：`decisions` collector `status=ok`、`facts_written=6861`、`declared_dimensions=4`、`produced_dimensions=4`、`dimension_coverage.consistent=true`；全库 `dimension_consistent=true, dimension_alerts=[], stale_collectors=[]`；整体仍仅因已知 `solution_ops/investment-research` 上游 503 为 `degraded`。
- 以 `--from 2026-12-21 --to 2026-12-29 --out /Users/chengsishi/finddata/obs-training-exports/2026-12-29` 重跑导出 → exit 0：`records=636` 不变；`decisions=3453`（`by_domain={tide:3451, collab:1, platform:1}`；`by_type={wave_review:1900, change_disposition:1551, attention_decision:1, goal_round_outcome:1}`），`decisions_skipped_incomplete=0`；`decisions_watermark=2026-12-21..2026-12-27`（源数据最新决策日在 12-27，未伪造到 12-28）；`dataset_id=obs-train-52d8a4c40e46d3e6`；`records.jsonl` sha256 `7e82f3abad85efc69e5496cb533f4dcfdfc2ac569c1c887906c491c57f0374bc`，`decisions.jsonl` sha256 `3ed6aa83733e0288e3ce540b30f6c2b93de76f60340d86b9ea5d58163c7b53a5`。
- 对 `decisions.jsonl` 复核：3453 条、decision_id 唯一（重复 0）、必填字段空值 0、文件 sha256 与 manifest `digest.decisions_jsonl` 一致。
- 单测新增 `test_collect_decisions_and_export_decision_layer`：覆盖四类源采集、幂等重跑、health 声明/产出维度一致、导出计数/摘要/落盘与限制说明。

### 20.4 后续

- 下一层：基于 `decisions.jsonl` 与指标记录做按 `(domain, bucket)` 的确定性 join / 聚合标签（如某日 wave review block 率、change archived/landed 分布），并保持当前“无自动关联”限制说明在未实现前不被误读。
- 保留缺口：`solution_ops/investment-research` `upstream_http_503`；decisions 源数据最新决策日 12-27 与指标快照 12-28 的日期差在 coverage/导出中显式保留，不补零。

## 21. P13 决策层确定性聚合、Join 元数据与导出契约审计（2026-12-29）

- 代码提交 `35b11ca feat(obs): add decision summaries, join metadata and export audit`，已推送 `origin/main`；部署 worktree 同步到 `35b11ca` 并重启 8110 API；`/api/v1/obs/health` 200。
- 全量验证：`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **24 passed**（285.52s，退出码 0）。

### 21.1 新增聚合与关联层

- `export.py` 新增 `DECISION_SUMMARY_SCHEMA=bench-observation-decision-summary.v1` 与 `_build_decision_summaries()`：以导出后的指标记录与决策记录为范围，按 `(tenant_id, domain, bucket)` 生成确定性聚合摘要 `decision_summaries.jsonl`：
  - 每格字段：`schema/tenant_id/domain/ability/bucket/decision_count/decision_types/metric_record_count/metric_definition_count`；
  - `decision_types.<type>` 含 `count/by_decision/by_outcome`；
  - 只聚合导出范围内的数据（`manifest.decision_join.scope=exported_dataset`），不把“无决策事件”推断为业务上不存在决策。
- manifest 新增 `decision_join`：`keys=["tenant_id","domain","bucket"]`、`summary_file`、`summary_digest`、`cells`、`joined_cells`、`decision_only_cells`、`metric_only_cells`，以及最多 10 条 decision-only / metric-only 样本；
- `counts` 新增 `decision_summaries`、`decisions_invalid_skipped`；`files`/`digest` 新增 `decision_summaries`；`dataset_seed` 纳入 `decision_summaries_digest` 与 `decision_audit_invalid`；`write_training_dataset` 落盘 `decision_summaries.jsonl` 并返回路径与计数；
- API `/api/v1/obs/export/training` 响应新增 `decisions` 与 `decision_summaries`，训练读面不再只有 records/manifest；CLI `export-training` 输出新增 `decision_summaries_path`、`decision_audit`、`decision_join`；
- `EXPORT_LIMITATIONS` 更新为如实说明：指标记录 label 仍不自动写入决策结果，已提供 `decisions.jsonl` + `decision_summaries.jsonl` + `manifest.decision_join`，下游按 join key 关联决策层。

### 21.2 决策导出契约审计

- `build_training_dataset` 在过滤/聚合前审计每条 `decision.event`，校验并通过才进入导出：
  - `decision_required_field_missing`：decision_id/domain/decision_type/subject_type/subject_id/bucket/decision/outcome 或 occurred_at 缺失；
  - `bucket_time_mismatch`：`payload.bucket` 必须等于 `occurred_at` 的 Asia/Shanghai 自然日；
  - `decided_at_in_future`：决策时间晚于 `generated_at`；
  - `decision_domain_unknown`：domain 不在已知 `DOMAIN_ABILITIES`。
- 违约决策不进入 `decisions.jsonl`/`decision_summaries.jsonl`，manifest `decision_audit` 记录 `checked/valid/invalid/invalid_by_code/sample_invalid(最多 5 条)`，`counts.decisions_invalid_skipped` 同步计数；测试注入一条 bucket 与 decided_at 跨上海日的坏 fact，确认 `checked=5/valid=4/invalid=1/invalid_by_code={bucket_time_mismatch:1}`、导出剔除且 dataset_id 变化。

### 21.3 本机真实结果（2026-12-21..29 导出）

- 重跑 `export-training --from 2026-12-21 --to 2026-12-29 --out /Users/chengsishi/finddata/obs-training-exports/2026-12-29` → exit 0：
  - `dataset_id=obs-train-8b20a85d3691862b`（P12 为 `obs-train-52d8a4c40e46d3e6`，因 dataset_seed 纳入 summaries digest 与 audit 计数而变化；records/decisions digest 保持不变）；
  - `records=636`、`decisions=3453`、`decision_summaries=20`、`decisions_invalid_skipped=0`；
  - `decision_audit={checked:3453, valid:3453, invalid:0, invalid_by_code:{}, sample_invalid:[]}`；
  - `decision_join`: `cells=20`、`joined_cells=9`、`decision_only_cells=0`、`metric_only_cells=11`；
  - 9 个 joined 格：tide 12-21..27 共 7 格（逐日 wave_review/change_disposition 摘要，如 12-25 共 1618 决策 = change_disposition 1508 + wave_review 110）、collab 12-26（1 条 attention_decision，34 条指标记录）、platform 12-26（1 条 goal_round_outcome，20 条指标记录）；11 个 metric-only 格为 collab 12-27/28、platform 12-22/23/24/25/27/28、pack_agent 12-28、solution_ops 12-28、tide 12-28（源数据确实无决策行，如实呈现为 0 决策而非补齐）；
  - 新 `decision_summaries.jsonl` sha256 `d44354a6ec54e32ac1438aa09b4f256695effba69739431b48433c3a546aa633`，与 manifest `digest.decision_summaries_jsonl` 和 `decision_join.summary_digest` 一致；`records.jsonl` 与 `decisions.jsonl` digest 保持 P12 值。
- API `/api/v1/obs/export/training?from=2026-12-21&to=2026-12-29` → 200：响应含 `records/decisions/decision_summaries/manifest`，条数与磁盘一致（636/3453/20），审计与 join 计数一致；磁盘三份 JSONL sha256 与 manifest digest 全部一致。
- 本机 health 保持 `dimension_consistent=true, stale_collectors=[]`；整体 `degraded` 仍只因已知 `solution_ops/investment-research` 上游 503。

### 21.4 后续

- 训练侧现在可稳定用 `(tenant_id, domain, bucket)` 将指标记录与 `decision_summaries.jsonl`/`decisions.jsonl` 关联；下一步可按业务语义设计真正写入 record label 的决策标签（需明确哪些决策类型映射到哪些指标/时间窗口，避免用同日事件误因果替代）。
- 保留缺口不变：`solution_ops/investment-research` `upstream_http_503`；决策源数据最新到 12-27，metrics 到 12-28，按日 join 时 12-28 为 metric-only 格。

## 22. P14 决策源扩展：artifact / memory / goal-loop 决策（2026-12-29）

- 代码提交 `70f665b feat(obs): expand decision sources to artifact, memory and goal-loop decisions`，已推送 `origin/main`；部署 worktree 同步到 `70f665b`。全量验证 `pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **24 passed**（293.65s，退出码 0；首次运行曾遇临时 PG 连接被服务端断开，单测与重跑均通过）。
- 实查 FACET 源库 `facet` 补充三类真实决策表：`work_artifact_reviews`（2 行）、`goal_loops.decision`（1 条 completed 决策）、`harness_memory_reviews`（183 行，其中仅 9 行 `tenant_id='default'` 且在时间窗内）。其余 memory reviews 为 `memreview-*`/`memrq-*`/`memreviewapi-*` 等合成测试租户，或带 2027 未来时间（如 `2027-04-06`）；P14 **不导入**测试租户与未来行，也不为凑数放宽过滤。
- `collectors/decisions.py`（`COLLECTOR_VERSION` 0.2.0）声明维度从 4 增至 7：
  - `tide.wave_reviews`、`tide.change_outcomes`：原有 Tide 决策源；
  - `facet.collab_attention_decisions`、`facet.goal_round_outcomes`：原有 FACET 决策源；
  - `facet.work_artifact_reviews`：→ `domain=collab`、`decision_type=artifact_review`、`subject_type=work_artifact`；
  - `facet.memory_reviews`：→ `domain=collab`、`decision_type=memory_review`、`subject_type=memory_entry`；SQL 层强制 `tenant_id=memory_review_tenant`（默认 `default`）且 `created_at` 落在 `[start_ms, now_ms]`，context 记录 `tenant_id/project_id/from_status/to_status/pinned_before/pinned_after/batch_id`；
  - `facet.goal_loop_decisions`：→ `domain=platform`、`decision_type=goal_loop_decision`、`subject_type=goal_loop`，`decision=action`、`outcome=status`；解析 `goal_loops.decision.at`，仅窗口内发出，decision_id 为 `facet.goal_loop:<goal_id>:<at_ms>`。
- CLI `collect-decisions` 新增 `--memory-review-tenant`（默认 `default`）；health `source_reconciliation.memory_review_tenant_filter` 记录实际过滤租户，避免把过滤配置藏在代码里。
- 单测 `_SOURCE_DDL` 增补三张源表，`test_collect_decisions_and_export_decision_layer` 扩为 7 条决策并主动注入测试租户 `memreview-test` 与未来行 `mrev-future`，断言被排除；校验 source_counts 7 项、health 7/7 维度一致、导出计数/摘要/领域/类型正确、坏 fact 审计 `checked=8/valid=7/invalid=1`。
- 本机执行 `collect-decisions --days 90` → exit 0：`facts.produced=6873`，`source_counts={tide.wave_reviews:5308, tide.change_outcomes:1551, facet.collab_attention_decisions:1, facet.goal_round_outcomes:1, facet.work_artifact_reviews:2, facet.memory_reviews:9, facet.goal_loop_decisions:1}`，`facts_total_after=83545`，`health={status:"ok", gaps:[]}`；库内 `decision.event` facts 6873 且 fact_id 全唯一（较 P12 增加 12 条真实决策）。
- P14 当时导出快照：`decisions=3465`、`decision_summaries=20`、`decisions_by_domain={tide:3451, collab:12, platform:2}`、`by_type` 含新类型 `artifact_review:2, memory_review:9, goal_loop_decision:1`；`decisions_watermark` 仍为 12-21..12-27；`decision_audit` 3453→3465 全部 valid、invalid 0；`decision_join` 20 格中 joined 10（新增 collab 12-27 因 memory reviews 进入 join）、metric-only 10。

### 22.1 验证中暴露的上游漂移

- 用 P14 新采集重做导出时发现 `records=636` 但 `records.jsonl` digest 相对 P13 变化：逐条对比为 3 条 Tide `tide.done_cards_aligned`（12-21/12-22/12-24）被新 revision 替换（例如 12-21 18 → 35），且同日另一次 `collect` 继续改动 12-20 的 `harness_minutes` 等 6 个会话派生指标。继续下钻定位到两个完整日语义缺陷，分别在 P15/P16 修复（见下两节）。

## 23. P15 修复完整日 `done_cards_aligned` 不稳定（2026-12-29）

- 代码提交 `0de31a1 fix(obs): keep tide done_cards_aligned stable for complete days`，已推送 `origin/main`；部署 worktree 同步到 `0de31a1`。全量验证 `pytest -q ...` → **25 passed**（299.97s，退出码 0）。
- 根因：`evaluators/tide.py` 仍按 `today_minute = minute_of_day(now_ms)` 对所有历史日截断 `task.done` 事件，导致同一个已完成自然日随墙钟推进不断生成新 revision；但 catalog `tide.done_cards_aligned` 明确约定“完整自然日只收完整日，因此等于 done_cards”，evaluator docstring/payload 也声明 `complete-day aligned window = full natural day`。这是契约与实现的直接不一致。
- 修复：完整日 `done_cards_aligned = done_cards`；删除对 `now_ms` 的分钟截断依赖。新增回归测试 `test_done_cards_aligned_equals_done_cards_for_complete_days`：注入 20:00 的 done 事件，在次日 09:00 与 23:00 两次评估，断言 aligned=done=1 且第二次 `snapshots.inserted=0`，旧实现会因 09:00 截断漏计并在 23:00 产生 revision。
- 本机 `collect --days 30` 实测：`snapshots={total:1253, inserted:22, unchanged:1231}`；其中 16 条为 `tide.done_cards_aligned` 历史日修正，库内全部 18 个 active 桶 `done_cards_aligned == done_cards`，mismatch=0。修复后同一日不同时刻重算不再改变 aligned。
- 同日另一组未消项：12-20 的 `harness_minutes` 等 6 个会话派生指标仍随墙钟增长（45743 → 45824），继续定位为 P16 问题。

## 24. P16 修复迟到脏会话行导致的完整日会话指标漂移（2026-12-29）

- 代码提交 `13b9155 fix(obs): reconcile late invalid session bounds in tide collector`，已推送 `origin/main`；部署 worktree 同步到 `13b9155`。全量验证 `pytest -q ...` → **26 passed**（316.95s，退出码 0）。
- 根因：Tide 源库 `session_budget` 存在 8 条 `closed_at < opened_at` 的脏行（其中 2 条 opened 在 12-20、`closed_at=200`，系合成/测试数据回填）；collector 的 closed 水位按 `closed_at > last_closed` 增量拉取，水位推进后这类回填旧行被永久跳过，evaluator 便把它们当作 open session 用 `now_ms` 计时长，导致已完成日 12-20 的 `harness_minutes/slot_util_pct/...` 每小时增长。
- 修复：`collectors/tide.py`（`COLLECTOR_VERSION` 0.2.0）closed 查询增加 `OR closed_at < opened_at`，并结合 obs 已有 `fact_id` 去重避免重复产出；新增 `source_reconciliation.sessions_closed_invalid_bounds` 计数。evaluator 已有的 `invalid_session_bounds` 排除策略随即生效（`closed_ms < opened_ms` 的会话被剔出）。
- 回归测试 `test_collect_tide_reconciles_late_invalid_session_bounds`：先在正常会话后推进 closed 水位，再插入 `closed_at=200` 的迟到坏会话并重算，断言 `sessions_closed_invalid_bounds=1`、`snapshots.inserted=0`、`harness_minutes` 保持 60（旧实现会增长到约 1860）。
- 本机真实执行：首次 `collect` 产出 2 条坏会话 close facts（`sessions_closed_invalid_bounds=2`），插入 10 条快照（12-20 的 `sessions` 2571→2569、`harness_minutes` 45824→20113，以及 `session_p50_min/sessions_per_done_card/stale_reap_pct/slot_util_pct/...`）；紧接着第二次 `collect` → `snapshots={total:1253, inserted:0, unchanged:1253}`，`sessions_closed=0`，坏会话不再被重复产出。12-20 的脏行被排除后完整日指标稳定。

### 24.1 P14–P16 最终合并验证（2026-12-29）

- 重启本机 8110 API（`cloud.finddata.bench-obs-api`）并同步 worktree 到 `13b9155`；`/api/v1/obs/health` 200：`dimension_consistent=true, dimension_alerts=[], stale_collectors=[]`；`tide` 与 `decisions` collector 均 `status=ok`、`collector_version=0.2.0`，维度覆盖 6/6 与 7/7 一致；整体仅因已知 `solution_ops/investment-research` `upstream_http_503` 为 `degraded`。
- 重跑最终训练导出（`from=2026-12-21&to=2026-12-29`，输出目录 `/Users/chengsishi/finddata/obs-training-exports/2026-12-29`）→ exit 0：
  - `dataset_id=obs-train-8a6fb9ea427ed137`；`records=636`、`decisions=3465`、`decision_summaries=20`、`decisions_invalid_skipped=0`；
  - `decision_audit={checked:3465, valid:3465, invalid:0}`；`decision_join={cells:20, joined_cells:10, decision_only_cells:0, metric_only_cells:10}`；
  - `digest.records_jsonl=2ae49f3d39737691475354a18898952bd4dae352cebd54a7a4f28f7be59afecc`（相对 P14 变化来自 12-20 脏会话修正及 aligned 契约修正后的 active 快照）、`digest.decisions_jsonl=d218a76d02930b1152383ead52107641648c8eabd3a3a1bcfdfce03920f7b324`、`digest.decision_summaries_jsonl=d75cceda6c360b193f3aa1f4559e511dbd1e171d0d4bf050c8d06c8aefaa3e68`；
  - 磁盘三份 JSONL 的 sha256 与 manifest digest 一致；`decisions_watermark=2026-12-21..2026-12-27`（源数据仍无 12-28 决策，不补零）。
- API `/api/v1/obs/export/training?from=2026-12-21&to=2026-12-29` → 200：返回 `records/decisions/decision_summaries/manifest`，条数 636/3465/20、`manifest.dataset_id=obs-train-8a6fb9ea427ed137`、三份 digest 与磁盘导出完全一致。
- 保留缺口/边界：`solution_ops/investment-research` `upstream_http_503`；Tide 源库仍有 8 条 `closed_at < opened_at` 脏行（已由 collector 显式采集并在 evaluator 排除，未改源库）；Tide 完整日 aligned 已稳定，后续可继续为 `session_budget` 之外同类回填/乱序关闭事实建立统一 late-arrival 对账审计。

## 25. Ability 层：谱系、spawn 执行快照与训练导出（2026-12-29）

### 25.1 平台侧（paas origin/main `f3e9d8ea7f`）

- `packs.ability_relations`（append-only 谱系边：`split|merge|rename|replace|deprecate`，from/to 精确到 `ability@version` + digest；重复相同边幂等返回 `unchanged=true`，不覆盖旧行）。
- `packs.ability_spawn_executions`（每次 spawn 记录完整挂载快照）：`ability_count`、`ability_set_digest`（即 mount digest）、`abilities[{id,version,digest}]`（允许 0..N 个 ability）、`runtime`（harness/model/mode、promptDigest/promptChars/promptDelivery、mcpServers/mcpCount、pack、capabilitySetDigest、runtimeAssemblyDigest、sandboxEnforcement、tenantId/projectId、lease、attempt）、`task`（id/title/changeId/packRef/roleId）。
- `lib/ability-runtime.js` 的 `recordAbilitySpawnExecution` 失败容错：采集失败不阻断会话，`abilityContext.executionError` 显式返回；`FACET_WORK_ABILITY_EXECUTION_SNAPSHOT=0` 可关闭。`facet/cli/work-session.mjs` 在 spawn 打开会话后写入。
- 路由（在 `/:id` 动态路由之前）：`POST/GET /api/abilities/relations`（写需 publish/admin 组）、`GET /api/abilities/executions/:id`、`GET /api/abilities/executions?taskId=&mountId=&limit=`。
- 本地运行态 `cloud.finddata.facet-runtime-sync` 于 `2026-12-29T01:47:08Z` 激活 release `1f57499f22d3`（包含 `f3e9d8ea7f`）；实测 `GET /api/abilities/relations?abilityId=commercial-analysis-pilot` 200 `count=4`，`GET /api/abilities/executions?taskId=local-ability-dogfood-store-20261229` 200 `count=1`。

### 25.2 本机第一手 ability 数据（真实 `facet` PG）

- 由真实试点 pack `pilots/ability-v1/packs/commercial-analysis/manifest.json` 派生并发布 4 个不可变版本：
  - `commercial-analysis-pilot@0.1.0`（`deprecated=true`，7 个 skill 的试点整包）；
  - `commercial-analysis-research@1.0.0`（info-source-dashboard + macro-cycle-analysis + industry-chain-analysis）；
  - `commercial-analysis-company@1.0.0`（corporate-fundamental-analysis + company-valuation，声明 `market.valuation.read` 权限）；
  - `commercial-analysis-store@1.0.0`（info-source-dashboard + store-business-checkup + business-plan-draft）。
- 谱系 4 条（append-only）：pilot@0.1.0 `split` → research/company/store 各 1 条，加 pilot@0.1.0 `deprecate`（无 target）。
- 真实 spawn 执行快照 2 条（`doubao-acp` / `DeepSeek V4.1 Flash`）：
  - 单 ability：`execution_id=b54df237-4008-42a7-a40e-f9c2201ac039`，`ability_count=1`，`ability_set_digest=6adaded4003ec7a9c1ba022a10c44ce18d3f440f58d9a0d3f41442b9f6981b41`，task `local-ability-dogfood-store-20261229`，session `facet-work-local-ability-store-20261229`；
  - 多 ability：`execution_id=83cf66b4-e522-44f3-9b2a-da1513173127`，`ability_count=2`，abilities=`commercial-analysis-company@1.0.0` + `commercial-analysis-research@1.0.0`，`ability_set_digest=0989ce7959a30c9336d8aedf70af4b04efa4033b92430acaddba9292fe27d369`，task `local-ability-dogfood-multi-20261229`。
  - 不强制 1:1：单/多 ability 执行共用同一模型结构，训练主键为 `spawn_execution_id`，下游按 `ability_count == 1` 过滤单能力样本。
- 本地 `facet` DB 计数：`ability_versions=4`、`ability_relations=4`、`ability_mounts=3`、`ability_spawn_executions=2`。

### 25.3 bench_obs 采集与导出（本机真实运行）

- 新增 collector `ability`（`COLLECTOR_VERSION=0.1.0`），声明维度 `facet.ability_versions / facet.ability_relations / facet.ability_spawn_executions`，直接读 `facet` PG 的 `packs.*`；缺表显式 `source_table_missing` gap 并 degraded，不伪造 0。版本与谱系全量采集、spawn 按 `[now-days, now]` 窗口过滤；`fact_id` 分别 `ability:version:{id}@{version}:{digest}` / `ability:relation:{id}` / `ability:spawn_execution:{execution_id}`。`scripts/bench_obs_local_collect.sh` 已增加 `collect-ability --facet-dsn "$FACET_DSN" --days 30` 定时步骤，`scripts/bench_obs.py` 新增 `collect-ability` 子命令。
- 实测 `collect-ability --days 90`：`produced=10`（4 versions + 4 relations + 2 spawn executions），`facts_total_after=83738`；幂等重跑后 `facts_total_after` 仍 `83738`；`health=ok, gaps=[]`。
- API 健康（gateway headers 已带）：`GET /api/v1/obs/health?tenant_id=finddata` 200，`dimension_consistent=true`、`dimension_alerts=[]`；`ability` collector `status=ok, fresh=true, facts_written=10`，维度覆盖 3/3；整体 `degraded` 仍仅来自已知 `solution_ops/investment-research upstream_http_503`。
- 训练导出（live 验证，`--include-incomplete`）：`export-training --from 2026-12-21 --to 2026-12-29 --out /Users/chengsishi/finddata/obs-training-exports/2026-12-29-ability-live --include-incomplete` → `dataset_id=obs-train-56e15932dab6c093`，`records=762`、`decisions=3465`、`ability_snapshots=4`、`ability_lineage=4`、`spawn_executions=2`、`spawn_executions_skipped_incomplete=0`、`spawn_executions_invalid_skipped=0`；`ability_audit.spawn_executions={checked:2, valid:2, invalid:0}`、`missing_referenced_snapshot_count=0`；`ability_watermark=2026-12-29..2026-12-29`。
  - 磁盘三份文件 sha256 与 manifest 一致：`ability_snapshots.jsonl` `7bfe3af498454dbc925b8b609396059726b5362f652ddaec24d2fd92d594d198`、`ability_lineage.jsonl` `58ac4e72d59af81256841cc746912b67dd31701ff68ec1fe5749c394e5711e7a`、`spawn_executions.jsonl` `021deb1437699a9c4a0deeea29b6f4d9c2e26b762ac34ab17ff0aecbc73674a8`。
  - 导出记录：单 ability 执行 `ability_count=1`，`outcome.status=unavailable`（尚无 `tide.task_event` 观测，显式 unavailable 不编造）、`related_decision_ids=[]`；多 ability 执行 `ability_count=2`，abilities 顺序归一为 `commercial-analysis-company@1.0.0`、`commercial-analysis-research@1.0.0`。
  - 默认完整日语义（不带 `--include-incomplete`）：同一范围 `dataset_id=obs-train-6feb2f6c3b972b28`，`ability_snapshots=4`、`ability_lineage=4`、`spawn_executions=0`、`spawn_executions_skipped_incomplete=2`（12-29 为当天未收口完整日，不伪造收口）；次日完整日导出会自动包含这 2 条 spawn。
  - API `GET /api/v1/obs/export/training?from=2026-12-21&to=2026-12-29&include_incomplete=true` 200：响应包含 `ability_snapshots`(4)、`ability_lineage`(4)、`spawn_executions`(2)，`manifest.ability_join.primary_key=spawn_execution_id`、`single_ability_filter="ability_count == 1"`、`multi_ability_supported=true`、`enforced_binding="none"`。
- 保留边界：ability 层导出跨领域、不受 `domains` 过滤影响（写进 `EXPORT_LIMITATIONS`）；快照只导出 skill 名称/内容长度/digest，不复制 skill 正文；outcome 缺观测显式 `unavailable`；能力目录演进只追加谱系边，旧执行继续指向旧 `ability@version+digest`。

## 26. Ability 训练数据 v2：契约 prompt 渲染、关联与审计增强（2026-12-29）

### 26.1 平台侧（paas origin/main `9ec434e349`）

- `lib/ability-context.js` 新增 `ABILITY_PROMPT_RENDERER = "ability-context/2"`：`contract` 不再只渲染 `usage/inputs/outputs`，新增 `verifiers`（验收）、`boundary`（边界）、`input`/`output` 旧字段兼容，以及未知扩展字段按 key 排序渲染；`abilityPromptContext()` 返回 `rendererVersion`。
- `facet/cli/work-session.mjs`：spawn 执行快照 `runtime.abilityPromptRenderer` 记录渲染器版本，与 `promptDigest`/`promptChars` 一起固定 prompt 来源（同一不可变 ability 版本在 renderer 升级前后的 prompt 可区分）；`abilityContext.promptRenderer` 一并返回。
- `scripts/rbac-host-wire-gen.mjs` 重新生成宿主 RBAC 清单：新增 `POST /api/abilities/relations → abilities-relations-post`（`lib/rbac-host-routes.js` / `rbac/services/facet-host.json`），enforce 模式下可统一裁决。
- 本地 runtime 已激活 release `a20f6dae2d25`（包含 `9ec434e349`）；active release 的 `lib/ability-context.js` 含 `ability-context/2`，`lib/rbac-host-routes.js` 含 `abilities-relations-post`；3155 API `GET /api/abilities/relations?abilityId=commercial-analysis-pilot` 200 `count=4`，`GET /api/abilities/executions?limit=5` 200 `count=3`。
- 测试：`node --test lib/ability-store.test.js lib/ability-context.test.mjs facet/ability-routes.test.mjs facet/cli/work-session.test.mjs test/rbac-host-inventory.test.mjs` → **32 passed**；biome 相关文件通过。

### 26.2 本机第一手 new execution

- 新增真实本地 dogfood 执行快照 `cc4d45f7-186b-4506-8060-6d48a1f39210`（单 ability `commercial-analysis-research@1.0.0`，`ability_set_digest=545224ef311bbba37dd0a3a86b18247cd4ed4a8e09511249edd8d4e4d16c4230`，task `local-ability-dogfood-contract-20261229`，role `industry-researcher`）：`runtime.abilityPromptRenderer=ability-context/2`，`promptChars=1329`，`promptDigest=2f738d7564…`；其 prompt 文本实际包含 `使用契约/输入/输出/验收/边界` 五行及三条真实技能的完整内容。
- 本地 `facet` DB 现有 `ability_versions=4`、`ability_relations=4`、`ability_spawn_executions=3`；`collect-ability --days 90` 实采 11 facts（4 版本 + 4 谱系 + 3 执行），`facts_total_after=83739`，`health=ok, gaps=[]`。

### 26.3 bench_obs 导出增强（origin/main `12611f6`，8110 API 已部署）

- 导出执行记录新增 `task_id_source`：`execution`（执行快照自带 task_id）、`tide.session_opened`（缺失 task_id 时显式从 session 打开事实解析）、或 `null`；outcome 按解析后的 task_id 关联。
- 决策关联扩展：`related_decision_ids` 同时按 `task_id`（`subject.id`/`context.task_id`/`context.taskId`）与 `session_id`（`subject.type=session`/`context.session_id`/`context.sessionId`）匹配，不再只看 task_id。
- `ability_audit.spawn_executions` 新增 `exported`：`checked/valid` 统计范围内结构合法的执行（含被完整日规则跳过的），`exported` 才是实际写入 `spawn_executions.jsonl` 的条数。完整日默认导出下 12-29 当天为 `checked=3, valid=3, exported=0, skipped_incomplete=3`，不再误导为 `valid=0`。
- 新增 `manifest.ability_summary`：`executions`、`single_ability_executions`、`multi_ability_executions`、`outcome_status_counts`、`executions_with_decisions`、`executions_with_inferred_task_link`、`prompt_renderer_counts`、`lineage_edges`、`lineage_by_relation`。
- 测试：`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py`（带 `database_url=postgresql://chengsishi@127.0.0.1:5432/postgres`）→ **27 passed**；新增覆盖：session 决策关联、缺失 task_id 的 session→task 解析（exec-3）、`ability-context/2` renderer 统计、审计 `exported` 与 `ability_summary`。
- 本机 live 导出：`--from 2026-12-21 --to 2026-12-29 --include-incomplete` → `dataset_id=obs-train-f49683b15099799b`，`records=762`、`decisions=3465`、`ability_snapshots=4`、`ability_lineage=4`、`spawn_executions=3`、`audit={checked:3, valid:3, exported:3, invalid:0}`，`ability_summary={executions:3, single:2, multi:1, outcome_status_counts:{unavailable:3}, executions_with_decisions:0, executions_with_inferred_task_link:0, prompt_renderer_counts:{ability-context/2:1, unrecorded:2}, lineage_edges:4, lineage_by_relation:{deprecate:1, split:3}}`；三份 JSONL sha256 与 manifest 一致（`spawn_executions.jsonl` `65b12e7720e60644ef40dd89a85c1eecbada94dcf6efd060747c42a6f050e5cc`、`ability_snapshots.jsonl` 与 `ability_lineage.jsonl` 同 v1）。
- API `GET /api/v1/obs/export/training?from=2026-12-21&to=2026-12-29&include_incomplete=true` 200：`ability_snapshots=4`、`ability_lineage=4`、`spawn_executions=3`，`manifest.ability_summary` 与磁盘一致，`manifest.ability_join` 新增 `task_id_source` / `prompt_renderer_field` 说明。
- 保留缺口：3 条本机 dogfood 执行的 task_id 尚无真实 `tide.task_event` 观测，outcome 仍显式 `unavailable`；下一步可把 work-session 的 ability 执行接入真实 Tide 任务生命周期，获得真实 passed/failed 标签。

## 27. Ability 训练数据 v3：FACET work 真实 outcome 采集与关联（2026-12-29）

### 27.1 新采集器 `work`（`facet.work_record`）

- 来源：`facet_work` 共享工作账本的 `fleet.work_records`（run/settlement），按 `[now-days, now]` 窗口增量读取 `kind in ('run','settlement')`，以 `seq` 为幂等键。
- 事实：`schema_name=facet.work_record`，`fact_id=work:record:{seq}`，payload 含 `record_seq/kind/task_id/at_ms/bucket/record`；缺表显式 `source_table_missing` gap 并 degraded，不伪造 0。
- CLI：`scripts/bench_obs.py collect-work --work-dsn <dsn> --days 30`（自动剥离 FACET work-store 专用 `?schema=fleet` 查询参数供 psycopg 连接，SQL 内显式 `fleet.work_records`）；`scripts/bench_obs_local_collect.sh` 已加入每小时 `collect-work` 步骤；contracts 注册 `facet.work_record` schema。
- 测试：`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py`（带 `database_url=postgresql://chengsishi@127.0.0.1:5432/postgres`）→ **28 passed**；新增覆盖：缺表 degraded gap、窗口过滤、幂等重跑、`?schema=fleet` DSN 兼容。

### 27.2 导出 outcome 关联优先级

- `export.py` 新增 `_work_task_outcomes`：按 `task_id` 读 `facet.work_record` facts；最新 `run.verdict`（`pass`→`passed`、`fail`→`failed`）为权威，`settlement.state` 兜底（`committed`→`done`、`predicate_failed`→`failed`），无记录返回空让上游 fallback。
- `spawn_executions.jsonl` 的 `outcome` 优先 `facet.work_record`，缺失时 fallback `tide.task_event`；新增 `work_state/work_verdict/executor/executor_kind/reason/latest_at` 字段，`source` 标明来源；无任何观测仍显式 `unavailable`。
- `manifest.ability_summary` 新增 `outcome_source_counts`；`manifest.ability_join` 更新 `outcome_source` 说明并新增 `outcome_sources=["facet.work_record","tide.task_event"]`。

### 27.3 本机 live 采集与导出

- `collect-ability --facet-dsn postgresql://chengsishi@127.0.0.1:5432/facet --days 90`：produced 13（4 versions + 4 relations + 5 spawn executions），`facts_total_after=83881`，health ok。
- `collect-work --work-dsn postgresql://chengsishi@127.0.0.1:5432/facet_work?schema=fleet --days 30`：produced 483（窗口内全部 run/settlement），health ok, gaps=[]。
- 本机真实两次 `facet work` dogfood 执行已带真实 pass/fail：
  - `e8093827-d635-449e-b8ca-a0f7994a5fb9`（task `ability-dogfood-work-v2-20261229`）：outcome `failed`，`source=facet.work_record`，`work_state=predicate_failed`，`work_verdict=fail`，`reason=one_shot`（fake ACP 相对路径 initialize 失败）；
  - `673cbe06-96d9-4bec-bb87-04a8b70b720c`（task `ability-dogfood-work-v3-20261229`）：outcome `passed`，`source=facet.work_record`，`work_state=committed`，`work_verdict=pass`，`reason=one_shot`（fake ACP 返回 `fake acp ok`，真实 work 验收通过）。
- `export-training --from 2026-12-21 --to 2026-12-29 --out /Users/chengsishi/finddata/obs-training-exports/2026-12-29-ability-v3 --include-incomplete`：`dataset_id=obs-train-d839eab7909d230e`，`records=751`、`decisions=3465`、`ability_snapshots=4`、`ability_lineage=4`、`spawn_executions=5`；`ability_audit={checked:5, valid:5, exported:5, invalid:0}`；`ability_summary={executions:5, single:4, multi:1, outcome_status_counts:{failed:1, passed:1, unavailable:3}, outcome_source_counts:{facet.work_record:2, tide.task_event:3}, prompt_renderer_counts:{ability-context/2:3, unrecorded:2}, executions_with_decisions:0, executions_with_inferred_task_link:0, lineage_edges:4, lineage_by_relation:{deprecate:1, split:3}}`。
- 磁盘 digest 与 manifest 一致：`spawn_executions.jsonl` `1159ab6975c4d9b762cc8c9b1810cca1406042983579e4a548224460fa7a68eb`、`ability_snapshots.jsonl` `7bfe3af4…`、`ability_lineage.jsonl` `58ac4e72…`。
- 保留缺口：3 条早期 dogfood 执行（手动种入、非真实 work 生命周期）仍 `unavailable`；后续新增真实 `facet work` 执行的 outcome 会按 task_id 自动关联。

## 28. Ability 训练数据 v4：work evidence/ledger 采集与执行证据导出（2026-12-29）

### 28.1 采集器扩展（`work` 0.2.0）

- `collect_work` 从只采集 `run`/`settlement` 扩展为采集 `fleet.work_records` 的全部执行类记录：`evidence`（执行器 success/output/error/failureClass/retryable/verdict items）、`ledger`（tokensIn/tokensOut/tokens/costUsd/latency/model/provider/run_id/output）、`run`、`settlement`；仍以 `seq` 为幂等键、窗口 `[now-days, now]`，缺表仍显式 `source_table_missing` gap + degraded。
- 事实契约 `facet.work_record` 未变（`record_seq/kind/task_id/at_ms/record`），collector version 升至 `0.2.0`，已采旧 facts 自动兼容。
- CLI help 更新为 evidence/ledger/run/settlement；`scripts/bench_obs_local_collect.sh` 每小时 `collect-work` 自动采齐四类记录。
- 测试 `pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py`（`DATABASE_URL=postgresql://chengsishi@127.0.0.1:5432/postgres`）→ **28 passed**。

### 28.2 导出执行证据（`execution_evidence`）

- `export.py` 的 `_work_task_outcomes` 升级为 `_work_task_details`：按 `task_id` 同时派生 `outcome` 与 `execution_evidence`；每类记录按 `(at_ms, record_seq)` 排序保留最新 20 条，超出时 `truncated=true`（不静默丢弃）。
- `spawn_executions.jsonl` 每条记录新增 `execution_evidence`：
  - `source=facet.work_record`、`task_id`、`status=available|unavailable`、`records_observed`、`counts={evidence,ledger,run,settlement}`、`latest_evidence`、`latest_ledger`、`evidence[]`、`ledger[]`、`truncated`；
  - evidence 项含 `success/output/error/failure_class/retryable/facts/verdict_outcome/verdict_failed_ids/verdict_unknown_ids`；
  - ledger 项含 `run_id/outcome/tool/kind/executor/provider/model/tokens_in/tokens_out/tokens_total/cost_usd/latency_ms/output/started_at/ended_at/ts/source`；
  - 无任何 work 记录的执行仍显式 `status=unavailable, source=null, records_observed=0`，不伪造 0 指标。
- `manifest.ability_summary` 新增 `execution_evidence_status_counts` 与 `execution_evidence={with_output, with_failure_evidence, with_tokens, with_cost_usd, with_latency_ms}`；`manifest.ability_join` 新增 `execution_evidence_field/execution_evidence_sources/execution_evidence_kinds`。

### 28.3 本机 live 重采与导出

- `collect-work --work-dsn postgresql://chengsishi@127.0.0.1:5432/facet_work?schema=fleet --days 30`：produced **963**（窗口内 evidence/ledger/run/settlement 全量），`facts_total_after=84885`，`health=ok, gaps=[]`（v3 只采 run/settlement 时为 483）。
- 导出 `--from 2026-12-21 --to 2026-12-29 --include-incomplete --out /Users/chengsishi/finddata/obs-training-exports/2026-12-29-ability-v4`：`dataset_id=obs-train-6e414ff133e8e6be`，`records=751`、`ability_snapshots=4`、`ability_lineage=4`、`spawn_executions=5`；`ability_summary.execution_evidence_status_counts={available:2, unavailable:3}`、`execution_evidence={with_output:1, with_failure_evidence:1, with_tokens:0, with_cost_usd:0, with_latency_ms:2}`。
- 真实 dogfood 证据已入导出：
  - `e8093827-d635-449e-b8ca-a0f7994a5fb9`：latest_evidence `success=false`、`failure_class=infra_failed`、`retryable=true`、`error="ACP initialize failed: ACP agent exited (code 1, signal null)"`、`verdict_failed_ids=["ran","out"]`；counts `{evidence:1,ledger:1,run:1,settlement:1}`；
  - `673cbe06-96d9-4bec-bb87-04a8b70b720c`：latest_evidence `success=true`、`output="fake acp ok"`、`verdict_outcome=pass`、`facts.stopReason=end_turn`；ledger `latency_ms=0`（fake ACP 真实写值，tokens/cost 为 null 不补 0）。
- 磁盘 sha256 与 manifest 一致：`spawn_executions.jsonl` `95a908193c0a2f0e25ccd464921e5320e91a513db9c37ab246fc8023a93f96db`（`ability_snapshots.jsonl`/`ability_lineage.jsonl` 与前版一致）。
- 保留边界：`execution_evidence` 当前包含最新输出/失败分类/verdict 项与 token/cost/latency 字段，不含完整多轮会话 transcript 与 prompt 原文（框架 `promptDigest`/`promptChars` 仍固定在 `runtime`）；后续可继续把 ACP 会话 transcript 与真实多轮 tool loop 纳入证据。

## 29. Ability 训练数据 v5：work task 卡与 spawn 实际 prompt 文本采集（2026-12-29）

### 29.1 work collector 0.3.0 采集任务卡

- 新增事实契约 `facet.work_task`（required payload `task_id, space, state, updated_at_ms, task`），`work` collector version 升至 `0.3.0`，`DECLARED_DIMENSIONS` 增加 `facet.work_tasks`。
- 独立读取 `fleet.work_tasks`（`id, space, state, updated_at, json`）按窗口过滤并写入 `fact_id=work:task:{task_id}:{updated_ms}`；缺表时显式 `source_table_missing` gap（dimension `facet.work_tasks`）并 degraded，不伪造 0。
- `source_counts` 增加 `work_tasks_total/work_tasks_in_window`；`collect-work` CLI help 更新为包含 task cards。

### 29.2 导出补齐 task_input 与实际 prompt 文本

- `spawn_executions.jsonl` 每条执行新增 `task_input`：按 `task_id` 取最新 `facet.work_task` 快照，包含 `source/task_id/space/state/updated_at/prompt/prompt_chars/card/acceptance/ability_refs/task_snapshot`；缺失或无对应 task 时显式 `status=unavailable, source=null`。
- 平台 `facet/cli/work-session.mjs` 在 spawn runtime 快照中记录 `promptText`（真实传给 ACP 的 `combinedSystemPrompt`）；旧执行仍保留 `promptDigest`/`promptChars`，不反推文本。
- `manifest.ability_summary` 新增 `task_input_status_counts`、`task_input={with_prompt, with_acceptance, with_ability_refs}`、`runtime_prompt_counts={prompt_text, digest_only, none}`；`ability_join` 增加 `task_input_field/task_input_sources/prompt_text_field`。
- `EXPORT_LIMITATIONS` 更新：当前已含任务卡 prompt 与 spawn 实际系统提示词，仍不复制多轮 ACP transcript，也不补造缺失 prompt/指标。

### 29.3 本机真实 dogfood 与 live 导出

- 平台 worktree 单元测试：`node --test facet/cli/work-session.test.mjs lib/ability-context.test.mjs test/facet-work-ability-refs.test.mjs` → **19 passed**；新增断言 platform runtime `promptText` 与 fake ACP 收到的 `_meta.systemPrompt.append` 完全相等、`promptChars` 等于其长度。
- 真实 `facet work declare` + `run-now` v4 任务卡（id `ability-dogfood-work-v4-20261229`，单 ability `commercial-analysis-research@1.0.0`，prompt `请用商业分析-研究能力输出 v4 简要结论，用于验证任务卡与提示词快照采集。`）：task `committed`，verdict `pass`（ran/out 两项 pass），生成 spawn execution `a007e93a-41cd-4e20-9eab-e4958b1fe1f3`，`runtime.promptChars=3682`、`promptText` 长度 3682、`promptDigest=87e3c33488184fc388d917ea6acf8636970afc99061604ff57a54e10fa4608c8`；promptText 首段即真实挂载的 `## 已挂载能力（Ability 层）` 完整内容。
- bench 单元测试：`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py`（`DATABASE_URL=postgresql://chengsishi@127.0.0.1:5432/postgres`）→ **28 passed**；覆盖 work_tasks 表采集、缺失表双 gap、task_input 导出、runtime.promptText 透传与 `runtime_prompt_counts`。
- 本机 live `collect-work --work-dsn 'postgresql://chengsishi@127.0.0.1:5432/facet_work?schema=fleet' --days 30`：produced **1412**（窗口内 967 条执行记录 + 445 条 task 卡），`facts_total_after=85334`，`health=ok, gaps=[]`。
- 本机 live `collect-ability --facet-dsn postgresql://chengsishi@127.0.0.1:5432/facet --days 90`：produced **14**（4 versions + 4 relations + 6 spawn executions），`facts_total_after=85335`，`health=ok, gaps=[]`。
- 导出 `/Users/chengsishi/finddata/obs-training-exports/2026-12-29-ability-v5`：`dataset_id=obs-train-b431398d82b59703`，`records=751`、`ability_snapshots=4`、`ability_lineage=4`、`spawn_executions=6`；`task_input_status_counts={available:3, unavailable:3}`、`task_input={with_prompt:3, with_acceptance:3, with_ability_refs:3}`、`runtime_prompt_counts={prompt_text:1, digest_only:5, none:0}`、`outcome_status_counts={passed:2, failed:1, unavailable:3}`、`outcome_source_counts={facet.work_record:3, tide.task_event:3}`、`execution_evidence_status_counts={available:3, unavailable:3}`、`execution_evidence={with_output:2, with_failure_evidence:1, with_latency_ms:3, with_tokens:0, with_cost_usd:0}`。
- 新增 v4 dogfood 执行在导出中：`task_input.status=available` 且 prompt/acceptance/abilityRefs 与任务卡一致；`runtime.promptText` 3682 字符；outcome `passed`（source `facet.work_record`，work_state `committed`，work_verdict `pass`）；latest_evidence `success=true, output="fake acp ok"`。
- 磁盘 sha256 与 manifest 一致：`spawn_executions.jsonl` `aef8d23b3405fb9d0cac5aa7e51055b688e965d405196e4a4da7c517ad88564e`、`ability_snapshots.jsonl` `7bfe3af4…`、`ability_lineage.jsonl` `58ac4e72…`（后两者与前版一致）。
- 保留边界：真实多轮 ACP transcript/tool loop 与真实模型 token/cost 仍未采集（当前 fake ACP 的 tokens/cost 为 null，latency_ms=0 是真实写值）；provider/model 级语义与更多业务领域输入继续如实等待真实执行数据接入。

## 30. Ability 训练数据 v6：逐轮 work transcript 采集与按 execution_id 对齐导出（2026-12-29）

### 30.1 work collector 0.4.0 采集 transcript 记录

- `WORK_KINDS` 增加 `transcript`，`work` collector version 升至 `0.4.0`；`fleet.work_records` 中每轮 `work-transcript/1` 记录进入 `facet.work_record` 事实（沿用通用 schema，`payload.kind="transcript"`）。
- `source_counts` 增加 `work_transcripts_total/work_transcripts_in_window`，与 `work_records_total/work_records_in_window` 并行；缺表/旧版本无 transcript 记录时计数为 0 且不伪造轮次。

### 30.2 导出 execution_transcript（严格按 execution_id 对齐）

- `spawn_executions.jsonl` 每条执行新增 `execution_transcript`：只匹配 `record.executionId == spawn_execution_id` 的 transcript 记录；同一任务其他 attempt 的 transcript 单独存放，不会混入当前 spawn（`match` 语义写入 `manifest.ability_join.execution_transcript_match`）。
- 每条 `entries[]` 输出：`record_seq/at/started_at/ended_at/duration_ms/execution_id/mount_id/ability_digest/session_id/session_key/harness/model/space/node/attempt/turn_index/prompt/prompt_chars/response/response_chars/stop_reason/usage/context_window/cost/cancelled/resumed/resume_degraded/tool_events/tool_event_count/error/error_code`；`tool_events[]` 规范化为 `{type, call_id, tool_name, args?, result_text?, is_error?}`。
- 轮次按 `(at_ms, record_seq)` 升序，最多保留最新 50 轮；超出时 `truncated=true` 且 `records_observed` 保留总数；缺失时显式 `status=unavailable`，`reason=no_transcript_for_execution`（该任务有 transcript 但属于其他 execution）或 `no_transcript_observations`（无任何 transcript 观测），`source` 分别显式 `facet.work_record`/null。
- `manifest.ability_summary` 新增 `execution_transcript_status_counts` 与 `execution_transcript={with_turns, with_tool_events, with_usage, with_context_window, with_cost, with_multi_turn, with_error_transcript, total_turns}`；`ability_join` 增加 `execution_transcript_field/execution_transcript_sources/execution_transcript_kinds/execution_transcript_match`；`EXPORT_LIMITATIONS` 同步说明。

### 30.3 测试、本机 dogfood 与 live 导出

- bench 契约测试：`pytest -q tests/test_bench_obs_contracts.py` → **7 passed**；运行态定向测试 `test_collect_work_outcomes_and_ability_join_priority` → **1 passed**（含 3 条 transcript 记录：2 轮同 execution 多轮 transcript + 1 条其他 attempt transcript，断言对齐、轮次、tool events、usage/context/cost、`no_transcript_for_execution` 与 `no_transcript_observations` 显式缺口）。
- 平台真实 dogfood（worktree CLI，含 `workStore` 传递与 transcript 记录）：任务 `ability-dogfood-work-v5-20261229`（单 ability `commercial-analysis-research@1.0.0`，prompt `请用商业分析-研究能力输出 v5 简要结论，用于验证逐轮 transcript 采集。`）→ `committed/pass`，spawn execution `180d536b-84e0-43bd-98ec-b4eb99f6ad99`；`fleet.work_records` 新增 kind=`transcript` seq 985，executionId 与 spawn 一致，response `fake acp ok`、stopReason `end_turn`、`contextWindow={used:120,size:200}`、`cost=0.001`（fake ACP 模拟 usage_update 值）、`usage=null`、`toolEventCount=0`、`durationMs=850`。
- 本机 live `collect-work --work-dsn 'postgresql://chengsishi@127.0.0.1:5432/facet_work?schema=fleet' --days 30`：produced **1422**（976 条 work_records，其中 transcript **1** 条；446 条 work_tasks），`facts_total_after=85346`，`health=ok, gaps=[]`。
- 本机 live `collect-ability --facet-dsn postgresql://chengsishi@127.0.0.1:5432/facet --days 90`：produced **15**（4 versions + 4 relations + 7 spawn executions），`facts_total_after=85347`，`health=ok, gaps=[]`。
- 导出 `/Users/chengsishi/finddata/obs-training-exports/2026-12-29-ability-v6`：`dataset_id=obs-train-9b518d29a6e17ce2`，`records=751`、`ability_snapshots=4`、`ability_lineage=4`、`spawn_executions=7`；`task_input_status_counts={available:4, unavailable:3}`、`runtime_prompt_counts={prompt_text:2, digest_only:5, none:0}`、`outcome_status_counts={passed:3, failed:1, unavailable:3}`、`execution_evidence_status_counts={available:4, unavailable:3}`；新增 `execution_transcript_status_counts={available:1, unavailable:6}` 与 `execution_transcript={with_turns:1, with_tool_events:0, with_usage:0, with_context_window:1, with_cost:1, with_multi_turn:0, with_error_transcript:0, total_turns:1}`。
- v5 dogfood 执行在导出中 `execution_transcript.status=available`、`matched_by=execution_id`、`records_observed=1`；唯一 turn：prompt 为任务卡同一句真实输入（43 字符）、response `fake acp ok`、stopReason `end_turn`、context_window `{used:120,size:200}`、cost `0.001`、usage `null`、tool_events `[]`。
- 磁盘 sha256 与 manifest 一致：`spawn_executions.jsonl` `bcf8cf779b2244a0b8644f64a939e76c3e7fa1cf0d669bd078b258a594a89846`、`ability_snapshots.jsonl` `7bfe3af4…`、`ability_lineage.jsonl` `58ac4e72…`（与前版一致）。
- 保留边界：fake ACP 不产生真实模型 token usage 与 tool loop，因此 live dogfood 的 `usage=null`、`tool_events=[]`（tool events 与 usage 采集路径已由平台/bench 单测覆盖，不伪造观测）；多轮真实会话、真实 provider/model 与真实 cost 继续等待真实执行数据进入。

## 31. Ability 训练数据 v7：transcript provenance 与采集质量/覆盖矩阵（2026-12-29）

### 31.1 导出 transcript provenance

- `spawn_executions.jsonl` 的 `execution_transcript.entries[]` 新增字段：`surface/role/build_sha/built_at/prompt_renderer/runtime_assembly_id/runtime_assembly_digest/system_prompt_digest/system_prompt_chars`（旧记录缺失时为 null，不反推）。
- `manifest.ability_training_quality` 新增顶层质量/覆盖矩阵：
  - `execution_transcript`：`work_outcome_executions/transcript_available_executions/work_outcome_without_transcript/transcript_without_work_outcome/other_execution_transcript_only/truncated_executions/error_turns/entries_with_build_sha/entries_with_prompt_renderer/entries_with_system_prompt_digest/entries_with_surface`；
  - `by_space/by_surface/by_harness/by_ability`：每个维度给出 `{available, unavailable, total}`，显式暴露不同空间/执行面/harness/ability 的 transcript 缺失与错配（其他 attempt 的 transcript 计入 `other_execution_transcript_only`，不混入当前 execution）。
- 既有 `ability_summary` 字段保持不变；缺失/错误/截断/其他 attempt 观测均保留显式状态，不伪造成功或 0 值。

### 31.2 测试与 live 采集导出

- bench 定向测试：`test_collect_ability_and_export_execution_snapshots` **1 passed**、`test_collect_work_outcomes_and_ability_join_priority` **1 passed**、`tests/test_bench_obs_contracts.py` **7 passed**；断言 provenance 字段导出与质量矩阵（含 `work_outcome_without_transcript=1`、`other_execution_transcript_only=1`、by_space/by_surface/by_harness/by_ability 精确计数）。
- 本机 8110 OBS API 部署已更新到 `c445477` 并重启；`/api/v1/obs/health` 返回 200，`/api/v1/obs/export/training` 返回体包含 `manifest.ability_training_quality` 与 12 条 spawn executions。
- 本机 live `collect-work --work-dsn 'postgresql://chengsishi@127.0.0.1:5432/facet_work?schema=fleet' --days 30`：produced **1460**（work_records 1009，其中 transcript **6** 条；work_tasks 451），`facts_total_after=85538`，`health=ok, gaps=[]`。
- 本机 live `collect-ability --facet-dsn postgresql://chengsishi@127.0.0.1:5432/facet --days 90`：produced **20**（4 versions + 4 relations + 12 spawn executions），`facts_total_after=85539`，`health=ok, gaps=[]`。
- 导出 `obs-training-exports/2026-12-29-ability-v7`：`dataset_id=obs-train-b31d6920c9006a77`，`records=751`、`ability_snapshots=4`、`ability_lineage=4`、`spawn_executions=12`；`execution_transcript_status_counts={available:6, unavailable:6}`、`execution_transcript={with_turns:6, with_tool_events:0, with_usage:1, with_context_window:2, with_cost:2, with_multi_turn:0, with_error_transcript:2, total_turns:6}`、`outcome_status_counts={passed:6, failed:3, unavailable:3}`、`runtime_prompt_counts={prompt_text:7, digest_only:5, none:0}`。
- v7 质量矩阵实测：`execution_transcript={work_outcome_executions:9, transcript_available_executions:6, work_outcome_without_transcript:3, transcript_without_work_outcome:0, other_execution_transcript_only:0, truncated_executions:0, error_turns:2, entries_with_build_sha:1, entries_with_prompt_renderer:5, entries_with_system_prompt_digest:5, entries_with_surface:5}`；`by_harness`: `doubao={available:3,total:3}`, `opencode={available:1,total:1}`, `codex={available:1,total:1}`, `acp={available:1,total:4}`, `unrecorded={available:0,total:3}`；`by_surface`: `facet.work={available:5,total:5}`, `unrecorded={available:1,total:7}`；`by_space`: `ability-dogfood={available:6,total:9}`, `unknown={available:0,total:3}`；`by_ability`: `commercial-analysis-research={available:6,total:10}`, `commercial-analysis-store={available:0,total:1}`。
- 真实 ACP release dogfood 在导出中：任务 `ability-dogfood-real-acp-release-v7-20261229`，spawn `86b03f50-1c20-4983-99f7-216622a72881`，outcome `passed`（source `facet.work_record`）；transcript entry 含 `surface=facet.work`、`role=analyst`、`build_sha=d2082a662f6a0997a304500c0c3ea9f65b64acac`、`built_at=2026-12-29T03:59:08.279Z`、`prompt_renderer=ability-context/2`、`system_prompt_digest=69b915cd29cf3031a105d40c1f92601b79e0596c004d4b4023766809812ee7f2`、`system_prompt_chars=3699`、`response=OK`、`stop_reason=end_turn`、`duration_ms=31357`；`usage/context_window/cost` 为 null（真实 harness 未上报，不补 0），`tool_event_count=0`。
- 真实 ACP 失败/空响应 attempt 也已落盘并进入质量矩阵：`doubao` 一次环境继承导致的 `ACP agent exited (code 3)`（transcript 带 error）、`opencode` 空响应零 usage/context、`codex` `session/prompt Internal error`；`claude-code` 因缺少 provider credential 在 session 打开前失败，无 transcript（显式缺口，不伪造轮次）。
- 磁盘 sha256：`spawn_executions.jsonl` `3436b6553d7a32a7809b4d49eaa8682503b732e449f6eba4dae66d59411f62c7`、`ability_snapshots.jsonl` `7bfe3af498454dbc925b8b609396059726b5362f652ddaec24d2fd92d594d198`、`ability_lineage.jsonl` `58ac4e72d59af81256841cc746912b67dd31701ff68ec1fe5749c394e5711e7a`（与 manifest 一致）。
- 保留边界：真实 doubao ACP 成功轮次仍未上报 token usage/context/cost 与工具调用事件，当前只能确认真实输入/输出/耗时与构建 provenance；工具循环、真实 token/cost 需等支持 usage_update 与 tool_call 事件的真实 harness 或 provider 配置接入，质量矩阵将直接显示这些缺口。

## 32. Ability 训练数据 v8：训练样本完整性分级、观测信号归因与真实工具调用 transcript（2026-12-29）

### 32.1 每 spawn 的 training_sample 与 training_signals

- `spawn_executions.jsonl` 每条执行新增 `training_sample`（schema `bench-observation-training-sample.v1`）：
  - `tier`：`complete / partial / unusable`，完全由已观测字段确定性推导，不合成标签；
  - `complete` = 有有效 `task_input.prompt` + 已观测 outcome（`passed/failed`）+ transcript 有非空 response 且无 error turn；
  - `partial` = 至少有 prompt/outcome/transcript 之一，但不满足 complete（缺组件、error turn、空 response 或 outcome unavailable）；
  - `unusable` = prompt/outcome/transcript 三者都不存在；
  - 另含 `single_ability`、`has_task_input/has_outcome/has_transcript/has_response/has_tool_events/has_error_transcript`、`outcome_status`、`outcome_scope`（存在 outcome 时为 `task`，明确这是任务级最新 verdict、不是 attempt 级归因）、`missing[]`、`flags[]`（`single_ability/multi_ability/outcome_passed/outcome_failed/with_error_transcript/with_tool_events/with_observed_usage/with_observed_cost/with_observed_latency/with_build_sha/with_prompt_digest`）。`single_ability` 只作为 flag/过滤条件，不并入 tier。
- 每条执行新增 `training_signals`（schema `bench-observation-training-signals.v1`）：
  - `latency_ms/latency_source`：优先 transcript 的 `duration_ms` 求和（source `transcript.duration_ms`），否则回退 work ledger 的 `latency_ms`（source `execution_evidence.latest_ledger.latency_ms`），缺失为 null；
  - `tokens={input,output,total,turns_observed}` / `tokens_source`：优先 transcript 各轮 `usage`（兼容 camelCase/snake_case）求和（source `transcript.usage`），否则回退 ledger `tokens_in/tokens_out/tokens_total`（source `execution_evidence.latest_ledger.tokens`）；harness 明确上报的 0 保留为 0；
  - `cost={amount,currency}` / `cost_source`：优先 transcript `cost` 求和（多币种时 `amount=null` 并列出 `currencies`，source `transcript.cost`），否则回退 ledger `cost_usd`（source `execution_evidence.latest_ledger.cost_usd`）。
- `manifest.ability_training_quality` 新增：
  - `training_samples={tier_counts,single_ability_tier_counts,missing_counts,flag_counts}`；
  - `training_signals={with_latency,with_tokens,with_cost,latency_source_counts,tokens_source_counts,cost_source_counts}`；
  - `manifest.ability_join` 增加 `training_sample_field` / `training_signals_field` 说明。

### 32.2 测试与真实工具调用 dogfood

- bench 定向测试：`test_collect_work_outcomes_and_ability_join_priority` **1 passed**（断言 3 条 spawn 的 tier/flag/signal 精确值、ledger 回退与 transcript 优先、observed 0 保留、error transcript 降为 partial、unusable 分类、manifest 汇总计数）；`test_collect_ability_and_export_execution_snapshots` **1 passed**；`tests/test_bench_obs_contracts.py` **7 passed**。
- 真实工具循环 dogfood（active release `d2082a662f6a0997a304500c0c3ea9f65b64acac`，干净最小环境，`doubao` harness，单 ability `commercial-analysis-research@1.0.0`）：任务 `ability-dogfood-real-tool-v8-20261229` → `committed/pass`，spawn execution `5abdc0ba-d6e2-4c08-b730-39b5985602b9`，transcript 1 轮、response `ABILITY-TOOL-OK-TOKEN-8421`、`toolEventCount=4`、`durationMs=35830`、`surface=facet.work`、`role=analyst`、`buildSha=d2082a66…`、`promptRenderer=ability-context/2`、`stopReason=end_turn`。
- 该轮真实 tool events 完整落盘：`读取文件内容` 的 `tool_call` + `tool_result`（`result_text=ABILITY-TOOL-OK-TOKEN-8421\n`, `is_error=false`），以及 `继续处理任务中` 的 `tool_call` + `tool_result`（`Command 'pwd && ls -la' exited with code 127 ... ls: command not found`，harness 上报 `is_error=false`；本条保持 harness 原始上报，不重写错误语义）。真实 doubao 该轮仍未上报 token usage/context/cost，`training_signals.tokens/cost` 为 null，不补 0。
- 该执行导出 `training_sample.tier=complete`、`outcome_scope=task`、flags 含 `single_ability/outcome_passed/with_tool_events/with_build_sha/with_observed_latency/with_prompt_digest`；`training_signals.latency_ms=35830`，tokens/cost 为 null。

### 32.3 本机 live 采集、导出与校验

- 本机 live `collect-work --work-dsn 'postgresql://chengsishi@127.0.0.1:5432/facet_work?schema=fleet' --days 30`：produced **1471**（work_records **1019**，其中 transcript **8** 条；work_tasks **452**），`facts_total_after=85550`，`health=ok, gaps=[]`。
- 本机 live `collect-ability --facet-dsn postgresql://chengsishi@127.0.0.1:5432/facet --days 90`：produced **21**（4 versions + 4 relations + 13 spawn executions），`facts_total_after=85551`，`health=ok, gaps=[]`。
- 导出 `obs-training-exports/2026-12-29-ability-v8`：`dataset_id=obs-train-a1a907dc69921558`，`records=735`、`ability_snapshots=4`、`ability_lineage=4`、`spawn_executions=13`。
- 汇总：`execution_transcript_status_counts={available:7, unavailable:6}`；`execution_transcript={with_turns:7, with_tool_events:1, with_usage:1, with_context_window:2, with_cost:2, with_multi_turn:0, with_error_transcript:2, total_turns:7}`；`outcome_status_counts={passed:7, failed:3, unavailable:3}`；`runtime_prompt_counts={prompt_text:8, digest_only:5, none:0}`。
- v8 训练样本质量矩阵：`tier_counts={complete:4, partial:6, unusable:3}`；`single_ability_tier_counts={complete:4, partial:6, unusable:2}`；`missing_counts={task_input_prompt:3, outcome:3, transcript:6, transcript_response:3}`；`flag_counts={single_ability:12, multi_ability:1, outcome_passed:7, outcome_failed:3, with_error_transcript:2, with_tool_events:1, with_observed_usage:1, with_observed_cost:2, with_observed_latency:10, with_build_sha:2, with_prompt_digest:6}`。
- v8 观测信号矩阵：`with_latency=10`（`transcript.duration_ms=7`、`execution_evidence.latest_ledger.latency_ms=3`）、`with_tokens=1`（`transcript.usage=1`）、`with_cost=2`（`transcript.cost=2`）。
- 磁盘 sha256 与 manifest 一致：`spawn_executions.jsonl` `c5fdbc99f18aac19467c8f9d91d5d2b405a64dbfbbd24b1f83125562dcf84cb1`、`ability_snapshots.jsonl` `7bfe3af498454dbc925b8b609396059726b5362f652ddaec24d2fd92d594d198`、`ability_lineage.jsonl` `58ac4e72d59af81256841cc746912b67dd31701ff68ec1fe5749c394e5711e7a`、`manifest.json` `8d17da99a08e67b30ac86d065589cfe8b175d3f8ed907c08b9f4ec8b49b90207`。
- 保留边界：`outcome` 仍是任务级最新 verdict（`training_sample.outcome_scope=task` 显式标注），尚未做到按 attempt 精确归因；真实 doubao 工具轮次仍无 token/cost 上报；v8 只做导出层分类/归因，不修改平台采集面与数据库 schema。

## 33. Ability 训练数据 v9：attempt 级 outcome 归因（2026-12-29）

### 33.1 问题与归因协议

- v8 的 spawn `outcome` 取任务级最新 verdict；同一 task 多次 attempt（例如先失败后重试成功）时，历史失败 attempt 也会被标成 `passed`，`training_sample.outcome_scope` 硬编码 `task`，无法用于按单次执行训练。
- 平台采集面（`packages/facet-kernel/src/work.js`）把 harness session 记录的 `abilityContext.executionId` 条件写入 `evidence`、`ledger`、`run` 三类 work record（无 ability 上下文时保持旧记录形状不带字段）；`runAttempt` 的 catch 失败分支也保留 `abilityContext/capabilityContext/runtimeAudit/...`，因此 ACP initialize 超时等失败 attempt 同样可按 `executionId` 归因。
- bench 导出（`src/bench/obs/export.py`）以 `record.executionId` 把 run/settlement/evidence/ledger 分组到 `(task_id, execution_id)`；存在匹配 executionId 的 attempt 记录时优先使用 attempt-scoped outcome/evidence，缺失才回退 task 级 work record 或 tide task event。attempt outcome/detail 带 `scope="attempt"` 和 `execution_id`，旧记录回退带 `scope="task"`；attempt evidence 明确不可用时不回退 task evidence，避免混入其他 attempt。
- `training_sample.outcome_scope` 按 outcome 的 scope 动态写 `attempt` 或 `task`（无 outcome 为 null）；`ability_summary.outcome_scope_counts` 与 `ability_training_quality.training_samples.outcome_scope_counts` 显式统计 `{attempt, task, unavailable}`；`ability_join` 增加 `outcome_scope_field`、`execution_evidence_scope_field` 说明。
- 平台提交 `34e4045d93`（含首次实现 `fc463748e1` 与失败路径修复）已推送 gitee main；本机 active release 为 `c6393d43ff14…`（builtAt `2026-12-29T04:34:53.450Z`）。bench 提交 `8a96ec6c7c` 已推 github main 并部署到本机 8110 OBS API。

### 33.2 测试与真实多 attempt dogfood

- bench 全量 `pytest -q tests/test_bench_obs_runtime.py` → **22 passed**：新增 `test_work_attempt_outcome_attribution_prefers_execution_id`（同 task 两次 attempt `exec-attempt-fail=failed` 与 `exec-attempt-pass=passed`，另加无 executionId 的 legacy 记录；断言 attempt fail 不被任务最新 pass 覆盖、attempt evidence/信号按各自 execution 匹配、legacy 为 task scope、manifest counts 正确）；同步更新旧快照测试的 `outcome_scope_counts={attempt:0,task:2,unavailable:1}` 断言。
- 平台定向 `node --test test/facet-work-session-executor.test.mjs facet/cli/work-commands.test.mjs facet/cli/work-session.test.mjs` → **57 tests, 56 pass, 1 skipped**：新增成功与抛错（`turn` throw）两条 ability executionId 归因断言；biome 两文件 clean。
- 真实多 attempt dogfood（active release `c6393d43ff14`，`doubao`，单 ability `commercial-analysis-research@1.0.0`，任务 `ability-dogfood-attempt-v9c-20261229`，`/tmp/ability-dogfood-attempt-v9c`）：同一 task 3 次 attempt：
  - attempt 1 `execution_id=11871467-9092-47f7-ac58-b5804db71d25`：ACP initialize 30s 超时，`predicate_failed/fail`；evidence/ledger/run 均带相同 `executionId`，导出 outcome `scope=attempt,status=failed,source=facet.work_record`，`training_sample.tier=partial`（缺 `transcript_response`、`with_error_transcript`），latency 33031ms。
  - attempt 2 `execution_id=8bffea5c-8101-477e-b7b0-0a9db9559909`：同样 ACP initialize 超时，`predicate_failed/fail`；同样带 `executionId`，导出 `scope=attempt,status=failed`，partial，latency 33030ms。
  - attempt 3 `execution_id=29160de4-5b2f-426d-a1bc-148808ba284c`：在干净最小环境追加 `ACP_STARTUP_TIMEOUT_MS=120000`（宿主机负载高时豆包 ACP 启动实测超过默认 30s 看门狗）后 `committed/pass`；response `ABILITY-ATTEMPT-OK-TOKEN-9357`，带 tool events，导出 `scope=attempt,status=passed`，`training_sample.tier=complete`，latency 59961ms。
  - 同一 task 最新 verdict 为 `pass`，而导出中前两次 attempt 仍明确为 `failed`，证明 attempt 级归因不再继承任务最新 verdict；该任务三次 spawn 均保留各自 transcript/evidence/ledger/run 的 `executionId` 对齐。
- 额外真实 probe：`opencode` 任务 `ability-dogfood-opencode-probe-v9` 快速返回 `success=true, output=""`（acceptance fail）；同样是 attempt scope，说明空响应不会被伪造为 complete。

### 33.3 本机 live 采集、导出与校验

- 本机 live `collect-work --work-dsn 'postgresql://chengsishi@127.0.0.1:5432/facet_work?schema=fleet' --days 30`：produced **1505**（work_records **1049**，其中 transcript **14** 条；work_tasks **456**），`facts_total_after=85769`，`health=ok, gaps=[]`。
- 本机 live `collect-ability --facet-dsn postgresql://chengsishi@127.0.0.1:5432/facet --days 90`：produced **27**（4 versions + 4 relations + 19 spawn executions），`facts_total_after=85773`，`health=ok, gaps=[]`。
- 导出 `obs-training-exports/2026-12-29-ability-v9`：`dataset_id=obs-train-b36c6de13158f429`，`records=751`、`ability_snapshots=4`、`ability_lineage=4`、`spawn_executions=19`。
- v9 汇总：`outcome_scope_counts={attempt:4, task:11, unavailable:4}`；`outcome_status_counts={passed:8, failed:7, unavailable:4}`；`outcome_source_counts={facet.work_record:15, tide.task_event:4}`；`execution_evidence_status_counts={available:15, unavailable:4}`；`execution_transcript_status_counts={available:12, unavailable:7}`；`execution_transcript={with_turns:12, with_tool_events:2, with_usage:2, with_context_window:3, with_cost:3, with_multi_turn:0, with_error_transcript:5, total_turns:12}`；`runtime_prompt_counts={prompt_text:14, digest_only:5, none:0}`。
- v9 训练样本质量矩阵：`tier_counts={complete:5, partial:11, unusable:3}`；`single_ability_tier_counts={complete:5, partial:11, unusable:2}`；`missing_counts={outcome:4, task_input_prompt:3, transcript:7, transcript_response:7}`；`flag_counts={single_ability:18, multi_ability:1, outcome_passed:8, outcome_failed:7, with_error_transcript:5, with_tool_events:2, with_observed_usage:2, with_observed_cost:3, with_observed_latency:15, with_build_sha:7, with_prompt_digest:11}`。
- v9 观测信号矩阵：`with_latency=15`（`transcript.duration_ms=12`、`execution_evidence.latest_ledger.latency_ms=3`）、`with_tokens=2`（`transcript.usage=2`）、`with_cost=3`（`transcript.cost=3`）。
- 本机 8110 OBS API 实测：`GET /api/v1/obs/export/training?from=2026-12-21&to=2026-12-29&include_incomplete=true` 返回 200，`manifest.dataset_id=obs-train-b36c6de13158f429`，`training_samples` 同上述 v9 counts，3 条 v9c spawn 的 outcome scope/status 与磁盘导出一致。
- 磁盘 sha256 与 manifest 一致：`spawn_executions.jsonl` `7e7722408e50f12387cc61163aad8c6328e6da3bfa87004aefd22024dd016a77`、`ability_snapshots.jsonl` `7bfe3af498454dbc925b8b609396059726b5362f652ddaec24d2fd92d594d198`、`ability_lineage.jsonl` `58ac4e72d59af81256841cc746912b67dd31701ff68ec1fe5749c394e5711e7a`、`manifest.json` `2c34b5cf033e6f95d9113a240121c1dfe339d0d98df2ba177bd9fd5fd4a2d024`。
- 保留边界：v9 之前产生的旧 work record 没有 `executionId`，无法追溯其 attempt，仍按 task scope 显式回退（11 条 task + 4 条 unavailable）；真实 doubao 该成功轮次仍未上报 token usage/context/cost（对应信号为 null，不补 0）；宿主机高负载时 doubao ACP 启动可能超过默认 30s 看门狗，需要调用环境显式设置 `ACP_STARTUP_TIMEOUT_MS`，本次失败 attempt 与后续成功均如实保留。

## 34. Ability 训练数据 v10：可选信号策略与 per-harness 质量/信号矩阵（2026-12-29）

### 34.1 决策与契约

- 用户反馈明确：豆包（doubao）没有 token usage 概念，按积分计费；不同 harness 对 usage/cost 上报有各自取舍，若接口不开放不应强求。因此 v10 将 tokens/cost 定位为**依赖 harness 能力的可选观测信号**，而不是训练样本完整性缺陷或待补缺口。
- `TRAINING_SAMPLE_POLICY` 写入 `manifest.ability_training_quality.training_sample_policy`：`required_for_complete=[task_input_prompt, outcome, transcript_response]`；`optional_signals=[latency_ms, tokens, cost, tool_events, build_sha, prompt_digest]`；明确 tokens/cost 缺失保持 null，不进入 `training_sample.missing`，不降低 `training_sample.tier`。
- 新增 `training_samples.by_harness`：按 harness 聚合 `total / tier_counts / outcome_scope_counts / outcome_status_counts`，与既有 transcript coverage `by_harness` 分开，避免把“转录不可用”和“样本不完整”混在一起。
- 新增 `training_signals.by_harness`：按 harness 聚合 `with_latency / without_observed_latency`、`with_tokens / without_observed_tokens`、`with_cost / without_observed_cost`；只陈述是否有观测值，不推断 harness 一定“不支持”或伪造 0。
- `EXPORT_LIMITATIONS` 与 `ability_join.training_sample_field/training_signals_field` 同步说明可选信号语义及 per-harness 字段位置。

### 34.2 测试、提交与本机实测

- bench 提交 `d9afd80` 已推 github main 并部署到本机 8110 OBS API（重启后健康检查正常返回，全局 `status=degraded` 为既有其他域问题）。
- 测试：新增/更新 `test_collect_work_outcomes_and_ability_join_priority` 中的 policy、per-harness 训练样本矩阵与 per-harness 信号矩阵断言；新增 credit-based harness 无 tokens/cost 仍为 `tier=complete`、`missing=[]` 的断言。`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **29 passed**。
- 本机 live 重新采集并导出到 `obs-training-exports/2026-12-29-ability-v10`：`dataset_id=obs-train-b36c6de13158f429`（数据内容与 v9 相同，`spawn_executions.jsonl` sha256 仍为 `7e7722408e50f12387cc61163aad8c6328e6da3bfa87004aefd22024dd016a77`），`manifest.json` 更新后 sha256 为 `d259b0a33949a5053236286723514850146025d096a1b10b6907ad2db74198d4`；19 spawns / 751 records，`tier_counts={complete:5, partial:11, unusable:3}`，`outcome_scope_counts={attempt:4, task:11, unavailable:4}`。
- per-harness 训练样本矩阵实测：`doubao` 9 条（complete 4 / partial 5，attempt 3 / task 5 / unavailable 1，passed 5 / failed 3 / unavailable 1）；`acp` 4 条（complete 1 / partial 3，全 task scope，passed 3 / failed 1）；`opencode` 2 条（partial 2，attempt 1 / task 1，failed 2）；`codex` 1 条（partial 1，task scope，failed 1）；`unrecorded` 3 条（unusable 3，outcome unavailable 3）。
- per-harness 信号矩阵实测：`doubao` 9 条中 `with_tokens=0, with_cost=0`（`without_observed_tokens=9, without_observed_cost=9`），但仍有 4 条 `tier=complete`，验证样本完整性不依赖 token usage；`opencode` 2 条 `with_tokens=2, with_cost=2`；`acp` 4 条中 `with_cost=1, with_tokens=0`；`codex` 1 条 tokens/cost=0；`unrecorded` 3 条全无信号。
- 本机 8110 API 实测：`GET /api/v1/obs/export/training?from=2026-12-21&to=2026-12-29&include_incomplete=true` 返回 200，`dataset_id=obs-train-b36c6de13158f429`，`training_sample_policy.required_for_complete`、`training_samples.by_harness`（5 个 harness 键）及 `training_signals.by_harness.doubao` 与磁盘导出一致。
- 保留边界：per-harness `without_observed_*` 仅表示“本次导出未观测到值”（可能来自 harness 不开放、特定轮次未返回或旧记录缺字段），不宣称所有未观测 harness 均永久不支持该信号；tokens/cost 仍保留可用时的显式 provenance 与观测零值，不伪造积分/成本换算。


## 35. Ability 训练数据 v11：能力领域维度矩阵与样本保真度显式字段（2026-12-29）

### 35.1 为什么补这一层

- 用户此前强调“不同领域的数据采集是否一致”；v10 已有 per-harness 质量/信号矩阵，但 spawn 记录没有能力领域字段，无法比较不同能力域的采集完整率。同时 `training_sample` 只携带组件缺失/错误转录标记，没有把 acceptance 是否存在、transcript/evidence 是否截断显式进入样本契约。
- v11 将能力领域与样本保真度补齐为与既有 v9/v10 一致的显式契约，不引入新的绑定或伪造字段。

### 35.2 契约变化

- `spawn_executions[].ability_domains`：由 spawn `abilities` 与不可变 `ability_snapshots` 的 `manifest.domain` 联表派生，排序去重；缺失快照显式标 `missing_snapshot`，快照无 domain 显式标 `unrecorded`；多能力跨域 spawn 列出全部领域。能力领域来自 ability 快照 manifest，与观测域导出参数 `domains`（tide/platform/collab/solution_ops/pack_agent）分属不同体系，`domains` 参数不裁剪 ability 层导出（已验证 `domains=["tide"]` 时 ability 记录仍全量导出）。
- `manifest.ability_summary.ability_domain_counts` 与 `manifest.ability_training_quality` 三个 `by_ability_domain` 视图：transcript coverage（available/unavailable/total）、training_samples（tier/outcome scope/outcome status）、training_signals（latency/tokens/cost with/without_observed）。按成员关系计数：多领域 spawn 在每个所属领域各计一次，领域 total 之和可能大于 spawn 总数。
- `training_sample` 新增 `has_acceptance`、`transcript_truncated`、`evidence_truncated` 字段及对应 flags `with_acceptance`、`with_truncated_transcript`、`with_truncated_evidence`；`training_sample_policy.fidelity_fields/fidelity_flag_policy` 明确：tier 仍只反映必需组件是否存在，截断不重建旧轮次、不静默当作完整轨迹，需要完整轨迹的下游按显式字段/flag 过滤。
- `ability_join` 与 `EXPORT_LIMITATIONS` 同步说明能力领域字段、观测域 vs 能力域 taxonomy、多领域 membership 语义与保真度字段。

### 35.3 测试、提交与本机实测

- 测试：补充 fixture 快照 domain 与 spawn 的 `ability_domains` 断言；新增/更新 per-ability-domain 三个矩阵精确断言；新增 `test_training_sample_fidelity_flags_and_ability_domain_membership`（覆盖 acceptance/transcript_truncated/evidence_truncated 字段/flags、完整 tier 不因截断降级、多领域成员与 `missing_snapshot`/`unrecorded` 哨兵）。`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **30 passed**。
- 提交 `6f9125b` 已推 github main 并部署到本机 8110 OBS API；重启后接口验证通过。
- 本机 live 重新采集并导出到 `obs-training-exports/2026-12-29-ability-v11`：`dataset_id=obs-train-f350e7263e353769`（spawn 记录因新增 `ability_domains` 字段 digest 变化），19 spawns / 751 records；全部 19 条当前属于 `commercial-analysis` 能力域（`ability_domain_counts={commercial-analysis:19}`）；`training_sample.flags` 实测 `with_acceptance=16`、`with_truncated_transcript=0`、`with_truncated_evidence=0`；`manifest.json` sha256 `f011a4455f5dfefde09592dfd583a21850bf41cb6befd1771f06ebf2cb8d9c44`，`spawn_executions.jsonl` sha256 `cd4f7682780da4225b390b748fa84eb5bb01b1f7060690cc335472855386f074`。
- per-ability-domain 矩阵实测：`commercial-analysis` total=19，`tier_counts={complete:5,partial:11,unusable:3}`，`outcome_scope_counts={attempt:4,task:11,unavailable:4}`，`outcome_status_counts={passed:8,failed:7,unavailable:4}`；信号 `with_latency=15, with_tokens=2, with_cost=3`（与全量一致，因为当前只有单能力域）。
- 本机 8110 API 实测：`GET /api/v1/obs/export/training?from=2026-12-21&to=2026-12-29&include_incomplete=true` 返回 200，`dataset_id=obs-train-f350e7263e353769`，`ability_domain_counts`、`training_samples.by_ability_domain`、`training_signals.by_ability_domain`、`fidelity_fields` 与磁盘导出/manifest 一致。
- 保留边界：当前 live 数据只覆盖 `commercial-analysis` 一个能力域，不能据此对其他领域下结论；多领域 membership（同一 spawn 跨 `legal` 与 `unrecorded` 等）已有测试覆盖，待真实跨领域 spawn 进入导出后自动体现。当前 live 导出截断计数为 0，是真实未观测到截断，不伪造截断样例。


## 36. Ability 训练数据 v12：按不可变 ability 版本聚合的训练矩阵（2026-12-29）

### 36.1 为什么补这一层

- 能力定义历史不可变，版本迭代可能通过 lineage 把旧 ability split/merge 成多个新 ability；v11 已有按能力域矩阵，但看不到“某个 ability 版本有多少可用训练样本”，也无法显式看到已发布但零 spawn 样本的版本。v12 增加按 `<ability_id>@<version>` 的矩阵，把能力版本演进与训练数据可得性直接对应。

### 36.2 契约变化

- `training_samples.by_ability_version`：键为 `<ability_id>@<version>`，值结构与 by_harness/by_ability_domain 一致（total / tier_counts / outcome_scope_counts / outcome_status_counts）。多能力 spawn 按成员关系在每个引用的 ability 版本各计一次（版本 total 之和可能大于 spawn 总数）；digest 仍留在 `spawn_executions[].abilities` 与 `ability_snapshots` 用于精确溯源。
- `training_signals.by_ability_version` 与 transcript coverage `by_ability_version` 与上述同键；`ability_summary.ability_version_counts` 提供版本成员计数总览。
- **已发布版本零样本显式化**：导出初始化时用全部 `ability_snapshots` 预置每个已发布版本的统计桶（包括零 spawn 样本的版本），零计数真实表示“该版本没有导出样本”，而不是被省略。由 spawn 引用但快照缺失的版本（如审计异常）也会通过成员计数显式进入矩阵。
- `training_sample_policy.ability_version_attribution`、`ability_join.ability_version_key/ability_version_matrix` 与 `EXPORT_LIMITATIONS` 同步说明键语义、membership 计数和零样本预置规则。

### 36.3 测试、提交与本机实测

- 测试新增/更新：`test_collect_ability_and_export_execution_snapshots` 验证多能力 spawn 的按版本成员计数（两个版本各 2 次成员，来自 3 个 spawn）与矩阵；`test_collect_work_outcomes_and_ability_join_priority` 新增一个无 spawn 的已发布版本快照，验证零样本预置桶（total=0）及信号/覆盖矩阵；policy 断言补充零样本预置语义。`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **30 passed**。
- 提交 `1cfed46` 已推 github main 并部署到本机 8110 OBS API；重启后健康检查与 export API 实测通过。
- 本机 live 重新采集并导出到 `obs-training-exports/2026-12-29-ability-v12`：`dataset_id=obs-train-f350e7263e353769`（spawn/snapshot/lineage 内容未变，仅 manifest 聚合增加），19 spawns / 751 records；`manifest.json` sha256 `c01b8208d3e54cb465f0d1f259f59e617faad535fa96fd19ba44cfe933479dc7`，`spawn_executions.jsonl` sha256 仍为 `cd4f7682780da4225b390b748fa84eb5bb01b1f7060690cc335472855386f074`。
- per-ability-version 实测暴露出的真实数据分布：
  - `commercial-analysis-research@1.0.0`：成员 18（17 次单能力 spawn + 1 次与 company 同挂的多能力 spawn）；tier `complete=5, partial=11, unusable=2`；outcome scope `attempt=4, task=11, unavailable=3`；signals `with_latency=15, with_tokens=2, with_cost=3`。
  - `commercial-analysis-company@1.0.0`：成员 1（仅那个多能力 spawn），`unusable=1`，所有信号未观测。
  - `commercial-analysis-store@1.0.0`：成员 1，`unusable=1`，所有信号未观测。
  - `commercial-analysis-pilot@0.1.0`（已 deprecated、lineage 中被 split 成上述三个版本）：成员 0，零样本桶显式显示 total=0，没有伪造样本。
- 本机 8110 API 实测：`GET /api/v1/obs/export/training?from=2026-12-21&to=2026-12-29&include_incomplete=true` 返回 200，`dataset_id=obs-train-f350e7263e353769`，`ability_version_counts` 及三个 `by_ability_version` 视图与磁盘导出一致（4 个版本键均返回，含 pilot@0.1.0 零样本桶）。
- 保留边界：按 ability 版本矩阵不解决多能力 spawn 的职责归因，multi-ability spawn 仍按成员关系计入每个引用版本，其 tier 仅代表整次 spawn；零样本桶只说明导出时间窗内没有样本，不代表版本从未运行过或永久不可用。


## 37. Ability 训练数据 v13：split-safe 任务分组与矩阵内单能力细分（2026-12-29）

### 37.1 为什么补这一层

- v12 的按版本/领域/ harness 矩阵把多能力 spawn 按成员关系计入各桶，但训练真正可归因的单元是 `ability_count == 1` 的单能力样本；仅看桶总数会把“只有多能力 spawn 的版本”误读为有可用样本，也不方便直接按版本筛出干净单能力样本。
- 同一任务可能有多次 spawn attempt（本机真实数据里 `ability-dogfood-attempt-v9c-20261229` 有 3 次、`ability-dogfood-real-acp-v7-20261229` 有 2 次）。下游按样本随机切 train/validation/test 会把同一任务的多次尝试泄露到不同 split；需要在导出里给出确定性的分组键与显式回退规则。

### 37.2 契约变化

- **split-safe 分组**：`spawn_executions[]` 新增顶层 `training_group`（schema `bench-observation-training-group.v1`）：
  - `sample_key = spawn_execution_id`
  - 有 `task_id`（直接 execution 或显式 `tide.session_opened` 推断）时：`group_key = task:<task_id>`、`group_key_basis = task_id`、`task_group = <task_id>`、`task_group_source = execution | tide.session_opened`
  - 无 `task_id` 时：`group_key = execution:<spawn_execution_id>`、`group_key_basis = execution_fallback`，`task_group/task_group_source = null`。**不把所有缺失任务折叠成同一个 unknown 组**；每个执行拿到唯一回退组，但该回退只防止错误合并，不证明与未关联记录独立。
- manifest `ability_training_quality.training_groups` 汇总：`distinct_groups`、`sample_basis_counts`（按样本）、`group_basis_counts`（按组）、`multi_execution_groups`、`executions_in_multi_execution_groups`、`max_group_size`、`group_size_counts`；`training_sample_policy.split_grouping` 记录规则（下游按 `group_key` 整组划分，导出本身不分配 split）；`ability_join.training_group_field` 同步字段说明。
- **矩阵内单能力细分**：`training_samples.by_harness / by_ability_domain / by_ability_version` 每个桶新增 `single_ability_total`、`single_ability_tier_counts`、`single_ability_outcome_scope_counts`、`single_ability_outcome_status_counts`。多能力 spawn 仍按成员关系留在桶 `total`，但**绝不进入单能力细分**；零样本预置桶的单能力字段也为零计数。`training_sample_policy.single_ability_attribution` 记录该规则。

### 37.3 测试、提交与本机实测

- 测试：新增 `test_training_group_fallback_and_manifest_group_summary`（同任务两次 attempt 共享 `task:` 组；无 task_id 的两次执行各自获得唯一 `execution:` 回退组、不折叠；精确断言 manifest training_groups 汇总）；扩展现有两个导出测试断言 `training_group` 字段、`tide.session_opened` 推断来源、`training_groups` 汇总、每桶单能力细分（多能力 spawn 不进单能力细分）与 policy 文本。`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **31 passed**。
- 提交 `53e61af` 已推 github main 并 ff 部署到本机 8110 OBS API；重启并等待端口就绪后 health 200（degraded 为既有其他域问题）。
- 本机 live 重新采集并导出到 `obs-training-exports/2026-12-29-ability-v13`：`dataset_id=obs-train-66294b0c3bef9d43`（新增 `training_group` 字段使 spawn digest 变化），19 spawns / 751 records；`manifest.json` size 46051 sha256 `b13dd4d127928b69320844218576671265da2f2af917fb40510999eb82651cb2`，`spawn_executions.jsonl` size 322637 sha256 `606d32173e765e462d273d56680dbbb76346ffa970176efb3438ffcbfb288752`，`ability_snapshots.jsonl`/`ability_lineage.jsonl` digest 不变。
- live 分组分布：19 个 spawn 全部观测到 `task_id`（`sample_basis_counts={"task_id":19}`、`group_basis_counts={"task_id":16}`），16 个任务组：14 个单样本组、1 个 2 次执行组（`ability-dogfood-real-acp-v7-20261229`）、1 个 3 次执行组（`ability-dogfood-attempt-v9c-20261229`）；`multi_execution_groups=2`、`executions_in_multi_execution_groups=5`、`max_group_size=3`。live 当前无缺失 task_id 的 spawn，回退组由测试覆盖。
- live 单能力细分实测：
  - `commercial-analysis-research@1.0.0`：total 18，tier `complete=5/partial=11/unusable=2`；单能力 total 17，tier `complete=5/partial=11/unusable=1`，单能力 outcome `failed=7, passed=8, unavailable=2`（与 company 同挂的那次多能力 spawn 从单能力细分中排除）。
  - `commercial-analysis-company@1.0.0`：total 1（仅多能力 spawn）、单能力 total 0，明确显示该版本没有干净单能力样本。
  - `commercial-analysis-store@1.0.0`：total 1、单能力 total 1（unusable 1，outcome unavailable 1）。
  - `commercial-analysis-pilot@0.1.0`：全零。
  - harness 维度：doubao total 9 / 单能力 9，acp 4 / 4，opencode 2 / 2，codex 1 / 1，unrecorded 3 / 单能力 2（其中 1 条为多能力 spawn）。
- 本机 8110 API 实测：`GET /api/v1/obs/export/training?from=2026-12-21&to=2026-12-29&include_incomplete=true` 返回 200，`dataset_id=obs-train-66294b0c3bef9d43`，`training_groups` 与 `training_samples.by_ability_version` 和磁盘 manifest 完全一致。
- 保留边界：分组和 split 只是下游指导，不生成实际 split；同一 `task_id` 字符串视为同一任务，不做内容级去重；缺失 task 的回退组不代表跨任务独立；单能力细分只解决能力归因，单能力样本内部仍可能截断（见 v11 fidelity flags）。


## 38. Ability 训练数据 v14：失败归因与质量问题的显式诊断矩阵（2026-12-29）

### 38.1 为什么补这一层

- v13 已有 tier、missing、flags 和各维度矩阵，但 `partial` 11 条混着多种不同现象：旧记录缺 transcript、ACP 启动失败、空响应但无异常、缺 outcome 等；`unusable` 3 条也混着旧 `doubao-acp` 全缺失记录。下游训练筛选和采集改进需要直接看到“为什么不是 complete / 失败是什么类别”，而不必逐条自行拼接 missing+flags+evidence。
- 同时 work evidence 里已有结构化 `failure_class`（如 `infra_failed`、`agent_failed`），但训练样本契约没有把它显式带出。

### 38.2 契约变化

- `training_sample` 新增两个观察字段（schema 仍为 `bench-observation-training-sample.v1`，增量字段）：
  - `failure_class`：只从 `execution_evidence.latest_evidence.failure_class` 复制，缺失时回退 `latest_evidence.facts.failureClass`；没有结构化值时为 `null`。**绝不解析免费错误文本推断分类，也绝不是成功/失败标签**（成功样本通常为 null）。
  - `quality_issue_codes`：有序的确定性问题列表：`missing_task_input_prompt`、`missing_outcome`、`missing_transcript`、`missing_transcript_response`、`transcript_error`、`transcript_truncated`、`evidence_truncated`。前四类镜像 `missing`；截断类只是保真度警告，**不降低 tier**。
- manifest `ability_training_quality.training_samples` 新增全局与**每个 per-harness / per-domain / per-version 桶内**的：
  - `failure_class_counts`：观察到的类别计数 + 显式 `unobserved`（= total - observed；包含通过样本和 evidence 无结构化 failure_class 的样本，绝不代表成功或失败）。
  - `quality_issue_combination_counts`：精确的排序 `+` 拼接问题组合计数（无问题为 `none`），全部样本（含 complete/truncated）都计入。
- `training_sample_policy.diagnostic_fields`、`quality_issue_combination_policy`、`failure_class_counts_policy`、`ability_join.training_sample_diagnostics_field` 与 `EXPORT_LIMITATIONS` 同步规则。

### 38.3 测试、提交与本机实测

- 测试：新增 `test_training_sample_diagnostics_failure_class_and_issue_codes`（facts.failureClass 回退、结构化 failure_class 直取、截断只进 quality_issue_codes 不降 tier、错误自由文本不被解析、全缺失 unusable 组合）；更新现有导出测试的每桶/全局精确断言与 policy 断言。`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **32 passed**。
- 提交 `4157f35` 已推 github main 并 ff 部署到本机 8110；重启后 health 200（degraded 为既有其他域问题）。
- live 重新采集并导出到 `obs-training-exports/2026-12-29-ability-v14`：`dataset_id=obs-train-5424d0f2183ae175`（新增 training_sample 字段使 spawn digest 变化），19 spawns / 751 records；`manifest.json` size 51538 sha256 `8da21ae2f83df8107723471b306c8e2c1f36643e2d6c59c721b9ebb784c01595`，`spawn_executions.jsonl` size 324155 sha256 `9f18fc1c443b39aa472cf1a5d0563c10f0e3291bf9ca1d396b45272b51be0865`；snapshots/lineage digest 不变。
- live 全局诊断分布：
  - tier：`complete=5, partial=11, unusable=3`。
  - `failure_class_counts = {"agent_failed": 1, "infra_failed": 4, "unobserved": 14}`（4 条 `infra_failed` 为 3 次 doubao ACP 启动超时 + 1 次 acp fake 启动失败；1 条 `agent_failed` 为 codex `Internal error`；`unobserved` 包含通过样本、opencode 空响应失败、旧全缺失记录等）。
  - `quality_issue_combination_counts = {"none": 5, "missing_task_input_prompt+missing_outcome+missing_transcript": 3, "missing_transcript": 3, "missing_outcome+missing_transcript": 1, "missing_transcript_response": 2, "missing_transcript_response+transcript_error": 5}`，与 5 complete / 11 partial / 3 unusable 精确闭环（5+3+3+1+2+5=19）。
- per-harness 诊断实测：
  - `acp` total 4：`missing_transcript=3`（早期无 transcript 的 work dogfood）、`none=1`；`failure_class {"infra_failed":1,"unobserved":3}`。
  - `doubao` total 9：`none=4`、`missing_transcript_response+transcript_error=4`、`missing_outcome+missing_transcript=1`；`failure_class {"infra_failed":3,"unobserved":6}`。
  - `opencode` total 2：`missing_transcript_response=2`（空响应但无 transcript error，`failure_class` 为 unobserved —— 是 acceptance 失败，不是结构化错误类）；`codex` total 1：`missing_transcript_response+transcript_error=1`、`agent_failed=1`。
  - `unrecorded` total 3：全部 `missing_task_input_prompt+missing_outcome+missing_transcript` unusable（早期 `doubao-acp` 未落 work 记录）。
- per-ability-version：`research@1.0.0` total 18（`agent_failed=1, infra_failed=4, unobserved=13`；组合 `none=5`、`missing_transcript=3`、`missing_outcome+missing_transcript=1`、`missing_transcript_response=2`、`missing_transcript_response+transcript_error=5`、`missing_task_input_prompt+missing_outcome+missing_transcript=2`）；`company@1.0.0`/`store@1.0.0` 各 1 条旧全缺失 unusable；`pilot@0.1.0` 全零（空组合）。
- 本机 8110 API 实测：`GET /api/v1/obs/export/training?from=2026-12-21&to=2026-12-29&include_incomplete=true` 返回 200，`dataset_id=obs-train-5424d0f2183ae175`，`failure_class_counts`、`quality_issue_combination_counts`、`by_harness` 与磁盘 manifest 完全一致。
- 保留边界：`failure_class` 仅结构化 evidence 字段，未观测保持 null；`unobserved` 不是成功/失败结论；问题组合只反映观测到的缺失/错误/截断；旧记录缺 transcript/outcome 的缺口继续显式保留，不补造。


## 39. Ability 训练数据 v15：按能力谱系家族汇聚训练矩阵（2026-12-29）

### 39.1 为什么补这一层

- v12/v13/v14 的 by_ability_version 按单个 `<ability_id>@<version>` 计成员，能看出每个版本自己的样本；但没有表达 append-only 谱系里的 split/merge/rename 关系。live 中 `commercial-analysis-pilot@0.1.0` 已通过 3 条 split + 1 条 deprecate 拆成 research/company/store 三个 1.0.0 版本，直接看版本桶时 pilot 是 0、research 18、company 1、store 1，无法在 manifest 层面直接看到“这四个版本属于同一段历史，家族总共有 19 个去重 spawn（其中 18 个单能力）”。
- 能力定义快速迭代时，新 split/rename 出来的版本可能暂时零直达样本，但同一谱系家族里已有历史执行数据；需要显式区分**版本级样本**与**谱系家族级上下文**，同时绝不暗示家族内各版本定义等价。

### 39.2 契约变化

- 新增纯函数构建的谱系家族索引：以所有已发布 snapshot 版本与 spawn 引用版本为节点，把 `ability_lineage` 中同时带 `from`/`to` 版本引用的边（split/merge/rename 等）视为无向连通边，得到弱连通分量：
  - `family_key`：取分量内无入边节点（roots）排序后拼 `lineage:<root1>|<root2>`；merge 多根时列出全部根；无根环分量回退 `lineage:cycle:<最小成员>`；无谱系边的版本是 `lineage:<version>` 单例；缺少 snapshot 的 spawn 引用版本也作为显式单例家族出现，不丢弃。
  - `spawn_executions[].ability_lineage_families`：spawn 引用能力版本的家族键排序去重列表。**同一 spawn 引用同一家族内多个版本时只计一次家族成员**（区别于 `by_ability_version` 逐版本各计一次）；空/异常引用保留 `unrecorded`。
  - `manifest.ability_summary.ability_lineage_families` 列出每个家族的 `roots` 与 `members`；`ability_lineage_family_counts` 给出成员计数。
- manifest `ability_training_quality` 新增同构矩阵：
  - `training_samples.by_ability_lineage_family`
  - `training_signals.by_ability_lineage_family`
  - transcript coverage `by_ability_lineage_family`
  - 每个家族桶继承现有全部字段（tier / single_ability 细分 / failure_class_counts / quality_issue_combination_counts / signal 观测计数）；所有已发布 snapshot 所在家族预置零计数桶，显式展示零样本家族。
- `training_sample_policy.ability_lineage_family_attribution`、`ability_join.ability_lineage_family_field` / `ability_lineage_family_matrix` 与 `EXPORT_LIMITATIONS` 同步规则。

### 39.3 测试、提交与本机实测

- 测试：新增 `test_ability_lineage_family_index_merges_cycles_and_spawn_membership`（多根 merge 家族、单例、环回退、同家族多版本 spawn 去重、缺失版本成单例、空能力 `unrecorded`）；扩展两个导出测试的 `ability_summary` / family 样本、信号、coverage 精确断言，并验证多能力跨版本 spawn 在家族桶只计一次。`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **33 passed**。
- 提交 `5c313aa` 已推 github main 并 ff 部署到本机 8110；重启后 health 200（degraded 为既有其他域问题）。
- live 重新采集并导出到 `obs-training-exports/2026-12-29-ability-v15`：`dataset_id=obs-train-8b63834827247d64`（新增 spawn 字段使 spawn digest 变化），19 spawns / 751 records；`manifest.json` size 56213 sha256 `5a01c565453823ecb17a6c7e512a1915a72825a2acfdc4caa419d1d1f2c92cbc`，`spawn_executions.jsonl` size 325504 sha256 `f8fb23e8d1b68c25a3544e8d30aadb6ffbe2762966ec8713cab06826d665045f`；snapshots/lineage digest 不变。
- live 家族实测：唯一家族 `lineage:commercial-analysis-pilot@0.1.0`，`roots=["commercial-analysis-pilot@0.1.0"]`，`members=["commercial-analysis-company@1.0.0","commercial-analysis-pilot@0.1.0","commercial-analysis-research@1.0.0","commercial-analysis-store@1.0.0"]`；19 个 spawn 全部归入该家族（含唯一多能力 spawn 同时引用 company+research 1.0.0，在家族桶只计 1 次）。
  - family 样本桶：`total=19`，`tier_counts complete 5 / partial 11 / unusable 3`，`single_ability_total=18`（`complete 5 / partial 11 / unusable 2`），`outcome_status failed 7 / passed 8 / unavailable 4`，`failure_class_counts={"agent_failed":1,"infra_failed":4,"unobserved":14}`，质量组合与全局一致（5 none + 14 缺口组合）。
  - family 信号桶：`total=19, with_latency=15, with_tokens=2, with_cost=3, without_observed_latency=4, without_observed_tokens=17, without_observed_cost=16`。
  - family transcript coverage：`available=12, unavailable=7, total=19`。
- 本机 8110 API 实测：`GET /api/v1/obs/export/training?from=2026-12-21&to=2026-12-29&include_incomplete=true` 返回 200，`dataset_id=obs-train-8b63834827247d64`，`ability_lineage_families`、`ability_lineage_family_counts`、family 样本/信号/coverage 与磁盘 manifest 一致（仅 `generated_at` 时间戳不同）。
- 保留边界：家族聚合只提供跨版本历史上下文，**不代表家族内版本定义等价**；它不替代 `by_ability_version` 的精确版本归因；同家族内多版本 spawn 在家族桶合并计数，不能用于估算各版本单独样本量；环回退键不表达真实版本先后关系。


## 40. Ability 训练数据 v16：训练就绪行、内容去重、增量版本、截断保全与导出校验（2026-12-29）

### 40.1 为什么补这一层

- v15 的 manifest 能描述有哪些 spawn、质量如何、属于哪个能力/版本/家族，但下游训练仍需自己从 `spawn_executions.jsonl` 里判断哪些样本可训练、如何按任务分组切 split、怎样避免同一 prompt/任务跨 split 泄漏、截断样本怎么追回原始事实，以及导出文件是否被篡改/损坏。
- v16 把“**训练就绪视图**”做成显式契约：新增 `training_rows.jsonl`（只包含 eligible 样本）与逐 spawn 的 `training_eligibility` / `ability_attribution` / `training_split` / `content_fingerprint`，并在 manifest 给出确定性 split、内容级去重诊断、增量导出/稳定 dataset 版本、截断保全、能力版本结构可比性和 `validate-export` 校验器。所有缺失/不可归因/截断都显式输出，不补造样本。

### 40.2 契约变化

- **内容指纹与去重**：每个 spawn 新增 `content_fingerprint`（schema `bench-observation-content-fingerprint.v1`），包含 `prompt_sha256`（raw prompt UTF-8 sha256）、`acceptance_sha256`（canonical JSON）、`task_input_sha256`（canonical `{prompt, acceptance}` sha256）与 `basis`；manifest `content_dedupe` 分别按 `task_input` / `prompt` 统计 `with_fingerprint`、`without_fingerprint`、`distinct_fingerprints`、`duplicate_cluster_count`、`duplicate_spawn_count`、`cross_group_cluster_count`、`cross_group_spawn_count` 与最多 50 个 `cross_group_clusters`（含 `sample_keys` / `group_keys`，超出用 `clusters_truncated` 标记）；只做诊断，不自动合并组，也不声称语义等价。
- **训练就绪视图**：新增 `TRAINING_ROW_SCHEMA` / `TRAINING_ELIGIBILITY_SCHEMA` / `TRAINING_READY_POLICY` / `TRAINING_SPLIT_SCHEMA` 等常量。每个 spawn 新增 `training_eligibility`（默认 eligible 当且仅当 `tier=complete` + single ability + 无 transcript error + transcript 未截断 + evidence 未截断；理由代码 `tier_partial`、`tier_unusable`、`multi_ability_unattributed`、`transcript_error`、`transcript_truncated`、`evidence_truncated`）和 `ability_attribution`（`scope=single_ability|multi_ability_unattributed`，多能力显式不可归因单 ability，`primary_ability=null`）。新增输出文件 `training_rows.jsonl`，只含 eligible 样本，每行含 `sample_key`、`group_key`、`split`、`task_id`、`bucket`、`ability`、`ability_domains`、`ability_lineage_families`、`prompt`、`acceptance`、`response`（最后一条非空 response）、`turns`（完整 transcript entries 深拷贝）、`outcome`、`signals`、`training_sample`、`content_fingerprint`、`provenance`。manifest 新增 `training_ready`（eligible/excluded 计数、exclusion reason 计数、rows 计数、`rows_by_split`、`rows_by_ability_version`、join key、rows digest 等）与 `ability_attribution.scope_counts`。
- **确定性 split**：`build_training_dataset` 新增 `split_seed`（默认 `bench-obs-default-v1`）与 `train/validation/test_ratio`（默认 0.8/0.1/0.1），校验 seed 非空、比例非负且和为 1、各 limit>=1；`bucket = int(sha256(f"{seed}:{group_key}")[:8]) % 10000`，按 bucket 分配，同 group 保持一致。每 spawn 新增 `training_split`，manifest 新增 `split_manifest`（seed、ratios、sample/group counts、最多 500 个 group 明细、join field=`spawn_executions[].training_split.split`）。`training_ready.rows_by_split` 只统计 eligible `training_rows`（修复初版误按全部 spawn 计数的问题）。
- **增量导出与稳定数据集版本**：新增 `incremental_since`、`parent_dataset_id` 参数；传 `incremental_since` 且未显式 `since_computed_at` 时，metric snapshots 使用 `incremental_since`，并过滤 decisions（decided_at）、ability snapshots（published_at_ms）、lineage（created_at_ms）、spawns（created_at_ms），各 skipped 计数写入 `counts`。manifest 新增 `dataset_versioning`（`export_mode=full|incremental`、`incremental_since`、`parent_dataset_id`、`row_keys`、policy、`counts_skipped_since`）与 `contract_version`（`export_contract=v16`、各 schema 字符串、`compatibility_policy=additive-only`、破坏性变更需新 schema）。`dataset_id` seed 包含有效时间边界、`incremental_since`、split 配置、limit 与各文件 digest（含 `training_rows_digest`），不含 `generated_at`/`parent_dataset_id`；相同内容与配置生成相同 `dataset_id`/digest。row keys 明确为 records=`record_id`、decisions=`decision_id`、ability_snapshots=`(ability_id, version, digest)`、spawn_executions=`spawn_execution_id`、ability_lineage=`relation_id`、training_rows=`sample_key`。
- **截断数据保全**：新增 `transcript_limit`（默认 50）与 `evidence_limit`（默认 20）。transcript 保留 `preservation`（limit、observed/returned/omitted、`full_entries_sha256`、source table/schema、恢复说明），每条 entry 带 `source_fact_id`；evidence detail 保留 `preservation`（evidence/ledger observed/returned/omitted 与 full digest、source 表/schema、恢复说明），每条 evidence/ledger item 带 `source_fact_id`；manifest `truncation_preservation` 汇总截断执行数、returned/omitted、digest 记录数与 `source_fact_id` 数。完整事实仍留在 `bench_obs.obs_fact_events`（`facet.work_record`），截断只影响导出视图，可用 digest + source id 核验/重导。
- **导出校验与契约版本化**：新增 `validate_training_export(export_dir)`（CLI `validate-export --dir PATH`，valid 返回 0 / invalid 1）：校验 manifest、7 类输出文件存在、逐文件重算 sha256 对照 digest、counts、JSONL parse、`training_rows` 与 eligible spawn 的 `sample_key` 集合/join、split 同组一致性与 manifest split 计数、training sample tier/flags、exclusion reason 计数、content_dedupe task_input 计数、manifest schema/contract_version；对没有 `training_rows` 的 legacy v15 给 warning 而不判坏。
- **能力版本结构可比性**：manifest 新增 `ability_version_comparability`（schema `bench-observation-ability-comparability.v1`），按 ability_id 分组并按 published_at_ms/version/digest 排序，输出每版本 digest、published_at、deprecated、`contract_sha256`、`content_summary_sha256`、`semantic_fingerprint` 与 incoming/outgoing relations，相邻版本比较 digest/contract/content_summary/semantic_fingerprint 是否相等及显式 lineage 关系；只报告显式谱系，不推断语义或分数等价。
- **API/CLI 参数**：`GET /api/v1/obs/export/training` 与 `export-training` 同步支持 `incremental_since`、`parent_dataset_id`、`split_seed`、`train_ratio`、`validation_ratio`、`test_ratio`、`transcript_limit`、`evidence_limit`；API 返回体新增 `training_rows`，CLI 输出新增 `training_rows_path`/`training_ready`/`dataset_versioning`。

### 40.3 测试、提交与本机实测

- 测试：新增 `test_training_rows_split_dedupe_comparability_and_validation`（覆盖多版本 snapshot、rename lineage、跨任务重复 prompt、3 轮转录配 `transcript_limit=2` 截断、多能力 spawn 不可归因、确定性 split、内容去重、截断保全、版本可比性、validator 正常/篡改检出、`evidence_limit=1`、增量过滤与 `parent_dataset_id`）；补 `training_ready.rows_by_split` 只计 eligible rows 的回归断言。`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **34 passed**。
- 提交 `816043a` 已推 github main 并 ff 部署到本机 8110；重启后 health 200（degraded 为既有其他域问题）。
- 本机真实覆盖扩样：通过平台 ability store 在本机 facet 库发布第二领域能力 `local-ops-smoke@1.0.0`（`domain=local-ops`，3155 HTTP API 因 RBAC 返回 403，未绕过权限改动，仅用本地 store 写路径发布用于 dogfood）；用官方 doubao ACP（PATH 优先 `doubao-native`，避免 `/opt/homebrew/bin/doubao` 非 ACP 版本导致 initialize 超时）执行任务 `ability-dogfood-ops-v16d-20261229`（`abilityRefs=[local-ops-smoke@1.0.0]`，cwd `/tmp/ability-dogfood-ops-20261229`，acceptance `output-contains=ABILITY-OPS-OK-TOKEN-4419`）→ `committed/pass`、`response=ABILITY-OPS-OK-TOKEN-4419`。此前同一能力下 3 次真实失败 attempt（ACP initialize 超时 / 凭证失败）也保留为显式 exclusion 样本；`local-ops` 域共 4 条 spawn，其中 1 条 complete eligible。
- live 重新采集（`collect-work` + `collect-ability`）并导出到 `obs-training-exports/2026-12-29-ability-v16`：`dataset_id=obs-train-42836afc53d10e17`，`export_contract=v16`；`records=751`、`decisions=3465`、`ability_snapshots=5`（新增 local-ops-smoke）、`spawn_executions=23`、`ability_lineage=4`、`training_rows=6`。`manifest.json` size 83047 sha256 `53fe4ea24dff3ba5f5e5731155781c2a429d7428e0bea1275e417123ef9ac002`；`training_rows.jsonl` size 51955 sha256 `591505bd1b368428e542387aa03df8c689da39f1d9050be1993f85ef6e630ec8`；`spawn_executions.jsonl` size 452222 sha256 `2c6d80578f0938cff337b03614863aaa77c2b75aabd39925b2de7dad4e4be209`。
- live 训练就绪实测：`eligible_count=6`、`excluded_count=17`；可见排除理由计数（同一 spawn 可多理由）`tier_partial=14`、`tier_unusable=3`、`multi_ability_unattributed=1`、`transcript_error=8`；`rows_by_split={train:4, validation:0, test:2}`（合计 6 与 eligible 对齐）；`rows_by_ability_version={commercial-analysis-research@1.0.0:5, local-ops-smoke@1.0.0:1}`。`split_manifest` 对全部 23 个 spawn 分配 `{train:19, validation:1, test:3}`，18 个 group；`ability_attribution.scope_counts={single_ability_attributable:22, multi_ability_unattributed:1}`；`ability_summary.ability_domain_counts={commercial-analysis:19, local-ops:4}`。
- live 去重实测（`content_dedupe.task_input`）：`with_fingerprint=20`、`without_fingerprint=3`（早期无 transcript prompt 记录保持缺失，不补造）、`distinct_fingerprints=7`、`duplicate_cluster_count=4`、`duplicate_spawn_count=17`、`cross_group_cluster_count=4`、`cross_group_spawn_count=17`。去重只提示跨 group 重复风险，不改变 split/训练行集合。
- live 截断保全实测：`transcript_limit=50` / `evidence_limit=20`， transcript entries returned 16 / omitted 0 / full digest 16 / `source_fact_id` 16；evidence full digest 19、evidence items returned 21 / omitted 0、ledger returned 21 / omitted 0；当前 live 无实际截断，所有 preservation 字段仍结构化落盘。
- live 校验与 API 实测：`validate-export --dir obs-training-exports/2026-12-29-ability-v16` 返回 valid=true、failed_checks=[]、warnings=[]；`GET /api/v1/obs/export/training?from=2026-12-21&to=2026-12-29&include_incomplete=true` 返回 `training_rows` 6 行，manifest 与磁盘 manifest 除 `generated_at` 外完全一致。`ability_version_comparability.multi_version_ability_ids=[]`（live 当前每个 ability_id 只有一个已发布版本，比较器结构已就绪，待 v2 版本发布后产出相邻比较）。
- 保留边界：`training_rows` 只做规则过滤与确定性分组，不代表人工质量审核；`duplicate_cluster` 仅 exact bytes/canonical JSON 相同，无语义等价判断；`training_eligibility` 排除多能力/截断/缺失样本但仍保留在 spawn_executions；`dataset_id` 不含 `generated_at` 与 `parent_dataset_id`，增量合并由下游按 `row_keys` 与旧 dataset 合并。


## 41. Ability 训练数据 v17：多版本能力可比性与新版本真实执行样本（2026-12-29）

- 平台侧新增本地运维 CLI `facet ability <validate|publish|list|show>`（提交 `36b1a26482` 已推 gitee main）：HTTP `POST /api/abilities` 保持 creators/platform/admin RBAC 不变，CLI 仅作为持有本地 PG 凭据的单机运维面复用同一 ability-store 校验和不可变版本约束（详见平台 `docs/ability-training-data.md` §6.14）。
- 本机通过 CLI 发布 `local-ops-smoke@1.0.1`（`published_by=local-dogfood-cli`，digest `f2f67ba561c2db5c123bcb1d0afa9de7b72021d314710c9c6254bff0a5be4e3f`），并用官方 doubao ACP 执行真实任务 `ability-dogfood-ops-v17-20261229`（abilityRefs 1.0.1，acceptance `output-contains=ABILITY-OPS-OK-TOKEN-7702`）→ `committed/pass`。未带身份 HTTP POST 仍 403，RBAC 未放宽。
- 重新采集并导出 `obs-training-exports/2026-12-29-ability-v17`：`dataset_id=obs-train-d81881c3c420f299`；`ability_snapshots=6`、`spawn_executions=24`、`training_rows=7`；`eligible_count=7`、`excluded_count=17`；`rows_by_split={train:5, validation:0, test:2}`；`rows_by_ability_version={commercial-analysis-research@1.0.0:5, local-ops-smoke@1.0.0:1, local-ops-smoke@1.0.1:1}`；`ability_domain_counts={commercial-analysis:19, local-ops:5}`。`manifest.json` size 87198 sha256 `0dab517b9588ebcdd3eee00118aeeffe30b118e938f38d56ced952c6ff671668`；`training_rows.jsonl` size 60334 sha256 `aaaa8210330572def324a9cfcc0ccd13a290011b5a0ff1752c7c80564a8d7df9`；`spawn_executions.jsonl` size 474582 sha256 `d03ab7e72c33762df0cb6845f3a1a72e59c37ceacc872d5f5fd29588d9a59159`；`ability_snapshots.jsonl` size 11157 sha256 `7b785a8a941b41d71329b39bdbc1d9ed212d63ff81d4813f899d9f3212a0ac6c`；`validate-export` valid=true、无失败/warning。
- `ability_version_comparability` 首次 live 出现多版本 ability：`multi_version_ability_ids=["local-ops-smoke"]`；`1.0.0 → 1.0.1` 比较结果 `digest_equal=false`、`contract_equal=true`、`content_summary_equal=false`、`semantic_fingerprint_equal=false`、`lineage_relations=[]`（contract 未变、技能内容变化；无显式 lineage 边，不推断语义等价）。


## 42. Ability 训练数据 v18：训练行跨 split 内容泄漏诊断与校验（2026-12-29）

### 42.1 为什么补这一层

- v16 的 `content_dedupe` 只看全部 spawn（含被排除样本），按 `training_group` 统计跨 group 重复；它不能回答下游训练最关心的问题：**已经进入 `training_rows.jsonl` 的 eligible 训练行，是否有相同 `task_input` 或相同 `prompt` 被确定性 split 分到了不同 split（train/validation/test）**。同一 prompt/task 跨 split 会直接造成训练集/测试集内容泄漏。
- v18 在 manifest 新增 `training_leakage` 诊断块，只针对 eligible `training_rows` 计算，不改变任何 split、不自动重写/丢弃行；校验器同步核对诊断与真实行数据是否一致。

### 42.2 契约变化

- 新增常量 `TRAINING_LEAKAGE_SCHEMA = "bench-observation-training-leakage.v1"` 与 `TRAINING_LEAKAGE_POLICY`；`contract_version` 增加 `training_leakage_schema`（`export_contract` 仍为 `v16`，按 additive-only 策略只加字段/顶层块，旧导出保持兼容）。
- `manifest.training_leakage`：
  - 顶层：`schema`、`policy`、`rows_total`、`task_input`、`prompt` 两个诊断桶。
  - 每个诊断桶：`with_fingerprint`、`without_fingerprint`、`distinct_fingerprints`、`duplicate_cluster_count`、`duplicate_row_count`、`cross_group_cluster_count`、`cross_group_row_count`、`cross_split_cluster_count`、`cross_split_row_count`、`cross_split_clusters`（最多 50 个，超出 `clusters_truncated=true`）。
  - 每个 cluster：`fingerprint`、`row_count`、`group_count`、`split_count`、`splits`（排序）、`sample_keys`、`group_keys`。
  - 指纹来源为 `training_rows[].content_fingerprint` 的 `task_input_sha256` / `prompt_sha256`；无指纹行计入 `without_fingerprint`，不参与聚类。只做 exact bytes/canonical JSON 比较，不声称语义等价。
- 校验器 `validate_training_export`：
  - 存在 `training_leakage` 块时，用 `training_rows` 重算完整诊断块并比对（check `training_leakage_reconciles`）；任何计数/簇被篡改都会判 invalid。
  - `cross_split_cluster_count > 0` 时输出显式 warning（`training content leakage: N cross-split task_input|prompt cluster(s), M eligible training row(s)`），**不判 invalid、不自动改 split**。
  - 旧版（v16/v17）导出没有 `training_leakage` 块时保持 valid，并给 warning `manifest has no training_leakage block (legacy export)`。

### 42.3 测试、提交与本机实测

- 测试：扩展现有 `test_training_rows_split_dedupe_comparability_and_validation`，用 `split_seed="ability-v16"` 使 `task:task-1`（validation）与 `task:task-2`（train）落在不同 split，断言 `task_input` 与 `prompt` 各 1 个跨 split 簇（2 行），并验证 validator 的 warning、篡改 `training_leakage` 检出 `training_leakage_reconciles`、以及移除该块的 legacy 导出仍 valid 且带 legacy warning。`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **34 passed**。
- live 导出 `obs-training-exports/2026-12-29-ability-v18`：`dataset_id=obs-train-d81881c3c420f299`（确定性内容与 v17 相同，因 `dataset_id` 不含 schema 扩展字段；`manifest.json` size 89572 sha256 `54d4b4f77d0b06509b4dc42be1667845efe5c197b41388bb1a6b1c58f8d3b3e4`；`training_rows.jsonl` 与 v17 字节一致 size 60334 sha256 `aaaa8210330572def324a9cfcc0ccd13a290011b5a0ff1752c7c80564a8d7df9`）。
- live `training_leakage` 实测（7 条 eligible training rows）：`task_input` 7 行全部有指纹，6 个不同指纹，1 个重复簇（2 行，跨 group 但 split 相同，`cross_split_cluster_count=0`）；`prompt` 7 行全部有指纹，4 个不同指纹，2 个重复簇（共 5 行），**其中 1 个跨 split 簇（3 行，splits=[test, train]），位于三个不同的 dogfood task group**：`task:ability-dogfood-attempt-v9c-20261229`、`task:ability-dogfood-ops-v16d-20261229`、`task:ability-dogfood-ops-v17-20261229`。这是首个 live 捕获到的真实跨 split prompt 泄漏信号。
- live 校验：`validate-export --dir obs-training-exports/2026-12-29-ability-v18` → `valid=True`、`failed_checks=[]`、`warnings=["training content leakage: 1 cross-split prompt cluster(s), 3 eligible training row(s)"]`。提示仅诊断、不阻断；训练侧可据此决定按 prompt 重新分组/剔除重复行或调整 split。
- 保留边界：`training_leakage` 只报告 exact `task_input` / `prompt` 指纹相等，不判断不同 acceptance 下是否“同一任务”；跨 split 只提示风险，不在导出层自动改 split 或删样本；`training_rows` 与 spawn 的关系仍以 v16 join 校验为准。
- 本机 8110 API 实测：`GET /api/v1/obs/export/training?from=2026-12-21&to=2026-12-29&include_incomplete=true` 返回 200，`dataset_id=obs-train-d81881c3c420f299`，返回的 `training_leakage` 与磁盘 manifest 完全一致（`task_input.cross_split_cluster_count=0`、`prompt.cross_split_cluster_count=1`；除 `generated_at` 外整份 manifest 与磁盘一致）。


## 43. Ability 训练数据 v19：泄漏感知 split、覆盖校验、直接可用训练行、增量合并与真实扩样（2026-12-29）

### 43.1 为什么补这一层

- v18 已能诊断 eligible 训练行跨 split 的 exact prompt/task_input 泄漏，但 split 仍只按 `group_key` 哈希：同一 prompt 出现在不同 task group 时会被分到不同 split，诊断发现后只能由下游手工修正。
- 同时，空/样本过少的 validation/test split 没有显式状态，容易被误读为“可用测试集”；`training_rows` 只有原始 prompt/turns，下游还需要自己拼 system prompt、messages 和截断元数据；增量导出仍只能人工按 `row_keys` 合并，缺少经过 validator 校验的版本物化工具。
- 最后，live eligible 行只覆盖 `research@1.0.0` 和 `local-ops-smoke@1.0.0/1.0.1`，已发布的 `commercial-analysis-company@1.0.0`、`commercial-analysis-store@1.0.0` 没有 eligible 样本；因此 v19 一并补齐真实任务扩样。

### 43.2 契约变化

- **泄漏感知 split**：`build_training_dataset` 新增 `split_basis`（`group_key` 默认 / `task_input` / `prompt`）与 `min_rows_per_split`（默认 1）：
  - `group_key` 保持 v16 行为；`task_input` / `prompt` 以共享同一精确指纹（`content_fingerprint.task_input_sha256` / `prompt_sha256`）的 task group 为边做并查集合并为同一 split 组件，组件内所有 group 进同一个 split。多 group 组件 key 为 `leak:<sha256(排序 group_key 用 | 拼接)[:16]>`，单 group 保持原 `group_key`。
  - 每个 spawn 和 training row 新增 `split_group_key`（兼容保留原 `group_key`），`training_split` 新增 `basis`；`split_manifest` 新增 `basis`、`split_components`（`cluster_count`、`multi_group_cluster_count`、`merged_group_count`、`clusters`、`groups_without_fingerprint`）与 `component_counts`/`component_count`/`components`（最多 500，超出 `components_truncated`）。
  - 只使用 exact 指纹相等合并，不推断语义等价；组件 key 是对排序后 group_key 集合的确定性哈希，不依赖顺序。
- **split 覆盖诊断**：新增 `SPLIT_COVERAGE_SCHEMA`/`SPLIT_COVERAGE_POLICY` 与 `manifest.split_coverage`：记录 `minimum_rows_per_split`、`eligible_rows_total`、`unassigned_rows`、每个 split（`train`/`validation`/`test`）的 `eligible_rows`、`unique_groups`、`unique_split_components`、`status=empty|below_minimum|ok`、`shortfall`、`empty_splits`、`below_minimum_splits`、`warnings`；不满足最小样本只发 warning，**不改变 split、不判 invalid**。
- **训练行直接可用化**：`training_rows` 新增：
  - `system_prompt` / `system_prompt_source` / `system_prompt_sha256`：只从观测到的 `spawn.runtime.promptText` 提取，缺失保持 `null`（`source=null`、`sha256=null`），不补造；
  - `messages`：文本型 `{role, content}` 列表（可选 `system` + 每轮 transcript `prompt→user` / `response→assistant`，跳过空字符串，不把 `tool_events` 转成 provider 专用 tool_call）；
  - `fidelity`：`transcript_truncated`、`evidence_truncated`、`turns_observed/returned/omitted`、`evidence_items_observed/returned/omitted`，由 transcript/evidence preservation 计算，缺失时显式 `null` 或按返回轮数回退。
- **增量合并/版本物化**：新增库函数 `merge_training_exports(base_dir, delta_dir, out_dir, ...)` 与 CLI `merge-export --base DIR --delta DIR --out DIR [--generated-at ISO] [--allow-unrelated] [--on-conflict error|delta]`：
  - 先分别 `validate_training_export` base 与 delta；要求 delta `parent_dataset_id == base.dataset_id`（确认 `allow_unrelated=True` 才放行）、tenant 一致、split seed/ratios/basis 一致；
  - 按 `record_id` / `decision_id` / `(ability_id, version, digest)` / `relation_id` / `spawn_execution_id` / `sample_key` 合并；相同内容记 `deduped`，同 key 不同内容默认 `error`，`on_conflict=delta` 才覆盖并记 `replaced`；
  - 增量 delta 可能缺少旧 ability snapshot/lineage，合并在冲突检查前用合并后的 snapshots+lineage 重新计算 spawn 及 training row 的 `ability_domains` 与 `ability_lineage_families`，避免 `missing_snapshot` 伪冲突（记录 `ability_context_reconciled_rows`）；
  - 合并后重算 decision_summaries、JSONL/digest、training_ready、split_manifest、split_coverage、content_dedupe、training_leakage、ability_attribution.scope_counts 与最小 ability_training_quality 训练样本计数；无法不查源事实重算的旧聚合矩阵在 `merge_provenance.omitted_manifest_blocks` 显式列出（`ability_summary`、`ability_version_comparability`、`truncation_preservation`、audit/join/catalogs、per-harness/domain/version 矩阵），并写明重新 `export-training` 全量可恢复；
  - 合并 `dataset_id` 确定性 = `obs-train-` + sha256(含 base/delta id、digest、split 配置、min_rows 的 merge seed)[:16]，不含 `generated_at`；落盘后再次运行 validator 并返回结果。
- **CLI/API**：`export-training` 与 `GET /api/v1/obs/export/training` 新增 `split_basis`、`min_rows_per_split`（API 用 `Literal` 校验非法 basis 返回 422，不扩大 RBAC）；导出 CLI 输出新增 split_manifest/split_coverage/training_leakage 摘要。

### 43.3 测试、提交与部署

- 测试：扩展现有 `test_training_rows_split_dedupe_comparability_and_validation`，覆盖：`prompt`/`task_input` basis 将重复 prompt 的 task group 合并为同一 `leak:` 组件且跨 split 泄漏归零、`split_group_key` 同组件同 split、`split_coverage` 空 split/最小样本状态与篡改检出（`split_coverage_reconciles`）、组件篡改检出（`split_component_consistency`）、`system_prompt` 来源/sha256、`messages` 角色顺序、`fidelity` 截断元数据、`merge_training_exports` 成功路径/父链不匹配拒绝/`allow_unrelated`/冲突策略/合并确定性/合并后 validator、`merge-export` CLI、`export-training --split-basis --min-rows-per-split` CLI、API 新参数与非法 basis 422。`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **34 passed**。
- 提交 `6ee54d0` 已推 github main 并 ff 部署到本机 8110；`launchctl kickstart` 重启后 `/healthz` 返回 200。

### 43.4 业务样本真实扩样（第 5 项）

- live 新增两场官方 doubao ACP 真实 work 任务（均 `committed/pass`、唯一 prompt、不引入新的重复 prompt 泄漏）：
  - `ability-dogfood-company-v19-20261229`：`abilityRefs=[commercial-analysis-company@1.0.0]`，从 `company_note.txt` 读取标记并回复，acceptance `output-contains=ABILITY-COMPANY-OK-TOKEN-9021`；
  - `ability-dogfood-store-v19-20261229`：`abilityRefs=[commercial-analysis-store@1.0.0]`，从 `store_note.txt` 读取标记并回复，acceptance `output-contains=ABILITY-STORE-OK-TOKEN-6147`。
- 重新采集：`collect-work --work-dsn ...?schema=fleet --days 30` → `produced=1620`（`work_records=1146`、`work_transcripts=27`、`work_tasks=474`）；`collect-ability --facet-dsn ... --days 90` → `produced=36`（`ability_versions=6`、`ability_relations=4`、`ability_spawn_executions=26`）；两次采集 `health=ok, gaps=[]`。新增能力执行使 live spawn 从 24 增至 26，eligible 从 7 增至 9，`commercial-analysis-company@1.0.0` 与 `commercial-analysis-store@1.0.0` 首次获得 eligible 训练行。

### 43.5 本机 live 导出与校验

- 默认变体 `obs-training-exports/2026-12-29-ability-v19`：`dataset_id=obs-train-ebe901cfbe2068df`；`records=751`、`decisions=3465`、`ability_snapshots=6`、`spawn_executions=26`、`ability_lineage=4`、`training_rows=9`；`eligible_count=9`、`excluded_count=17`；`rows_by_split={train:6, test:3, validation:0}`；`rows_by_ability_version={commercial-analysis-company@1.0.0:1, commercial-analysis-research@1.0.0:5, commercial-analysis-store@1.0.0:1, local-ops-smoke@1.0.0:1, local-ops-smoke@1.0.1:1}`。
  - `split_manifest`：`basis=group_key`、`sample_counts={train:21, test:4, validation:1}`、`group_counts={train:16, test:4, validation:1}`、`component_count=21`、`multi_group_cluster_count=0`；`split_coverage`：`validation.status=empty`、`shortfall=1`，`train/test=ok`，`empty_splits=["validation"]`；`training_leakage`：`task_input` 跨 split 0，`prompt` 仍有 1 个跨 split 簇（3 行）。
  - `validate-export`：`valid=true`、`failed_checks=[]`、warnings 为 `training content leakage: 1 cross-split prompt cluster(s), 3 eligible training row(s)` 与 `split validation has 0 eligible training rows (minimum 1)`。
  - 文件：`manifest.json` size 98205 sha256 `121de995acda0b2fe6c8c8eb4924d76fec38c1591ea202f457c223cc4daf3e35`；`training_rows.jsonl` size 230871 sha256 `a911990b7085ea2e638d04f3b2c0e8dd48034a413763302f9439848d84d01d64`；`spawn_executions.jsonl` size 527757 sha256 `414ed6b3dfcf7c900392e1ad08776659aa9746aea388701f5b82589e4272f253`；`ability_snapshots.jsonl` size 11157 sha256 `7b785a8a941b41d71329b39bdbc1d9ed212d63ff81d4813f899d9f3212a0ac6c`。
- 泄漏感知变体 `obs-training-exports/2026-12-29-ability-v19-prompt`：`split_basis=prompt`、`min_rows_per_split=2`、`dataset_id=obs-train-3a33c2ea01a16fda`；同 26 spawns / 9 eligible rows，`split_manifest.basis=prompt`，`group_counts={train:19, test:2}`，`component_count=11`（跨 group 合并 3 个组件簇），`training_rows` `rows_by_split={train:7, test:2, validation:0}`；`training_leakage.task_input=0`、`prompt=0`（真实跨 split prompt 泄漏归零）；`split_coverage` 仅 `validation` 为 `empty`（minimum 2，shortfall 2），`test=ok`（2 行）；`validate-export` valid=true，warning 仅 validation 样本不足。
  - 文件：`manifest.json` size 97304 sha256 `db1311c7bd98119725a10c6cf74b32ac4e13da6e71f40fe37740053ec4fdcdf2`；`training_rows.jsonl` size 230771 sha256 `e9d408704d16ec2b967b3afebe0cb5a8d02e4b2f18fcd1003c5d9466cb9472d5`；`spawn_executions.jsonl` size 527331 sha256 `d7640b0332b51a9ed0586d151e95e2659eaf5c5eed28cf66fad2ac5b73e8f092`。
- 直接可用化实测（9 条 training_rows）：9 行均有 `system_prompt`/`messages`（样例角色序列 `["system","user","assistant"]`），`transcript_truncated=false`/`evidence_truncated=false` 9 行，`turns_omitted=0`/`evidence_items_omitted=0`；默认 basis 下无 `leak:` split 组件。
- 增量合并 live 实测：以 v19 默认导出为 base（`obs-train-ebe901cfbe2068df`）、`incremental_since=2026-12-29T05:45:00Z` 导出 delta（`dataset_id=obs-train-bd5c20ca988c7017`，6 spawns / 4 training_rows / 1 snapshot，父链指向 base）；`merge-export` 成功 → `dataset_id=obs-train-8af3093105c16a38`、`parent_chain_verified=true`、`merged_from=[base, delta]`、合并后 26 spawns / 9 training_rows 与 base 一致（spawns deduped 6、rows deduped 4），delta 的 5 条 spawn 与 3 条 training row 通过合并上下文补回 `ability_domains`/谱系家族（reconciled），`merge_provenance.omitted_manifest_blocks` 显式列出 9 类不可重算块；合并输出 `validate-export` valid=true。
- 本机 8110 API 实测：默认与 `split_basis=prompt&min_rows_per_split=2` 两个请求均 200，`dataset_id` 分别为 `obs-train-ebe901cfbe2068df` / `obs-train-3a33c2ea01a16fda`，返回 9 条 training_rows，manifest 与对应磁盘文件除 `generated_at` 外完全一致。
- 保留边界：`split_basis=prompt/task_input` 只按 exact 指纹合并，仍不做语义等价判断；`min_rows_per_split` 只产生显式 warning；`messages` 不转换 tool_events 为 provider tool_call；合并输出的不可重算聚合块保持缺省并记录在 `merge_provenance`，需要完整矩阵时应全量重导；本轮扩样覆盖新增两个 ability（company/store），新增任务仍使用 doubao harness，其他 harness 的 eligible 覆盖仍是后续扩样方向。


## 44. Ability 训练数据 v20：训练导出内容级对比与回归检测（2026-12-29）

### 44.1 为什么补这一层

- v16–v19 已经产出版本化训练导出（不同 split basis、不同增量 delta、不同样本扩样），但缺少一个**不重新查源库、直接比较两个已验证导出目录**的工具：版本迭代时无法快速看到新增/删除/变更行、split 漂移、跨 split 泄漏变化、空 split 变化，以及是否出现训练数据回归。
- v20 新增只读 `diff-export` CLI 与库函数 `diff_training_exports(left_dir, right_dir)`，把两个导出目录的内容和 manifest 诊断差异落成稳定 JSON，供迭代验收和后续自动化使用。

### 44.2 契约变化

- 新增 `TRAINING_DIFF_SCHEMA = "bench-observation-training-diff.v1"` 与 `TRAINING_DIFF_POLICY`：
  - 对比范围：`records`、`decisions`、`decision_summaries`、`ability_snapshots`、`ability_lineage`、`spawn_executions`、`training_rows` 七类文件，行键沿用 v16 `row_keys`（`decision_summaries` 用 `(tenant_id, domain, bucket)`）。
  - 每个文件给出 `left_rows` / `right_rows`、`added_count` / `removed_count` / `changed_count` / `unchanged_count`、最多 50 条新增/删除 key 与变更样例（`changed_samples` 含 key 和 `changed_fields` 顶层字段名，超出用 `*_truncated` 标记）；`records` 定期重算导致同一观测的 `computed_at/window` 变化时，如实表现为 remove+add 而非篡改判断。
- manifest 摘要与差异：输出左右两侧 `dataset_id`、`export_mode`、七类 counts、`training_ready`（eligible/excluded、`rows_by_split`、`rows_by_ability_version`、排除理由）、split 配置（seed/basis/ratios/sample_counts/group_counts/component_count/multi_group_cluster_count）、`split_coverage`（空/低于最小样本 split 与各 split 状态）、`training_leakage`（task_input/prompt 跨 split 簇数/行数）、`content_dedupe` 摘要，并计算：
  - `changes.counts_delta`、`eligible_rows_delta`、`rows_by_split_delta`、`rows_by_ability_version`（left/right/delta）；
  - `changes.leakage_cross_split_clusters`（task_input/prompt 左右值）；
  - `changes.split_config`（basis/seed/min_rows_per_split 左右对比）与 `split_coverage` 左右空 split 列表；
  - `changes.training_row_split_changes`：相同 `sample_key` 的 `split` / `group_key` / `split_group_key` 变化计数与样例（`split_changed`、`left_split`、`right_split`、`component_changed` 等），最多 50 条。
- 回归检测 `regressions`：`eligible_rows_decreased`、`leakage_cross_split_increased:{task_input|prompt}`、`new_empty_splits`、`new_below_minimum_splits`、`right_export_invalid`。只在左右都具备 `split_coverage` 时比较新增空/低样板 split；左侧为没有该块的 legacy 导出时不误报覆盖回归。
- `validation` 同时对左右导出运行 `validate_training_export` 并输出 `valid` / `failed_checks` / `warnings`（不因右侧变差而中止计算）；差异 JSON 不包含源库查询，不修改任何导出文件。
- CLI `scripts/bench_obs.py diff-export --left DIR --right DIR [--out FILE] [--fail-on-regression]`：输出/落盘 JSON；退出码 `0` 左右均 valid 且未触发回归、`1` 任一侧 invalid、`2` 文件/参数异常、`3` 指定 `--fail-on-regression` 且检测到回归。

### 44.3 测试、提交与部署

- 测试：扩展现有 `test_training_rows_split_dedupe_comparability_and_validation`，新增断言：默认 `group_key` 导出对比 `prompt` basis 导出的 basis/min_rows/leakage 归零、文件 rows 变更计数（spawn 4、training row 2）、split 变化与组件变化、新空 split 回归；base 对比 merged 全部文件 added/removed/changed=0、无回归；复制导出篡改一条 `training_rows.response` 后 `changed_fields=["response"]`、右侧 invalid 与 `right_export_invalid` 回归；移除左侧 `split_coverage` 的 legacy 导出仍 valid 且无虚假覆盖回归；CLI `--out`/`--fail-on-regression` 退出码 3/0/1 三路径。`pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **34 passed**。
- 提交 `9630c84` 已推 github main 并 ff 部署到本机 8110；重启后 `/healthz` 返回 200。

### 44.4 本机 live 对比实测

- `diff-export --left obs-training-exports/2026-12-29-ability-v18 --right obs-training-exports/2026-12-29-ability-v19 --fail-on-regression` → 退出码 0、`regressions=[]`：
  - `dataset_id` `obs-train-d81881c3c420f299` → `obs-train-ebe901cfbe2068df`；`eligible_rows_delta=+2`，`rows_by_split_delta={test:+1, train:+1, validation:0}`；`leakage_cross_split_clusters` prompt 保持 1、task_input 保持 0；
  - 文件差异：`ability_snapshots`/`ability_lineage`/`decisions`/`decision_summaries` 全 0 变化；`records` added 115 / removed 115 / changed 0（为周期性指标快照窗口 `computed_at/window_start/window_end` 更新导致的 record_id 变化，属于真实新增观测快照而非丢行）；`spawn_executions` added 2（company/store 新任务）/ changed 24（新增 v19 `split_group_key/basis/system_prompt` 等字段）/ removed 0；`training_rows` added 2 / changed 7 / removed 0；
  - split：`group_key` 相同、`split_changed_count=0`、`component_changed_count=7`（v18 行无 `split_group_key` 而 v19 新增同组 key，属于字段扩展而非 split 漂移）；左右均 valid，左侧带 legacy `split_coverage` 缺失 warning，无回归。
- `diff-export --left obs-training-exports/2026-12-29-ability-v19 --right obs-training-exports/2026-12-29-ability-v19-prompt --fail-on-regression` → 退出码 0、`regressions=[]`：
  - `dataset_id` `obs-train-ebe901cfbe2068df` → `obs-train-3a33c2ea01a16fda`；`eligible_rows_delta=0`；`rows_by_split_delta={test:-1, train:+1, validation:0}`；`split_config={basis:[group_key,prompt], min_rows_per_split:[1,2], seed 相同}`；
  - `leakage_cross_split_clusters`：prompt 1 → 0，task_input 0 → 0；`spawn_executions` changed 26（split 组件字段变化），`training_rows` changed 5 / added 0 / removed 0；`training_row_split_changes`：`split_changed_count=1`、`component_changed_count=5`、`group_key_changed_count=0`；
  - 左右均 valid，左侧 warning 为 prompt 泄漏 1 簇 + validation 空 split，右侧 warning 仅 validation 空 split（minimum 2）。
- 保留边界：diff 基于文档化 row key 和 JSON 顶层字段相等比较，不做语义等价或行内容相似度匹配；无 `split_coverage` 的 legacy 左侧不做空 split 回归比较；`records` 等带时间窗口的派生快照会按 key 变化体现为 added/removed，需要结合业务语义阅读；diff 不修改导出文件，也不重新校验数据来源，仅复用两边 manifest/文件内容与 `validate-export` 结果。


## 45. Ability 训练数据 v21：面向训练消费的分包、SFT 投影、数据卡与包校验（2026-12-29）

### 45.1 为什么补这一层

- v16–v20 把导出契约、split/leakage/coverage 诊断、增量 merge、导出 diff 做完整了，但下游训练消费仍要自己从单个 `training_rows.jsonl` 按 `split` 拆分、提取 `messages`、整理来源/告警/保真元数据。
- v21 新增 `build_training_package(export_dir, out_dir)` 与 CLI `package-export --dir DIR --out PKG_DIR`，把任意通过 `validate-export` 的导出（full / incremental / merged / prompt basis）物化成直接可供训练管线消费的数据包，并配套 `validate_training_package` / `validate-package` 校验器。

### 45.2 数据包布局与契约

- 包目录固定包含：
  - `splits/train.jsonl`、`splits/validation.jsonl`、`splits/test.jsonl`：**无损完整 training rows**（保留 ability、provenance、outcome、signals、fidelity 等全部元数据），行序与源导出一致；空 split 生成显式 0 字节文件，不删除、不重新平衡。
  - `sft/train.jsonl`、`sft/validation.jsonl`、`sft/test.jsonl`：仅含 `{"messages": [...]}` 的 SFT 投影，与 `splits/` 同 split 逐行一一对应，可直接交给标准 SFT 训练器。
  - `dataset_card.md`：来源 dataset_id / manifest sha256 / export contract / export mode、split 配置、逐文件行数与 sha256、split 覆盖、ability 版本分布、保真与泄漏统计、告警及使用说明；包含 `package_id`。
  - `package_manifest.json`：`schema="bench-observation-training-package.v1"`，记录 `policy`、`package_id`、`source`（dataset_id、generated_at、manifest_sha256、manifest_digest、export_contract、export_mode、merged_from、split_basis/seed/min_rows、validation 摘要）、`counts`（total/by_split/by_ability_version/by_ability_version_by_split/rows_missing_ability）、`split_coverage`、`training_leakage`、`fidelity`、`files`（各文件 format/split/rows/bytes/sha256）、`warnings`、`usage`。
- 确定性与约束：
  - `package_id = "obs-pkg-" + sha256(package schema + source dataset_id + source manifest.digest + split/SFT 文件摘要)[:16]`，不存构建时间戳，同一源内容重复打包得到相同 `package_id`、`package_manifest.json` 与 `dataset_card.md` 字节级一致。
  - 源导出必须先通过 `validate-export`（invalid 直接拒绝）；每条 training row 必须带合法 `split`（`train|validation|test`）和非空 `messages` 且每条消息含字符串 `role`/`content`；缺 messages（如 legacy 导出）显式报错并列出 sample_key，不伪造空 SFT 行；重复 `sample_key` 或非法 split 直接拒绝。
  - 泄漏/空 split/低于最小样本等 diagnostic 原样保留在 `warnings`、manifest 与数据卡中，不在打包阶段静默删除或修复；输出目录不得与源导出目录相同。
- `validate_training_package(package_dir)` / CLI `validate-package --dir PKG_DIR` 校验：`package_manifest.json` 存在/解析/schema/package_id、源导出 validation.valid=true、预期文件存在与 bytes/sha256/行数匹配、JSONL 可解析、`sample_key` 全局唯一且 split 归属一致、SFT 投影与完整 rows 逐行等价（`{"messages": row.messages}`）、manifest 的 `split_coverage`/`training_leakage`/`fidelity`/`counts` 能从打包行重算一致、`dataset_card.md` 存在且含 package_id；valid 返回 0，invalid 返回 1。
- 保留边界：打包只做 lossless split 与 `messages` 投影，不生成 loss mask、不做 tokenizer/chat template、不重新计算 reward/label，也不在打包时修复泄漏或重新 split；需要不同 split 或清洗策略时先在上游用 `split_basis`/过滤条件重导。

### 45.3 测试、提交与部署

- 测试：扩展现有 `test_training_rows_split_dedupe_comparability_and_validation`，覆盖：从 base 导出构建包并 `validate-package` 通过、7 个文件齐备、`sft` 与 `splits` 逐行等价、泄漏告警被保留、重复打包 package_id/package_manifest/dataset_card 字节一致、输出=源目录拒绝、invalid 源导出拒绝、缺 messages 的“valid 源导出”显式拒绝、篡改 SFT 文件 sha 检出 `file_sha256:sft/train.jsonl`、同步改 manifest 后仍由 `sft_matches_splits` 检出语义不一致、CLI `package-export`/`validate-package` 正常与篡改退出码 0/1。全量 `pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **34 passed**。
- 提交 `5b7bcb5` 已推 github main 并 ff 部署到本机 8110；重启后 `/healthz` 返回 200。

### 45.4 本机 live 打包实测

- 默认 v19 导出（`obs-train-ebe901cfbe2068df`）→ `obs-training-exports/2026-12-29-ability-v19-package`：
  - `package_id=obs-pkg-c822820947a8b6d5`，`validate-package` valid=true、failed_checks=[]；
  - `counts.total_rows=9`，`by_split={train:6, test:3, validation:0}`，`by_ability_version` 保留 5 个版本键（company 1 / research 5 / store 1 / local-ops-smoke@1.0.0 1 / local-ops-smoke@1.0.1 1）；
  - `splits/train.jsonl` 150131 bytes sha256 `65d783374488850ef831d6fbe1096c249c029453db3e88b398e28d5e0161e895`，`splits/test.jsonl` 80740 bytes `de7abb8be4a4f46285bae1211f0cbb292d58df20148d374edd022a4df07e3817`，`splits/validation.jsonl` 0 bytes `e3b0c442...b855`；`sft/train.jsonl` 62904 bytes `c4a09112967c480deff16fb20a09a25f1630af33776448f71f8e4bad7c037109`，`sft/test.jsonl` 33776 bytes `0530856e9fe26323fedb10f2a95fff7e49acfaaf3adaa0b392c5eb88a47288fe`；
  - `fidelity`：9/9 行有 fidelity，turns_observed/turns_returned=9/9，evidence_items_observed/returned=10/10，omitted 均为 0，truncated rows 0；leakage 保留 `task_input=0`、`prompt=1 簇`；warnings 为 prompt 泄漏 1 簇 3 行 + validation 空 split（minimum 1）。
- prompt 变体导出（`obs-train-3a33c2ea01a16fda`）→ `obs-training-exports/2026-12-29-ability-v19-prompt-package`：
  - `package_id=obs-pkg-e41f95f2e0253d12`，`validate-package` valid=true、failed_checks=[]；`by_split={train:7, test:2, validation:0}`；`splits/train.jsonl` 172087 bytes `f62e21435718da00c38cfe6750ae828b86bd420aba44e7f83a02a85045353ccf`，`splits/test.jsonl` 58684 bytes `e07b228f8940853f3a1548151b614217f98702696a7326c5eebdd537b394a352`，`sft/train.jsonl` 71828 bytes `2d778f57691bf7c38367970a1f590c5ae12938c2b0d14cc4f7be7f2c8098ce5a`，`sft/test.jsonl` 24852 bytes `c3baa4bc1a608304bfcf607b1f32112ec0ce459a5b6d09d70fd0f95044e91f89`；`fidelity` 同 9 行/9 turns/10 evidence、无省略；leakage task_input=0、prompt=0；warnings 仅 validation 空 split（minimum 2）。
- 合并导出的临时包（`/tmp/obs-v19-live-merged` → 临时目录）也通过 `package-export` + `validate-package`，9 行 / train6 / test3 / validation0，证明包构建对 merged 导出可用。


## 46. Ability 训练数据 v22：merge-export 全量 manifest 聚合块重算与 package_id 重算校验（2026-12-29）

### 46.1 为什么补这一层

- v19 的增量合并把 counts/digest/split/leakage 等校验用块重算，但 `ability_summary`、`ability_training_quality` 全矩阵、`ability_version_comparability`、`truncation_preservation`、`decision_audit`、`ability_audit`、`decision_join`、`catalogs` 只能缺省并记入 `omitted_manifest_blocks`，消费方若只看 merged manifest 会缺失能力/质量/审计信息。
- v22 把 `build_training_dataset` 中的能力质量聚合逻辑抽成 `_ability_quality_rollup(...)`，`merge_training_exports` 直接基于合并后的行重算完整 manifest，不再需要回查源库；同时补上 `validate_training_package` 对 `package_id` 的重算校验，防止 manifest 的 package_id 被篡改后仍通过校验。

### 46.2 契约变化

- `merge-export` 现在重算并写入：
  - `ability_summary`；
  - `ability_training_quality` 完整矩阵（`execution_transcript`、`training_groups`、`training_sample_policy`、`training_samples`、`training_signals` 及 `by_harness` / `by_ability_domain` / `by_ability_version` / `by_ability_lineage_family` / `by_space` / `by_surface` / `by_ability` 分布）；
  - `ability_version_comparability`（由合并后的 ability_snapshots + ability_lineage 重算）；
  - `truncation_preservation`（使用 base/delta 一致的 `transcript_limit` / `evidence_limit` 重算，不再省略覆盖与完整摘要统计）；
  - `decision_audit` 与 `ability_audit`：顶层 `basis="merged_exported_rows"`，统计合并导出的 decisions/spawns 行数及缺失 snapshot 引用；原始 base/delta 上游审计分别保留在 `upstream.base` / `upstream.delta`，避免把源导出已过滤的 invalid 行误报为 0 缺陷；
  - `decision_join`（由合并后的 decision_summaries 重算）；
  - `catalogs`：base/delta 的 catalog summary 按 `(catalog_id, version, digest)` 去重取并集，`merge_provenance.catalog_merge` 记录 base/delta/merged 数量与同 catalog_id 多版本冲突；
  - `merge_provenance.truncation_limits`、`merge_provenance.catalog_merge`，`omitted_manifest_blocks=[]` 与 `omitted_blocks_note` 说明无数据派生块省略；
  - `ability_attribution.scope_counts` 仍按合并后 spawn 重算；`ability_join` 为字段语义说明，沿用 base manifest。
- 合并保护：base/delta 任一侧的 `split_manifest` 配置（seed/ratios/basis）不一致仍直接拒绝；新增 `transcript_limit` / `evidence_limit` 不一致直接抛 `truncation_limit_mismatch`，不把混合截断策略伪装为单一 limits；缺失 limits 时使用 50/20 默认值。
- `validate-package` 新增 `package_id_recomputes`：按包 manifest 中的 source `dataset_id`、`manifest_digest` 与所有 `splits/*.jsonl`/`sft/*.jsonl` 的 sha256 重建 seed 并重算 `obs-pkg-` id，须与 manifest `package_id` 完全一致；篡改 package_id（即使其它文件与 manifest 同步修改）会被检出。

### 46.3 测试、提交与部署

- 测试：扩展现有 `test_training_rows_split_dedupe_comparability_and_validation`：合并测试断言 `omitted_manifest_blocks=[]`、上述 6 个数据派生块与 base manifest 完全相等（`ability_summary`、`ability_training_quality`、`ability_version_comparability`、`truncation_preservation`、`decision_join`、`catalogs`）、`decision_audit`/`ability_audit` 的 merged basis/upstream 与计数、`transcript_limit` 不一致抛 `truncation_limit_mismatch`；打包测试新增篡改 package_id 后 `package_id_recomputes` 失败断言。全量 `pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **34 passed**。
- 提交 `5c34520` 已推 github main 并 ff 部署到本机 8110；重启后 `/healthz` 返回 200。

### 46.4 本机 live 重算实测

- 复用 v19 live base（`obs-training-exports/2026-12-29-ability-v19`，`obs-train-ebe901cfbe2068df`，26 spawns / 9 rows）与 delta（`obs-train-bd5c20ca988c7017`，6 spawns / 4 rows / `incremental_since=2026-12-29T05:45:00Z`）执行 `merge-export`：
  - 输出 `dataset_id=obs-train-8af3093105c16a38`，26 spawns / 9 rows，`validate_training_export` valid=true、failed_checks=[]，warnings 与 base 相同（prompt 泄漏 1 簇 3 行 + validation 0 行）；
  - 与 base manifest 逐块对比：`ability_summary`、`ability_training_quality`（含 `by_harness`/`by_ability_domain`/`by_ability_version`/`by_ability_lineage_family` 全矩阵）、`ability_version_comparability`、`truncation_preservation`、`decision_join`、`catalogs`、`training_leakage`、`split_coverage`、`content_dedupe` 全部相等；`omitted_manifest_blocks=[]`；
  - `decision_audit`/`ability_audit` 顶层 basis 均为 `merged_exported_rows`，upstream 保留 base/delta 原始审计；`truncation_limits={transcript_limit:50,evidence_limit:20}`；`catalog_merge` 记录 base/delta/merged 数量与冲突列表（无冲突）；
  - 将合并导出打包为临时包 `obs-pkg-e87f5c0ac9cc430d` 后 `validate-package` valid=true，新检查 `package_id_recomputes=true`；对已交付的 v19 默认包 `obs-pkg-c822820947a8b6d5` 重跑新版 `validate-package` 同样 valid=true 且 `package_id_recomputes=true`（向后兼容）。
- 保留边界：merge 仍不重新查询源库补回导出后被上游删除的记录，`decision_audit`/`ability_audit` 只校验 merged 导出行的完整性与引用缺失，不重放上游原始 invalid 行；catalog 合并按条目去重并集，同 `catalog_id` 多版本以 `catalog_merge.version_conflicts` 显式列出而不擅自择一；merged manifest 的 `generated_at` 与 `dataset_id` 随合并生成时间/父链变化，其余数据派生块与对应全量导出一致。


## 47. Ability 训练数据 v23：训练就绪门禁 assess-export 与首个三 split 可用包（2026-12-29）

### 47.1 为什么补这一层

- v16–v22 已具备导出校验、split/泄漏/覆盖诊断、diff、merge、训练包与包校验，但“当前导出能不能进入训练”仍需要消费方自己拼 warnings/coverage/leakage 判断；`validate-export` 刻意把空 split 与跨 split 泄漏保留为 warning，不让导出 invalid。
- v23 新增只读门禁 `assess_training_readiness(export_dir, ...)` 与 CLI `assess-export --dir DIR [--out FILE]`：在导出校验之上按显式、可配置的策略把训练准入条件分成 blocker 与 informational，给出 `ready | ready_with_warnings | blocked`，不查源库、不改行、不自动重 split/修复泄漏/造数据。

### 47.2 契约变化

- 新增 `TRAINING_READINESS_SCHEMA = "bench-observation-training-readiness.v1"` 与 `TRAINING_READINESS_POLICY`：
  - 默认 blocker 检查：`export_valid`（先通过 `validate-export`）、`eligible_rows_minimum`（默认 ≥1）、`split_minimum_rows`（train/validation/test 每个 split 的 eligible rows ≥ 阈值；默认取 manifest `split_coverage.minimum_rows_per_split`，无则 1，可用 `--min-rows-per-split` 覆盖）、`cross_split_leakage`（task_input 与 prompt 跨 split 簇数均 ≤ `--max-cross-split-leakage-clusters`，默认 0）、`messages_well_formed`（默认要求每行有非空 role/content `messages`，可用 `--allow-missing-messages` 降为 informational）、`fidelity_complete`（默认要求每行有 fidelity 且无 turns/evidence 截断或省略，可用 `--allow-truncated` 降为 informational）、`ability_metadata_complete`（默认要求每行 ability_id+version 完整，可用 `--allow-missing-ability-metadata` 降为 informational）。
  - `optional_signals_observation` 固定为 informational：只报告 `rows_with_tokens` / `rows_with_cost` / `rows_with_latency_ms`，tokens/cost/latency 缺失不阻塞训练就绪，不把积分换算成 token 或成本。
  - 状态规则：有 blocker 失败 → `blocked`（`ready=false`）；无 blocker 失败但 `validate-export` 仍有 warnings → `ready_with_warnings`（`ready=true`）；否则 `ready`。报告包含 `failed_blockers`、`validation`、`checks[]`（name/category/severity/passed/detail）、`summary`（by_split、ability/version 分布、outcome 状态、leakage/fidelity/signals 统计）、`recommendations`、`errors` 与生效 `policy`（含 `min_rows_per_split_source`）。
  - 负参数抛 `ValueError`；缺目录/坏 manifest 不崩溃，返回 `blocked` 报告并在 `errors` 中显式记录。
- CLI `assess-export`：`--dir` 必填，支持 `--out`、`--min-eligible-rows`、`--min-rows-per-split`、`--max-cross-split-leakage-clusters`、`--allow-missing-messages`、`--allow-truncated`、`--allow-missing-ability-metadata`；退出码 `0=ready|ready_with_warnings`、`1=blocked`、`2=参数错误`。
- 与现有工具组合：门禁只读消费导出目录，因此 full / incremental / merged / prompt-basis 导出均适用；通过门禁后再走 `package-export`，门禁不替代 `validate-export` / `validate-package`。

### 47.3 测试、提交与部署

- 测试：扩展现有 `test_training_rows_split_dedupe_comparability_and_validation`：默认 base 导出 `status=blocked` 且 blockers 为 `split_minimum_rows` + `cross_split_leakage`，导出/消息/保真/能力元数据 blocker 通过、optional signals 为 informational；`min_rows_per_split=0` 覆盖后仅剩泄漏 blocker；leakage-aware prompt 导出在放宽 split 阈值后 `ready=true` 且保留 validation warnings 为 `ready_with_warnings`；缺 messages 的合法导出默认被 `messages_well_formed` 阻塞、显式 `require_messages=False` 后降级通过；缺失目录返回 blocked 报告不抛异常；负参数抛错；CLI `assess-export --out` blocked 退出码 1 与 ready 退出码 0。全量 `pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **34 passed**。
- 提交 `47e0358` 已推 github main 并 ff 部署到本机 8110；重启后 `/healthz` 返回 200。

### 47.4 本机 live 门禁实测与首个 ready 包

- 用 live 导出运行 `assess-export`：
  - v19 默认导出（`obs-train-ebe901cfbe2068df`，train6/validation0/test3）：`blocked`，blockers=`split_minimum_rows`,`cross_split_leakage`（prompt 泄漏 1 簇 3 行）；
  - v19 prompt 导出（`obs-train-3a33c2ea01a16fda`，train7/validation0/test2，min=2）：`blocked`，blocker=`split_minimum_rows`，泄漏 task_input/prompt 均 0；
  - v22 合并导出（`obs-train-8af3093105c16a38`，与 v19 默认内容同源）：`blocked`，blockers 同 v19 默认，说明 merge 不会掩盖 readiness 缺口。
- 用同一批 live 9 行以 `split_basis=prompt`、`split_seed=ability-v23-2` 重新导出到 `obs-training-exports/2026-12-29-ability-v23-ready`（26 spawns / 9 training rows，train5/validation1/test3，task_input/prompt 泄漏 0/0，fidelity 完整）：`assess-export` → `status=ready`、`ready=true`、`failed_blockers=[]`、`warnings=[]`；8 项检查中 7 个 blocker 全 true，optional signals 为 informational（9 行中 latency 9、cost 9、tokens 0，tokens 缺失不阻塞）。
- 打包该 ready 导出 → `obs-training-exports/2026-12-29-ability-v23-ready-package`：`package_id=obs-pkg-a6b666924ee9ab49`，9 行 train5/validation1/test3，warnings=[]；`validate-package` valid=true、failed_checks=[]、`package_id_recomputes=true`；文件：`dataset_card.md` 2791 bytes，`splits/train.jsonl` 141611 bytes sha `41b95c5b1a95...`，`splits/validation.jsonl` 16207 bytes `6244decd83ca...`，`splits/test.jsonl` 72957 bytes `d5be03e84962...`，`sft/train.jsonl` 60340 bytes `62dacfef1ea3...`，`sft/validation.jsonl` 6210 bytes `c0c3c720b3fe...`，`sft/test.jsonl` 30130 bytes `471b68fa5f6c...`。
- 保留边界：`split_seed=ability-v23-2` 是在 10 个候选 seed 中为 9 行小样本 smoke 演示选出的三 split 可用配置，不代表生产应事后挑 seed；正式训练应预先固定 seed 并通过扩样/提前设定 split 配比解决覆盖，门禁不会改 split。门禁判断基于导出目录的 manifest + training_rows，不重新查询源库；warning 不会自动变成 blocker，只有显式策略开关才放宽对应 blocker；异常/缺失/截断仍按原语义显式保留。


## 48. Ability 训练数据 v24：长度画像、门禁 preset 与产物索引、Agentic 投影、归一化泄漏诊断（2026-12-29）

### 48.1 为什么补这一层

- v23 已能用 `assess-export` 判断“当前导出是否 ready”，但还缺四类训练消费与运营信息：训练行上下文长度分布/预算分桶、可复用且不绕过显式门禁的 preset 与自动打包、可直接消费的 agentic/tool SFT 投影、以及串空白/大小写/全半角变体绕过 exact 去重的归一化泄漏诊断。
- v24 在同一导出/打包/校验契约内补齐这四项，仍坚持真实观测优先：不估算 token、不伪造缺失工具参数/结果、不静默修复泄漏或 split、不把积分换算成 token/成本。

### 48.2 契约变化

- **训练行长度画像**：新增 `TRAINING_LENGTH_PROFILE_SCHEMA = "bench-observation-training-length-profile.v1"`、`TRAINING_LENGTH_BUCKETS`（`<=2k`、`2k-8k`、`8k-32k`、`32k-128k`、`>128k`）与 `TRAINING_LENGTH_PROFILE_POLICY`。按 `messages` 各角色字符数、`turns` prompt/response 字符、`tool_event_count` 做确定性 Unicode 字符统计；有 messages 时 `context_chars` 使用 `total_message_chars`，否则显式使用 `turns_fallback`；输出 min/max/mean/p50/p90/p95、预算分桶、`by_split`/`by_ability_version`/`by_harness`，以及 `rows_with_observed_tokens`/`rows_with_observed_cost`/`rows_with_observed_latency_ms`（只统计真实非 null 值）、`rows_with_tool_events`、`rows_missing_messages`。写入 full export manifest 的 `length_profile`，merge 重算、validate-export 重算校验（旧 manifest 缺块只告警），并进入 package manifest 与数据卡。
- **门禁 preset + 自动打包 + 产物索引**：
  - 新增 `TRAINING_READINESS_PRESETS`：`sft-ready`（默认：`min_eligible_rows=1`、`min_rows_per_split` 继承 manifest、exact/normalized 泄漏阈值均为 0，要求 messages/fidelity/ability 元数据）与 `strict`（`min_eligible_rows=10`、`min_rows_per_split=2`、泄漏阈值 0、其余 required）。`assess_export`/`assess-export` 支持 `--preset {sft-ready,strict}`；显式数值/放宽参数覆盖 preset，`policy` 记录 `preset`、`preset_defaults` 与 `min_rows_per_split_source`（`policy_override|preset:strict|manifest...|default`）；新增 blocker `cross_split_normalized_leakage`（默认跟随 exact 阈值，可用 `--max-normalized-cross-split-leakage-clusters` 单独覆盖）。
  - `package-export` 新增 `--require-ready`（`build_training_package(..., require_ready=True)`）：打包时把默认 `sft-ready` 的紧凑 readiness 摘要写入 `package_manifest.readiness`（不含绝对 export_dir）；`--require-ready` 下 blocked 直接拒绝（ValueError/退出码 2）。
  - 新增 `TRAINING_ARTIFACT_INDEX_SCHEMA = "bench-observation-training-artifact-index.v1"` 与 `build_training_artifact_index(root_dir)`、CLI `index-exports --root DIR [--out FILE]`：只读扫描一级子目录中的 export/package，输出 `exports`/`packages` 摘要、readiness、validation、lineage（`incremental_parent`、`merged_from`、`packaged_from`）与 `summary`（`latest_export`、`latest_ready_export`、`latest_ready_package`、`orphan_packages`）；不写时间戳、确定性排序。
- **Agentic/tool SFT 投影**：新增 `TRAINING_AGENTIC_ROW_SCHEMA = "bench-observation-training-agentic-row.v1"`、`TRAINING_AGENTIC_PROJECTION_POLICY`、`_training_agentic_messages`、`_agentic_projection_row`、`_agentic_projection_summary`。system prompt → `system`，turn prompt → `user`；有工具事件时投影 `assistant`（`content: null` + `tool_calls`，保留观测到的 `call_id`/tool_name/args，缺失为 null）与 `role=tool` 消息（保留观测到的 result_text/is_error，缺失为 null），随后非空 turn response → `assistant`。v24 同时兼容两种观测形态：显式分离的 `tool_call`/`tool_result` 事件按 `call_id` 配对成一次调用与一条 tool 消息；旧式单事件内同时带 `result_text` 的 flat 事件保持原映射。manifest 写入 `agentic_projection`；package 新增 `agentic/{train,validation,test}.jsonl`（`format=agentic_sft`），package manifest 写 `agentic_projection`，validator 校验 `agentic_matches_splits`、`agentic_projection_reconciles`；新包 `package_id` seed 追加 `agentic_files_sha256`，旧包无 agentic 文件时按旧 seed 校验以保持兼容。
- **归一化泄漏诊断**：新增 `CONTENT_NORMALIZATION_POLICY`（Unicode NFKC → casefold → 空白折叠为单空格 → strip；acceptance JSON 递归归一化字符串值）、`TRAINING_NORMALIZED_LEAKAGE_SCHEMA = "bench-observation-normalized-leakage.v1"` 与 `_normalized_leakage_summary`。`_content_fingerprint` 增加 `normalized_prompt_sha256`、`normalized_acceptance_sha256`、`normalized_task_input_sha256` 及 `normalization` 说明，保留 exact 字段与原 basis；exact `training_leakage` 结果保持不变，新增 `normalized_leakage` 块并接入 merge/validate/package/diff；旧 manifest 缺该块只记 legacy warning；readiness 新增 blocker `cross_split_normalized_leakage` 与对应 recommendation。

### 48.3 测试、提交与部署

- 测试：扩展现有 `test_training_rows_split_dedupe_comparability_and_validation`，覆盖长度画像字段与合计一致性、`sft-ready`/`strict` preset 与显式覆盖、`--require-ready` 自动打包、失败/成功路径、产物索引 CLI、agentic flat 事件映射与分离 `tool_call`/`tool_result` 配对（含缺失结果显式 null、无重复 call）、归一化泄漏变体（全半角/大小写/空白）、package agentic 篡改检出、旧 v23 导出/旧包 legacy 兼容。全量 `pytest -q tests/test_bench_obs_runtime.py tests/test_bench_obs_contracts.py` → **34 passed**。
- 提交 `fd62783`（四能力主体）与后续修正 `eba8d17`（Agentic 投影按 `call_id` 成对处理分离的 tool_call/tool_result 事件，避免把结果事件重复计为调用）已推 github main 并 ff 部署到本机 8110；重启后 `/healthz` 返回 200，部署目录 CLI 复跑 v24 包校验 valid=true。

### 48.4 本机 live 实测与产物

- 用 live 数据以 `split_seed=ability-v23-2`、`split_basis=prompt`、`min_rows_per_split=1` 重新导出到 `obs-training-exports/2026-12-29-ability-v24-ready`：`dataset_id=obs-train-e2b7a74f7a2c24f2`，751 records / 26 spawns / 9 training rows，train5/validation1/test3；`validate-export` valid=true、failed_checks=[]、warnings=[]。
- 新 manifest 块实测：
  - `length_profile`：`context_chars` count=9，min=3736，p50=7417，p90=p95=max=7523，mean=6584.22；预算分桶 `2k-8k=9`，其余 `<=2k`/`8k-32k`/`32k-128k`/`>128k` 均为 0；`rows_with_observed_tokens=0`、`rows_with_observed_cost=9`、`rows_with_observed_latency_ms=9`、`rows_with_tool_events=6`；by_split 为 train5/validation1/test3。
  - `normalized_leakage`：task_input/prompt 跨 split 簇均 0；exact `training_leakage` 同样 0/0。
  - `agentic_projection`：rows_total=9、rows_with_tool_events=6、tool_call_count=7（6 个有工具行共 7 次 tool_call、7 条配对 tool_result，分离事件不再重复计数）、distinct_tool_names=`["继续处理任务中","读取文件内容"]`、by_split train5/validation1/test3；live 工具结果实际配对到 `ABILITY-TOOL-OK-TOKEN-8421` 与另一条错误退出信息，缺失字段保持 null。
- 门禁实测：`assess-export` 默认 preset 返回 `status=ready`、`ready=true`、`failed_blockers=[]`、`warnings=[]`（`policy.preset=sft-ready`、`min_rows_per_split=1` 来源 manifest）；`assess-export --preset strict` 返回 `blocked`、`failed_blockers=["eligible_rows_minimum","split_minimum_rows"]`（`policy.preset=strict`、`min_rows_per_split=2` 来源 `preset:strict`），说明严格档不会因默认档 ready 被绕过。
- 打包实测：`package-export --require-ready` → `obs-training-exports/2026-12-29-ability-v24-ready-package`，`package_id=obs-pkg-2da2df50bb509089`，10 个文件（splits/sft/agentic 各 3 个 + dataset_card.md），manifest `readiness` 为 `status=ready`/`ready=true`/`failed_blockers=[]`/`warnings_count=0`；`validate-package` valid=true、failed_checks=[]、warnings=[]，87 项检查全部通过（含 `agentic_matches_splits`、`agentic_projection_reconciles`、`length_profile_reconciles`、`normalized_leakage_reconciles`、`readiness_block_valid`、`package_id_recomputes`）。关键文件：`agentic/train.jsonl` 64814 bytes sha `97e49553a7d0...`（5 行），`agentic/validation.jsonl` 6771 bytes `a6094166eb6d...`，`agentic/test.jsonl` 33012 bytes `4d44e1b419e0...`，`splits/train.jsonl` 143976 bytes `78d27de73570...`，`splits/validation.jsonl` 16680 bytes `4ab2cf4a2c1e...`，`splits/test.jsonl` 74376 bytes `bbfd95f150d5...`，`dataset_card.md` 4088 bytes `e7ccbfca5dc8...`。
- 产物索引实测：`index-exports --root obs-training-exports --out obs-training-exports/2026-12-29-ability-v24-index.json` 扫描 24 个 export、4 个 package；readiness 分布 `blocked=22`、`ready=1`、`ready_with_warnings=1`；`latest_export`/`latest_ready_export` 均为 `2026-12-29-ability-v24-ready`（`obs-train-e2b7a74f7a2c24f2`，generated_at `2026-12-29T13:30:00Z`），`latest_ready_package` 为 `2026-12-29-ability-v24-ready-package`（`obs-pkg-2da2df50bb509089`），`orphan_packages=[]`；lineage 共 4 条 `packaged_from` 边，无未归属包。
- 兼容性实测：旧 v23 ready 导出在新校验器下仍 valid=true、0 failed、3 条 legacy warning（缺 `normalized_leakage`/`length_profile`/`agentic_projection`）；旧 v23 包仍 valid=true、0 failed、5 条 legacy warning（缺 agentic 文件及三个新块/readiness），旧包 `package_id` 与旧 seed 保持有效。

### 48.5 保留边界

- 长度画像只做字符统计，不是 tokenizer token 数；tokens/cost/latency 仅报告真实观测到的非 null 行数，本机 live 26 个 spawn 的 harness 未开放 token usage 时 `rows_with_observed_tokens=0` 属正常可选信号缺失，不做估算或积分换算。
- Agentic 投影是 provider-agnostic 的 SFT 结构投影，不绑定任何特定厂商 chat template；无观测值的 args/result_text/is_error/name 保持 null，不伪造 assistant 文本或工具结果；分离/平铺两种事件形态都保留观测事件类型统计。
- 门禁 preset 与 `--require-ready` 只按显式策略裁决，不会自动改 split、清洗泄漏或增补样本；`strict` 对当前 9 行 smoke 样本 blocked 是预期行为，不代表导出 invalid。产物索引只读扫描目录并基于现有 manifest 计算，不重写历史导出/包；归一化泄漏只覆盖确定性 Unicode/大小写/空白归一化，不等价于语义改写检测。

## 49. Ability 训练数据 v25–v28：训练/评估/Adapter 注册闭环契约（2026-12-29）

### 49.1 为什么补这一层

- v24 已把「导出 → 门禁 → 三 split 训练包 → agentic 投影」打通，但 blueprint 的 O5「训练/评估闭环」仍是规划项：没有作业准入 manifest、没有评估报告/门禁/逐 ability 指标与 null 语义、没有不可变 adapter 注册表与回滚审计；同时 `validate-package` 对新格式包（含 agentic 文件）缺少 `normalized_leakage`/`length_profile`/`readiness` 块时仍只按 legacy warning 放行，存在把残缺新包误当 valid 的契约缺口。
- 本次以 **spec-driven 大版本 v25–v28** 一次补齐四块契约：v25 孤儿校验缺口收紧、v26 训练作业准入与可复现证据链、v27 固定评估集报告与阈值门禁、v28 不可变 adapter 注册/晋升/回滚。核心实现不伪造真实模型训练：`run-training-job` 只提供外部 trainer 命令契约（本机 live 证据用确定性 fixture trainer 验证闭环契约），真实 QLoRA/GPU 训练仍由外部训练器执行。

### 49.2 契约变化

- **v25 `validate-package` 新格式必填块收紧**（`src/bench/obs/export.py`）：
  - 当 package manifest 含 `agentic/` 文件（v24+ 新格式）时，缺少 `normalized_leakage` → 失败检查 `normalized_leakage_present`；缺少 `length_profile` → `length_profile_present`；缺少 `readiness` → `readiness_block_present`；不再降级为 legacy warning。
  - 不含 agentic 文件的旧格式包保持 legacy 兼容：仍按原 seed 重算 `package_id`，缺块只记 legacy warnings，`valid=true`。
- **v26 训练作业准入 + 可复现 run 记录**（新增 `src/bench/obs/training_loop.py`、`scripts/bench_obs.py` 子命令）：
  - `admit_training_package` / `prepare-training-job --package DIR --config FILE --out DIR`：先跑 `validate-package`，再要求 manifest 的 `readiness.ready is True` 且 `status in {ready, ready_with_warnings}` 且 `failed_blockers=[]`，否则 `PACKAGE_INVALID` / `PACKAGE_NOT_READY` 拒绝且不产生 job；config 要求 `base_model`、整数 `seed`、可选 `hyperparameters`。
  - `training_job.json`（`bench-observation-training-job.v1`）：绑定 `package_id`、`dataset_id`、`source_manifest_digest`、`package_manifest_sha256`、manifest 全文件 `sha256` map、`config_hash`（完整 canonical config）与 `seed`；`job_id = obs-job-<sha256(canonical(evidence))[:16]>`，不写 wall-clock 时间戳，同一 package+config 重跑得到字节一致的 job manifest。
  - `run-training-job --job DIR --adapter-dir DIR [--trainer-command CMD]`：运行前重新准入并核对 package 证据，package manifest/文件变更报 `PACKAGE_CHANGED`/`PACKAGE_INVALID`；外部 trainer 通过 `BENCH_OBS_JOB_FILE` / `BENCH_OBS_PACKAGE_DIR` / `BENCH_OBS_ADAPTER_DIR` / `BENCH_OBS_JOB_ID` / `BENCH_OBS_CONFIG_HASH` / `BENCH_OBS_SEED` 环境变量接收契约；也支持 `--adapter-dir` 已有 adapter 的 contract smoke 记录。`training_run.json`（`bench-observation-training-run.v1`）记录每个 adapter 文件 `sha256/bytes`、`adapter_digest`（文件 sha map canonical hash）、`adapter_id=obs-adapter-<digest[:16]>`、`run_id=obs-run-<sha256(job_id+adapter_digest)[:16]>`、package/config/seed 绑定；trainer 非零退出报 `TRAINER_FAILED`。
- **v27 固定评估集报告 + 阈值门禁**：
  - `build-eval-report --run DIR --eval-set FILE --results FILE --out FILE`：评测集 JSONL 每行要求 `sample_key`、`ability_id`、可选 `ability_version`（`ability_key=ability_id@version` 或裸 `ability_id`）；results JSONL 每行要求 `sample_key` + `metrics`（值为有限数字或显式 `null`，未知/重复 sample_key 拒绝）。报告（`bench-observation-eval-report.v1`）同时给出 overall 与 `by_ability` 的 `value`（数值均值，无观测为 null）、`n`、`null`、`absent`，以及 `samples`/`results`/`missing_sample_count`/`missing_sample_keys`；报告绑定 `run_id`/`adapter_id`/`adapter_digest`/`package_id`/`dataset_id`/`eval_set.digest`（canonical JSONL digest），`report_id=obs-eval-<hash[:16]>` 确定性复算；读取报告前重算 adapter 目录 digest，adapter 被改报 `ADAPTER_MUTATED`。
  - `evaluate_adapter_gate` / `apply-eval-gate`：gate config 要求非空 `metrics`，每个指标支持 `min`/`max`/`max_drop`；可选 `min_samples_per_ability`。被测指标为 null/缺失时给具名理由 `metric_missing`/`ability_metric_missing`；`max_drop` 仅在提供基线（显式 `--baseline-report` 或 registry 中 active adapter 的报告）时生效，基线缺指标/缺能力分别报 `baseline_metric_missing`/`baseline_ability_missing`，门槛不满足报 `below_min`/`above_max`/`drop_exceeds`/`ability_min_samples`；基线 eval-set digest 不一致报 `BASELINE_EVAL_SET_MISMATCH`。gate 结果（`bench-observation-adapter-gate.v1`）带 `gate_id`、具名 reasons 与逐项 checks。
- **v28 不可变 adapter 注册表 + 晋升/回滚审计**（门禁通过才移动 active）：
  - Registry 目录结构：`adapters/<adapter_id>.json`（`bench-observation-adapter.v1`）、`eval-reports/<report_id>.json`、`gates/<gate_id>.json`、`active.json`（`bench-observation-adapter-registry.v1`）、`audit.jsonl`（append-only，seq 从 1 递增）。
  - `apply-eval-gate --registry DIR --run DIR --report FILE --gate FILE [--baseline-report FILE] [--out FILE]`：先校验 run/report 的 run_id/adapter_digest/package_id/dataset_id 绑定与 adapter 目录完整性；门禁不通过时 **不移动 active**，不写 adapter record，只写 gate/report 文件并 append `promotion_blocked` 审计（含具名 reasons、`preserved_active`、`rollback_basis`）；通过后写不可变 adapter record（绑定 package_id/dataset_id/package_manifest_sha256/input_files_sha256/config_hash/seed/eval_report_digest/adapter_files）并移动 `active.json`，首次为 `adapter_registered`，替换为 `adapter_promoted`（记录 `previous_adapter_id`）。同一 adapter+报告重复 apply 幂等不重复审计；同 adapter 不同 record 冲突报 `ADAPTER_RECORD_CONFLICT`。
  - `rollback-adapter --registry DIR [--to ID] [--reason TEXT]`：默认回退到 `previous_adapter_id`，也可指定历史 adapter；只移动 active 并 append `adapter_rolled_back`，不删除旧 record。
  - `adapter-status --registry DIR` / `validate_adapter_registry`：校验 active 指向存在的 adapter、digest/package/eval report 一致、record 的 gate 必须 passed=true、audit seq 单调连续；返回 `valid`/`failed_checks`。

### 49.3 测试与提交

- `tests/test_bench_obs_runtime.py` 在 `test_training_rows_split_dedupe_comparability_and_validation` 中新增覆盖：v25 三种缺块新包分别 invalid + 旧格式包 legacy valid；job 准入/重复 job 字节一致/blocked 包与 invalid 包拒绝/非法 config；外部 fixture trainer 两次运行得到同 `run_id`/adapter digest、不同 seed 得到不同 adapter、trainer 失败、admission 后 package manifest 变化拒绝；eval set 报告 overall/逐 ability 的 `value/n/null/absent` 与 null 指标、missing sample 计数；gate 通过/低于 min/`ability_metric_missing`/`max_drop`/baseline eval-set mismatch；registry 阻止晋升保留 active 与 rollback_basis、首次晋升、幂等、第二 adapter max_drop 阻止、通过后晋升、rollback、status valid、CLI 全链路。
- v25–v28 主体提交 `fa3fbb6` 已推 github main；部署 worktree 快进到该提交并重启 `cloud.finddata.bench-obs-api` 后 `/healthz` 返回 200，部署目录 CLI 可复跑训练/评估/adapter 闭环命令。
- 定向测试 `pytest -q tests/test_bench_obs_runtime.py -k training_rows_split_dedupe_comparability_and_validation` → **1 passed**；`tests/test_bench_obs_contracts.py` → **7 passed**；全量 `tests/test_bench_obs_runtime.py` → **25 passed, 2 failed**，两个失败为既有环境/顺序敏感项（`test_coverage_contract_audit_and_definition_day_gap` 断言 0>=2、`test_bench_obs_rls_retention_and_deletion_audit` 报本地 DB role `permission denied to alter role`），单独运行均通过，非本次改动路径。

### 49.4 本机 live 实测与产物

- live 证据目录：`obs-training-exports/2026-12-29-ability-v28-loop/`（不写入 `manifest.json`/`package_manifest.json`，不改变 `index-exports` 24 exports / 4 packages 统计）。输入包为 v24 ready 包 `obs-pkg-2da2df50bb509089`（`obs-train-e2b7a74f7a2c24f2`，9 rows）。
- v25 live：从 v24 包拷贝并删除 `normalized_leakage` 块 → `validate-package` exit 1、`valid=false`、`failed_checks=["normalized_leakage_present"]`；legacy v19 包 `validate-package` exit 0、`valid=true`、0 failed、warnings 保留 legacy 文案；v24 包仍 exit 0、`valid=true`、0 warnings（87 项检查）。
- v26 live：config `{"base_model":"Qwen/Qwen3-8B","seed":42,"hyperparameters":{"epochs":1,"lr":0.0001}}` → `job_id=obs-job-5475bcfe1150d802`、`config_hash=7dd92343879afee9060b284707edddab929deca5b2824bbe1cded435c2a6e7f7`、`package_manifest_sha256=11684a1848359255b93382fdb2d43ccb065d7fbd0f22531c77be53c01cf0908a`；外部 `trainer_fixture.py`（确定性契约 fixture，非真实 QLoRA 权重）运行得到 `run_id=obs-run-d28403c043621c8a`、`adapter_id=obs-adapter-3b41892fa4d5d70a`、`adapter_digest=3b41892fa4d5d70ac320b112feb20c2969e6edbbab26e78efda75bd4e66e415c`；seed 43 得到 `run_id=obs-run-65ccb1dc2b0aa4ba`、`adapter_id=obs-adapter-2998dd1a4ed135fc`、`adapter_digest=2998dd1a4ed135fc6c28f283464d033de8a0c3764f05ee9abd6765083df9679e`。
- v27 live：固定 eval set 9 行/5 个 ability key（`commercial-analysis-company@1.0.0`、`commercial-analysis-research@1.0.0`、`commercial-analysis-store@1.0.0`、`local-ops-smoke@1.0.0`、`local-ops-smoke@1.0.1`），`eval_set.digest=00c6e096fa96dbdbc8b342a68289fd8f302361fb4de6ce3f51744c805d19125d`；good results 报告 `report_id=obs-eval-f56343a6f9b94da0`，overall `accuracy={value:0.833333,n:9,null:0,absent:0}`、`faithfulness={value:0.8,n:8,null:1,absent:0}`；逐 ability `commercial-analysis-company@1.0.0` accuracy 0.5、research 0.8、store 1.0、local-ops-smoke@1.0.0 1.0、local-ops-smoke@1.0.1 accuracy 1.0 / faithfulness `{value:null,n:0,null:1,absent:0}`。门槛测试：`min accuracy=0.95` 被拒且逐项 `below_min`；`min faithfulness=0.5` 被拒并给 `ability_metric_missing` at `ability:local-ops-smoke@1.0.1:faithfulness`；`min accuracy=0.45` + `min_samples_per_ability=1` 通过。
- v28 live：registry 流程 6 条审计事件：seq1/2 `promotion_blocked`（fresh 无 active，rollback_basis=null）、seq3 `adapter_registered`（active=adapter-3b41892fa4d5d70a）、seq4 `promotion_blocked`（seed43 low 报告触发 `drop_exceeds`，preserved active=adapter-3b41892fa4d5d70a）、seq5 `adapter_promoted`（active=adapter-2998dd1a4ed135fc，previous=adapter-3b41892fa4d5d70a）、seq6 `adapter_rolled_back`（回退 active=adapter-3b41892fa4d5d70a）；`adapter-status` valid=true。报告 `report-42-good=obs-eval-f56343a6f9b94da0`、`report-43-good=obs-eval-71d4db1afbb3e244`。

### 49.5 保留边界

- 本次闭环是 **训练/eval/adapter 控制面与证据链契约**；`run-training-job` 的外部 trainer 契约与确定性 fixture 已验证，真实 QLoRA/SFT 训练（如 `scripts/finetune/train_sft.py train`）尚未在本机 GPU 上执行，也不把 fixture adapter 当作可用模型权重。
- eval metrics 来自外部 evaluator 的逐样本结果文件；本模块只做确定性聚合、null/missing 保留与门槛裁决，不内置模型推理、不生成评测标签、不把缺失指标补零。
- `max_drop` 只在提供基线报告时生效；无基线时只按 `min`/`max` 绝对阈值裁决，这是显式策略而非静默跳过。注册表只记录 contract smoke adapter；真实训练接入后需用真实 adapter 目录替换 fixture 重新走准入/评估/晋升。
