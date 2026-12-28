# 存量指标层盘点与复用方案（bench_obs 前置调查）

盘点时间：2026-12-28（Asia/Shanghai）
范围：本机 `/Users/chengsishi/finddata/paas-tide`、本地 PostgreSQL `127.0.0.1:5432`、`~/.facet/` 运行态。
目的：知验台 `bench_obs` 不重复造指标层。先盘清 FACET / Tide / pack 已有指标资产、可用数据与口径冲突，再决定哪些直接复用为采集源、哪些只做契约封装、哪些必须先修口径。

结论先写：**已有指标层可以直接复用，但不能整包照搬。**
- 运维与平台层：FACET 已有 62 指标本体 + 7 个 collector + 本地日桶快照，`host.*`（8）与 `facet.*`（12）是现成的运维指标，bench_obs 只需做快照适配，不重写采集器。
- Tide 层：`tide-eval/v2` 是权威口径（41 日字段 + 23 批字段），bench_obs P1 已用同一口径从根表重算并对拍 108/108；旧 `facet-metric-ontology` 里 13 个 `tide.*` / 12 个 `retro.*` 与 v2 有公式、窗口、空值策略冲突，不能双口径并存。
- 协作层：`collab-metric-catalog` 有 35 指标定义与 2,170 行历史快照，但混存 catalog v4–v7、大量 `partial`、无定时采集，接入前要先做版本过滤与调度。
- 业务/域运维层：`solution-ops/v1` 有 5 个业务域的 checks/signals/metrics 实现，但当前 canonical broker 3155 上 `/api/solution/*/ops` 返回 404/503，且都是请求时现算，没有历史；要接成快照需先修挂载并转 collector。
- Pack/Agent 层：有 `monitoring-adapter.js`（12 个实时指标 + 4 条告警规则）和 pack manifest 的 `monitoring` 声明，但 adapter 未接线、无持久化；pack usage / cost 遥测表基本为空，不能伪造 0 值。

---

## 1. FACET 通用指标层（可复用运维/平台/能力指标）

来源：
- `lib/facet-metric-ontology.js`：`facet-metric-ontology/v1`，62 metrics / 7 entities / 15 relations，全部 `wired=true`。
- `lib/facet-metrics.js`：collector registry + 7 个 builtin collector（`host`、`facet-platform`、`tide`、`tide-retro`、`tide-commitment`、`blueprint-progress`、`capability-loop`），日桶快照、7d 中位基线、回归判定。
- `facet/cli/metrics-commands.mjs`：`facet metrics collectors|ontology|snapshot|history|show`。
- 快照存储：`~/.facet/metrics/snapshots.json`（`facet-metrics-store/v1`，本地 JSON 文件；按 bucket 覆盖写入，不是 append-only）。

当前实查（2026-12-28）：
- 7 个日桶快照：`2026-12-22..2026-12-28`；最新 `2026-12-28 08:01:07+08` 为 7 collectors、coverage `62/62`。
- `2026-12-26/27` 为 6 collectors、coverage `56/56`（`capability-loop` collector 是后加入的）。
- `facet metrics show --json` 可给出 current / 7d baseline / Δ% / verdict，但只是本地 CLI 读面；broker `/api/metrics` 是请求级环形缓冲（QPS/错误/延迟/RSS/uptime），不是这 62 指标的历史快照库。
- 分层：L0 host 8、L1 facet-platform 12、L2 tide 13、L3 17（retro 12 + commitment 5）、L4 12（blueprint 6 + capability 6）。

复用判断：
- `host.*` 8 个、`facet.*` 12 个：**直接复用为 platform/ops 域采集源**，由 bench_obs 适配快照，不重写 host 采集与 broker 探测逻辑。
- `commitment.*` 5、`blueprint.*` 6、`capability.*` 6：语义属于业务/能力结果层，可复用定义与采集值，但须补全 owner / population / exclusions / null_policy / decision_use 后再发布。
- `tide.*` 13、`retro.*` 12：**不要直接沿用**。FACET ontology 的 Tide/retro 定义是旧口径，权威口径归 Tide `tide-eval/v2`（见下节冲突）。
- 快照文件是日桶覆盖写、无 revision；接入 bench_obs 时必须转成 `obs_fact_events` + `obs_metric_snapshots`（revision/quality/catalog_digest/source_reconciliation），不能把 JSON 文件当长期账本。

---

## 2. Tide 指标与快照（已与 bench_obs P1 对齐）

来源：
- `lib/tide-eval-v2.js`、`docs/tide-eval-observability-v2.md`
- 表 `tide.tide_eval_v2_snapshots`：13 行，`2026-12-16..2026-12-28`，41 个日字段 + payload `batch_metrics` 23 字段；`/api/tide/eval` 在读。
- `lib/eval-baseline.js`：legacy 14 个 `METRIC_DEFS`，表 `tide.tide_metric_snapshots` 13 行（`2026-12-15..2026-12-27`，旧 v1 口径，12-27 后停更）。
- `tide.tide_retro_snapshots`：7 行（`2026-12-22..2026-12-28`），`/api/tide/retro` 在读；文档指出旧 `tide-retro/v1` 曾把重复 regate 计入分母，出现 `gate_total=403 vs task.gate_settled 89` 的口径错误。
- 另有 `tide-eval-replay`（文档记录 pass@1 `20/25=80%`，skipped 5/stale 15）、回放语料、eval-delta 合入闸门记录；尚未形成统一快照表。

当前状态：
- bench_obs `tide-observation-v1` 定义 9 项（`tide.done_cards`、`tide.sessions`、`tide.sessions_per_done_card`、`retro.gate_total`、`retro.gate_pass`、`retro.gate_pass_code`、`tide.stale_reap`、`tide.eval.slot_hours_per_card_attributed`、`tide.eval.slot_hours_per_card_attributed_effective`），30 天回填 55,954 facts / 270 snapshots；与 legacy eval 108/108 对拍一致。
- 12-27 关键值对齐：Tide v2 `done_cards=3, sessions=50, gate_total=5, gate_pass=3, gate_infra_red=2, gate_pass_code=100, stale_reap=4`，bench_obs 同值。
- 旧 `/api/tide/eval` 仍走 legacy 19 字段（除已对拍字段外的剩余项），待迁入 bench_obs catalog 后再切默认读面并停写 legacy。

复用判断：
- **权威口径统一到 `tide-eval/v2` + bench_obs 根事实重算**。FACET ontology 里 25 个 Tide/retro 指标标为 deprecated/alias，由 Tide 域 owner 确认迁移映射，避免同名字段双公式。
- v2 的 41+23 字段逐步迁入 bench_obs catalog：能直接从根表算的（done/session/gate/attributed 等）继续由 evaluator 重算；只能从外部快照拿的（batch_metrics、replay 等）先用 adapter 导入并显式标注 `source_reconciliation.external_source` 与 `as_of`，后续再替换为根事实计算。
- `batch_metrics` 是 7d 滚动窗口，必须作为独立定义并登记 window_days，不能和日桶混用。

---

## 3. 协作指标 catalog（collab）

来源：`docs/long-term-collaboration-metrics.yaml`（catalog version 7，35 个 metric ids，7 族：continuity、memory_knowledge、decisions、standards、self_iteration、experience、guardrail；`metric_schema_version=1`；必填维度含 tenant/harness/role/generation/blueprint/profile/git_sha/windowStart/windowEnd 等）。
存储：`facet.collab_metric_snapshots`，本地实测 2,170 行、35 个指标。

当前实查：
- `catalog_version` 混存：`v4=420`、`v5=420`、`v6=35`、`v7=1295`。
- `data_quality` 约 1,049 行 `ok`，其余大量 `partial`（proxy 口径）；最新 `computed_at=1798313961811`（2026-12-27 03:39:21+08），并非持续更新。
- 未发现 launchd 定时采集；由请求/CLI 写入；读面 `/api/collab-metrics`、`/api/collab-metrics/compare`、`/api/collab-metrics/trend`。

复用判断：
- 复用 catalog YAML 与计算逻辑，不重写 35 指标。
- 接入 bench_obs 前先：只取最新 `catalog_version`（v7，必要时保留版本维度）；补固定调度（日/窗口）；`partial` 必须保留 `data_quality` 语义（写入 quality.status，不当成 `ok`）。
- 快照维度需完整保留 cohort 维度，不能压扁成无维度日桶。

---

## 4. solution-ops 业务域指标

来源：
- `server/routes/domain-ops.js`：`/api/solution/{yizuo-platform,serious-social,marketing,wanxing,investment-research}/ops`，schema `solution-ops/v1`。
- `facet/self-ops.js`：`/api/solution/facet/ops`，6 个 metrics：`facet_packs`、`facet_pack_versions`、`facet_versions_30d`、`facet_subscriptions`、`facet_mcp_servers`、`facet_skills`。
- 业务域示例：
  - marketing：`marketing_events_total`、`marketing_events_7d`、`marketing_page_views`、`marketing_cta_clicks`、`marketing_bookings`（跨 `cell_*` schema UNION，缺 `order_ref` 的 cell 归因不可比）。
  - wanxing：`workloads_live`、`workloads_online`、`calls_total`、`turns_24h`、`errors_24h`、`alerts`（远程 `/api/wanxing/v1/ops/overview`）。
  - serious-social / yizuo-platform：checks/signals/metrics（消息/会议新鲜度、订阅、会议数、身份关联等）。
  - investment-research：远程 fd-daas-mcp ops endpoint。

当前实查（canonical broker `127.0.0.1:3155`）：
- `GET /api/solution/facet/ops` → `503 {"schema":"solution-ops/v1","domain":"facet","available":false,"error":"solution-ops unavailable"}`。
- 其余 4 个 `/api/solution/.../ops` → `404`。
- 原因：`server/routes/domain-ops.js` 只在 `server.js` 挂载，不在当前 3155 broker 路由上。
- 这些接口都是请求时现算 checks/signals/metrics，无历史快照/append-only。

复用判断：
- 复用各域 builder（尤其是 marketing/wanxing 的查询逻辑），在 bench_obs 里只做 daily collector + 统一命名 `solution.<domain>.<metric_or_check>`，不把 HTTP 请求面当指标库。
- 先修 canonical broker 挂载/可用性；不可达时写 `quality=unavailable` + `gaps`，保留最后成功快照的 `as_of`，不得写 0。
- `blocked`/`unavailable` 与 verdict 状态映射需域 owner 定，不另造一套判定语义。

---

## 5. Pack 与 Agent 监控/遥测

来源：
- `lib/monitoring-spec.js`：校验 pack manifest 的 `monitoring` 段，要求非空 `anomaly_criteria`、`escalate.threshold/severity_default`、`notify=proposal-channel`。
- `packs/*/manifest.json`：仅 `packs/facet-steward-team/manifest.json` 有 `monitoring`（5 条 anomaly criteria、escalate high、notify proposal-channel）；`packs/bench` 与 `facet-steward-team` 有 dashboard（`workbench`、`steward-duty-console`），其余 pack 无声明。
- `lib/monitoring-adapter.js`：定义 12 个实时 Agent 指标（`agentHeartbeatSeconds`、`agentTurnDurationP50`、`agentTokensPerTurnAvg`、`agentErrorRate5m`、`agentMemoryWriteRate`、`agentMemoryReadRate`、`agentHandoffLatencyP95`、`taskQueueDepth`、`taskCompletionRate5m`、`taskFailureRate5m`、`memoryUsageRatio`、`pendingDistillCount`）及 4 条告警规则（`agent_stalled`、`agent_error_spike`、`memory_quota_exceeded`、`distillation_backlog`）。
- 实查：全仓搜索只在 `monitoring-adapter.js` 自身定义处命中，未发现 server/facet 调用；当前只是内存模块，无持久化接线。
- `server/usage-telemetry.js` 写 `pack_usage_events`、`subagent_usage_events`；读面 `/api/ops/pack-usage`、`/api/agent/usage`。
- 本地 PG 实测：`facet` 与 `tide` 库的 `pack_usage_events=0`、`subagent_usage_events=0`、`billing_snapshots=0`、`task_costs=0`、`marketing_events=0`、`comm_metric_counters=0`、`member_turn_events=0`；`trace.trace_events` facet=0 / tide=6；`harness_memory_usage_events=116`、`harness_capability_reuse_events=77`、`work_narrative_events=2072`（facet 库）。

复用判断：
- pack manifest 的 `monitoring` 是告警规则声明，不是数值指标定义；后续由 bench_obs 编译为 check/rule 定义并关联 pack owner，不重复造规则。
- `monitoring-adapter.js` 的 12 指标+4 规则先接线到 EventBus + 持久化（或定时快照），再接入 bench_obs；未接线前不能当数据源。
- `pack_usage_events`/cost 类表为空：先补写入方或明确降级 `unavailable`，不能以 0 计入训练/健康度。

---

## 6. 口径冲突清单（接入 bench_obs 前必须处理）

以 2026-12-27 为例，FACET metrics store 与 bench_obs/Tide v2 同名字段不一致：

| 指标 | FACET ontology / metrics store | bench_obs / Tide v2 | 冲突点 |
|---|---|---|---|
| `tide.done_cards` | 未排除 `--merge` | done_cards=3，排除 `--merge` | 是否排除 merge 占位卡 |
| `tide.sessions_per_done_card` | `sessions=47`, value `15.67`；分母 0 → 0 | `sessions=50`, value `16.7`；分母 0 → null + `no_denominator` | 快照时刻+口径+空值策略+小数位 |
| `tide.stale_reap` | 按 `closed_at` 落桶 | 4，按 `opened_at` 落桶 | 时间归属字段不同 |
| `retro.gate_total` / `retro.gate_pass` / `retro.gate_pass_code` | `gate_total=8, gate_pass=0, gate_pass_code=null`；unit=ratio；公式引用不存在的 `retro.gate_infra_red` | `gate_total=5, gate_pass=3, gate_pass_code=100`；unit=percent；显式排除 `gate_infra_red=2` | 分母是否含重复 regate / infra red；单位 0..1 vs 0..100 |
| `retro.settled_total` 等 | 来自旧 retro snapshot | 需由根表统一重算 | 旧 retro v1 分母曾严重偏大 |

注：部分差异也来自快照采集时刻（FACET 12-27 快照在 23:01，接近日终但非严格完整日），但公式、排除项、单位、空值策略本身已确定不一致。**结论：同名 Tide/retro 字段只能保留一个权威定义；建议 Tide eval v2/bench_obs 为准，FACET ontology 旧条目 deprecated + alias。**

其他待定：
- bench_obs `contracts.py` 当前定义 ID 前缀只允许 `tide.`, `retro.`, `collab.`, `solution_ops.`, `eval.`, `pack.`；接入 FACET 运维指标需要放开 `host.`, `facet.`, `commitment.`, `blueprint.`, `capability.`。
- bench_obs `FACT_SCHEMAS` 目前只有 Tide 三类 fact schema；接入外部指标快照需要新增 `facet.metric_snapshot`（或通用外部快照 schema）。
- `store.latest_catalog()` / `query.list_definitions()` 默认只取最新单个 catalog；多 catalog（platform/tide/collab）并存时需要一个查询层合并或按 domain 过滤，否则新 catalog 会遮住 Tide。
- FACET `/api/tide/observation` 当前对 bench_obs snapshots 未按 Tide 定义集合过滤；加入 platform snapshots 后需要过滤，避免读面混入非 Tide 值。

---

## 7. 建议落地顺序（复用优先）

> 2026-12-28 进展：第 1 步 P1.1 已落地并本机实测（catalog `platform-observation-v1` 20 条、adapter `facet-metrics`、多 catalog 查询、FACET Tide 读面域过滤），证据见 `docs/bench-observation-dogfood.md` 第 8 节。

1. **P1.1 运维指标复用（已完成）**：从 FACET `facet-metric-ontology` 抽取 `host.*` 8 + `facet.*` 12 发布为 `platform-observation` catalog；bench_obs 新增 `facet-metrics` 快照 collector，读 `~/.facet/metrics/snapshots.json` 完成完整日桶回填；不重写 host/facet 采集器。同时让 query 支持多 catalog latest 合并、定义校验放开前缀、FACET observation 只取 Tide 域快照。
2. **P1.2 Tide 全覆盖**：把 `tide-eval/v2` 剩余日字段/批字段迁入 bench_obs catalog；能根事实重算的继续重算，外部快照 adapter 作为过渡；旧 eval 19 字段迁完后切 FACET 默认读面并停写 legacy。
3. **P2 协作指标**：修 collab catalog 版本混存 + 定时采集，接入 35 指标。
4. **P2 solution-ops**：修 3155 broker 挂载，转 daily collector；先做 marketing/wanxing，远程域保留 as_of/unavailable 语义。
5. **P3 Pack/Agent**：接线 `monitoring-adapter` 到 EventBus 并持久化；pack monitoring 声明编译为 check；补 pack usage/cost 写入方。

原则：
- bench_obs 统一拥有信封、catalog release/digest、日桶窗口、quality/gaps、revision、checkpoint 与训练导出；既有层只做 collector/定义来源。
- 不把旧快照原样导成 canonical；只接已定义 owner/formula/quality 的指标，冲突字段先定权威口径。
- 任何不可达/空数据写 `null + unavailable + gap`，不写 0；不伪造训练样本。
---

## 8. Pack/Agent 接线结果（2026-12-28）

- `monitoring-adapter.js` 已由 `facet/agent-monitoring.js` 在 FACET 3155 进程中正式接线：`AgentEventBus`（JSONL：`<DATA_ROOT>/agent-monitoring/events.jsonl`）+ `createMonitoringAdapter`（12 指标 + 4 告警规则）；事件、告警、快照落 `facet` 库 `facet_monitoring` schema，并在重启时重放近 24h 事件。
- ACP 对话回合已真实接入：`facet/acp-chat.js` 在每轮 turn 开始发 `agent.lifecycle.started`，结束时按结果发 `task.execution.completed|failed`（含真实 `durationMs` 与可用 token usage），并写入 `main.pack_usage_events`（`user_email/agent_id/outcome/duration_ms/session_id`）。实测本机 doubao 真实回合 1 次 → 2 条 agent events + 1 条 pack_usage_events（duration 9357ms，outcome done）。
- Pack `monitoring` 声明已编译：`facet/pack-monitoring.js` 从 `packs.pack_versions` 最新版本读取，实测 12 个 Pack 声明监控、60 条 anomaly_criteria、0 校验错误、12 个 high severity；自由文本判据编译为 `executable:false` / `requires_operator_review:true`，不伪装成自动阈值。
- 既有台账复用（不另造）：`main.subagent_usage_events`（仍无行）、`task_flows.task_costs`（0 行 → 指标 `unavailable/no_task_cost_rows`，未写假 0）、`packs.billing_snapshots`（24 行、3 个用户，最新余额合计 `$101,039,995.66`，含 1 亿 trial 余额）。
- 之前文档中“`packs.billing_snapshots=0` / `pack_usage_events=0` / `monitoring-adapter 未接线”的实查结论是 2026-12-27 状态；截至 2026-12-28：`pack_usage_events=1`（真实 ACP 回合写入）、`billing_snapshots=24`、`monitoring-adapter` 已接线并持续写入 `facet_monitoring.agent_events/agent_alerts/agent_snapshots`。
- bench_obs 已发布 `pack-observation-v1`（31 定义）并实采 31 facts / 31 snapshots；缺失指标分别记为 `no_denominator`（无 token 样本）或 `unavailable`（无 task_costs 行），见 `docs/bench-observation-dogfood.md` 第 9.4 节。

---

## 9. Pack/Agent 增强接线（2026-12-28 晚）

- `main.pack_usage_events` 已由 FACET `facet/agent-monitoring.js` 幂等加 8 列：`prompt_tokens/completion_tokens/total_tokens/cache_read_tokens/cache_write_tokens/model/cost_usd/cost_basis`；`facet/acp-chat.js` 的回合监控写真实 token/成本（缺 usage 或模型无价 → null + cost_basis null/partial，不写假 0）。
- `POST /api/agent/monitoring/subagent-usage` 与 runtime `recordSubagentUsage` 已接通 `main.subagent_usage_events` 写入；读面 `subagent_turns_total/subagent_tokens_total` 复用既有口径。
- `monitoring.anomaly_criteria` / `monitoring.rules` 支持结构化规则（metric/op/threshold/severity）；`evaluatePackMonitoringRules` 对 `/api/solution/pack-monitoring/ops` 报告自身指标求值，命中规则幂等写 `facet_monitoring.agent_alerts`，缺失指标/值记 `unavailable` + gap；存量 12 Pack 60 条自由文本保持 `executable=false`，以 `blocked` + `no_executable_rules` 明示待 owner 迁移。
- 读面新增 `usage_cost_usd_total`、`monitoring_executable_rules_total`、`monitoring_rules_triggered`、`monitoring_rules_unavailable`（pack catalog 已由 31→35 定义；为避免同 release/version 改写历史 digest，这 35 条已冻结到新的 `pack-observation-v2`，digest `9412259bbdd3bbf29fa652c4630a260664efbdebae08d806d17da48f1e11f85c`）；bench_obs 增补训练导出层（默认 ok/partial，显式排除 null/unavailable/stale 并写 manifest limitations）。
- 详细验证见 `docs/bench-observation-dogfood.md` 第 10–11 节。
