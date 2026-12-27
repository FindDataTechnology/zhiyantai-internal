# Spec Delta — bench-observation

## Purpose

统一观测内核属于知验台：提供结构化观测事实、版本化指标/检查定义、append-only 快照、判定台账桥接、采集健康与重放，以及同源的统一读面。FACET/Tide 是生产者与消费者；内核不另建在 FACET，也不把运行事实当成本体 KU。

> P0 范围：本 change 只落 `docs/bench-observation-contract.md`、`docs/bench-observation-catalog-map.yaml` 与规格/设计/蓝图；以下运行时行为由 P1–P3 后续 change 实现并验收，本 change 不声称已完成。

## ADDED Requirements

### Requirement: 唯一观测内核归属与存储边界

观测内核 SHALL 落在知验台 kernel 能力内（`src/bench/obs/` 与 kernel 路由扩展）；观测事实与快照 SHALL 存于独立 database `bench_obs`（同 PostgreSQL 实例、独立 role/逻辑隔离）；MUST NOT 在 FACET 另建第二套指标目录或快照存储。业务源表 SHALL 保持权威，采集 MUST NOT 回写或污染源表；观测事实 MUST NOT 写入 `knowledge_units`。

#### Scenario: 观测事实写入独立库而非 KU
- **WHEN** P1 采集器写入一条合法观测事实
- **THEN** 行落在 `bench_obs.obs_fact_events`，`knowledge_units` 无新增行；源表内容不变

#### Scenario: 独立 role 无权写主库
- **WHEN** 使用 `bench_obs` 的观测 role 连接并尝试写知验台主库表
- **THEN** 数据库拒绝；主库与观测库不共享事务

#### Scenario: 观测事实不被当作本体事件
- **WHEN** `add-ontology-event-units` 未归档或未启用
- **THEN** `obs_fact_events` 仍可写入并校验 schema，不要求 `external_key=event:<event_type>:...`，不依赖 ontology-events 写闸

### Requirement: 统一事实信封与校验

每条观测事实 SHALL 符合 `obs.fact/v1`：必填 `schema_name`、`schema_version`、`event_id`、`occurred_at`、`recorded_at`、`tenant_id`、`source`、`owner`、`subject`、`dimensions`、`payload`；`payload` SHALL 按已注册 schema 校验；同一 `(tenant_id, event_id)` 重放 MUST 幂等且语义一致。缺失 `tenant_id`、无 schema、维度缺失或类型非法 MUST 在写入前拒绝并点名具体字段。

#### Scenario: 重复事件重放不重复计数
- **WHEN** 同一 `tenant_id + event_id` 的观测事实被采集器重放两次
- **THEN** `obs_fact_events` 只保留一行（或幂等更新），快照分子/分母不重复计数

#### Scenario: 无租户或未知 schema 被拒
- **WHEN** 事实缺 `tenant_id` 或 `schema_name` 未注册
- **THEN** 写入被拒，错误点名字段/未知 schema，`obs_fact_events` 无新行

### Requirement: 指标与检查定义为版本化域资产

指标/检查 SHALL 作为知验台域工作区的版本化资产管理（复用模板分层/创作/评审/发布/分发），MUST NOT 硬编码在消费者代码中；每个定义 SHALL 含单位、总体、分子/分母（ratio 必填）、具名排除项、空值策略、维度、owner、版本、freshness、evaluator、decision_use、aliases。发布 SHALL 生成不可变 catalog release（payload + digest）；采集运行时 SHALL 绑定并记录 `catalog_release_id` 与 `catalog_digest`；旧字段名 SHALL 通过 aliases 兼容解析。

#### Scenario: 发布 catalog release 并绑定采集
- **WHEN** 专家在域工作区发布某 MetricDefinition 的版本 v
- **THEN** 生成带 digest 的不可变 release；`bench_obs.obs_catalog_releases` 可按 digest 幂等加载；后续快照带 `definition_id=v/catalog_digest`

#### Scenario: 消费者查询同一定义版本
- **WHEN** 人类读面与 Agent MCP 查询同一指标窗口
- **THEN** 两者返回相同 definition_version、值、样本量与 quality，差异为 0

#### Scenario: 别名迁移不破坏旧 ID
- **WHEN** 新定义声明旧 ID（如 `tide-eval-v2.gate_pass_code`）为 alias
- **THEN** 按旧 ID 查询仍可解析到 canonical 定义并标注 alias，不产生双份口径

### Requirement: 指标快照 append-only 且空值诚实

快照 SHALL 按 `obs.snapshot/v1` 写入 `obs_metric_snapshots`：逻辑 `snapshot_id`（definition/version/window/cohort/catalog digest）+ 递增 `revision`；重算与迟到修正 SHALL 新增 revision，MUST NOT 覆盖旧 revision。每次快照 SHALL 带 `window_start`/`window_end`（半开区间）、`value`、`numerator`、`denominator`、`sample_count`、`quality{status,gaps}`、`source_reconciliation`；分母为 0 或样本不足 MUST 返回 `value=null` 与具名 `quality_gap_code`，MUST NOT 返回 0 或伪造百分比。

#### Scenario: 重算不覆盖历史
- **WHEN** 同一逻辑快照因迟到数据重算
- **THEN** 生成 revision n+1，revision n 仍可查；latest 视图指向 n+1；旧快照可解释为当时结果

#### Scenario: 分母为 0 不写 0
- **WHEN** 指标窗口内有效分母为 0
- **THEN** 快照 `value=null`、`quality.status=no_denominator` 并带 `quality_gap_code=no_denominator`；读面显示不可评而非 0%

### Requirement: 判定复用 eval-verdict-ledger

观测检查/门禁 SHALL 通过既有 `eval-verdict-ledger` 记录结论：沿用门闭集 `{no-worse, regression, all-pass, calibrated}`、结局闭集 `{pass, fail, inconclusive}` 与通道 `{text, data, external-suite}`；MUST NOT 新建第二套 verdict 存储或私扩闭集。`subject` SHALL 指向 metric_definition/metric_snapshot/domain_window；`ruler_digest` SHALL 纳入定义版本、catalog digest、排除项与最小样本规则；样本不足、基线不可比、ruler digest 变化 MUST 产生 `inconclusive`（口径迁移不得直接判差）；未校准判官结论 MUST 标 `provisional=true`。

#### Scenario: 样本不足判 inconclusive
- **WHEN** 当前窗口样本量小于定义声明的 min_samples
- **THEN** verdict 为 inconclusive 且带具名原因，不写 fail，不触发回归阻断

#### Scenario: 口径迁移不判回归
- **WHEN** 新快照 rubric/ruler digest 与基线不同（排除项或定义版本变化）
- **THEN** 判定为 inconclusive/口径迁移并登记，必须在新 ruler 下重建基线后才能判 no-worse/regression

#### Scenario: 判定关联快照与基线
- **WHEN** 对某窗口执行回归检查
- **THEN** verdict 记录 subject（快照/窗口）、baseline 快照/run ID、ruler digest、结局与 provisional 标记；观测快照只存 verdict_id 引用

### Requirement: 采集运行时健康、重放与重建

每个采集器 SHALL 注册 collector_id/version、source_key、schema、维度、游标与 PII 字段；每次运行 SHALL 写 `obs_collector_health` 并覆盖 declared vs produced、维度缺失率、freshness、catalog/collector drift、source_reconciliation 与具名 gaps；状态闭集 `ok | partial | unavailable | drift`。增量游标 SHALL 写入 `obs_ingest_checkpoints`；`rebuild --from --to --metric --reason` SHALL 生成新 revision 且不修改源表；回填/实时双跑 SHALL 逐快照对拍并报告差异。

#### Scenario: 定义声明字段未被产出
- **WHEN** 某 collector 声明的字段在源表缺失或未产出
- **THEN** 本次运行 health=partial/unavailable 并列出缺失字段 gap，不把缺失块填 0，其他块照常产出

#### Scenario: catalog digest 漂移标红
- **WHEN** 运行中 collector 使用的 catalog_digest 与已发布 release 不一致
- **THEN** health=drift 并阻断该 collector 推出当前口径快照

#### Scenario: 重建不覆盖旧 revision 且可重放
- **WHEN** 执行 `rebuild --from --to --metric ... --reason late_fix`
- **THEN** 新 revision 落库、旧 revision 保留、重放同一区间幂等不重复；源表不变

### Requirement: 统一读面与分级 trace/隐私

统一读面 SHALL 由 kernel 路由 `/api/v1/obs/*` 与同源 MCP 工具提供，响应 SHALL 带 definition version、window、sample_count、quality、source、catalog digest；人类页面与 Agent MUST 读同一份事实。高量 trace（Agent 轮次/工具 span/对话原文）MUST NOT 默认进入观测事实表；确需采样时 SHALL 写独立分区/表、脱敏并设短 TTL（默认 14–30 天）；评测/审计证据 SHALL 只存引用与 digest。`tenant_id` 必须租户过滤；无租户写入 MUST 拒绝。

#### Scenario: 人类读面与 MCP 同源
- **WHEN** 用同一 token/租户经 `/api/v1/obs/snapshots` 与 MCP `obs_snapshot` 查询同一窗口
- **THEN** 返回相同值、quality、definition_version、catalog_digest

#### Scenario: 无租户写入被拒
- **WHEN** 请求缺少 tenant_id 或试图跨租户查询
- **THEN** 写入被拒 / 查询只返回调用方授权租户，不返回其他租户行

#### Scenario: 原文默认不落事实库
- **WHEN** Agent 对话/工具 span 产生
- **THEN** 默认不写 `obs_fact_events`；仅保留可选证据引用/digest；开启采样时写独立 trace 表且按 TTL 清理

### Requirement: 新域接入零内核改动

新增领域 SHALL 仅通过领域模板（复用既有分层与 extends/aligned_with）、域资产指标/检查定义（含 seed manifest 进入起草）与领域包采集器/只读 ops 上游接入；MUST NOT 修改内核代码或写死域逻辑。远程域沿用 `solution-ops/v1` 的只读 opsUrl 模式；每个新域 SHALL 通过统一验收（契约校验、dry-run 健康、统一读面同源同值、verdict/迁移记录）。

#### Scenario: 新增域不需要改内核
- **WHEN** 新增一个领域并发布其模板、定义与采集器
- **THEN** 无需改 `src/bench/obs/` 代码即可注册采集、产出快照并通过统一读面查询

### Requirement: P0 只落契约与映射（本 change 范围）

本 change SHALL 只新增契约文档、目录映射、OpenSpec 规格/设计与跨仓蓝图/change（`paas-tide`）；MUST NOT 修改任何业务写路径、创建 `bench_obs` 表/库、运行采集或切换读面。现有目录须逐项映射到 canonical 定义或明确 gap/priority；P1–P3 由后续独立 change 实现，故事在本 change 中保持 draft 并以文档/映射校验为 P0 验收。

#### Scenario: P0 交付边界可机检
- **WHEN** 对本 change 执行 `git diff --stat` 与 `openspec validate add-bench-observation --strict`
- **THEN** 变更仅包含 `docs/bench-observation-*` 与 `openspec/changes/add-bench-observation/*`，校验通过；无代码/运行态改动

#### Scenario: 目录映射覆盖四套现有目录
- **WHEN** 审阅 `docs/bench-observation-catalog-map.yaml`
- **THEN** 包含 facet-metric-ontology/v1（62）、tide-eval/v2、tide-retro、legacy tide_metric_snapshots、collab-metric-catalog/v1（35）、solution-ops/v1（5 域）与源表盘点/空表缺口；每项标 target_status 与 gaps