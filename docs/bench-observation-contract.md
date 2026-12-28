# 知验台观测契约（bench-observation-v1，P0 草案）

> 状态：P0 契约草案（2026-12-28）。本文件定义**统一观测内核**的归属、数据契约、指标定义契约、结论台账桥接与接入边界；不含运行时代码，不改任何业务写路径。实现节奏见 `openspec/changes/add-bench-observation`。
>
> 相关文件：
> - 产品蓝图：`paas-tide:product-blueprints/bench-observation.yaml`（story `us-bench-obs-*`）
> - 现有目录清账映射：`docs/bench-observation-catalog-map.yaml`
> - 知验台侧 change：`openspec/changes/add-bench-observation`
> - FACET 消费侧 change：`paas-tide:openspec/changes/facet-bench-observation-consumer`

## 1. 定位与不变量

知验台（bench / zhiyantai）提供**统一观测基础设施**，FACET、Tide、协作（collab）、解决方案域（solution-ops）是它的**生产者与消费者**。核心不变量：

1. **只有一个观测内核**：采集运行时、事实/快照库、指标与检查定义、判定桥接、统一读面都在知验台；FACET/Tide/领域包不得另建第二套指标目录或快照存储。
2. **定义与事实分离**：本体词表、领域模板、指标/检查定义属于**域语义资产**（既有本体/域工作区/专家创作与发布链路，作为域资产管理，不灌进知识单元 KU）；运行事实与快照属于**观测数据**（独立数据库 `bench_obs`，不写入 `knowledge_units`，不把本体知识库当事实表）。
3. **源账本权威不变**：`task_events`、`work_artifacts`、`work_records`、`marketing_events` 等业务源表仍是其领域事实的权威记录；观测库只存可重放的事实副本、快照和采集运行记录。采集失败不得回写或污染源表。
4. **口径只定义一次**：一个指标只有一个权威定义（公式、总体、分子/分母、排除项、维度、空值策略、owner、版本）；看板、日报、Agent MCP、复判共用同一份定义与快照。
5. **证据与结论复用台账**：观测可把判定写给知验台既有 `eval-verdict-ledger`；不新建第二套 verdict 存储，不扩大门/结局闭集；观测域按既有规则提交 `subject/ruler digest` 与 `provisional`。
6. **诚实数据**：分母为 0、样本不足、采集断流、维度漂移必须显式呈现为 `null`/`inconclusive`/`unavailable`/quality gap，不得折成 0、伪造百分比或静默跳过。
7. **高量 trace 不进事实库**：Agent 轮次、工具 span、对话原文默认不进 `bench_obs` 的事实表；按分级策略采样、脱敏、短 TTL 存独立分区，评测证据只存引用与 digest。
8. **租户与权限是一等维度**：`tenant_id` 从第一行写入起必填；对外读面按调用方权限过滤；P3 落 RLS 前先用应用层强校验并拒绝无租户写入。

## 2. 存储与归属边界

- **独立数据库**：`bench_obs`（同一 PostgreSQL 实例内的独立 database + 独立 role；遵守“本机/集群单 PG 实例、组件按 role+database+schema 逻辑隔离”的原则，不新起 PG 进程）。
- **主库业务数据不跨库事务**：知验台主库（域/模板/工作区/资产创作发布）与 `bench_obs` 不共享事务；通过**已发布 catalog release 的不可变副本 + digest**衔接，见 §4.2。
- **`bench_obs` 初始表**（P1 落库，名称冻结为逻辑表名）：

| 表 | 用途 | 关键约束 |
|---|---|---|
| `obs_catalog_releases` | 已发布指标/检查定义目录的不可变快照 | `(catalog_release_id, digest)` 唯一；只插入不更新；记录发布来源、发布时间 |
| `obs_fact_events` | 结构化观测事实信封（规范化事实层） | 主键 `(tenant_id, fact_id)`；`event_id` 幂等；`occurred_at` 必填；`schema_name/schema_version` 校验 |
| `obs_metric_snapshots` | 指标/检查在给定窗口与 cohort 下的快照 | 主键含 `snapshot_id`、`revision`；append-only；唯一活跃版本视图 `obs_metric_snapshots_latest` |
| `obs_ingest_checkpoints` | 每个采集器的增量游标与水位 | 主键 `(tenant_id, collector_id, source_key)`；记录 committed offset/watermark |
| `obs_collector_health` | 每次采集运行的健康与缺口 | 每次运行一行；状态闭集；缺口独立列出 |
| `obs_trace_spans`（分级独立表/分区） | B 层高量 trace（可选、采样、短 TTL） | 不与 `obs_fact_events` 混表；默认 14–30 天保留；禁止整段对话原文默认落库 |

> 实际 DDL 由 P1 change 引入，必须幂等、带 schema 版本；不得在 `knowledge_units` 里建观测表。

## 3. 事实信封（obs.fact/v1）

所有生产者的结构化观测事实统一为 `FactEnvelope`。字段分三段：**标识/时间**、**主体/维度**、**内容/溯源**。

### 3.1 必填字段

| 字段 | 类型 | 说明 |
|---|---|---|
| `fact_id` | string | 观测库内全局唯一 ID；推荐 `sha256(tenant_id, event_id, schema_name)` 或生产者稳定 ID；不可变 |
| `event_id` | string | 生产者幂等键（源表主键/事件 ID 的确定性映射）；同一 `(tenant_id, event_id)` 重放必须同义 |
| `schema_name` | string | 闭集注册名，如 `tide.task_event`; 与 `schema_version` 一起决定校验规则 |
| `schema_version` | integer | 从 1 起；只增不改语义；破坏性变更升 major 并双写过渡 |
| `occurred_at` | timestamptz | 业务发生时间（UTC 存储）；迟到事件必须保留原值 |
| `recorded_at` | timestamptz | 进入观测库的时间（UTC 存储） |
| `tenant_id` | string | 租户隔离键；无租户写入直接拒绝（不得默认 `default`） |
| `source` | object | `{system, table_or_endpoint, record_key, collector_id, collector_version}` |
| `owner` | object | `{domain_id, workspace_id, owner}`；必须与已发布目录中的域/工作区一致 |
| `payload` | object | 规范化事实字段；按 schema 校验，禁止无 schema 的任意 JSON |

### 3.2 统一维度（能取到就必须带；不可用 `null`，不编造）

- **时间与窗口**：`occurred_at`；快照另带 `window_start`/`window_end`（半开区间 `[start, end)`，UTC；展示时区可配置，默认 `Asia/Shanghai`）。
- **身份与归属**：`tenant_id`、`domain_id`、`workspace_id`、`profile_id`、`profile_version`、`blueprint_version`、`git_sha`、`generation`、`lane`、`pack`、`harness`、`role`。
- **主体与关联**：`subject_kind` + `subject_key`（如 `task:<id>`、`change:<id>`、`card:<id>`、`artifact:<digest>`、`window:<window_id>`）；可选 `correlation_id`、`parent_fact_id`。
- **证据引用**：`evidence_refs[]` = `{kind, locator, digest, as_of}`；只存引用与摘要，不默认内联原始产物/长文本。

> 维度由 `collab-metric-catalog/v1` 的必填维度（`metricSchemaVersion, generation, blueprintVersion, gitSha, profileId, profileVersion, tenantId, harness, role, windowStart, windowEnd`，可选 `lane, pack`）与 Tide/FACET 现有字段取**并集**；新定义按需声明自己实际使用的维度子集，未使用维度允许省略而不是填 `unknown`；**禁止**把缺失维度填成 `"unknown"`/`"default"` 来混 cohort。

### 3.3 示例

```json
{
  "schema_name": "tide.task_event",
  "schema_version": 1,
  "event_id": "task_events:184421",
  "occurred_at": "2026-12-28T03:14:00Z",
  "tenant_id": "t-finddata",
  "source": {
    "system": "tide",
    "table_or_endpoint": "public.task_events",
    "record_key": "184421",
    "collector_id": "tide.task-events",
    "collector_version": "0.1.0"
  },
  "owner": {"domain_id": "tide", "workspace_id": "tide-exec", "owner": "tide-team"},
  "subject": {"kind": "task", "key": "task:184421"},
  "dimensions": {
    "harness": "doubao-acp",
    "lane": "fix",
    "profile_id": "default",
    "git_sha": "a22d3f5992"
  },
  "payload": {"event_type": "card_done", "from_status": "reviewing", "to_status": "done"},
  "evidence_refs": []
}
```

### 3.4 与本体事件契约的关系

- **不混用**：知验台已有 `event_types` 闭集 / `kind=event` KU 写闸（用于人工/专家整理的本体事件知识）；本契约的 `obs_fact_events` 是**运行动观测事实**，不写 `knowledge_units`，不要求 `external_key=event:<event_type>:...`，也不因本体 active change 未归档而阻塞。
- **对齐不重复**：域模板可以声明 `event_types` 与观测 schema 的 `ontological_event_type`（可选对齐字段）；对齐只表达“这个观测事实对应哪类本体事件”，不改变事实存储与校验路径。指标定义引用的是**域资产**，不是 KU 行。

## 4. 指标与检查定义（领域资产）

### 4.1 定义模型

指标/检查是知验台**域工作区管理的领域资产**（复用现有模板分层与专家创作/评审/发布/分发流程），不写入 KU 正文；可随领域包提供 seed manifest，但 seed 只能进入提案/草稿，不能绕过评审直接生效。

`MetricDefinition` 必备字段：

| 字段 | 说明 |
|---|---|
| `id` | 全局稳定 ID；见 §4.3 命名规则；一旦发布不可改义，只升版 |
| `version` | 语义版本（整数递增）；公式/总体/排除项任何改变都升版 |
| `title` / `description` | 人读名称与一句话定义 |
| `owner` | `{domain_id, workspace_id, owner}`；变更责任到人/岗位 |
| `status` | `draft` / `active` / `deprecated`；`deprecated` 必须给 `superseded_by` |
| `kind` | `metric` / `check`；check 包含阈值/判定说明 |
| `unit` | 如 `cards`、`percent`、`seconds`、`tokens`、`count`、`ratio` |
| `population` | 总体定义（哪些事实/窗口/租户/维度参与） |
| `numerator` / `denominator` | 分子/分母表达式或聚合器引用；ratio 指标必填；计数指标仅 numerator |
| `exclusions` | 具名排除项列表（每项 `code`、理由、对分子分母的影响） |
| `null_policy` | 分母 0/样本不足/上游缺失时的结果策略：`null` + `quality_gap_code`（默认，不写 0） |
| `dimensions` | 允许/必需的分组维度 |
| `freshness` | 期望刷新频率、最大延迟、断流阈值 |
| `evaluator` | 评估方式：声明式（公式）或已注册的领域评估器 ID；领域评估器只实现计算，不定义口径 |
| `decision_use` | 该指标/检查用于什么决策/门（指导迭代）；避免无消费者的指标堆目录 |
| `aliases` | 兼容旧 ID（例如 `facet-metric-ontology/v1` 的旧 ID），迁移期双向解析、发布后只读 |

**语义约定**：
- 质量比默认分子/分母来自可核对的库行；分母为 0 返回 `null` 并带 `quality_gap_code = no_denominator`（复用 `domain-quality-metrics` 惯例），不返回 0% 或 100%。
- 门禁通过率等“排除基础设施红”的口径必须把排除项写进 `exclusions`，并体现在 `ruler_digest` 中；不允许只靠消费者代码注释解释。
- 阈值不在公式里硬编码；检查的阈值作为版本化字段或独立 Check 定义，修改阈值必须留痕/升版。
- 领域评估器通过注册表登记：`(evaluator_id, input_schemas, output_schema)`；内核不 import 任何产品线模块，领域包不得就地改公式。

### 4.2 发布与绑定

1. 专家在域工作区起草/评审/发布 `MetricDefinition`（沿用现有本体/域资产发布链路）。
2. 发布时生成不可变 **catalog release**（JSON 清单 + `digest`），推送到消费者与 `bench_obs.obs_catalog_releases`（按 digest 幂等加载；运行时不直接读主库内部表）。
3. 采集运行时在 `obs_collector_health` 记录 `catalog_release_id` / `catalog_digest`；与已发布目录不一致时健康为 `red`（口径漂移），拒绝把旧公式的新快照冒充当前口径。
4. 快照自身带 `definition_id + definition_version + catalog_digest`；查快照可按当时定义版本解释。

### 4.3 命名规则

- 已有 `facet-metric-ontology/v1` 的 ID（`host.*`、`facet.*`、`tide.*`、`retro.*`、`commitment.*`、`blueprint.*`、`capability.*`）**原样保留为 canonical ID**，避免双写映射。
- Tide v2 字段：与已有 `tide.*` / `retro.*` 语义一致且公式对齐的复用原 ID（如 `done_cards` → `tide.done_cards`、`gate_pass_code` → `retro.gate_pass_code`）；其余用 `tide.eval.<field>`，旧字段名登记为 `aliases`。
- 协作目录 `collab-metric-catalog/v1` 保留原 metric 名为 canonical ID，命名空间标 `collab`（读面可显示 `collab.<id>`）；`metric_schema_version` 进入定义版本与快照契约。
- 解决方案域 `solution-ops/v1`：`solution.<domain>.<metric_or_check>`；远程 `opsUrl` 产物只作输入事实/规范化来源，不在内核里写死域逻辑。
- 新 ID 不得与已有 ID 仅靠大小写/分隔符区分；发布时校验全局唯一与别名冲突。

### 4.4 定义示例

```yaml
id: retro.gate_pass_code
version: 2
title: 评审门通过率（排除基础设施红）
owner: {domain_id: tide, workspace_id: tide-retro, owner: tide-team}
status: active
kind: metric
unit: percent
population: >-
  窗口内已结算的评审门记录（gate_total），排除 gate_infra_red 标记的基础设施异常
numerator: gate_pass
denominator: gate_total - gate_infra_red
exclusions:
  - code: infra_red
    reason: CI/运行基础设施异常不是代码质量信号
    impact: 从分母剔除
  - code: forced_closed
    reason: 强关卡单列，不计入正常通过率
    impact: 从分子分母剔除并在快照缺口单列
null_policy: {when: denominator_zero, result: null, quality_gap_code: no_denominator}
dimensions: [tenant_id, generation, blueprint_version, git_sha, profile_id, harness, lane]
freshness: {cadence: daily, max_lag_minutes: 30}
evaluator: declarative
decision_use: Tide 迭代门与回顾；用于判断流程改动是否真的减少代码失败
aliases: [tide-eval-v2.gate_pass_code, retro.gate_pass_rate]
```

## 5. 指标快照（obs.snapshot/v1）

快照是“某定义在给定窗口/cohort 下的计算结果”，**append-only 修订**；同一逻辑快照重算不覆盖历史，而是新增 `revision` 并让 `latest` 视图指向最新有效版本。

必填字段：

- `snapshot_id`：稳定逻辑键（`definition_id + definition_version + window + cohort_key + catalog_digest`）
- `revision`：从 1 递增的整数；重算/迟到数据修正必须升 revision
- `definition_id` / `definition_version` / `catalog_digest`
- `tenant_id` + 维度/cohort 值（`cohort_key` 为所有必填/声明维度的规范哈希）
- `window_start` / `window_end`（半开区间）、`timezone`、`computed_at`
- `value`（number/null）、`numerator`、`denominator`、`sample_count`
- `quality`：`status`（`ok|partial|unavailable|no_denominator|stale`）、`gaps[]`（具名 code+detail）、`upstream_freshness_at`；`unavailable` 与 `stale` 必须带至少一条 gap。`stale` 表示上游本轮不可达、沿用了同 domain 最近一次 `available=true` 的快照：`payload`/`dimensions` 保留 `as_of` 与 `stale_of_generated_at_ms`，`source_reconciliation.stale=true`，不能当作实时值直接做新的告警判定。
- `source_reconciliation`：源行数/可归因行数/未归因行数（可空，但若声明采集必须给）
- `payload`：仅放快照需要的可核对中间量；不得塞原文/对话
- `verdict_ref`：如果该快照触发了检查判定，引用 `eval-verdict-ledger` 的 `verdict_id`，不内联第二套判定

`obs_metric_snapshots_latest` 按 `snapshot_id` 取最大 `revision`（且 `invalidated_at IS NULL`）；任何 consumer 读窗口必须明确 `as_of` 或 `catalog_release`，默认读最新但不回写旧值。

## 6. 判定桥接（复用 `eval-verdict-ledger`）

- 观测检查/指标门禁复用既有 `src/bench/verdicts.py` 的纯规则：门闭集 `{no-worse, regression, all-pass, calibrated}`，结局闭集 `{pass, fail, inconclusive}`，通道 `{text, data, external-suite}`。
- `subject` 映射：`subject_kind`（如 `metric_definition` / `metric_snapshot` / `domain_window`）、`subject_key`、`subject_version`；`ruler_kind/key/digest` 包含定义版本、catalog digest、排除项与最小样本规则；基线用 `baseline_run_id`/基线快照 ID。
- 判定规则归属：
  - `no-worse` / `regression`：比较同口径的当前窗口 vs 基线窗口；`min_samples` 不满返回 `inconclusive`，不返回 fail。
  - `all-pass`：只用于二值检查集合。
  - `calibrated`：由已校准判官/人工标定后推导；未校准只能 `provisional=true`，不得伪装确定结论。
- `inconclusive` 不等于 `fail`；`ruler_digest` 不同属于口径迁移，不得直接判差，必须在新 ruler 下重建基线或显式标记迁移窗口。
- 需要新门或新结局时，先改 `eval-verdict-ledger` 规格并评审；观测内核不得私自扩闭集。

## 7. 采集运行时、健康与重放

### 7.1 运行时模块（P1 落位，不改现有业务写路径）

- `src/bench/obs/`：`contracts.py`（信封/定义/快照 schema 校验）、`store.py`（`bench_obs` DDL/读写）、`runtime.py`（collector 调度/checkpoint/health）、`query.py`（统一读面）、`verdict_bridge.py`、`templates.py`（领域模板块）。
- `src/web/routes/obs_api.py`：挂到 `src/web/kernel_routes.py` 的 kernel router（只读 + 受控管理动作），不给领域包加业务写接口。
- `scripts/bench_obs.py`：CLI 入口（`bootstrap-schema`、`collect --collector`、`rebuild`、`status`、`query`、`health`），供定时任务/运维/验收复跑。
- `src/bench/obs/collectors/` 或由领域包注册采集器：内核只提供 registry 与运行框架；Tide/FACET/领域包以插件形式注册，不在内核写死其查询。
- 读面（P1 起）：`GET /api/v1/obs/definitions`、`/api/v1/obs/snapshots?definition=&window=&as_of=`、`/api/v1/obs/timeline`、`/api/v1/obs/compare`、`/api/v1/obs/health`、`/api/v1/obs/catalog-release`、`/api/v1/obs/export/training`；MCP 工具同源：`obs_definitions`、`obs_snapshot`、`obs_health`、`obs_compare`、`obs_catalog`。所有响应必须带 `definition_version`、`window`、`sample_count`、`quality`、`source`。
- 训练导出（`src/bench/obs/export.py`，CLI `bench_obs.py export-training --from --to --out`）：只导出 active 快照，默认仅 `quality.status in (ok, partial)`；显式 `--include-stale` 或 `--quality <status>` 才纳入其他质量档。每个 JSONL 记录带 `metric`（定义元数据与 `decision_use`）、`time`、`label`（观测值/quality/gaps，无 decision 结果时不伪造标签）、`features`（dimensions/对账/payload）与 `provenance`（snapshot/revision/catalog_digest）；输出目录包含 `records.jsonl` 与 `manifest.json`（dataset_id、catalog digests、counts、watermark、gaps 统计、JSONL sha256、limitations）。支持 `--since-computed-at` 做增量导出；当前没有 decision/outcome 结果表，manifest 的 `limitations` 必须保留该声明，后续以独立 decision join 层扩展。

### 7.2 健康检查（所有采集器必须暴露）

每次运行写 `obs_collector_health`，至少包含：
- `declared` vs `produced`：定义声明要采的源表/字段数与实际产出（缺字段/缺表直接红并列入 gaps）；
- `dimension_coverage`：声明的必填维度缺失率（超过阈值红/partial，不得静默丢弃）；
- `freshness`：`now - max(occurred_at)` 与上游水位、调用者延迟，超过 `freshness.max_lag_minutes` 红；
- `drift`：运行中 collector_version、catalog_digest 与已发布目录是否一致；不一致红；
- `source_reconciliation`：源行数 vs 产出事实数 vs 归因到快照数，差异必须可解释；
- `red_reason`：具名错误码链；任何子块失败只影响该块，其他块继续（遵循 `tide-eval-v2` 的 null 隔离原则）。
- 健康状态闭集：`ok | partial | unavailable | drift`（禁止用 0 表示断流）。

### 7.3 重放与回填

- 每个采集器声明 `source_key`、增量游标与幂等键；`obs_ingest_checkpoints` 记录已提交水位；重放以 `(tenant_id, event_id)` 幂等 upsert，不产生重复事实。
- `rebuild --from --to --metric --reason`：从原始事实/源表重算指定窗口，生成新 `revision` 与 `rebuild_reason`；不修改源表、不覆盖旧 revision。
- 回填与实时双跑时，对每个快照执行对拍：值/分子/分母/sample_count/quality 必须一致，差异写入 `obs_collector_health.gaps` 并在读面显式 `reconciliation=drift`。

## 8. 分级 trace 与隐私保留

| 级别 | 内容 | 存储 | 默认策略 |
|---|---|---|---|
| A | 结构化观测事实、快照、采集健康、定义目录 | `bench_obs` 事实表/快照表 | 长期（按租户策略）；可重算；不含对话原文 |
| B | Agent 轮次、工具 span、长日志、对话原文、产物全文 | 独立分区/表（如 `obs_trace_spans`），按租户/时间分区 | 默认不落库；确需采样时脱敏后写入，TTL 14–30 天；可关闭 |
| C | 评测/审计证据 | 既有产物账本 | 只存引用 + digest + as_of；不把全文复制进 `bench_obs` |

- PII/敏感字段：采集器声明 `pii_fields[]` 与脱敏规则（hash/redact/drop）；默认拒绝把未声明敏感字段的原始文本写入 A 层。
- 保留/删除：按 `tenant_id` 可配置 TTL；删除请求需能按事实/快照/健康表级联或标记失效，并留下审计行（不含被删正文）。
- 冷备/归档不得写入 cheap 集群卷；如需副本只放 windows-laptop 或 admin RustFS（沿用既有备份裁决）。
- RLS：P3 开启按 `tenant_id` 的 PostgreSQL RLS；P1/P2 应用层必须已经用参数化查询与租户过滤，不能以“以后加 RLS”为由先裸奔。

## 9. 新域接入模型（零内核改动）

新增一个域（如投资研究、营销、万星）只做三件事：

1. **领域模板/本体**：沿用知验台模板分层（`foundation` / `industry` / `domain`；不占用 `observation` 外部词表）与 `extends`/`aligned_with` 规则，声明该域的实体/关系/事件类型（如该域需要本体事件层，再对齐 `add-ontology-event-units` 的 `event_types` 闭集）。
2. **指标与检查定义**：在域工作区提交 `MetricDefinition`（§4）作为域资产，走提案/评审/发布/分发；领域包提供 seed manifest（建议 `bench-observation-seed.yaml`），只进入起草，不直写生效目录。
3. **采集器与上游**：领域包注册 collector（声明源表/端点、schema、维度、健康检查）；远程域沿用现有 `solution-ops/v1` 的 `opsUrl` 只读上游模式，由 FACET pack 消费，或由 collector 归一到 `bench_obs` 事实/快照。内核不为任何域加特判。

统一验收门（P1 起）：新增域必须过 `obs validate`（契约 schema 校验）、`obs collect --dry-run`（健康全绿或列明缺口）、`obs query`（人类读面与 Agent MCP 返回同源同值）、以及至少一条 `eval-verdict-ledger` 判定/迁移记录。

## 10. 分阶段与 P0 边界

- **P0（本文件 + catalog map + 两侧蓝图/change）**：只交契约、目录映射与变更载体；**不改业务写路径、不建表、不运行采集、不切读面**。故事保持 `draft`，不声称完成。
- **P1（`bench-observation-runtime` change）**：`bench_obs` 库/role、schema 幂等 bootstrap、契约校验器、collector runtime/health/replay、统一读面 `/api/v1/obs/*` + MCP、Tide 首个 dogfood（30 天回填 + 实时双跑对拍，读面开关切换）。
- **P2（`bench-observation-expand`）**：collab 35 指标、solution-ops 5 域、成本/token 事实与指标；逐域接入并过统一验收门。
- **P3（`bench-observation-enterprise`）**：多租户 RLS/保留与删除、Agent Context Pack/工具面、旧采集器（`tide_metric_snapshots`、请求时现算 `solution-ops` 等）停用与归档。

现有目录的逐项映射、缺口与优先级见 `docs/bench-observation-catalog-map.yaml`。