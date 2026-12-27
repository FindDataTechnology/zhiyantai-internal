# Design: 知验台统一观测内核（bench-observation P0）

## Context

- 用户已定架构：观测层使用独立数据库；复用知验台既有本体与 bench，项目归知验台；知验台是基础设施，FACET/Tide 不再是第二内核。
- 现状盘点（2026-12-28）：
  - `paas-tide` 内有四套指标/事件口径：`facet-metric-ontology/v1`（62 条）、`tide-eval/v2`（42 个日字段含 bucket + 23 个批字段）、`collab-metric-catalog/v1`（35 条，available 8 / partial 18 / planned 9）、`solution-ops/v1`（5 域请求时现算）。
  - 多个存储落点：`tide_eval_v2_snapshots`（PK=bucket，upsert 覆盖历史）、`tide_retro_snapshots`、`tide_metric_snapshots`（旧 v1，已停更）、`facet.collab_metric_snapshots`（2170 行、混存 catalog v4–v7、无 launchd、12-27 后断流）、`solution-ops` 无历史；大量成本/通知/搜索/租户表为空。
  - 知验台已有可复用基础：模板分层（`foundation`/`observation`/`industry`/`domain`）、域工作区与域资产目录、专家创作/审核/发布/分发、`eval-verdict-ledger`（门 `{no-worse, regression, all-pass, calibrated}`、结局 `{pass, fail, inconclusive}`）、`domain-quality-metrics`（分母 0 报不可评而非 0%）、`domain-run-ledger`、kernel-only FastAPI（`src/web/kernel_app.py` + `kernel_routes.py`）与 MCP 分发面。
  - 知验台正在进行的 `add-ontology-event-units` 定义本体事件层（KU 事件）；它与运行观测事实是两条路径，不互相阻塞（见 D4）。
- P0 只落契约与映射，具体字段/表/访问面见 `docs/bench-observation-contract.md`，现有目录清账见 `docs/bench-observation-catalog-map.yaml`。

## Decisions

### D1. 归属：知验台单一观测内核，独立 `bench_obs` 库

- 统一观测内核作为知验台 kernel capability 落位；不在 FACET 另建内核。
- 存储用同实例独立 database `bench_obs` + 独立 role（本机/集群共享单一 PostgreSQL 进程，逻辑隔离；不新起实例）。
- 知验台主库（域/模板/资产创作发布）与 `bench_obs` 不跨库事务；通过不可变 catalog release 的 JSON + digest 衔接，运行时按 digest 幂等加载（§4.2）。

### D2. 定义是域资产，不是 KU，也不是代码常量

- `MetricDefinition` / `CheckDefinition` 经知验台域工作区/模板/专家创作与评审发布链路管理（沿用现有域资产体系），不写入 `knowledge_units`。
- 域包可带 seed manifest（`bench-observation-seed.yaml`）进入起草，但不能绕过评审直写生效目录。
- 每个定义包含：单位、总体、分子/分母、具名排除项、空值策略、维度、owner、版本、freshness、evaluator、decision_use、aliases；阈值作为版本化字段或独立 Check，不写死在公式里。
- 公式只定义一次。领域评估器只做计算，不改口径；内核不 import 产品线模块。
- 发布产生 catalog release（payload + digest）；`bench_obs.obs_catalog_releases` 保留不可变副本；快照携带 `definition_id/version/catalog_digest`，采集健康记录运行中 digest 并做漂移检测。

### D3. 事实与快照分离；append-only；不伪造 0

- A 层运行观测事实进 `obs_fact_events`（统一 `FactEnvelope`：`schema_name/version`、`event_id` 幂等、`occurred_at`、`recorded_at`、`tenant_id`、`source`、`owner`、`subject`、`dimensions`、`payload`、`evidence_refs`）。
- 快照进 `obs_metric_snapshots`：逻辑 `snapshot_id` + 递增 `revision`，append-only；`latest` 只作视图。重算/迟到修正新增 revision，不覆盖历史。
- 复用 `domain-quality-metrics` 的空值/质量惯例：分母为 0 或样本不足返回 `null` + 具名 `quality_gap_code`，不写 0。状态区分 `ok | partial | unavailable | no_denominator`。
- 源表仍是权威：观测库只保存可重放副本，采集不回写/不污染源表。

### D4. 与本体事件契约的关系：两条路径，不混用

- 本体事件层（`add-ontology-event-units`：`event_types` 闭集、`kind=event` KU、`external_key=event:<event_type>:...`、`actor_of`/`affects` 关系）用于专家整理的本体事件知识。
- 观测事实（`obs_fact_events`）是运行观测层，不写 KU，不需要 `external_key` KU 语义，因此不依赖该 active change 先归档。
- 域模板可声明本体 `event_types` 与可选 `ontological_event_type` 对齐，只做语义引用，不改变存储/校验路径；不占用 `observation` 模板层（外部 `fd-open-data-protocol` 词表）。

### D5. 判定复用 `eval-verdict-ledger`

- 观测检查/门禁把判定写入既有 verdict 台账：门闭集 `{no-worse, regression, all-pass, calibrated}`、结局 `{pass, fail, inconclusive}`、通道 `{text, data, external-suite}`。
- `subject` 映射到 `metric_definition` / `metric_snapshot` / `domain_window`；`ruler_digest` 必须包含 definition version、catalog digest、排除项与 `min_samples` 规则；`baseline_run_id` 指基线快照/run。
- `min_samples` 不满、基线不可比、口径迁移（ruler digest 不同）→ `inconclusive`，不得判 fail 或伪装确定结论；`provisional` 由判官校准规则推导。
- 需要新门/新结局先改 `eval-verdict-ledger` 规格；本 change 不改 verdicts.py，也不建第二套 verdict 表。

### D6. 采集运行时：registry + health + replay；产品线插件化

- P1 新增模块：`src/bench/obs/{contracts,store,runtime,query,verdict_bridge,templates}.py`；`src/web/routes/obs_api.py` 挂到 `kernel_routes.py`；`scripts/bench_obs.py` 提供 `bootstrap-schema / collect / rebuild / status / query / health`。
- 产品线采集器通过 registry 注册（声明 source_key、schema、维度、健康检查、PII 字段、游标）；内核不写死 Tide/FACET/领域逻辑。
- 健康每次运行写 `obs_collector_health`：declared vs produced、维度缺失率、freshness、catalog/collector drift、source_reconciliation、具名 gaps；状态闭集 `ok | partial | unavailable | drift`；子块失败只置该块 null，不连坐其他块（沿用 `tide-eval-v2` 单块失败隔离原则）。
- 增量游标/水位写 `obs_ingest_checkpoints`；重放按 `(tenant_id, event_id)` 幂等；`rebuild --from --to --metric --reason` 生成新 revision。
- 读面只经 `/api/v1/obs/*` 与同源 MCP 工具，响应必须带 definition version/window/sample_count/quality/source；人类页面与 Agent 读同一份数据。

### D7. 分级 trace 与隐私/保留

- A 层：结构化事实/快照/健康/定义目录，长期保留（按租户策略），不含对话原文。
- B 层：Agent 轮次/工具 span/长日志/对话原文默认不进事实库；确需采样时脱敏后写独立分区 `obs_trace_spans`，TTL 14–30 天、可关闭。
- C 层：评测/审计证据仍走既有产物账本，只存引用 + digest + as_of。
- `tenant_id` 第一行写入必填；P1/P2 应用层强隔离，P3 开启 PostgreSQL RLS；保留/删除按租户可配置并留审计行；冷备不落 cheap 集群卷（沿用备份裁决）。

### D8. 新域接入零内核改动；迁移与阶段

- 新域接入 = 领域模板（复用现有分层/extends/aligned_with）+ 域资产定义（MetricDefinition/CheckDefinition）+ 域包采集器/只读 ops 上游；内核不特判。远程域沿用 `solution-ops/v1` 的 `opsUrl` 模式，由 FACET pack 消费或 collector 归一到 `bench_obs`。
- P0（本 change）：契约 + 目录映射 + 跨仓蓝图/change，不动业务写路径。
- P1（`bench-observation-runtime`）：`bench_obs` 建库建表、契约校验、采集 runtime/health/replay、统一读面+MCP、Tide 30 天回填 + 实时双跑对拍、读面开关切换。
- P2（`bench-observation-expand`）：collab 35 指标、solution-ops 5 域、成本/token 与空表补齐；逐域过 `obs validate` / `obs collect --dry-run` / `obs query` / verdict 迁移门。
- P3（`bench-observation-enterprise`）：多租户 RLS/保留删除、Agent Context Pack/工具面、旧采集（`tide_metric_snapshots`、请求现算 ops 等）停用归档。
- 后续实现 change 必须遵守 `docs/bench-observation-contract.md` 冻结字段；如需改契约，先改契约文档并评审，再改代码。

## Risks / Trade-offs

- **跨库一致性**：主库与 `bench_obs` 不共享事务，靠 catalog release digest + health drift 补偿；发布瞬间可能存在短暂版本差，读面返回实际绑定的 catalog digest，避免误读。
- **迁移期双口径**：P1/P2 需并行跑旧快照与新快照对拍，存在双倍采集成本；只持续到 parity 通过并切换读面开关后停旧。
- **历史数据缺失**：`tide_eval_v2_snapshots` 覆盖写导致历史 bucket 修订不可恢复；P1 回填仅能从源表重建 30 天，旧库中已被覆盖的中间版本不可找回（在迁移记录中标注）。
- **空表/无采集指标**：成本、通知、搜索、租户等 11 张空表无法产出真实快照；必须标 unavailable 并列入 gap，不得伪造 0。
- **高量 trace 成本**：`task_events` 122k 行、`collab_metric_snapshots` 2170 行只是当前规模；B 层默认不落库避免膨胀，确需排查时按租户/时间窗采样开启。

## Migration Plan

1. P0：本 change 合入契约/映射；`paas-tide` 合入蓝图 `bench-observation.yaml` 与 `facet-bench-observation-consumer`（只映射，不写业务）。
2. P1：建 `bench_obs` 库/role 与幂等 DDL；实现契约校验器与 Tide collector；30 天回填 + 实时双跑；对拍报告落盘；切 FACET/Tide 读面开关（保留旧读回退）。
3. P2：按 `docs/bench-observation-catalog-map.yaml` 的 `first_domain_targets` 顺序接入 collab/platform/solution-ops；每个域过统一验收门后才开读。
4. P3：RLS/保留清理、旧采集停用与归档；归档本 change 及后续 change。

## Open Questions（P1 前需域 owner 确认）

- `tide-eval/v2` 现有公式直接升为 canonical definition 前，需对齐 `facet-metric-ontology/v1` 中同义条目的公式与分母；
- collab `metric_schema_version` 是否作为 definition version 硬约束（当前 yaml 为 1）；
- `solution-ops` 的 `blocked` 在 verdict 映射中归 `inconclusive` 还是独立采集不可用状态（P2 前定，倾向独立 health + verdict inconclusive）；
- 历史快照迁移窗口长度（建议至少 30 天，与 Tide 回填一致）。

## Verification（P0）

- `openspec validate add-bench-observation --strict` 通过；
- `docs/bench-observation-catalog-map.yaml` 可被 YAML 解析，且覆盖四套现有目录与源表盘点；
- 跨仓：`paas-tide` 的 `check-product-blueprint.mjs --strict` 与新蓝图、`changes --strict --repo zhiyantai-internal=<path> --ref <sha>` 通过；
- 本 change 不触碰任何业务代码/写路径（`git diff --stat` 仅 docs + openspec）。