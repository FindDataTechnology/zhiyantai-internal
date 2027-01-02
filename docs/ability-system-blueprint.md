# 能力体系蓝图 v0.1（可演进草案）

> 2027-01-02。目的：在 Ability 体系还没有完全定型之前，先把“不能让数据采集和训练返工”的稳定内核定下来；分类法、领域划分、能力颗粒度可以继续演进，但必须通过版本化目录快照与事件账本兼容。

## 1. 核心判断

模型训练的数据单位不是“一个 prompt + 一个回答”，而是：

> **任务 → 候选 Ability 方案 → 选择 → 执行 → 验收 → 成本/耗时 → 结果归因**

因此，Ability 体系不需要现在就一次性设计完整，但必须尽早冻结以下稳定内核：

1. 每个 Ability 有稳定 ID 和版本；
2. 每个 Ability 有可机器读取的输入/输出契约、权限、副作用和验收依据；
3. 每次执行有可审计的调用记录、目录快照和结果；
4. 能力分类/标签可以演进，但通过版本化快照进入训练数据，不在事件里写死某一版分类法；
5. 没有验证器和执行证据的 Ability 不能进入训练可用的正式目录。

一句话：**先统一合同与账本，不急着统一分类法。**

## 2. 概念边界

建议先把几个容易混淆的概念分开，后续可以改名，但语义不要混：

| 概念 | 定义 | 示例 |
|---|---|---|
| Ability | 可被调度、执行、验收的最小能力单元，有独立契约和版本 | 合同条款审查工具、法规检索技能、财务对账工作流 |
| Capability tag | 对 Ability 能做什么的稳定标签，不绑定具体实现 | `extract.contract_clause`、`reconcile.ledger` |
| Agent role | 一个带角色说明、模型/harness、可挂载 Ability 集合的执行者配置 | 法律判官、金融分析员 |
| Pack | 面向某个领域/岗位，把 Ability、Agent role、模板、知识/数据、看板打包成的可安装产品单元 | 法律工作台、模型训练工作台 |
| Plan | 针对一个任务从目录中选出的 Ability 子集或有序步骤/DAG | `legal-research → contract-review` |
| Catalog snapshot | 某一时刻所有可调度 Ability 及其契约、权限、成本统计的不可变快照 | `sha256:...` |

## 3. 稳定内核：Ability 合同 v0.1

不要求现在就落到最终实现 schema，但以下字段必须稳定存在；训练、候选召回、权限和审计都依赖它们：

```json
{
  "schema": "facet.ability/1",
  "id": "contract-review",
  "version": "1.0.0",
  "kind": "tool|skill|workflow|agent_role",
  "name": "合同条款审查",
  "summary": "对指定合同文本按给定 rubric 输出条款判定与证据引用",
  "domains": ["law-workbench"],
  "capability_tags": ["review.contract_clause", "extract.legal_evidence"],
  "inputs": {"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object", "required": ["contract_text"]},
  "outputs": {"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object", "required": ["verdict", "evidence_refs"]},
  "preconditions": ["caller has law-workbench.review scope", "contract_text 非空且已脱敏"],
  "postconditions": ["每条 verdict 至少一条 evidence_refs"],
  "side_effects": "none|read|reversible|irreversible",
  "permissions": {"scopes": ["law:review"], "rbac_action": "ability.invoke"},
  "execution": {"runtime": "mcp|cli|agent", "entrypoint": "...", "harness_compat": ["doubao", "codex", "claude-code"]},
  "verification": {"verifier_refs": ["legal-contract-evidence-check"], "required": true},
  "economics": {"latency_class": "p50|p10|p100", "cost_model": "tokens|fixed|external_api"},
  "provenance": {"owner": "team", "source": "repo", "license": "..."}
}
```

**必须具备的最小稳定字段**：

- 身份：`id`、`version`（SemVer）、`kind`；
- 语义：`name`、`summary`、`domains`、`capability_tags`；
- 契约：`inputs` / `outputs` JSON Schema、`preconditions` / `postconditions`；
- 安全：`side_effects`、`permissions`；
- 执行：`runtime`、`entrypoint`、`harness_compat`；
- 验收：`verification.verifier_refs`（至少一个可执行验收或明确的验证方式）；
- 证据：`provenance`。

允许暂时缺失 `economics` 的精确成本，但必须能从运行时统计补齐，不能靠猜测写死。

## 4. 目录与版本规则

1. **ID 不复用**：一个 Ability 的语义发生破坏性变化时递增主版本，禁止用同一个 ID 偷偷换实现；
2. **兼容性**：新增可选输入/输出为 minor，破坏契约/权限/副作用变化为 major；
3. **目录快照**：每次 spawn/决策事件写入 `catalog_snapshot.digest` 与 `ability_count`，保证训练样本可复现；
4. **弃用**：deprecated Ability 保留至少一个迁移周期，旧快照仍可重放；新候选生成不使用已弃用项；
5. **别名/迁移**：允许 `alias_of` 但必须记录迁移前后 ID，训练特征不依赖旧 ID 字符串本身；
6. **只增不改历史**：事件账本 append-only，目录更新生成新快照，不改写历史事件。

## 5. Ability 生命周期与质量门

```text
draft → contract_validated → smoke_tested → published → deprecated
```

进入 `published` 前至少通过：

- [ ] manifest schema 校验通过；
- [ ] 输入/输出契约有 JSON Schema，可被程序验证；
- [ ] 权限/RBAC 声明存在，未知权限 fail-closed；
- [ ] 副作用分级明确（只读/可逆/不可逆）；
- [ ] 至少一次真实或受控 smoke 执行，有执行记录和验收结果；
- [ ] 有可执行的 verifier 或明确的人工验收引用；
- [ ] 有运行时成本/延迟观测入口；
- [ ] 有 owner 和版本记录。

不满足这些的可以继续做实验，但不进入正式目录，不作为训练正样本，也不应被自动选择器推荐。

## 6. 能力分类法可以演进，但要被快照隔离

当前领域/标签/能力颗粒度未定，因此采用：

- `domains` 和 `capability_tags` 是可版本化的元数据，不作为唯一主键；
- 训练/召回特征优先从 manifest 文本、输入输出 schema、能力标签和运行统计组合生成，不把某个固定领域枚举写进模型权重假设；
- 目录分类法升级后，重新生成 embedding 索引导出；旧事件仍通过快照 digest 追溯；
- 分类法升级前后要在同一真实样本集上评估候选召回的 `oracle recall@K`，不能只改标签不回归；
- 新出现但目录没有的能力，记录为 `coverage_gap`，进入能力建设 backlog，而不是硬塞进最近的标签。

## 7. 能力体系与训练系统的接口

能力体系向训练/决策系统提供四类接口：

1. **目录读取**：`ability_id@version`、manifest、标签、权限、副作用、verifier；
2. **候选生成**：按 domain/tags/schema/权限过滤，供规则、Embedding 和 LLM 候选使用；
3. **运行统计**：每个 Ability 的历史调用次数、成功率、p50/p95 延迟、成本分布、失败原因分布；
4. **事件回写**：spawn/决策/执行/验收事件写回 append-only 账本，供数据集构建和归因。

训练系统不能直接依赖 FACET 内部数据结构；统一通过 manifest 和事件账本交互。

## 8. 现在可以怎么落地（按优先级）

### P0：把现有能力收编为 v0.1 合同

- 盘点当前 pack manifest 中已有的 ability、skill、MCP server、agent 配置；
- 映射为 `facet.ability/1` 的稳定字段；缺 verifier / 权限 / 输入输出 schema 的标为 `draft`；
- 生成第一份 catalog snapshot 与 digest，先只读，不影响线上执行。

### P1：从实际执行反推能力标签

- 用最近的真实 spawn/decision 事件对照实际挂载的 Ability 和结果；
- 统计每个 Ability 的出现频次、任务类型、成功率、耗时和失败原因；
- 对没有对应 manifest 的执行记录，标为 `unknown_ability`，不伪造匹配；
- 形成 `coverage_gap` / `draft` / `published` 三类清单。

### P2：按能力缺口建设，而不是先画大而全分类树

- 优先补真实任务中反复出现但目录没有的缺口；
- 每个新 Ability 必须同时定义契约、verifier、权限和成本观测；
- 每个 Ability 上线后进入目录快照，供下一轮候选生成与训练使用。

## 9. 明确暂不冻结的事项

以下内容可持续演进，不属于当前稳定内核：

- 领域 taxonomy 的最终数量和命名；
- 能力标签体系的最终粒度；
- pack 与 ability 的边界细则；
- 市场展示字段和定价；
- 具体由 Qwen3-8B 还是更大的模型来使用某个 Ability。

这些变化不应阻塞 `task_plan_event/1` 和目录快照采集；只要版本化，后续都可以重放、迁移和重训。

## 10. 与训练/采集文档的关系

- 账本字段和执行流程见 `docs/model-training-task-plan-decision.md`；
- 数据怎么收、怎么验、怎么训、硬件前要准备什么见 `docs/model-training-collection-and-training-runbook.md`；
- 现有运行时导出与门禁见 `docs/model-flywheel.md`；
- CPU 决策模型基线见 `docs/model-training-decision-model.md`。

## 11. 能力拆分判据（核心约束）

能力体系的核心不是“分得细”，而是“分得清楚、可独立选择、可独立验收”。拆分时按下面判据：

**拆：**

- 需要不同的权限、RBAC 或副作用等级（只读/可逆/不可逆）→ 必须拆；
- 有独立的输入/输出契约或独立 verifier → 应拆；
- 有不同的成本/延迟量级或完全不同的失败模式 → 应拆；
- 可以独立选、独立调、独立复用，且经常不由另一个能力绑定调用 → 应拆；
- 同一能力在不同领域有不同语义/验收标准 → 拆为领域变体或 workflow，不共用 ID。

**合：**

- 永远一起使用、中间结果不可独立验收、拆开后无独立选择价值 → 合成一个能力或 plan 模板；
- 差异只是参数/模式且共享同一契约与 verifier → 用参数化能力，不要拆成十余个 ID；
- 纯展示/路由包装、没有独立执行与验收语义 → 不是 Ability，放进 pack/agent role。

**不稳定的坏味道：**

- 同一任务能明显匹配多个 Ability，目录边界说不清；
- 一个 Ability 的成功率呈现明显双峰，或失败原因高度异质；
- 某 Ability 样本极少、几乎从未被单独选择；
- 两个 Ability 总是成对出现、上游输出从不被单独使用；
- 模型特征里不得不写死领域名/具体 ID 才能区分。

**可量化的验收指标**：每个 Ability 至少有独立调用次数、p50/p95 延迟、成本、成功率、失败类型分布；对同域兄弟 Ability 观测选择混淆率；候选生成器对该 Ability 的 `oracle recall@K`；以及是否足以支撑训练/评估的最小样本。能力拆分调整后要在固定真实样本集上重算这些指标，不能只看 manifest 更整齐。

## 12. v0.1-draft 盘点结果与契约政策（2027-01-02，platform@2d44b62bfe；首次盘点 bcaf4eff29，registry 同步与 legal-research 对齐后重生成）

只读盘点工具 `scripts/ability_inventory.py` 合并三类目录来源（`abilities/**/*.json`、`docs/ability-portfolio/ability-manifests/*.ability.json`、`web/public/domains.json#abilityCatalog`），并由 `scripts/backfill_ability_manifests.py` 从 live registry / public pack skills / board-ops 声明补齐 catalog-only 条目：

- `abilities/domain-owners.json`（`ability-domain-owners/1`）：21 个 domain 的责任团队注册表；Ability 级 `owner` 保留为可选覆盖，平台解析器 `lib/ability-owner-registry.js` 规则为 `manifest.owner > domain registry > null`。
- `docs/ability-portfolio/ability-contract-policy.json`（`facet.ability-contract-policy/1`）：权限显式化规则与高风险人工审名单；审核清单见 `docs/ability-portfolio/high-risk-owner-review-checklist.md`。
- `reports/2027-01-02-ability-inventory.json` / `.md`（`catalog_digest=7d2933d62bf9ebc0f7e8646384637b67b11ab62b67cf3d0735d3ef35915863b9`）
- `reports/2027-01-02-ability-catalog-reconciliation.json` / `.md`（三边对账：manifest × catalog × 线上 `/api/abilities/<id>`；回填后 catalog-only **0**）
- `reports/2027-01-02-ability-manifest-backfill.json` / `.md`（回填审计：40 个新增 manifest 的来源、版本、policy bump 与 25 个既有 manifest 的 policy 归一化）

**盘点结果：**

- `ability/1` manifest **104** 个（`abilities/` + portfolio 补充，覆盖 **21** 个 domain）；11 个 portfolio 重复快照按 inventory 优先级忽略，不改写。
- 状态：**102** `published_candidate`、**0** `draft`、**2** `deprecated`。7 个高风险 ability 已按用户 2027-01-02 委托完成复核并记为 `approved`（`reviewed_by: user-delegated-main-agent`，见审核清单），无 `owner_review_required` 阻塞；
- owner：manifest 显式 **76**、domain registry 兜底 **28**、缺失 **0**、无主 domain **0**；
- permissions：显式非空 **23**、显式空列表 **81**、缺失 **0**；
- verifier：`deterministic` **27**、`manual` **76**、`unknown` **1**（唯一 unknown 为已弃用的 `meeting-stt`）；来源：显式 `verification_policy` **75**、legacy `verifier_refs` **28**（含 27 个确定性 ref 与 1 个已弃用 criteria）、unknown 1；
- 缺口（按原因计数）：**全部清零**（`missing_owner`、`missing_permissions`、`missing_verifier`、`missing_input_contract`、`missing_output_contract`、`owner_review_required` 均无）；高风险 7 项 `approved_count=7`、`required_count=0`（`browser-control`、`connector`、`meeting`、`model-training-job`、`pack.distribute`、`site-publishing`、`market-supply`）；
- `domains.json` catalog **73** 个条目全部有对应 manifest（catalog-only **0**），已知 Ability ID 并集 **104**；`fleet-packs@2db51c2d` 的 `abilityRefs` 8 个 distinct ID 全部可解析。

**40 个 catalog-only 的处置结果（不造空壳）：**

| 来源 | 数量 | 处置 |
|---|---:|---|
| `live_registry_manifest` | 25 | 从线上 `/api/abilities/<id>` 的 `manifest` 恢复；附加显式 `verification_policy.tier=manual` 并 bump patch 版本 |
| `catalog_plus_pack_skills` | 6 | `content-production-team`、`video-content-team`、`website-content-team`、`data-source-discovery`、`investment-committee-workflow`、`content-studio-artifacts`：从 `GET /api/packs/<packId>` 取真实 SKILL.md 原文生成 manifest |
| `catalog_plus_board_ops` | 9 | 8 个 dashboard catalog 条目 + `facet-tide-sprint`：按 domains.json 的 `ops`/`surfaces`/`widgets`/`actions` 声明生成 manifest，实现对应 `lib/board-ops.js` |
| 合计 | 40 | 0 skipped / 0 errors；随后 25 个既有非确定性 manifest（20 unknown + 5 legacy manual）补齐显式 manual policy 并 bump patch |

另外补全 `abilities/live-stage/` 6 个关联 manifest 的 `description`（`live-stage` umbrella 另补 `contract.input/output/boundary`），版本抬 patch；platform 校验 115 个 ability/1 JSON（含 portfolio 重复快照）0 失败。

**风险与后续：**

1. 7 个高风险 ability 已按用户 2027-01-02 委托完成代理复核并记为 `approved`（`docs/ability-portfolio/high-risk-owner-review-checklist.md`）；这是用户委托的代理复核记录，逐项保留条件已在清单列明，后续变更仍需重审。
2. `manual` 档只能用 `human` 或 `ai_reviewer` 标签（AI 标签为 silver），不能算确定性真值；`unknown`（已弃用 `meeting-stt`）不产生 gold labels。
3. 线上 registry 已在 2027-01-02 按 platform@6c15f817ec 同步（`reports/2027-01-02-ability-registry-sync.{json,md}`）：同步前 61 → 同步后 105，发布 102 个版本（44 missing + 58 newer，全部 validate 通过、0 失败），线上抽检 `/api/abilities/content-production-team`、`model-training-job` 均为 200；发布前备份 `/Users/chengsishi/finddata/ability-registry-backups/2027-01-02-prod-ability-before-sync.sql`（sha256 `f47e570b…`）。`legal-research` 例外已对齐：以线上 1.2.1 manifest 为基线合入 canonical 的 `presentation` 与显式 `verification_policy` 后抬 patch 为 1.2.2（platform `2d44b62bfe`），已发布 `stable`（digest `e06f77a7…`，线上抽检 latest/stable=1.2.2）；发布前备份 `/Users/chengsishi/finddata/ability-registry-backups/2027-01-02-prod-ability-before-legal-research-122.sql`（sha256 `bf55323e…`）。线上多出 `erp-ledger` 未删除（已 deprecated，保留历史版本）。当前 facet 镜像 `facet-p5data` 已含 `lib/chat-task-plan.js` 与 `lib/ability-owner-registry.js`；治理 JSON 文件不进 runtime 镜像，manifest 以 registry 入库为准。
4. 领域模型包的能力针脚已按 2027-01-02 真实运行时快照同步（`sync-pack-abilities`，见 `docs/model-flywheel.md` §7.3.2）：8 个缺失能力补入法律/严肃文本与金融/证券领域包，15 条版本/digest 漂移刷新；重跑 `audit-coverage` 后结构性能力缺口为 0，剩余为 13 个领域 `no_labeled_observations` 与 4 个 `observed_unready`（样本门禁未达），属于真实数据采集缺口。

## 13. 契约政策执行约定（2027-01-02 之后的稳定规则）

- **Owner**：责任在 domain 级；新增/变更 domain 先更新 `abilities/domain-owners.json`，Ability 只在确需覆盖时写 `owner`。盘点统计无主 domain，不逐 Ability 制造 `missing_owner` 噪音。
- **Permissions**：每个 Ability 必须有显式 `permissions` 数组；不需要权限写 `[]`。高风险 ability 由契约政策文件列名并要求领域 owner 人工审，未批准不进入 auto。
- **Verification policy**：`deterministic | manual | unknown` 三档，建议在每个 manifest 的 `verification_policy` 明确声明；`manual`/`unknown` 不允许 `deterministic_gold=true`；训练数据构建必须尊重 `allowed_label_sources`。
- **Catalog reconciliation**：manifest、`domains.json` catalog、线上 registry 三方不一致时由 `scripts/reconcile_ability_catalog.py` 分类出报告，不批量伪造空壳 manifest，不擅自删除条目；`scripts/backfill_ability_manifests.py` 可从 live manifest / public pack skills / board-ops 声明补齐，回填报告单独落盘可审计。
- **Chat 采集**：`facet chat` 带 pack 时通过 `lib/chat-task-plan.js` 将 pack capability atoms 装配为 capability-set 并写入 `task_plan_event/1`（`source=facet.chat`）；无 pack/无能力原子时也写一条诚实的 `uninstrumented` 决策快照（空候选、`fallback_required=true`、`capture_reason=no_pack|no_capability_atoms`），用于真实裸 chat 流量的 `coverage_gap` 统计，不伪造候选；无 work store / 空 prompt / 无 task_id 仍显式 `skipped`。
