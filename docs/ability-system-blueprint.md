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

## 12. v0.1-draft 盘点结果（2027-01-02）

已提供只读盘点工具 `scripts/ability_inventory.py`（核心模块 `src/bench/model_flywheel/ability_inventory.py`），合并 `FindDataTechnology/platform@cf92879ef1` 的三类目录来源（`abilities/**/*.json`、`docs/ability-portfolio/ability-manifests/*.ability.json`、`web/public/domains.json#abilityCatalog`）生成：

- `reports/2027-01-02-ability-inventory.json`
- `reports/2027-01-02-ability-inventory.md`
- 目录版本：`v0.1-draft`，`catalog_digest=0a35dda6312255b1bb583c2197f7a024323110d270e01bd70946f31267478d22`

首轮盘点（含 corpus 修正，2027-01-02）：

- `ability/1` manifest 共 **64** 个（`abilities/` 53 个 + portfolio 补充 11 个；11 个重复 portfolio manifest 被忽略并记 warning），覆盖 **21** 个 domain；
- 状态：**1** 个 `published_candidate`（`commercial-analysis-company`），**61** 个 `draft`，**2** 个 `deprecated`；
- 缺口（按原因计数，可叠加）：`missing_owner` 27、`missing_permissions` 40、`missing_verifier` 30、`missing_input_contract`/`missing_output_contract` 各 1；
- `domains.json` catalog 共 **73** 个条目，与 manifest 重叠 33 个、仅存在于 catalog（无 `ability/1` manifest）40 个；已知 Ability ID 并集 **104** 个；
- 从 `fleet-packs@2db51c2d` 的 87 个 `manifest.json` 收集 `abilityRefs`：8 个 distinct ID，**全部 8 个可解析（unresolved 0）**。其中 `artifact-building`、`quant-compute-core` 有 portfolio manifest 且云 `/api/abilities/<id>` 实测 200；`content-studio-artifacts` 与 `facet-tide-sprint` 仅存在于 `domains.json` catalog（云 API 实测 404），属于 catalog-only 待补 manifest。

这说明当前最优先的不是训练，也不是新增分类树，而是补齐能力契约的已有缺口：owner、权限、verifier，以及 40 个 catalog-only 条目的 manifest。未解析项先作为 `coverage_gap` 进入评审，不自动造 manifest，也不影响线上执行。

**v0.1 评审待决清单：**

1. 27 个 `missing_owner` 由谁认领？建议优先给有真实消费的 `model-training`/`serious-text`/`erp`/`law-workbench`/`investment-research` 等域指定 owner。
2. 40 个 `missing_permissions`：没有显式权限的 ability 是继承 harness 权限，还是逐个补 `permissions` 声明？在补齐前保持 `draft`，不进入自动决策候选。
3. 30 个 `missing_verifier`：哪些能复用现有确定性 verifier，哪些只能先标 `verification_unknown`？没有 verifier 的 ability 训练标签只能来自人工或间接结果，不能冒充确定性真值。
4. `commercial-analysis-company` 是否作为第一个 `published` 试点（补一条真实 smoke 证据后）？
5. `content-studio-artifacts` / `facet-tide-sprint` 等 catalog-only 条目：补 `ability/1` manifest，还是从 catalog 移除/标注为外部暂缺能力？
