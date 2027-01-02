# 任务—方案决策系统设计（Task–Plan Decision）

> 2027-01-02 定稿。本文把 FACET 模型飞轮的“模型训练”从泛化的领域模型微调，收敛为一个可训练、可评测、可兜底、可回流的决策系统：固定能力目录下的任务—方案选择。
> 本文是设计蓝图，不代表其中所有模块已经实现；实现状态以代码、测试与真实运行证据为准。

## 1. 核心判断

给定任务 \(x\) 和固定版本的 Ability 目录 \(\mathcal{A}\)，构造 agent 的本质不是自由生成，而是：

1. 从 \(\mathcal{A}\) 组合出候选方案集合 \(\mathcal{P}(x)\)；
2. 估计每个方案的完成概率、时间与成本；
3. 在预算和风险约束下选择方案；
4. 高置信度直接执行，低置信度或没有可行方案时交给大模型/人工兜底；
5. 把执行结果与兜底结果回流为下一轮训练数据。

形式化目标：

\[
\pi^*(x)=\arg\max_{p\in\mathcal{P}(x)} \hat{P}(\text{pass}\mid x,p)
\]

满足：

\[
\hat{T}_{p95}(p)\le T_{\max},\qquad \hat{C}(p)\le C_{\max},\qquad \text{risk}(p)\le R_{\max}
\]

若不存在满足约束且置信度达到阈值的方案，则输出 `fallback_required=true`，不强行选一个低置信度方案。

**关键边界**：

- 方案可以是单个 Ability、Ability 子集，或带依赖关系的有序步骤/DAG；不是任意文本计划。
- 模型输出是校准后的概率、预算估计和弃权信号，不是“保证能完成”；
- LLM 兜底不是失败路径，而是长尾生成与高价值训练数据来源；但兜底结果必须经验收器/人工确认才能成为训练真值。
- 选错方案、执行失败、依赖缺失、能力目录没有覆盖，必须分开归因，不能混成一个 `failed` 标签。

## 2. 系统总览

```text
Task x + constraints
        │
        ▼
┌──────────────────────┐
│  Ability Catalog     │  id@version, IO schema, permissions,
│  (固定能力目录快照)    │  side effects, runtime cost/latency stats
└──────────┬───────────┘
           ▼
┌──────────────────────┐
│ Candidate Generator  │  规则过滤 → BM25 + embedding 召回 →
│  候选方案生成          │  历史成功模板/能力图搜索 → (长尾时 LLM 提方案)
└──────────┬───────────┘
           ▼
┌──────────────────────┐
│ Plan Scorer          │  P(pass | x,p), T_p50/p95, C,
│  成功率/时间/成本估计  │  风险与失败类型（多任务、校准）
└──────────┬───────────┘
           ▼
┌──────────────────────┐
│ Budgeted Selector    │  可行性过滤 → 预算约束内 argmax →
│  阈值/弃权/风险分级    │  accepted / fallback_required
└──────────┬───────────┘
           ▼
┌──────────────────────┐      ┌──────────────────────┐
│ Executor + Verifier  │─────▶│ 大模型 / Human 兜底   │
│ agent 执行、确定性验收 │      │ 选方案 / 生成方案 /执行│
└──────────┬───────────┘      └──────────┬───────────┘
           │                             │
           └──────────────┬──────────────┘
                          ▼
              ┌────────────────────────┐
              │ Task–Plan Event Ledger │  append-only 决策账本
              │ 候选/选择/结果/耗时/成本 │
              └───────────┬────────────┘
                          ▼
       Dataset Builder → Calibration/Eval → Training → Shadow → Promote
                          │
                          └── 兜底成功案例经验收后回流训练 / 蒸馏
```

## 3. 核心对象与数据契约

### 3.1 Ability 目录快照

每次决策必须记录目录快照摘要，保证训练样本可复现：

- `ability_id@version`、domain、描述、capability tags；
- 输入/输出 schema、前置条件/后置条件、副作用类型（只读/可逆/不可逆）；
- 所需权限/RBAC 范围；
- 运行时统计：历史成功率先验、p50/p95 延迟、成本分布、重试率；
- 目录快照 `digest` 与 `ability_count`。

目录是“固定能力模块”的真源；模型不能凭记忆发明能力。LLM 兜底只能从目录内选或提出候选，候选经过 schema/权限校验后才可执行；引用不存在的能力记为 `coverage_gap`。

### 3.2 Plan 表示

```json
{
  "plan_id": "p_01",
  "plan_hash": "sha256:...",
  "abilities": [
    {"id": "contract-review", "version": "^1.0.0", "role": "reviewer"},
    {"id": "legal-research", "version": "^1.2.0", "role": "researcher"}
  ],
  "edges": [{"from": "legal-research", "to": "contract-review"}],
  "orchestration": {"mode": "sequential|parallel|team", "harness": "doubao|codex|claude-code"},
  "budget_estimate": {"p50_latency_ms": 0, "p95_latency_ms": 0, "cost": 0},
  "generation_source": "rule|embedding|template|graph_search|llm",
  "scores": {"pass_prob": 0.0, "confidence": 0.0}
}
```

`plan_hash` 用规范化 JSON 计算，用于去重、跨事件比较与审计。方案必须是 schema 合法的有向无环结构；非法组合在进入评分前就被过滤。

### 3.3 `task_plan_event/1` 账本记录

这是模型飞轮的核心训练数据单元。事件在**决策时**先写决策前快照（任务、候选、选中方案、分数），执行完成后再追加结果段；禁止把执行结果回写到决策前字段。

```json
{
  "schema": "task_plan_event/1",
  "event_id": "tpe_...",
  "task_id": "...",
  "tenant_id": "default",
  "domain": "law-workbench",
  "occurred_at": "2027-01-02T00:00:00Z",
  "source": "facet.work|facet.chat|tide.sprint|api",
  "catalog_snapshot": {"digest": "sha256:...", "ability_count": 102},
  "task": {
    "goal": "脱敏且截断后的任务文本",
    "acceptance_ids": ["..."],
    "constraints": {"deadline_ms": 0, "cost_limit": 0, "risk": "low|medium|high"},
    "split_group": "task:..."
  },
  "candidates": [
    {
      "plan_id": "p_01",
      "plan_hash": "sha256:...",
      "abilities": ["contract-review@^1.0.0"],
      "edges": [],
      "generation_source": "embedding",
      "eligible": true,
      "ineligible_reason": null
    }
  ],
  "decision": {
    "plan_id": "p_01",
    "selector_source": "rule|embedding|cpu_model|qwen_lora|orchestrator|human",
    "model_id": "decision-model:spawn-v4",
    "confidence": 0.0,
    "fallback_required": false
  },
  "execution": {
    "status": "passed|failed|done|unavailable|forced_closed",
    "harness": "doubao",
    "retries": 0,
    "steps": [
      {"ability_id": "contract-review", "status": "ok", "latency_ms": 0, "cost": 0}
    ]
  },
  "verification": {
    "verdict": "pass|fail|unknown",
    "verifier_refs": ["..."],
    "failure_reasons": ["..."],
    "label_source": "deterministic|human|ai_reviewer|none"
  },
  "measurements": {"latency_ms": 0, "cost": 0, "tokens": 0, "tool_calls": 0},
  "attribution": {
    "failure_class": "coverage_gap|selection_error|candidate_recall_error|execution_error|environment_error|verification_unknown|none"
  }
}
```

写入要求：

- append-only；带 `task_id`、`occurred_at`、`catalog_snapshot.digest`；
- 决策前字段必须与结果字段分层存储，防止训练时泄漏；
- prompt/transcript 有界裁剪、敏感信息脱敏；沿用 `observed_runtime` 的有界上下文思路；
- 未选中候选也必须保留（至少保留候选生成器返回的 top-K 与生成来源），否则无法评估候选召回和选择偏差。

### 3.4 独立结果信封 `task_plan_outcome/1`

结果段不强写回决策行，而是执行结束后追加一条**独立信封**（同一本账 kind=`task_plan`，用 `schema` 区分）：

```json
{
  "schema": "task_plan_outcome/1",
  "event_id": "tpe_...",
  "task_id": "...",
  "tenant_id": "default",
  "domain": "chat",
  "occurred_at": "2027-01-02T00:01:00Z",
  "run_id": null,
  "source": "facet.chat",
  "execution": {"status": "done", "harness": "doubao", "retries": 0, "steps": []},
  "verification": {"verdict": "unknown", "verifier_refs": [], "failure_reasons": [], "label_source": "none"},
  "measurements": {"latency_ms": 1200, "cost": 0, "tokens": 42, "tool_calls": 0},
  "attribution": {"failure_class": "none"}
}
```

约定：

- **连接键**：`event_id` 与决策快照的 `event_id` 相同（+ `task_id`/`tenant_id`/`domain` 对齐）；导出器按 `event_id` 把 outcome 行 join 回 decision 行，`build_plan_dataset` 也是 `outcome_by_event[decision.event_id]`。`occurred_at` 是结果发生时间，不是决策时间。
- **append-only、不去重**：同一 `event_id` 可以有多条 outcome（例如同一 ACP 会话被 `--resume` 再次跑完），每次都是一次真实观测；`listRecords` 按序号返回，导出/训练以**最后追加**的一条为准。决策快照的幂等去重按 `schema + event_id` 匹配，不会把 outcome 行当成重复决策。
- **字段约束**（JS kernel `validateTaskPlanOutcome` 与 Python `validate_task_plan_outcome_envelope` 同构，非法即拒收）：
  - `execution.status ∈ passed|failed|done|unavailable|forced_closed`；`harness` 非空；`retries` 非负整数；`steps[]` 每项必须有非空 `ability_id` 与 `status`（可为空数组 = 未声明能力级步骤，不得编造）；
  - `verification.verdict ∈ pass|fail|unknown`；`label_source ∈ deterministic|human|ai_reviewer|none`（`machine_self_eval` 明确拒收）；`verifier_refs`/`failure_reasons` 为非空字符串列表；
  - `measurements` 四项均为非负数字，**未量到写 0，不代表观测到 0 成本**；
  - `attribution.failure_class` 必须在 7 类枚举内（含 `none`）；缺省时 `failed → execution_error`，其余 `none`。
- **诚实边界**：`facet chat` 收尾只写它真能作证的东西——`execution.status=done|failed`、`harness`、`latency_ms`、本轮累计 `tokens`（来自 turn usage）、失败时 `failure_reasons` 带错误摘要；这条路径没有确定性验收器，所以 `verification.verdict=unknown`、`label_source=none`，失败归因固定 `execution_error`。绝不把“回合跑完”写成 `pass`。
- **导出语义**（lawbench `plan_exporter.py`）：`valid_events` 保持历史含义 = 决策行数；另披露 `valid_decisions`、`valid_outcomes`、`decision_with_embedded_outcome`、`decision_only`。`outcome_segments.jsonl` 同时收独立信封与旧的内嵌 outcome 段；dataset 构建时 `decision.plan_id=null`（如裸 chat 的 `fallback_required=true` 空候选快照）仍按 `fallback_without_plan` 跳过，不进有监督样本，只留在账本与导出清单里可审计。
- **实现进度（2027-01-02）**：platform 侧 `buildTaskPlanOutcomeEvent`/`validateTaskPlanOutcome`（`packages/facet-kernel/src/task-plan.js`）、`appendTaskPlanOutcome`（`lib/capability-assembly-service.js`）、`recordChatTaskPlanOutcome`（`lib/chat-task-plan.js`）与 `facet chat` 收尾落库已接通并测试通过；lawbench 侧 `validate_task_plan_outcome_envelope`/`split_outcome_envelope` 与导出器已支持。确定性 verdict 的标签源（Tide gate / verifier 结果回填同 `event_id` 的第二条 outcome）尚未接线，属于下一步。

## 4. 候选生成

目标是先保证“正确方案在候选集中”，再谈选择模型。候选生成分四步：

1. **硬过滤**：权限/RBAC、可用性、领域边界、输入输出 schema 兼容、副作用与风险等级。
2. **单能力召回**：任务文本/验收标准与 Ability manifest 做 BM25 + Qwen3-Embedding 混合召回，取 top-K。
3. **组合生成**：
   - 历史成功方案模板（按领域/任务类型索引）；
   - 能力图搜索：按输入输出 schema、前置/后置条件和领域标签连接能力，beam search 生成 2–4 个节点的组合；
   - 同一能力不同版本优先使用目录中已批准的稳定版本。
4. **长尾扩展**：仅当前三步没有可行候选或模型不确定时，允许 orchestrator LLM 从目录中提出新组合；LLM 提案必须过 schema/权限校验，且记录 `generation_source=llm`。

候选数量有上限（建议 20–50），按 `plan_hash` 去重。评测中必须报告 **oracle recall@K**：在已标注样本里，真正通过的方案是否出现在候选集中。候选召回是选择策略的性能上限；召回不达标时先改候选生成，不要先训练打分器。

**实现进度（2027-01-02）**：规则/目录过滤基线已落地为 `src/bench/model_flywheel/plan_candidates.py` + `scripts/plan_candidates.py`（`tests/test_plan_candidates.py`）：按领域 pack 的 `abilities[].ability_id` 划定范围、manifest.domain 兜底，词法 BM25 + 精确名称加权召回单个 Ability 候选，输出 `task_plan_event/1` 兼容的 `plan_id/plan_hash/abilities/generation_source=rule/eligible`；`plan_hash` 为规范化 JSON `{abilities, edges}` 的 sha256。历史模板与组合图搜索也在同一模块落地：`--history-examples` 传入 pass 标注的 `plan_examples.jsonl` 后，`template` 源按模板任务文本的 TF-IDF cosine 召回（保留多能力方案），`graph_search` 源用历史 pass 方案的能力共现图从 rule seed 扩展 2 能力组合并输出 edges；三源按轮转合并、按 `plan_hash` 去重并保留来源计数，未给历史时如实为空、不伪造模板。第四源 `embedding` 已通过可选 `embedder` 接口接入（`src/bench/model_flywheel/plan_embedding.py` + `scripts/plan_candidates.py --embedding-endpoint/--embedding-model/--embedding-protocol openai|local/--embedding-dimensions/--min-embedding-score`）：对任务文本与 Ability 文本做 cosine 排序（`generation_source="embedding"`，最低分默认 0.25）；未提供 embedder 时如实返回 `embedding_unavailable`，HTTP/向量异常时返回 `embedding_failed:...` 且 `embedding_used=false`，不伪造向量或分数。已用本地 HTTP stub 跑通 OpenAI 兼容协议与 CLI 端到端；真实 Qwen3-Embedding 服务调用待接入可用 endpoint（检查时 law-rag `embedding-svc` 为 0/1 Error，未取到真实向量），也未伪造真实 recall 指标；合成 smoke 见 `reports/2027-01-02-plan-candidate-generator-smoke.{json,md}`。离线评估入口 `scripts/plan_candidate_eval.py` 在原有 rule-only 指标外新增 leave-one-out 历史来源回放（每条 pass 样本只用其它 pass 行的模板/共现图，排除自身防止泄漏；多能力方案纳入分母，分来源披露命中；`--history-sources` 可加入 `embedding` 并披露 `embedding.rows_used`），它仍是 observed selected-plan 代理指标，不是 oracle recall。平台侧事件写入路径已接候选（platform `9d2c13597f`）；下一步是在真实 plan 数据集上跑出首份候选召回报告，并用真实 embedding endpoint 做首次 Qwen3-Embedding 召回对比。

## 5. 评分模型

### 5.1 输出

评分器对每个候选返回：

- `pass_prob`：校准后的任务通过概率；
- `p50_latency_ms` / `p95_latency_ms`：延迟分布估计；
- `cost`：token/工具/外部服务成本估计；
- `failure_type_probs`（可选）：预测最可能的失败类型；
- `confidence` / `uncertainty`：用于弃权与回退。

早期可先只训练 `pass_prob`，时间/成本用 Ability 级运行时统计按方案聚合；有足够数据后再升级为多任务模型。

### 5.2 特征

**任务侧**：文本 embedding、领域、验收类型、约束（时间/成本/风险）、harness、历史相似任务统计。

**方案侧**：Ability 数量、domain 分布、权限范围、输入输出 schema 覆盖度、候选生成来源、方案复杂度、历史成功率先验、成本/延迟估计、能力重叠度、是否含不可逆副作用。

**交互侧**：任务要求与 Ability capability tags 的匹配、验收标准与 Ability outputs 的匹配；必要时用 cross-encoder 计算任务—方案相关性。

### 5.3 模型梯度

| 阶段 | 模型 | 适用条件 |
|---|---|---|
| L0 | 规则/目录路由 + 历史成功率 | 冷启动，无训练样本 |
| L1 | CPU 校准模型：TF-IDF/结构化特征 + 逻辑回归/LightGBM，Platt/isotonic 校准 | 先跑通、先 shadow；可复用 `decision_model.py` 的特征与校准/选择性预测实现 |
| L2 | Qwen3-Embedding 召回 + 轻量 cross-encoder / 小模型 reranker | 语义匹配是主要瓶颈且 L1 平台期 |
| L3 | Qwen3-8B LoRA（按领域/ pack 独立 adapter） | 领域语义判断复杂、数据过门禁、L1/L2 明显不足 |
| Teacher/Fallback | Qwen3.8-27B / 外部 LLM | 重型判官、复杂生成、长尾兜底、蒸馏教师；不做日常选择器 |

训练样本以 plan 级行为单位：`(task, candidate plan, outcome, latency, cost)`。切分按 `split_group=task:<task_id>` 分组，重要领域再叠加时间切分；同一任务/模板族不得跨 train/validation/test。校准参数只能在 validation/calibration split 上拟合，分数在冻结 test 上报告。

### 5.4 防偏差

历史日志只对选中方案有真实结果，未选方案天然缺标签；不能把“历史选中”当作正样本真值。必须：

- 记录所有候选及模型分数、选择来源，支持离线分析；
- 低风险任务保留小比例 epsilon 探索，记录 propensity，用于 IPS/DR 离线策略评估；
- 或者先用 shadow 记录候选评分，不改变线上动作，待出现自然结果后再评估；
- 训练标签来自确定性 verifier / 人工确认；`machine_self_eval` 只能做失败分析，不得作为 gold。

## 6. 选择策略与兜底

### 6.1 选择器

1. 过滤 `eligible=false` 的候选；
2. 用 `P(pass)`、`p95_latency`、`cost` 计算约束内最优方案：

```text
feasible(p) = p95_latency(p) <= T_max and cost(p) <= C_max and risk(p) <= R_max
choose argmax_{p in feasible} pass_prob(p)
```

3. 若最大 `pass_prob` 低于风险分级阈值，或置信区间过宽，或没有任何可行候选 → `fallback_required=true`；
4. 同分时选更简单的方案：Ability 更少、权限更小、成本更低、可逆性更好；
5. 高风险/不可逆操作（付款、删除、外发、写入生产）不自动选择，必须人工确认或走明确审批；小比例探索只允许在低风险只读/可逆任务上进行。

### 6.2 兜底阶梯

- **T0 候选内重选**：模型不确定时，把 top-K 候选与分数交给 orchestrator LLM 做选择（LLM 只在候选集内选）。
- **T1 LLM 生成方案**：候选集覆盖不足时，LLM 从 Ability 目录生成新方案；经 schema/权限校验后执行并记录。
- **T2 通用 LLM 执行**：目录中没有覆盖能力时，让通用大模型直接完成任务（或走人工），同时记为能力缺口。
- **T3 Human**：高风险、争议、连续失败、验收不确定时转人工。

每一次兜底都要写 `fallback_reason`、`fallback_tier`、`fallback_outcome`。兜底不是绕过权限/验收的旁路，仍然执行 RBAC、沙箱、审计和 verifier。

### 6.3 失败归因

这是训练策略的眼睛，必须在每次事件中给出可计算归因：

| failure_class | 含义 | 训练动作 |
|---|---|---|
| `coverage_gap` | 目录不存在可完成该任务的 Ability/组合 | 不训练选择器；登记能力缺口，保留 LLM 兜底 |
| `candidate_recall_error` | 目录里有可行方案，但候选生成器没召回 | 改进召回/图搜索/模板，回归候选召回率 |
| `selection_error` | 候选中有通过方案，但选择器选了别的 | 进入 plan 级训练数据，优化评分与阈值 |
| `execution_error` | 选对了方案，执行/参数/环境导致失败 | 修执行器、参数化或环境；不把责任错归因于选择器 |
| `environment_error` | harness/ACP/网络/配额等基础设施失败 | 重试/降级；不要进入 gold 或明确降权 |
| `verification_unknown` | 验收器无法判定 | 人工复核/补 verifier；不强行造标签 |

## 7. 数据飞轮

1. **采集**：FACET 在 spawn/chat/work/tide 路径写 `task_plan_event/1`；bench_obs 采集为 append-only facts；导出器按 tenant/domain/time 分组。
2. **构建数据集**：导出 plan 级样本、候选列表、选中方案、结果、耗时、成本、归因；生成 `dataset_manifest`，显式列出数据缺口。
3. **训练与校准**：先 CPU 基线，再按数据门禁训练领域 Qwen3-8B LoRA；模型卡记录 base model revision、数据 hash、目录快照、评测结果。
4. **离线评测**：冻结 test 上评估候选召回、选择准确率/regret、校准、选择性风险、失败召回、成本/延迟；不得用训练样本回评。
5. **Shadow → Assist → Auto**：
   - shadow：只记录模型推荐，不改变动作；
   - assist：把推荐给 orchestrator/人看，记录是否被采纳；
   - auto：只对低风险、高置信、过阈值的场景开启，保留一键回滚。
6. **主动学习**：优先把“模型不确定、模型与 LLM 分歧、连续失败、新模板”的样本送人工/专家确认，不平均标注。
7. **蒸馏回流**：LLM 兜底成功并通过 verifier 的案例，变成新的候选方案和 plan 级样本，用于降低后续 fallback rate；只蒸馏决策与结果，不盲目蒸馏长篇 chain-of-thought。
8. **漂移监控**：目录版本变化、任务分布变化、harness 变化后重新校准；目录 digest 变更不自动沿用旧模型阈值。

## 8. 评测与门禁

### 8.1 离线指标

- 候选生成：oracle recall@K、平均候选数、生成耗时；
- 选择质量：top-1 pass 准确率、相对 oracle 的 regret、与规则/LLM 基线对比；
- 概率质量：Brier、ECE、可靠性曲线；
- 选择性风险：不同覆盖率下的接受样本准确率、失败类召回；
- 资源：p50/p95 延迟、成本、决策自身耗时；
- 兜底：fallback rate、各兜底层级占比、兜底后成功率；
- 归因：`selection_error` / `candidate_recall_error` / `coverage_gap` / `execution_error` 分布。

### 8.2 晋升门禁（建议）

- 数据门禁：目标领域 plan 级有标签样本 ≥200 条，失败类 ≥20 条，至少跨 2 个 harness/task 组；分组切分且冻结 test 非空；样本达到门禁前只允许 shadow/实验性产物；
- 模型质量：校准 ECE、Brier 达标；在冻结 test 上显著优于多数类、规则路由和未微调 base；失败类召回达到领域风险要求；
- 线上：先 shadow 至少一批真实任务，再 assist，最后低风险 auto；auto 阶段设置置信度阈值、覆盖率上限、连续错误自动熔断和人工回滚开关；
- 高风险操作永不自动，不满足门禁就回退，不能用“总体准确率不错”替代失败类召回。

## 9. 分期实施

### Phase 0：数据契约与可观测性（先做，且必须先做实）

- 落地 `task_plan_event/1` schema、脱敏/截断规则、append-only 账本；
- 在 spawn/chat/work 路径记录候选集、选中方案、选择来源、目录快照摘要；
- 导出 `spawn.ability_selection` 数据集与 `dataset_manifest`；
- 验收：一条真实 spawn 能产出带候选集和结果的完整事件，能被导出器读取；测试覆盖字段校验与防泄漏。

### Phase 1：候选召回 + CPU 基线 + shadow

- 规则/目录过滤 + Qwen3-Embedding 召回 + 历史模板；
- 复用 `decision_model.py` 的特征、Platt 校准、选择性预测，新增 plan 级评分器；
- 先生产 shadow 分数，不改变执行；在已有真实事件上评估 oracle recall@K、校准、覆盖率—准确率曲线；
- 验收：候选生成与 scoring 离线报告齐全，但没有过门禁就不 promote。

### Phase 2：领域 Qwen3-8B LoRA

- 仅在目标领域数据过门禁、且 CPU/规则基线已平台期时训练；
- 每个领域独立 adapter，默认独立路由，不提前 merge；
- 与 base、规则、LLM 兜底同台评测；保留旧路由回滚；
- 重型判官/复杂生成继续走 Qwen3.8-27B 或外部 LLM。

### Phase 3：低风险 auto + 兜底蒸馏

- 仅低风险、高置信、验收器完备的场景开启自动选择；
- 兜底成功案例回流训练，长期目标是降低 fallback rate 和 cost per solved task；
- 连续错误/漂移自动熔断降回 assist/shadow。

### Phase 4：adapter 融合（可选，非默认）

- 只有在多 adapter 服务成本/延迟明显不可接受、且多领域回归证明合并不退化时才做；
- 融合前后逐领域跑冻结评测，保留旧路由与 adapter 回滚；
- 融合是部署优化，不是模型飞轮的前置条件。

## 10. 明确不做

- 不做从零预训练；
- 不训练“万能 agent 选择器”；
- 不用 Qwen3.8-27B 做日常 ability 选择；
- 不在候选集日志缺失时训练选择模型；
- 不把 `machine_self_eval`、合成数据、fixture 结果当作生产训练真值；
- 不提前 merge 领域 adapter；
- 不让自动选择绕过权限、RBAC、审计和确定性验收；
- 不用一个总体 accuracy 指标掩盖失败类召回不足。

## 11. 与现有资产的关系

- `src/bench/obs/decision_model.py`：CPU 校准模型、Platt 校准、选择性预测、`accepted/fallback_required` 的现成基线，可作为 plan scorer 的 L1 实现基础；
- `docs/model-training-decision-model.md`：已有 gate_review / spawn / work / team composition 的真实证据与边界；
- `docs/model-flywheel.md` 与 `src/bench/model_flywheel/`：运行时导出、`observed_runtime` 上下文、语义验证器与数据门禁；
- `docs/finetune-data.md` 与 `scripts/finetune/train_sft.py`：Qwen3-8B/27B 的 LoRA/SFT 与评测经验；
- `docs/model-training-cpu-loop.md`：CPU-first 训练、评估、门禁、adapter 注册与消费闭环的既有实证。

本设计不要求立刻启动 GPU 训练；第一优先级是把 `task_plan_event/1` 和候选集采集做对，让后续所有模型都有真实、可审计的训练数据。
