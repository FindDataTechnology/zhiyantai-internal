# 候选召回生成器 smoke 报告（2027-01-02）

> 类型：**合成 smoke，不是评测**。提示词为人工构造，只用于验证真实 Ability 目录下规则/目录过滤能跑通并给出合理排序；不能当作 oracle recall@K，也不得作为训练样本。

- 实现：`src/bench/model_flywheel/plan_candidates.py`、`scripts/plan_candidates.py`、`scripts/plan_candidate_eval.py`、`tests/test_plan_candidates.py`
- 召回：词法 BM25（中英混合 token，IDF + 字段权重）+ 精确名称/id 命中加权；`generation_source="rule"`，未假装调用 Qwen3-Embedding。
- 范围：`--model-pack` 优先用领域 pack 的 `abilities[].ability_id` 做范围；否则按 manifest.domain 过滤。
- `plan_hash`：规范化 JSON `{abilities, edges}` 的 sha256；决定 `plan_id` 与去重。
- 目录：platform abilities + ability-portfolio 共 84 个唯一 Ability id。

| 领域 | pack 声明 | 本地已加载 | 命中候选 | Top-1 |
|---|---:|---:|---:|---|
| law-workbench | 14 | 14 | 8 | contract-review (22.07222) |
| finance-workbench | 21 | 18 | 8 | corporate-investment-advice (12.171287) |
| education | 3 | 3 | 3 | lesson-preparation (10.909873) |
| erp | 1 | 1 | 1 | erp-ledger-core (5.775629) |

说明：finance-workbench 有 3 个 pack 声明 Ability（`commercial-analysis-company`、`commercial-analysis-research`、`commercial-analysis-store`）不在本地 platform canonical/portfolio 目录中，本地只加载到 18/21；不伪造目录项，线上 candidate 生成应从完整 catalog snapshot 取。

下一步（不依赖 GPU）：把该生成器接入事件写入路径的候选构造，或用真实 `task_plan_event` 数据集跑 oracle recall@K；当前没有真实 plan 数据集，未伪造 recall 数字。
