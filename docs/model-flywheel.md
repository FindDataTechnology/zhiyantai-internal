# FACET 领域模型飞轮（Domain Model Flywheel）

> 首个试点：`domains/law-workbench/model-pack.yaml`；第二个领域包：`domains/finance-workbench/model-pack.yaml`（均为 `domain_pack.v1`，版本 `0.1.0`）。
> 实现：`src/bench/model_flywheel/`、`scripts/model_flywheel.py`、`tests/test_model_flywheel*.py`。

## 1. 定位

不是为每个领域复制一套训练脚本，而是把“领域能力”做成可复用的 **Domain Model Pack**：

```
共享底座
  └── 领域模型包（法律 / 金融 / ...）
        └── 租户/个人适配层（客户私有数据、偏好、私有决策头）
              └── 策略与验证层（权限、风险、审批、人工兜底）
```

- **共享底座**：embedding、通用文本理解、结构化规划、通用决策点；
- **领域包**：任务分类、Ability 清单、决策点、标签策略、验证器、模型配方、评测切片；
- **租户层**：在领域包上用私有数据做校准、私有 adapter/决策头，默认不跨租户；
- **策略层**：高风险决策必须经过确定性验证器或人工复核，模型不能直接替代验收。

模型不是只有“微调一个大模型”一种形态：

1. 规则/验证器：确定性约束；
2. 小型校准决策头：结构化特征 + 文本 embedding + 线性/GBDT，输出概率、abstain；
3. 领域小模型/LoRA：Qwen 等用于开放式理解、抽取、规划与生成；
4. 强模型/人工：低置信度、新任务、高风险兜底。

## 2. 四个契约

实现在 `src/bench/model_flywheel/contracts.py`，均为纯校验、失败关闭（fail-closed），未知字段允许保留但必需字段和枚举严格检查。

### `ability_card.v1`

给规划器/检索器/决策模型消费的能力卡：

- 身份：`ability_id`、`version`、`digest`、`domain`、`name`、`description`；
- 能力语义：`capabilities`、`when_to_use`、`not_for`；
- 接口：`input_schema`、`output_schema`、`artifacts`、`preconditions`、`dependencies`、`side_effects`；
- 治理：`risk_level`、`approval_required`、`verifiers`；
- 成本与真实统计：`cost_model`、`runtime_stats`（样本数、成功率、p50/p95、失败模式）；
- 溯源：`provenance`（来源、源引用、快照时间）。

### `decision_trace.v1`

一条训练/审计样本：

- `trace_type`: `decision`（实际发生的决策）或 `labeled_example`（有标签的领域样例，`chosen` 可为 `null`）；
- 决策前上下文 `context`（校验器拒绝顶层 `outcome` / `verdict` / `label` / `result` 键）；
- 候选集合 `candidates` 与 `chosen`（若 `trace_type=decision` 必填，且必须引用候选）；
- `candidate_set_complete=false` 明确表示历史数据只记录选中方案，未伪造被拒方案；
- `outcome`：状态、标签、标签来源、证据引用、失败类型、成本、耗时、人工是否覆盖；
- `provenance`：数据层级 `gold/silver/bronze/raw/observed/synthetic`、`training_eligibility`、切分分组；`synthetic` 只允许用于流水线/训练器测试，不能当作真实观测或上线证据；
- `split`: `train/calibration/validation/test/unassigned`。

### `domain_pack.v1`

一个领域的完整模型包声明：

- `abilities`、`task_taxonomy`；
- `decision_points`：动作空间、标签、标签策略、特征组、验证器引用、数据门禁、评测指标与发布门；
- `verifiers`：schema / rule / leakage / runtime / evidence 验证器；
- `model_recipes`：目标决策点、模型族（`rules/linear/gbdt/embedding/llm_lora/hybrid`）、训练/评测引用；
- `evaluation` 与 `data_policy`。

### `dataset_manifest.v1`

数据集清单：

- `source_files`（路径、sha256、行数）；
- `record_count`、`label_counts`、`tier_counts`、`split_counts`、`label_sources`；
- `split_policy`（seed、比例、分组依据）；
- `ready` 与 `blocking_reasons`（未达标必须诚实标记 `ready=false`）；
- `digest`（对除 digest 外全部字段的 canonical JSON sha256）。

## 3. 法律领域试点

`domains/law-workbench/model-pack.yaml` 声明：

- 8 个法律相关 Ability（来自真实 `ability_snapshots.jsonl` 快照的版本与 digest）；
- 两个首批决策点：
  - `legal.contract_clause_verdict`：合同条款合规判定 `pass/fail`；对应已有 Judge-C 数据飞轮（`docs/finetune-data.md`、`data/finetune/sft/manifest.json`）；
  - `legal.contract_review_spawn`：多能力法律审查团队是否通过验收 `passed/failed`；对应 bench-obs 真实 spawn/work 观测；
- 标签来源：`human`、`ai_reviewer`、`machine_self_eval`、`facet.work_record.work_verdict`；
- 数据门禁：每个决策点至少 200 条已标注样本、每类至少 20 条；未达标不能宣称可用于生产；
- 评测门：冻结 held-out、校准、abstain 策略、分类召回/切片表现；失败类不足时只能 shadow。

## 4. 导出器与命令

```bash
# 校验领域包
python scripts/model_flywheel.py validate-pack --pack domains/law-workbench/model-pack.yaml

# 从真实 bench-obs 导出：Ability 卡 + 法律团队决策轨迹 + 数据集清单
python scripts/model_flywheel.py collect-legal \
  --pack domains/law-workbench/model-pack.yaml \
  --export-dir /path/to/2026-12-30-ability-v28-sprint-obs \
  --out /path/to/2027-01-01-law-workbench-pack-v1

# 如果有 Judge-C 四元组文件，同时导出条款判定数据集
python scripts/model_flywheel.py collect-legal \
  --pack domains/law-workbench/model-pack.yaml \
  --export-dir /path/to/ability-v28 \
  --judge-c /path/to/judge_c_gold.grounded.jsonl \
  --out /path/to/law-workbench-pack-v2

# 校验生成的数据集清单
python scripts/model_flywheel.py validate-manifest \
  --manifest /path/to/dataset_manifest.legal.contract_review_spawn.json

# 任意领域包（如金融）通用导出：Ability 卡 + spawn 观测轨迹 + 数据集清单
# --export-dir 可重复传入多个导出日期目录；快照按 published_at 取最新，spawn 按 execution_id 跨目录去重
python scripts/model_flywheel.py collect-spawn \
  --pack domains/finance-workbench/model-pack.yaml \
  --export-dir /path/to/2026-12-29-ability-obs \
  --export-dir /path/to/2026-12-30-ability-v28-sprint-obs \
  --out /path/to/2027-01-01-finance-workbench-pack-v1
```

导出器行为：

- `collect-spawn` 是通用入口，按领域包声明的 Ability 集合匹配真实 spawn 行，按 `source_kind=spawn_execution` 自动选择决策点（也可 `--decision-point` 显式指定），按 `spawn_execution_id` 去重（多目录时按输入顺序先到先得），只导出 `passed/failed` 且带任务标识的轨迹；`unavailable/pending` 计入 `skipped_unlabeled`，绝不伪造标签；多目录输入时 Ability 快照按 `(ability_id, version)` 合并并选择最新 `published_at`，`summary.json.inputs` 记录每个输入目录的行数；
- `ability_cards.jsonl`：只生成领域包声明的 Ability；缺失快照会进入 `summary.json.ability_cards.missing`，不会编造；
- `traces.<decision_point>.jsonl`：只导出有真实标签的记录，未标注的会记入 `stats.skipped_unlabeled`；
- 团队 spawn 轨迹保留真实 `abilities`、`ability_set_digest`、任务与验收结果；`candidate_set_complete=false`；
- Judge-C 轨迹将 `verdict`、`reasoning` 只放在 `outcome` 和证据侧，绝不进入 `context`；
- 数据集清单按 `provenance.split_group` 做确定性分组切分，避免同一任务跨 split 泄漏；
- 任何未达门禁的数据集 `ready=false`，并写明 `blocking_reasons`。

## 5. 2027-01-01 首次实跑结果（真实数据，非伪造）

输入：`/Users/chengsishi/finddata/obs-training-exports/2026-12-30-ability-v28-sprint-obs`
（`ability_snapshots.jsonl` 78 条、`spawn_executions.jsonl` 60 条）。

输出：`/Users/chengsishi/finddata/obs-training-exports/2027-01-01-law-workbench-pack-v1`

- `ability_cards.jsonl`：8 张法律 Ability 卡；
- `traces.legal.contract_review_spawn.jsonl`：2 条真实法律团队决策样本（1 passed / 1 failed）；
- `dataset_manifest.legal.contract_review_spawn.json`：`ready=false`，阻塞项：
  - `2 < 200` 总样本门禁；
  - `passed=1 < 20`、`failed=1 < 20` 每类门禁；
- Judge-C 文件当前不在干净的 `main` 工作树中（`data/finetune/judge-c/*.jsonl` 被 `.gitignore` 忽略，可复跑导出脚本生成）；导出器已支持 `--judge-c`，拿到真实文件即可导出 `legal.contract_clause_verdict` 数据集与清单，不会用 manifest 里的统计数字伪造行级样本。
- 2027-01-01 从线上 `law-bench` pod 抽取真实仓库后复核：当前库只有 `clauses=186`、`pipeline_runs=6`、`eval_runs=23`、`eval_criteria_results=1303`、`rubrics=94`、`criteria=883` 等少量记录；用现有 bootstrap 路径生成 150 个 envelope，仅 6 个置信度 ≥0.6，经审批/提升得到 5 条 bootstrap gold，但 `reground_judge_c.py check` 显示 5/5 的 `clause_text.body` 与 `reasoning` 文本近重复（5/5 prefix、3/5 equal），JOIN 可修复 0 条、丢弃 5 条，grounding margin=0，`build` 拒绝产出。因此 `legal.contract_clause_verdict` 的**真实 grounded 训练样本当前为 0**；未接地的 `judge_c_gold.bootstrap.jsonl` 只能当审计证据，不能作为训练真值或导出输入。要关闭该门禁需要补真实历史库或人工标注，而不是放宽接地检查。


## 5.1 基线训练/评估器（`trainer.py`）

在契约与导出之后，`src/bench/model_flywheel/trainer.py` 提供纯 Python、可复现的
`decision_trace.v1` 基线训练器（无 sklearn/torch 依赖），把飞轮从“有数据清单”推进到
“可验证地训练 + 冻结 held-out 评估”。

命令行：

```bash
# 数据未过门禁时必须显式 --allow-unready；产物只能 experimental_only
python scripts/model_flywheel.py train-baseline \
  --manifest /path/to/dataset_manifest.legal.contract_review_spawn.json \
  --out /path/to/model-out \
  --allow-unready

# 单条 trace 推理
python scripts/model_flywheel.py predict-baseline \
  --model /path/to/model-out/model.json \
  --trace /path/to/one_trace.json
```

硬门禁与边界：

- 读取 `dataset_manifest.v1` 并重新校验 schema/digest；校验 `traces.*.jsonl` 的 sha256 与
  `record_count`；校验 manifest 的 `tier_counts/label_counts/split_counts` 与 trace 行完全一致；
  同一 `provenance.split_group` 出现在多个 split 时以 `SPLIT_GROUP_LEAKAGE` 失败关闭；trace 逐条过
  `decision_trace.v1` 校验；
- manifest `ready=false` 时默认拒绝训练，必须显式 `--allow-unready`，且产物
  `deployment_status=experimental_only`；`ready=true` 也最多到 `shadow_eligible`，
  `production_eligible` 永远为 `false`（上线仍需 shadow/canary 与人工门）；
- `dataset_tier=synthetic` 的纯合成数据集即使达到样本门禁，产物也强制为 `experimental_only`
  （`synthetic_only=true` 并写入 `synthetic_fixture_only` 阻塞项）；合成数据与真实数据混合时
  直接以 `SYNTHETIC_DATA_MIXED` 拒绝；
- 特征只从决策前 `context`、`chosen` 的动作与候选集合大小抽取（字符/词 n-gram + 归一化），
  不读取 `outcome` / `label` / `label_source` / `provenance`，避免标签泄漏；`decision_trace_text_v2`
  会过滤纯数字 ID 和长度 ≥8 的十六进制摘要 token，避免随机 ID 稀释词表；
- 在 `train` split 上训练 L2 逻辑回归（默认 600 epochs），在 `calibration` split 上拟合 Platt 校准
  （默认 2000 次迭代；样本不足时降级为恒等映射并显式标注），在 `test`（否则 `validation`）上报告混淆矩阵、每类
  precision/recall、majority baseline、Brier、ECE、不同置信度阈值下的覆盖率与 abstain 率；
  若 held-out 缺少某一类、样本数 <20 或校准未拟合，会写入 `eval.caveats`，避免只看 accuracy 误判；
- 产物：`model.json`（含 manifest digest、feature_version、vocab、权重、bias、校准参数、
  digest）、`eval_report.json`、`predictions.heldout.jsonl`；同一数据与参数下模型权重和评估结果确定（artifact 的 `created_at` 与整体 digest 随运行时间变化）。

当前真实法律团队导出只有 2 条、未过门禁，因此只能用于验证训练链路/接口和实验性基线，
不能当作有效准确率或上线依据。`tests/test_model_flywheel_trainer.py` 覆盖未过门禁拒绝、
`--allow-unready` 实验工件、hash 篡改拒绝、特征无标签泄漏、推理输出和 CLI 端到端。

## 5.2 合成 fixture（用于构造测试，不是真实数据）

为了在真实样本不足时仍能验证契约、分组切分、训练收敛、Platt 校准和 abstain 行为，新增
`src/bench/model_flywheel/synthetic.py` 与 `generate-synthetic` 子命令：

```bash
python scripts/model_flywheel.py generate-synthetic \
  --pack domains/finance-workbench/model-pack.yaml \
  --out /path/to/synthetic-finance \
  --records 600 --seed synthetic-v1
```

约束与设计：

- 每条 trace 固定 `provenance.dataset_tier=synthetic`、`source_system=model_flywheel.synthetic_fixture`、
  `label_source=synthetic_fixture`，`summary.json` 带 `synthetic=true` 与明确警告；
- 上下文只含决策前特征（任务清晰度、证据完整性、候选 profile），标签由这些特征按已知规则加
  噪声生成，用于测试学习/校准/切片逻辑，**不能**用其指标推断真实领域效果；
- trainer 对纯合成数据强制 `experimental_only`，即使 `dataset_manifest.ready=true`；
  合成与真实数据混合会被拒绝；
- `tests/test_model_flywheel_synthetic.py` 新增 10 个测试：合成 tier 契约与确定性、600 条金融
  fixture 达到门禁但只能实验性训练/推理、法律 `legal.contract_clause_verdict` 显式决策点、
  planned 决策点仍被 instrumentation 门禁阻塞、混合数据拒绝、tier/label/split 计数不一致拒绝、
  split_group 泄漏拒绝、CLI 端到端。

2027-01-01 本机合成 fixture 实跑（产物在 `/Users/chengsishi/finddata/model-flywheel-synthetic/2027-01-01-fixtures/`）：

| 决策点 | 样本/切分 | held-out 结果 | 说明 |
| --- | --- | --- | --- |
| `finance.analysis_spawn_outcome` | 600 条（passed 306 / failed 294）；train 418 / cal 57 / val 65 / test 60 | accuracy 0.916667 vs majority 0.55；Brier 0.076105；ECE 0.012446 | `ready=true` 但 `experimental_only`、`production_eligible=false` |
| `legal.contract_clause_verdict` | 600 条（pass 298 / fail 302）；train 442 / cal 57 / val 52 / test 49 | accuracy 0.938776 vs majority 0.591837；Brier 0.057640；ECE 0.024820 | 同上，仅证明通用链路可在另一决策点工作 |

这组结果只证明“特征 → 训练 → held-out 预测 → 校准/abstain 报告”链路在合成已知信号上有效；
过滤随机 ID 并加长训练/校准迭代后 ECE 从 0.29–0.33 降到 0.01–0.02，但仍只是合成 fixture，不能作为真实模型效果或上线依据。

## 6. 法律之后怎么复制到金融/客户个人模型

第二个领域包 `domains/finance-workbench/model-pack.yaml`（说明见 `domains/finance-workbench/README.md`）已经用同一套通用 `collect-spawn` 导出器完成复制，证明无须为每个领域重写 exporter。

### 6.1 金融试点实跑（2027-01-01，真实数据，未过门禁）

输入同上的 v28 obs 导出（78 条 Ability 快照、60 条 spawn 观测）。

输出：`/Users/chengsishi/finddata/obs-training-exports/2027-01-01-finance-workbench-pack-v1`

- `ability_cards.jsonl`：19 张金融 Ability 卡（3 个 commercial-analysis + 13 个 investment-research + 3 个 securities-trading，均来自真实快照）；
- `traces.finance.analysis_spawn_outcome.jsonl`：17 条带标签真实轨迹（`passed=10`、`failed=7`）；扫描 60 条，领域匹配 21 条、跳过 4 条 `unavailable`、39 条非本领域，去重 0、低于最小能力数 0；带标签轨迹中仅 `commercial-analysis-research`(15)、`commercial-analysis-company`(1)、`commercial-analysis-store`(1) 出现，其余 16 个 Ability 当前没有带标签 spawn 观测；
- `dataset_manifest.finance.analysis_spawn_outcome.json`：`record_count=17`、`split_counts={train:14, test:2, validation:1}`、`ready=false`，阻塞项 `sample_count_below_minimum: 17 < 200`、`label_class_below_minimum: passed=10 < 20`、`label_class_below_minimum: failed=7 < 20`，digest `9ee8050d6f9dd38d134c0d90974e49d2045310422f6ff1c22306fa924009cd1f`。

实验性训练产物：`/Users/chengsishi/finddata/obs-training-exports/2027-01-01-finance-workbench-baseline-v1`，`deployment_status=experimental_only`、`production_eligible=false`；train n=14（passed 8/failed 6）、calibration n=0（恒等映射）、held-out test n=2 且全为 passed；accuracy=1.0 与 majority_baseline=1.0 相同，Brier 0.137882、ECE 0.371324；`eval.caveats=[heldout_split_missing_label: failed, heldout_n_below_20: 2, calibration_not_fitted: insufficient calibration split]`。该产物只用于验证链路，不能宣称金融模型有效或上线。

### 6.2 复制到新领域/客户个人模型的步骤

新增领域时：

1. 新建 `domains/<domain>/model-pack.yaml`（复用 `domain_pack.v1`）与说明 README；
2. 列出该领域真实 Ability（带版本与 digest）、任务分类、决策点、标签来源/规范与验证器；
3. 若决策点是 spawn 执行结果，直接用 `collect-spawn` 导出；其他数据源写专属 exporter，把真实运行/专家数据转成 `decision_trace.v1`，生成 `dataset_manifest.v1` 并过数据门禁；
4. 用模型配方依次跑规则/线性/GBDT/embedding/LoRA 对比，冻结 held-out 评测；
5. 过门后才 shadow → canary → 上线；客户个人模型在同一领域包上只增加私有校准/私有 adapter/私有决策头，不跨租户共享原始数据。

金融领域需要额外强制：时间序列切分、数值计算走确定性工具、标签延迟与市场状态漂移监控。

## 7. 跨领域规模化：catalog + pattern scaffold + 覆盖审计（2027-01-01）

逐领域手写 `model-pack.yaml` 无法快速覆盖现有主要领域。新增一层长期机制，把“领域组合”与“领域模式”分开维护：

- `domains/flywheel-catalog.yaml`（`domain_flywheel_catalog.v1`）：17 个 canonical 领域到领域模式、solution line、solution pack、快照 domain、主决策点、优先级、关联 pack 的台账；与 `docs/domain-patterns/domain-pattern-map.yaml`（pattern map v0.2.0）对齐。`priority=high` 当前是 `marketing`、`education`、`erp`。
- `src/bench/model_flywheel/domain_scaffold.py`：按 5 套领域模式模板生成缺失领域包并做覆盖审计，不再为每个领域写一次性脚本。

### 7.1 五套领域模式模板

| pattern | 领域数 | 领域 | pattern 级语义决策点（active，验证器已实现） | 规划模型 family |
| --- | --- | --- | --- | --- |
| `analysis-workbench` | 5 | law-workbench、data-ontology、bench、investment-research、marketing | `<domain>.analysis_claim_verdict` | `llm_lora` |
| `retrieval-catalog` | 3 | serious-text、gov-politics、education | `<domain>.retrieval_grounding_verdict` | `hybrid` |
| `transaction-fulfillment` | 4 | securities-trading、commitment-market、erp、ecommerce | `<domain>.transaction_reconciliation_verdict`（含 `require_point_in_time_split=true`） | `rules` |
| `execution-tooling` | 1 | video-creation | `<domain>.artifact_acceptance_verdict` | `hybrid` |
| `surface-entry` | 4 | serious-social、facet、wanxing、yizuo-platform | `<domain>.entry_consistency_verdict` | `rules` |

每个生成的 `domain_pack.v1` 包含：

- 两个决策点：主决策点 `<domain>.spawn_outcome`（`source_kind=spawn_execution`、`instrumentation_status=active`、passed/failed、200 样本 / 每类 20 样本门禁）和 pattern 级语义决策点（`source_kind=labeled_examples`、`instrumentation_status=active`，确定性验证器已实现；真实数据未达 200/20 门禁前不可训练）；
- 来自真实 Ability 快照的 abilities（只写入快照中存在的 `ability_id/version/digest/name`，不编造能力）；
- pattern 级验证器、标签/许可/租户隔离政策、slices 与模型配方（线性 spawn 基线 + 规划中的语义配方）。

### 7.2 命令

```bash
# 预览（不落盘）
python scripts/model_flywheel.py scaffold-catalog \
  --catalog domains/flywheel-catalog.yaml \
  --snapshot /path/to/ability_snapshots.jsonl \
  --out-root .

# 只生成缺失 pack + README；已有 pack 永不覆盖
python scripts/model_flywheel.py scaffold-catalog \
  --catalog domains/flywheel-catalog.yaml \
  --snapshot /path/to/ability_snapshots.jsonl \
  --out-root . --domain education --domain erp --domain marketing --write

# 已有 pack 按最新真实快照同步 ability 版本/digest（预览；加 --write 才写回）
python scripts/model_flywheel.py sync-pack-abilities \
  --catalog domains/flywheel-catalog.yaml \
  --snapshot /path/to/ability_snapshots.jsonl \
  --out-root .

# 对真实导出做 17 领域覆盖与数据门禁审计（只读，不伪造样本）
python scripts/model_flywheel.py audit-coverage \
  --catalog domains/flywheel-catalog.yaml \
  --export-dir /path/to/ability-obs-export \
  --out reports/2027-01-01-model-flywheel-coverage.json \
  --md-out reports/2027-01-01-model-flywheel-coverage.md
```

约束：`scaffold-catalog` 缺省仅预览；只写缺失的 `model-pack.yaml` / `README.md`，不覆盖人工修订；未知 `--domain` 显式失败；生成的 pack 写入前必须通过 `validate_domain_pack`。`sync-pack-abilities` 同样缺省仅预览，只更新已有能力条目的 `version`/`digest` 并追加本域快照里有、pack 里缺的能力（保留既有顺序/role，不动没有快照的能力），写回前校验 `domain_pack.v1`。`audit-coverage` 复用 `build_spawn_traces` + `build_dataset_manifest` 的真实数据门禁，按领域输出 `scaffolded` / `observed_unready` / `observed_ready` / `missing_pack` / `invalid_pack`，并显式列出能力缺口，绝不把 0 观测或合成样本当作真实覆盖。

### 7.3 2027-01-01 首次全量覆盖实跑

输入仍是 v28 真实 obs 导出（78 条 Ability 快照、60 条 spawn 观测）。产物：

- 新增 13 个领域包与 README：`domains/{data-ontology,serious-social,bench,gov-politics,marketing,education,facet,commitment-market,video-creation,wanxing,yizuo-platform,erp,ecommerce}/model-pack.yaml`；既有法律（`domains/law-workbench`）与金融（`domains/finance-workbench`）pack 复用并被审计，17/17 pack 有效。
- 报告：`reports/2027-01-01-model-flywheel-coverage.json` / `.md`：`observed_domains=4`（serious-text、law-workbench、investment-research、securities-trading，均 `observed_unready`）、`scaffolded=13`、`ready_domains=0`；缺口：`law-workbench` 包缺 5 个本域快照 Ability，`serious-text` 包缺 `policy-interpretation`。
- 13 个新领域全部用 `collect-spawn` 对 v28 真实快照各导出一次（产物在 `/Users/chengsishi/finddata/obs-training-exports/2027-01-01-domain-rollout-pack-v1/<domain>/`）：真实 Ability 卡与空 traces、`ready=false`（`0 < 200`）——证明新 pack 能被真实导出器消费，同时如实保留“0 条真实带标签观测”的阻塞。

重点三个优先领域的合成链路试点（`/Users/chengsishi/finddata/model-flywheel-synthetic/2027-01-01-domain-rollout/`，**全部 `dataset_tier=synthetic`、`experimental_only`、`production_eligible=false`，仅证明链路，不是真实效果**）：

| 领域 | 真实观测（`collect-spawn`） | 合成 fixture（600 条，`dataset_tier=synthetic`） | 规划语义决策点 |
| --- | --- | --- | --- |
| `education` | 3 张 Ability 卡，0 条带标签轨迹 | accuracy 0.916667 vs majority 0.555556；Brier 0.083950；ECE 0.086721 | `education.retrieval_grounding_verdict` |
| `erp` | 1 张 Ability 卡，0 条带标签轨迹 | accuracy 0.929825 vs majority 0.543860；Brier 0.072512；ECE 0.083137 | `erp.transaction_reconciliation_verdict` |
| `marketing` | 3 张 Ability 卡，0 条带标签轨迹 | accuracy 0.918367 vs majority 0.612245；Brier 0.076973；ECE 0.047152 | `marketing.analysis_claim_verdict` |

下一步若要让某领域从 `scaffolded` 变为真实可用：按该领域真实业务接入 FACET spawn 观测或专家标注，补足 200 样本 / 每类 20 样本门禁；pattern 语义决策点的确定性验证器已于 2027-01-02 补齐并激活，数据侧接入见 `docs/model-flywheel-labeling.md`；`audit-coverage` 会按真实导出重算状态，不能靠改 YAML 声明“已覆盖”。客户个人/领域模型在同一 pack 上只增加租户私有校准、私有 adapter 或私有决策头，不跨租户共享原始数据。

### 7.3.1 2027-01-02 运行时自动采集复核

运行时自动观测链路已修复并实跑：本机小时级 `cloud.finddata.bench-obs-collect` 此前因 work transcript JSON 中含 NUL 字符导致 `collect-work` 插入 jsonb 失败（退出 1）；修复后完整采集脚本退出 0，`collect-work` 健康状态 ok。用 `bench_obs.py export-training --from 2026-12-03 --to 2027-01-02` 导出 1223 条 spawn 执行（outcome：failed 716 / done 194 / passed 66 / unavailable 232 / forced_closed 14 / ci_pending_skipped 1）与 102 张 Ability 快照；其中 25 条单 Ability、3 条多 Ability 进入能力训练样本，其余 1195 条未挂 Ability（ability_count=0），不进入能力训练集。新覆盖报告 `reports/2027-01-02-model-flywheel-runtime-coverage.json/.md` 仍为 4 observed_unready / 13 scaffolded / 0 ready（法律 2 条、金融 17 条，均未达 200 样本/每类 20 样本门禁）。

这说明：主 `spawn_outcome` 标签本来就由 `facet.work_record.work_verdict` 在运行时自动产生，不依赖人工标注，也不应等人工标注；当前真正的缺口是 (1) 带 Ability 挂载的真实执行量只有 28 条，(2) pattern 语义质量决策点需要把运行上下文（输出、工具调用与证据）带入导出，才能由确定性验证器自动初判，专家只复核分歧样本。

`spawn_exporter.build_spawn_traces` 已把运行时证据写入每条 trace 的 `context.observed_runtime`（有界结构，避免 trace 膨胀）：包括 `task_input` 的 prompt/acceptance、`runtime.pack`、`execution_evidence` 的 executor 输出/错误/验收失败项，以及 `execution_transcript` 的逐轮 prompt/response/tool_events（单段文本 4000 字、工具结果 2000 字、最多 5 条 evidence / 8 轮 / 每轮 20 个工具事件，发生截断时显式 `truncated=true`）。2027-01-02 真实导出上 `finance-workbench` 17/17 条 spawn trace 均带 `observed_runtime`，其中 14 条带逐轮 transcript；下游语义验证器可基于这些证据构造判定上下文，模型训练也可使用这些真实输出与工具调用特征。

### 7.3.2 2027-01-02 领域 pack 能力针脚同步

运行时覆盖报告暴露的 8 个 `snapshot_abilities_missing_from_pack` 与 15 条版本/digest 漂移已修复：用真实导出 `obs-training-exports/2027-01-02-ability-runtime/ability_snapshots.jsonl` 运行新的 `sync-pack-abilities --write`，更新 4 个既有 `model-pack.yaml`（法律/严肃文本共用、金融/投资/证券共用、教育、ERP）。`domains/law-workbench/model-pack.yaml` 补入 `policy-interpretation`、`batch-review`、`deliverable-export`、`matter-workspace`、`review-table-provenance`、`vertical-packs`；`domains/finance-workbench/model-pack.yaml` 补入 `paper-trading-core`、`quant-compute-core`，并按快照刷新版本与 digest。重跑 `audit-coverage` 后 17/17 pack 均有效，结构性能力缺口（`snapshot_abilities_missing_from_pack` / `pack_abilities_missing_from_snapshots`）清零；剩余 13 条 `no_labeled_observations` 是数据侧缺口，4 个 `observed_unready` 仍受 200 样本/每类 20 样本门禁阻塞，不能靠改 YAML 变成 ready。该命令只同步元数据，不修改领域语义、决策点或验证器。

### 7.4 语义决策点标注采集：`collect-labeled`（2027-01-01）

`spawn_outcome` 可以靠 FACET 运行观测自动积累，但 pattern 级语义决策点（如 `education.retrieval_grounding_verdict`、`erp.transaction_reconciliation_verdict`、`marketing.analysis_claim_verdict`）必须由带证据的专家标注提供真值。`src/bench/model_flywheel/labeled_exporter.py` 提供统一的 `collect-labeled` 导出器，所有 `source_kind=labeled_examples` 决策点共用，不再逐领域写 importer：

```bash
python scripts/model_flywheel.py collect-labeled \
  --pack domains/education/model-pack.yaml \
  --decision-point education.retrieval_grounding_verdict \
  --input /path/to/edu_labeled_gold.jsonl \
  --out /path/to/2027-01-01-education-labeled-export
```

输入 JSONL 每行字段（缺失或非法直接失败，不静默丢行）：

| 字段 | 要求 |
| --- | --- |
| `example_id`（或 `task_id`） | 非空字符串，用于去重；重复 `example_id` 保留首条并计入 `skipped_duplicate` |
| `context` | 非空对象，只放决策前特征；任意层级出现 `outcome`/`verdict`/`label`/`result`/`reasoning` 键都会以 `LABEL_LEAKAGE_IN_CONTEXT` 拒绝 |
| `label` | 必须是该决策点声明的 `labels` 之一（大小写容忍后归一） |
| `label_source` | 必须属于 pack 的 `label_policy.sources`，且只接受 `human` 或 `ai_reviewer`；`machine_self_eval` 只能做失败分析，拒绝进入训练集 |
| `dataset_tier` | 必填，且只接受 `gold` 或 `silver`；`raw`/`bronze`/`observed`/`synthetic` 拒绝（合成数据只走 `generate-synthetic`） |
| `evidence_refs` | 字符串数组；当 pack 的 `requires_evidence=true` 时必须非空 |
| `task_id` / `tenant_id` / `occurred_at` / `split_group` | 可选；`split_group` 缺省为 `task:<task_id>`，同组样本不会被切到不同 split |
| `annotator` / `reviewer` / `annotator_id` / `label_tier` | 可选审计元数据，原样保留到 `provenance` |

导出内容：`traces.<decision_point>.jsonl`（`decision_trace.v1`、`trace_type=labeled_example`）、`dataset_manifest.<decision_point>.json`、`summary.json`。安全边界：

- `--decision-point` 缺省时仅当 pack 恰好声明一个 `labeled_examples` 决策点才自动选择，否则以 `LABELED_DECISION_POINT_AMBIGUOUS` 要求显式指定；指向 `spawn_execution` 决策点会以 `WRONG_DECISION_POINT_KIND` 拒绝；
- 对 `instrumentation_status=planned` 的决策点允许导出用于采集，但 manifest 会保留 `instrumentation_not_active: planned` 阻塞且 `ready=false`，不能训练；只有补齐验证器、修改 pack 激活 instrumentation 并重跑导出后才可能通过门禁；
- 该导出器只做格式、标签策略、泄漏与门禁校验，不生成或补造标注；真实样本仍需领域专家按 `evidence_refs` 逐条提供。测试用临时 fixture 验证这些规则（`tests/test_model_flywheel_labeled.py`）。

### 7.5 语义决策点确定性验证器与 `instrumentation_status=active`（2027-01-02）

此前 5 套领域模式生成的 14 个语义决策点（外加 `finance.investment_claim_verdict`）只有描述性 `verifier_refs`，没有可执行实现，`instrumentation_status` 一直是 `planned`，即使收集到 200 条专家标注也无法过 `instrumentation_not_active` 门。本次补齐确定性验证器：

- 模块：`src/bench/model_flywheel/verifiers.py`（18 个纯函数、逐条 fail-closed、只读决策前 `context`、不读取 `label`/`verdict`/`outcome`）。
- 覆盖：
  - `analysis-workbench`：`analysis-evidence-completeness` / `analysis-reproducible-calculation` / `leakage-precheck-context`
  - `retrieval-catalog`：`retrieval-grounding-check` / `catalog-license-policy` / `source-freshness-check`
  - `transaction-fulfillment`：`transaction-state-transition-check` / `ledger-reconciliation-check` / `transaction-idempotency-evidence`
  - `execution-tooling`：`artifact-acceptance-check` / `execution-receipt-evidence` / `permission-quota-check`
  - `surface-entry`：`entry-link-reachability` / `copy-consistency-check` / `public-claims-evidence`
  - `finance-workbench`：`finance-evidence-completeness` / `finance-point-in-time-check` / `leakage-reground-check`
- 激活：`domain_scaffold.py` 在生成 pack 时仅当该 pattern 的全部 `verifier_refs` 都有实现才写 `instrumentation_status: active`；现有 13 个 pattern 生成包与 `finance-workbench` 的语义决策点已更新为 `active`（法律 `legal.contract_clause_verdict` 原先已有专用 `legal_exporter.py` 与 active 状态，不在本次 18 个 pattern 验证器内）。
- 采集：`collect-labeled` 对每条样本运行该决策点的全部验证器，把逐验证器结果写入 trace 的 `provenance.semantic_verifiers` 与 `provenance.semantic_verifier_verdict`，并在 `summary.semantic_verifiers` 汇总 `implemented`、与人工标签的 `agreement{agree,disagree,unknown}`、各验证器 `passed/failed` 与失败原因码。人工/专家标签仍是训练真值；验证器不一致不会丢弃 gold/silver 行，而是显式记录供审片与模型对比。
- 特征组最小字段：各 pattern 的 `feature_groups` 即验证器读取的 `context` 字段（如教育要求 `query/returned_items/provenance/license_tier/freshness/coverage`；ERP 要求 `entity_state/event/idempotency_key/external_receipts/ledger_entries/reconciliation_diff`；投研要求 `ticker_or_industry/thesis/evidence_refs/data_vintage/valuation_assumptions/risk_disclosure`）。缺字段按 fail-closed 记失败原因码。
- 验收：`tests/test_model_flywheel_semantic_verifiers.py` 覆盖 18 个验证器的通过/失败/缺失字段、全部 pack 语义决策点 active 且 refs 有实现、`collect-labeled` 记录验证器与人工标签不一致但不丢行；既有 `test_model_flywheel_labeled.py` 用真实 education pack 达到 200 条数据门禁并只产出 `shadow_eligible`。`uv run --frozen pytest tests/test_model_flywheel*.py tests/test_flywheel_export.py` → 88 passed。
- 证据边界：验证器是确定性规则基线，不是模型效果；达到 200 条/每类 20 条且带 `evidence_refs` 后仍需冻结 held-out、校准与 abstain 评审，`production_eligible` 依旧不由数据门禁单独决定。

### 7.6 任务—方案决策系统设计（2027-01-02）

模型训练主线的下一步设计已收敛到“固定 Ability 目录下的任务—方案选择”：记录 `task_plan_event/1`（任务、候选方案、选择、结果、耗时、成本、归因），先做规则/Embedding 候选召回与 CPU 校准模型，再按门禁训练 Qwen3-8B 领域 LoRA；Qwen3.8-27B 只做重型判官/复杂生成/兜底教师。领域 adapter 默认独立路由、不提前融合，低置信或无可行方案时让大模型兜底，兜底成功且验收通过的案例回流训练。完整设计与分期见 [`docs/model-training-task-plan-decision.md`](model-training-task-plan-decision.md)。能力体系稳定内核与演进规则见 [`docs/ability-system-blueprint.md`](ability-system-blueprint.md)；硬件到位前的数据采集、训练 runbook 与失败预案见 [`docs/model-training-collection-and-training-runbook.md`](model-training-collection-and-training-runbook.md)。

**候选召回基线进展（2027-01-02）**：规则/目录过滤候选生成器已落地（`src/bench/model_flywheel/plan_candidates.py`、`scripts/plan_candidates.py`、`tests/test_plan_candidates.py`）：按领域 model pack 的 `abilities[].ability_id` 限定范围，BM25 词法 + 精确名称加权产出 `task_plan_event/1` 兼容候选（`generation_source=rule`、`plan_hash` 可重算），不把未运行的 Qwen3-Embedding 冒充为已用；合成 smoke 见 [`reports/2027-01-02-plan-candidate-generator-smoke.md`](../reports/2027-01-02-plan-candidate-generator-smoke.md)。历史模板（`generation_source=template`，TF-IDF cosine 匹配 pass 模板，保留多能力方案）与能力共现图搜索（`generation_source=graph_search`，从 rule seed 按历史 pass 方案共现扩展 2 能力组合）已接入同一生成器，三源轮转合并去重；`plan_candidate_eval.py` 新增 leave-one-out 历史回放，排除当前样本自身模板防泄漏，分来源/单多能力披露。第四源 `embedding` 通过 `plan_embedding.py` 的 HTTP 客户端接线（`openai`/`local` 协议、`dimensions` 固定、无 embedder/失败如实为空并披露原因，`embedding_used` 只在真实返回向量时为 true），已用本地 HTTP stub 验证 CLI 与评测链路；真实 plan 数据集上的 oracle recall@K 与真实 Qwen3-Embedding 服务调用仍待后续。
