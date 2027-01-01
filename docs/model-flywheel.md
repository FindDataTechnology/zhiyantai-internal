# FACET 领域模型飞轮（Domain Model Flywheel）

> 首个试点：`domains/law-workbench/model-pack.yaml`（`domain_pack.v1`，版本 `0.1.0`）。
> 实现：`src/bench/model_flywheel/`、`scripts/model_flywheel.py`、`tests/test_model_flywheel.py`。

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
- `provenance`：数据层级 `gold/silver/bronze/raw/observed`、`training_eligibility`、切分分组；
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
```

导出器行为：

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
  `record_count`；trace 逐条过 `decision_trace.v1` 校验；
- manifest `ready=false` 时默认拒绝训练，必须显式 `--allow-unready`，且产物
  `deployment_status=experimental_only`；`ready=true` 也最多到 `shadow_eligible`，
  `production_eligible` 永远为 `false`（上线仍需 shadow/canary 与人工门）；
- 特征只从决策前 `context`、`chosen` 的动作与候选集合大小抽取（字符/词 n-gram + 归一化），
  不读取 `outcome` / `label` / `label_source` / `provenance`，避免标签泄漏；
- 在 `train` split 上训练 L2 逻辑回归，在 `calibration` split 上拟合 Platt 校准（不足时
  降级为恒等映射并显式标注），在 `test`（否则 `validation`）上报告混淆矩阵、每类
  precision/recall、majority baseline、Brier、ECE、不同置信度阈值下的覆盖率与 abstain 率；
- 产物：`model.json`（含 manifest digest、feature_version、vocab、权重、bias、校准参数、
  digest）、`eval_report.json`、`predictions.heldout.jsonl`；重复训练同一数据与参数结果确定。

当前真实法律团队导出只有 2 条、未过门禁，因此只能用于验证训练链路/接口和实验性基线，
不能当作有效准确率或上线依据。`tests/test_model_flywheel_trainer.py` 覆盖未过门禁拒绝、
`--allow-unready` 实验工件、hash 篡改拒绝、特征无标签泄漏、推理输出和 CLI 端到端。

## 6. 法律之后怎么复制到金融/客户个人模型

新增领域时：

1. 新建 `domains/<domain>/model-pack.yaml`（复用 `domain_pack.v1`）；
2. 列出该领域真实 Ability（带版本与 digest）、任务分类、决策点、标签来源/规范与验证器；
3. 写导出器把真实运行/专家数据转成 `decision_trace.v1`，生成 `dataset_manifest.v1` 并过数据门禁；
4. 用模型配方依次跑规则/线性/GBDT/embedding/LoRA 对比，冻结 held-out 评测；
5. 过门后才 shadow → canary → 上线；客户个人模型在同一领域包上只增加私有校准/私有 adapter/私有决策头，不跨租户共享原始数据。

金融领域需要额外强制：时间序列切分、数值计算走确定性工具、标签延迟与市场状态漂移监控。
