# finance-workbench 领域模型包（Domain Model Pack）

`domains/finance-workbench/model-pack.yaml` 是第二个领域包，用来验证 FACET 领域模型飞轮不是法律专用：把金融 / 投研 / 模拟交易的真实 Ability、决策点、标签规范、验证器和模型配方装进同一套 `domain_pack.v1` 契约，由通用 `collect-spawn` 导出器产出 `ability_card.v1`、`decision_trace.v1` 与 `dataset_manifest.v1`。

> 当前状态：`pilot`。真实数据尚未达到数据门禁，只能产出 `experimental_only` 工件；**不是**生产模型，也不代表已验证的预测效果。

## 1. 覆盖范围

19 个金融工作台 Ability（来自真实 `ability_snapshots.jsonl`，版本与 digest 原样写入 pack）：

- 商业分析：`commercial-analysis-company`（公司基本面与估值）、`commercial-analysis-research`（行业与宏观研究）、`commercial-analysis-store`（单店经营与商业计划）；
- 投研分析：`corporate-investment-advice`、`industry-chain-analysis`、`macro-region-analysis`、`options-research`、`portfolio-risk-management`、`quant-strategy-and-rotation`、`report-breakdown`、`event-and-expectation-tracking`、`sentiment-analysis`、`info-source-dashboard`、`store-business-checkup`、`artifact-building`、`data-stewardship`；
- 模拟交易：`paper-trading-conversation`、`paper-trading-market-inspection`、`paper-trading-strategy`。

任务分类见 YAML 的 `task_taxonomy`：公司基本面、行业宏观、投资建议审阅、组合风险管理、模拟盘回测、单店经营。数据政策见 `data_policy`：高敏感、租户隔离、point-in-time 与数值可复现，禁止把客户私有持仓/交易数据跨租户混入公共训练集，禁止用回测收益或未复核机器自评充当真值。

## 2. 决策点

| 决策点 | 状态 | 数据源 | 标签 | 说明 |
| --- | --- | --- | --- | --- |
| `finance.analysis_spawn_outcome` | `active` | `spawn_execution`（bench-obs） | `passed` / `failed` | 给定金融/投研 Ability 配置与任务上下文，预测该次 spawn 是否通过 FACET work record 验收；最小能力数 1。 |
| `finance.investment_claim_verdict` | `active` | `labeled_examples` | `pass` / `fail` | 投研结论/建议是否满足证据与合规要求；已接入 `collect-labeled` 导出器与 3 个确定性验证器（证据完整性、point-in-time、泄露重接地），仍缺真实标注集。 |

共同数据门禁：至少 200 条已标注样本、每类至少 20 条；`finance.investment_claim_verdict` 另要求冻结 held-out、point-in-time 切分、校准与 abstain 策略。门禁未过时 `manifest.ready=false`，训练器默认拒训；显式 `--allow-unready` 也只产出 `deployment_status=experimental_only`、`production_eligible=false`。

## 3. 真实数据实跑（2027-01-01）

输入：`/Users/chengsishi/finddata/obs-training-exports/2026-12-30-ability-v28-sprint-obs`（78 条 Ability 快照、60 条 spawn 观测）。

```bash
cd /Users/chengsishi/finddata/law-bench-internal
python scripts/model_flywheel.py collect-spawn \
  --pack domains/finance-workbench/model-pack.yaml \
  --export-dir /Users/chengsishi/finddata/obs-training-exports/2026-12-30-ability-v28-sprint-obs \
  --out /Users/chengsishi/finddata/obs-training-exports/2027-01-01-finance-workbench-pack-v1
```

导出结果（`.../2027-01-01-finance-workbench-pack-v1`）：

- `ability_cards.jsonl`：19 张金融 Ability 卡，`missing=[]`；
- `traces.finance.analysis_spawn_outcome.jsonl`：17 条真实带标签轨迹（`passed=10`、`failed=7`）；扫描 60 条 spawn，领域匹配 21 条，跳过 4 条 `unavailable`、39 条非本领域；去重 0、低于最小能力数 0；
- 17 条轨迹中实际出现的 Ability 只有 `commercial-analysis-research`（15 条）、`commercial-analysis-company`（1 条）、`commercial-analysis-store`（1 条）；其余 16 个 Ability 当前没有带标签 spawn 观测，不能把"在 snapshots 中存在"当成有训练样本；
- `dataset_manifest.finance.analysis_spawn_outcome.json`：`record_count=17`、`label_counts={passed:10, failed:7}`、`split_counts={train:14, test:2, validation:1}`，`ready=false`，阻塞项为 `sample_count_below_minimum: 17 < 200`、`passed=10 < 20`、`failed=7 < 20`，digest `9ee8050d6f9dd38d134c0d90974e49d2045310422f6ff1c22306fa924009cd1f`。

## 4. 实验性基线训练（不是有效模型）

```bash
python scripts/model_flywheel.py train-baseline \
  --manifest /Users/chengsishi/finddata/obs-training-exports/2027-01-01-finance-workbench-pack-v1/dataset_manifest.finance.analysis_spawn_outcome.json \
  --out /Users/chengsishi/finddata/obs-training-exports/2027-01-01-finance-workbench-baseline-v1 \
  --allow-unready
```

产物在 `.../2027-01-01-finance-workbench-baseline-v1`：`model.json`、`eval_report.json`、`predictions.heldout.jsonl`，`deployment_status=experimental_only`、`production_eligible=false`（`model.json` 的 digest 每次运行因 `created_at` 不同而变化，`eval_report.json` 的 `model_digest` 与当次 `model.json` 一致）。

| 指标 | 值 | 解读 |
| --- | --- | --- |
| train n | 14（passed 8 / failed 6） | 仅够跑通特征与优化链路 |
| calibration n | 0 | 校准退化为恒等映射，ECE 不可用于上线判断 |
| held-out test n | 2（全为 passed） | 缺少 failed 样本；accuracy 1.0 与 majority_baseline 1.0 相同，不能说明模型有效 |
| Brier / ECE | 0.137882 / 0.371324 | ECE 偏高且未校准 |
| eval caveats | `heldout_split_missing_label: failed`、`heldout_n_below_20: 2`、`calibration_not_fitted: insufficient calibration split` | trainer 已显式写入评估报告 |

这次训练只证明"真实金融观测 → 通用导出 → 数据门禁 → 受控基线训练/评测"全链路可运行；**不能**用来宣称金融决策模型已经有效，更不能上线。

### 4.1 合成 fixture 测试（非真实数据）

真实样本达到门禁前，可用 `scripts/model_flywheel.py generate-synthetic --pack domains/finance-workbench/model-pack.yaml --out <dir> --records 600` 构造带 `dataset_tier=synthetic` 的确定性 fixture，用来验证契约、分组切分、训练与校准链路。trainer 对纯合成数据集强制 `experimental_only`、`synthetic_only=true`，并拒绝与真实数据混合；其指标不能当作金融模型效果。详见 `docs/model-flywheel.md` 5.2 节。

## 5. 缺口与下一步

1. **样本量与覆盖**：17 条远低于 200 门槛，failed 仅 7 条；需要持续从真实 spawn/work 观测积累，尤其是失败样本与 16 个尚未出现的 Ability。
2. **标签质量**：当前只把 `outcome.status=passed/failed` 且带 work record 证据的样本作为标签；`unavailable/pending` 必须排除，不伪造标签或被拒候选。
3. **切分**：后续样本量提升后需按任务/标的/时间窗口做 point-in-time 分组切分，避免时间泄漏；当前 17 条只做确定性 `split_group` 切分。
4. **投研结论判定**：`finance.investment_claim_verdict` 已 `active`，导出器与 3 个确定性验证器已就绪；仍需收集 200 条/每类 20 条真实标注（带 `evidence_refs` 与 point-in-time 数据口径），过门禁后再接 LoRA/规则混合配方。
5. **租户与客户个人模型**：领域包只提供公共底座；客户私有信号、校准与决策头必须租户内隔离，不能把私有数据写回公共训练集。

相关文档：`docs/model-flywheel.md`、`domains/law-workbench/model-pack.yaml`。
