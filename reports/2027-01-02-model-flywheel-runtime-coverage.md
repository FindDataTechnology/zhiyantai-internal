# FACET 领域模型飞轮覆盖报告

> as-of: `2027-01-01T21:57:56Z`；catalog `0.1.0`；pattern map `0.2.0`。由 `scripts/model_flywheel.py audit-coverage` 从真实导出目录生成，不是人工估算。

## 总览

| 指标 | 值 |
| --- | --- |
| 领域总数 | 17 |
| pack 有效的领域 | 17 |
| 已有真实 labeled 观测的领域 | 4 |
| 真实数据门禁已过（仍不等于生产上线） | 0 |
| 仅 scaffold/待观测 | 13 |

### 按领域模式

| pattern | 领域数 | observed_ready | observed_unready | scaffolded | 领域 |
| --- | --- | --- | --- | --- | --- |
| `analysis-workbench` | 5 | 0 | 2 | 3 | law-workbench, data-ontology, bench, investment-research, marketing |
| `retrieval-catalog` | 3 | 0 | 1 | 2 | serious-text, gov-politics, education |
| `transaction-fulfillment` | 4 | 0 | 1 | 3 | securities-trading, commitment-market, erp, ecommerce |
| `execution-tooling` | 1 | 0 | 0 | 1 | video-creation |
| `surface-entry` | 4 | 0 | 0 | 4 | serious-social, facet, wanxing, yizuo-platform |

## 按领域明细

| 领域 | pattern | 线 | 优先级 | 能力（卡片/本域） | 主决策点 | 真实样本 | 数据门禁 | 状态 | 缺口 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `serious-text` | `retrieval-catalog` | `lex` | `normal` | 8/8 · 本域 7/8 | `legal.contract_review_spawn` | 2 (failed=1, passed=1) | blocked（sample_count_below_minimum: 2 < 200） | `observed_unready` | snapshot_abilities_missing_from_pack:1 |
| `law-workbench` | `analysis-workbench` | `lex` | `normal` | 8/8 · 本域 0/5 | `legal.contract_review_spawn` | 2 (failed=1, passed=1) | blocked（sample_count_below_minimum: 2 < 200） | `observed_unready` | snapshot_abilities_missing_from_pack:5 |
| `data-ontology` | `analysis-workbench` | `lex` | `normal` | 2/2 · 本域 2/2 | `data-ontology.spawn_outcome` | 0 (-) | 无观测（sample_count_below_minimum: 0 < 200） | `scaffolded` | no_labeled_observations |
| `serious-social` | `surface-entry` | `lex` | `normal` | 2/2 · 本域 2/2 | `serious-social.spawn_outcome` | 0 (-) | 无观测（sample_count_below_minimum: 0 < 200） | `scaffolded` | no_labeled_observations |
| `bench` | `analysis-workbench` | `lex` | `normal` | 1/1 · 本域 1/1 | `bench.spawn_outcome` | 0 (-) | 无观测（sample_count_below_minimum: 0 < 200） | `scaffolded` | no_labeled_observations |
| `investment-research` | `analysis-workbench` | `wire` | `normal` | 19/19 · 本域 13/13 | `finance.analysis_spawn_outcome` | 17 (failed=7, passed=10) | blocked（sample_count_below_minimum: 17 < 200） | `observed_unready` | - |
| `securities-trading` | `transaction-fulfillment` | `wire` | `normal` | 19/19 · 本域 3/5 | `finance.analysis_spawn_outcome` | 17 (failed=7, passed=10) | blocked（sample_count_below_minimum: 17 < 200） | `observed_unready` | snapshot_abilities_missing_from_pack:2 |
| `gov-politics` | `retrieval-catalog` | `wire` | `normal` | 2/2 · 本域 2/2 | `gov-politics.spawn_outcome` | 0 (-) | 无观测（sample_count_below_minimum: 0 < 200） | `scaffolded` | no_labeled_observations |
| `marketing` | `analysis-workbench` | `wire` | `high` | 3/3 · 本域 2/2 | `marketing.spawn_outcome` | 0 (-) | 无观测（sample_count_below_minimum: 0 < 200） | `scaffolded` | no_labeled_observations |
| `education` | `retrieval-catalog` | `wire` | `high` | 3/3 · 本域 3/3 | `education.spawn_outcome` | 0 (-) | 无观测（sample_count_below_minimum: 0 < 200） | `scaffolded` | no_labeled_observations |
| `facet` | `surface-entry` | `facet` | `normal` | 6/6 · 本域 6/6 | `facet.spawn_outcome` | 0 (-) | 无观测（sample_count_below_minimum: 0 < 200） | `scaffolded` | no_labeled_observations |
| `commitment-market` | `transaction-fulfillment` | `facet` | `normal` | 2/2 · 本域 2/2 | `commitment-market.spawn_outcome` | 0 (-) | 无观测（sample_count_below_minimum: 0 < 200） | `scaffolded` | no_labeled_observations |
| `video-creation` | `execution-tooling` | `constellation` | `normal` | 3/3 · 本域 3/3 | `video-creation.spawn_outcome` | 0 (-) | 无观测（sample_count_below_minimum: 0 < 200） | `scaffolded` | no_labeled_observations |
| `wanxing` | `surface-entry` | `constellation` | `normal` | 2/2 · 本域 2/2 | `wanxing.spawn_outcome` | 0 (-) | 无观测（sample_count_below_minimum: 0 < 200） | `scaffolded` | no_labeled_observations |
| `yizuo-platform` | `surface-entry` | `base` | `normal` | 2/2 · 本域 2/2 | `yizuo-platform.spawn_outcome` | 0 (-) | 无观测（sample_count_below_minimum: 0 < 200） | `scaffolded` | no_labeled_observations |
| `erp` | `transaction-fulfillment` | `erp` | `high` | 1/1 · 本域 1/1 | `erp.spawn_outcome` | 0 (-) | 无观测（sample_count_below_minimum: 0 < 200） | `scaffolded` | no_labeled_observations |
| `ecommerce` | `transaction-fulfillment` | `erp` | `normal` | 1/1 · 本域 1/1 | `ecommerce.spawn_outcome` | 0 (-) | 无观测（sample_count_below_minimum: 0 < 200） | `scaffolded` | no_labeled_observations |

## 解读

- `scaffolded`：pack 通过契约校验且有真实 Ability 快照支撑，但当前导出中还没有该领域的带标签 spawn 观测；下一步是按真实业务采集观测，不得用合成数据充当真实覆盖。
- `observed_unready`：已有真实观测但仍未过样本/每类样本门禁；只能产出 `experimental_only` 工件。
- `observed_ready`：只是数据门禁通过，真实上线仍需冻结评估、校准、abstain 与人工发布门；`production_eligible` 不由数据门禁单独决定。
- 能力列中“卡片”是 pack 声明的 Ability 在合并快照中的覆盖数；“本域”是该领域快照中被 pack 收录的数量；缺口会显式列出而不是隐藏。
