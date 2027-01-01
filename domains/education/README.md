# 教育（启材）领域模型包

> 初版由 `scripts/model_flywheel.py scaffold-catalog` 从 `domains/flywheel-catalog.yaml` 与真实 Ability 快照生成；手工修订后请保留真实 provenance。

- domain_id: `education`
- pattern: `retrieval-catalog@0.4.0`（检索目录型）
- solution line: `wire`
- priority: `high`
- status: `pilot`
- snapshot domains: `education`

## Abilities（来自真实快照，不编造）

| ability_id | version | role | digest |
| --- | --- | --- | --- |
| `edu-catalog-watch` | `1.0.0` | 许可目录盯梢 | `e707302a110815285f6bc5d0d44436e4951891edcce56ccbde85832b2e7e3f3b` |
| `learning-coach` | `1.0.0` | 学习伙伴与辅导 | `aea3c00d7b687a9eb7920b4826bdf77ad347ab2b2911c4177f71a850ea93bcf1` |
| `lesson-preparation` | `1.0.0` | 备课与课堂 | `eab50a32d216ef828eab8fe0345624086bdcc4720a5c72c21df49425d5b7ab21` |

## Decision points

| id | instrumentation_status | source_kind | title |
| --- | --- | --- | --- |
| `education.spawn_outcome` | `active` | `spawn_execution` | 教育（启材）任务 spawn 执行结果 |
| `education.retrieval_grounding_verdict` | `active` | `labeled_examples` | 检索结果与来源许可合规判定 |

## 常用命令

```bash
python scripts/model_flywheel.py validate-pack --pack domains/education/model-pack.yaml
python scripts/model_flywheel.py collect-spawn \
  --pack domains/education/model-pack.yaml \
  --export-dir /path/to/ability-obs-export \
  --out /path/to/domain-pack-export
python scripts/model_flywheel.py generate-synthetic \
  --pack domains/education/model-pack.yaml \
  --out /path/to/synthetic-fixture --records 600
python scripts/model_flywheel.py collect-labeled \
  --pack domains/education/model-pack.yaml \
  --decision-point education.retrieval_grounding_verdict \
  --input /path/to/labeled-examples.jsonl \
  --out /path/to/labeled-export
```

## 边界

- 真实数据未达门禁（min_labeled_samples=200、min_per_class=20）时，训练产物只能是 `experimental_only`，`production_eligible=false`。
- 合成的 `dataset_tier=synthetic` 数据只用于验证链路与校准，不能作为真实模型效果或上线依据。
- 语义决策点 `instrumentation_status=active`；确定性验证器已实现，可按特征组校验并配合 collect-labeled 采集，达到 200/20 门禁前只能 experimental/shadow。
