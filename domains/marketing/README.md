# 营销领域模型包

> 初版由 `scripts/model_flywheel.py scaffold-catalog` 从 `domains/flywheel-catalog.yaml` 与真实 Ability 快照生成；手工修订后请保留真实 provenance。

- domain_id: `marketing`
- pattern: `analysis-workbench@0.4.0`（分析决策型）
- solution line: `wire`
- priority: `high`
- status: `pilot`
- snapshot domains: `marketing`

## Abilities（来自真实快照，不编造）

| ability_id | version | role | digest |
| --- | --- | --- | --- |
| `marketing-collateral` | `1.0.0` | 宣传物料制作 | `ba4d1227f539335022f1c98266be352115ab188a3ba13446c16e2ac72a3ddaf4` |
| `marketing-landing-catalog` | `1.0.0` | 落地页与实体目录 | `fa56cadc91fa6f5539bc14353ea445f333893b4d869ee71be8d544c17b66da1a` |
| `marketing-signal-watch` | `1.0.0` | 营销信号观察 | `893a713a39c2374b01b8dc36dca11a40fb0d55b15e8a323c49510c556d5761ea` |

## Decision points

| id | instrumentation_status | source_kind | title |
| --- | --- | --- | --- |
| `marketing.spawn_outcome` | `active` | `spawn_execution` | 营销任务 spawn 执行结果 |
| `marketing.analysis_claim_verdict` | `active` | `labeled_examples` | 分析结论可复核性判定 |

## 常用命令

```bash
python scripts/model_flywheel.py validate-pack --pack domains/marketing/model-pack.yaml
python scripts/model_flywheel.py collect-spawn \
  --pack domains/marketing/model-pack.yaml \
  --export-dir /path/to/ability-obs-export \
  --out /path/to/domain-pack-export
python scripts/model_flywheel.py generate-synthetic \
  --pack domains/marketing/model-pack.yaml \
  --out /path/to/synthetic-fixture --records 600
python scripts/model_flywheel.py collect-labeled \
  --pack domains/marketing/model-pack.yaml \
  --decision-point marketing.analysis_claim_verdict \
  --input /path/to/labeled-examples.jsonl \
  --out /path/to/labeled-export
```

## 边界

- 真实数据未达门禁（min_labeled_samples=200、min_per_class=20）时，训练产物只能是 `experimental_only`，`production_eligible=false`。
- 合成的 `dataset_tier=synthetic` 数据只用于验证链路与校准，不能作为真实模型效果或上线依据。
- 语义决策点 `instrumentation_status=active`；确定性验证器已实现，可按特征组校验并配合 collect-labeled 采集，达到 200/20 门禁前只能 experimental/shadow。
