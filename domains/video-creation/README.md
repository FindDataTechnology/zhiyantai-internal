# 视频创作领域模型包

> 初版由 `scripts/model_flywheel.py scaffold-catalog` 从 `domains/flywheel-catalog.yaml` 与真实 Ability 快照生成；手工修订后请保留真实 provenance。

- domain_id: `video-creation`
- pattern: `execution-tooling@0.4.0`（执行工具型）
- solution line: `constellation`
- priority: `normal`
- status: `draft`
- snapshot domains: `video-creation`

## Abilities（来自真实快照，不编造）

| ability_id | version | role | digest |
| --- | --- | --- | --- |
| `local-content-publishing` | `1.0.0` | 本地内容发布 | `adc018d13cc5fca3cd2f16f64512d7ef8f4d5fcc7cf98f55a7d1a7916da73003` |
| `marketing-collateral` | `1.0.0` | 宣传物料制作 | `ba4d1227f539335022f1c98266be352115ab188a3ba13446c16e2ac72a3ddaf4` |
| `video-production` | `1.0.0` | 视频制作成片 | `d470f95712d22103c3f5250d233d7fe3816868a6fa76127ec695c024b5406d88` |

## Decision points

| id | instrumentation_status | source_kind | title |
| --- | --- | --- | --- |
| `video-creation.spawn_outcome` | `active` | `spawn_execution` | 视频创作任务 spawn 执行结果 |
| `video-creation.artifact_acceptance_verdict` | `active` | `labeled_examples` | 执行产物验收判定 |

## 常用命令

```bash
python scripts/model_flywheel.py validate-pack --pack domains/video-creation/model-pack.yaml
python scripts/model_flywheel.py collect-spawn \
  --pack domains/video-creation/model-pack.yaml \
  --export-dir /path/to/ability-obs-export \
  --out /path/to/domain-pack-export
python scripts/model_flywheel.py generate-synthetic \
  --pack domains/video-creation/model-pack.yaml \
  --out /path/to/synthetic-fixture --records 600
python scripts/model_flywheel.py collect-labeled \
  --pack domains/video-creation/model-pack.yaml \
  --decision-point video-creation.artifact_acceptance_verdict \
  --input /path/to/labeled-examples.jsonl \
  --out /path/to/labeled-export
```

## 边界

- 真实数据未达门禁（min_labeled_samples=200、min_per_class=20）时，训练产物只能是 `experimental_only`，`production_eligible=false`。
- 合成的 `dataset_tier=synthetic` 数据只用于验证链路与校准，不能作为真实模型效果或上线依据。
- 语义决策点 `instrumentation_status=active`；确定性验证器已实现，可按特征组校验并配合 collect-labeled 采集，达到 200/20 门禁前只能 experimental/shadow。
