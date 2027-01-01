# 壹座平台领域模型包

> 初版由 `scripts/model_flywheel.py scaffold-catalog` 从 `domains/flywheel-catalog.yaml` 与真实 Ability 快照生成；手工修订后请保留真实 provenance。

- domain_id: `yizuo-platform`
- pattern: `surface-entry@0.4.0`（展示入口型）
- solution line: `base`
- priority: `normal`
- status: `draft`
- snapshot domains: `yizuo-platform`

## Abilities（来自真实快照，不编造）

| ability_id | version | role | digest |
| --- | --- | --- | --- |
| `base-story-acceptance` | `1.0.0` | 故事验收与蓝图共创 | `ad57a452bb52b90e7abbbb7e2fbf11e2104f0607f596ba9f3c8630a8efabc2e3` |
| `base-workspace-assembly` | `1.0.0` | 按角色装配工作区 | `f517da4633ccf867555a03c0b1c3dd01a46638a21a92ea664425ed6f43fe9650` |

## Decision points

| id | instrumentation_status | source_kind | title |
| --- | --- | --- | --- |
| `yizuo-platform.spawn_outcome` | `active` | `spawn_execution` | 壹座平台任务 spawn 执行结果 |
| `yizuo-platform.entry_consistency_verdict` | `active` | `labeled_examples` | 入口展示与对外口径一致性判定 |

## 常用命令

```bash
python scripts/model_flywheel.py validate-pack --pack domains/yizuo-platform/model-pack.yaml
python scripts/model_flywheel.py collect-spawn \
  --pack domains/yizuo-platform/model-pack.yaml \
  --export-dir /path/to/ability-obs-export \
  --out /path/to/domain-pack-export
python scripts/model_flywheel.py generate-synthetic \
  --pack domains/yizuo-platform/model-pack.yaml \
  --out /path/to/synthetic-fixture --records 600
python scripts/model_flywheel.py collect-labeled \
  --pack domains/yizuo-platform/model-pack.yaml \
  --decision-point yizuo-platform.entry_consistency_verdict \
  --input /path/to/labeled-examples.jsonl \
  --out /path/to/labeled-export
```

## 边界

- 真实数据未达门禁（min_labeled_samples=200、min_per_class=20）时，训练产物只能是 `experimental_only`，`production_eligible=false`。
- 合成的 `dataset_tier=synthetic` 数据只用于验证链路与校准，不能作为真实模型效果或上线依据。
- 语义决策点 `instrumentation_status=active`；确定性验证器已实现，可按特征组校验并配合 collect-labeled 采集，达到 200/20 门禁前只能 experimental/shadow。
