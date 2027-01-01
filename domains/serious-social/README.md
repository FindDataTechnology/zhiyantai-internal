# 智语与严肃社交领域模型包

> 初版由 `scripts/model_flywheel.py scaffold-catalog` 从 `domains/flywheel-catalog.yaml` 与真实 Ability 快照生成；手工修订后请保留真实 provenance。

- domain_id: `serious-social`
- pattern: `surface-entry@0.4.0`（展示入口型）
- solution line: `lex`
- priority: `normal`
- status: `draft`
- snapshot domains: `serious-social`

## Abilities（来自真实快照，不编造）

| ability_id | version | role | digest |
| --- | --- | --- | --- |
| `zhiyu-bridge-guest` | `1.0.0` | IM 桥与访客席位 | `9a8b6feff5393800fa45225735b59247fadfff7542cfcf9dfaa08d0db5e1a8bd` |
| `zhiyu-coattend-room` | `1.0.0` | 同场分身会议室 | `c66657168ffc53ba8740c920bf0397686a201e0db12a3c22cc4326d2103d9fd5` |

## Decision points

| id | instrumentation_status | source_kind | title |
| --- | --- | --- | --- |
| `serious-social.spawn_outcome` | `active` | `spawn_execution` | 智语与严肃社交任务 spawn 执行结果 |
| `serious-social.entry_consistency_verdict` | `active` | `labeled_examples` | 入口展示与对外口径一致性判定 |

## 常用命令

```bash
python scripts/model_flywheel.py validate-pack --pack domains/serious-social/model-pack.yaml
python scripts/model_flywheel.py collect-spawn \
  --pack domains/serious-social/model-pack.yaml \
  --export-dir /path/to/ability-obs-export \
  --out /path/to/domain-pack-export
python scripts/model_flywheel.py generate-synthetic \
  --pack domains/serious-social/model-pack.yaml \
  --out /path/to/synthetic-fixture --records 600
python scripts/model_flywheel.py collect-labeled \
  --pack domains/serious-social/model-pack.yaml \
  --decision-point serious-social.entry_consistency_verdict \
  --input /path/to/labeled-examples.jsonl \
  --out /path/to/labeled-export
```

## 边界

- 真实数据未达门禁（min_labeled_samples=200、min_per_class=20）时，训练产物只能是 `experimental_only`，`production_eligible=false`。
- 合成的 `dataset_tier=synthetic` 数据只用于验证链路与校准，不能作为真实模型效果或上线依据。
- 语义决策点 `instrumentation_status=active`；确定性验证器已实现，可按特征组校验并配合 collect-labeled 采集，达到 200/20 门禁前只能 experimental/shadow。
