# 万星运行面领域模型包

> 初版由 `scripts/model_flywheel.py scaffold-catalog` 从 `domains/flywheel-catalog.yaml` 与真实 Ability 快照生成；手工修订后请保留真实 provenance。

- domain_id: `wanxing`
- pattern: `surface-entry@0.4.0`（展示入口型）
- solution line: `constellation`
- priority: `normal`
- status: `draft`
- snapshot domains: `wanxing`

## Abilities（来自真实快照，不编造）

| ability_id | version | role | digest |
| --- | --- | --- | --- |
| `wanxing-control-plane` | `1.0.0` | 线上运行控制平面 | `21113a9dd1f8ab1b6c1ba01d657bc47c4d10b853d674c34a16abf74f3abf1d68` |
| `wanxing-declare-run` | `1.0.0` | 声明上线与交付形态 | `46e379b38ba97d79c0da4f194b065e8cb495dfb00ae6a83eecd247f1d7045ee6` |

## Decision points

| id | instrumentation_status | source_kind | title |
| --- | --- | --- | --- |
| `wanxing.spawn_outcome` | `active` | `spawn_execution` | 万星运行面任务 spawn 执行结果 |
| `wanxing.entry_consistency_verdict` | `active` | `labeled_examples` | 入口展示与对外口径一致性判定 |

## 常用命令

```bash
python scripts/model_flywheel.py validate-pack --pack domains/wanxing/model-pack.yaml
python scripts/model_flywheel.py collect-spawn \
  --pack domains/wanxing/model-pack.yaml \
  --export-dir /path/to/ability-obs-export \
  --out /path/to/domain-pack-export
python scripts/model_flywheel.py generate-synthetic \
  --pack domains/wanxing/model-pack.yaml \
  --out /path/to/synthetic-fixture --records 600
python scripts/model_flywheel.py collect-labeled \
  --pack domains/wanxing/model-pack.yaml \
  --decision-point wanxing.entry_consistency_verdict \
  --input /path/to/labeled-examples.jsonl \
  --out /path/to/labeled-export
```

## 边界

- 真实数据未达门禁（min_labeled_samples=200、min_per_class=20）时，训练产物只能是 `experimental_only`，`production_eligible=false`。
- 合成的 `dataset_tier=synthetic` 数据只用于验证链路与校准，不能作为真实模型效果或上线依据。
- 语义决策点 `instrumentation_status=active`；确定性验证器已实现，可按特征组校验并配合 collect-labeled 采集，达到 200/20 门禁前只能 experimental/shadow。
