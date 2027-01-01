# 承诺市场领域模型包

> 初版由 `scripts/model_flywheel.py scaffold-catalog` 从 `domains/flywheel-catalog.yaml` 与真实 Ability 快照生成；手工修订后请保留真实 provenance。

- domain_id: `commitment-market`
- pattern: `transaction-fulfillment@0.4.0`（交易履约型）
- solution line: `facet`
- priority: `normal`
- status: `draft`
- snapshot domains: `commitment-market`

## Abilities（来自真实快照，不编造）

| ability_id | version | role | digest |
| --- | --- | --- | --- |
| `commitment-contract` | `1.0.0` | 承诺契约 | `53875cd2f3d4a5880aeb76eb628f0d7f85998b786593a43d2af3f269a311d8a2` |
| `independent-verdict` | `1.0.0` | 独立裁决 | `39d78a378b52c2ce9368d6909a0b7be7e4f25d3ba43985816a828ddca3e63e43` |

## Decision points

| id | instrumentation_status | source_kind | title |
| --- | --- | --- | --- |
| `commitment-market.spawn_outcome` | `active` | `spawn_execution` | 承诺市场任务 spawn 执行结果 |
| `commitment-market.transaction_reconciliation_verdict` | `active` | `labeled_examples` | 交易/账本与对账处置判定 |

## 常用命令

```bash
python scripts/model_flywheel.py validate-pack --pack domains/commitment-market/model-pack.yaml
python scripts/model_flywheel.py collect-spawn \
  --pack domains/commitment-market/model-pack.yaml \
  --export-dir /path/to/ability-obs-export \
  --out /path/to/domain-pack-export
python scripts/model_flywheel.py generate-synthetic \
  --pack domains/commitment-market/model-pack.yaml \
  --out /path/to/synthetic-fixture --records 600
python scripts/model_flywheel.py collect-labeled \
  --pack domains/commitment-market/model-pack.yaml \
  --decision-point commitment-market.transaction_reconciliation_verdict \
  --input /path/to/labeled-examples.jsonl \
  --out /path/to/labeled-export
```

## 边界

- 真实数据未达门禁（min_labeled_samples=200、min_per_class=20）时，训练产物只能是 `experimental_only`，`production_eligible=false`。
- 合成的 `dataset_tier=synthetic` 数据只用于验证链路与校准，不能作为真实模型效果或上线依据。
- 语义决策点 `instrumentation_status=active`；确定性验证器已实现，可按特征组校验并配合 collect-labeled 采集，达到 200/20 门禁前只能 experimental/shadow。
