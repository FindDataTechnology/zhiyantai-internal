# 电商领域模型包

> 初版由 `scripts/model_flywheel.py scaffold-catalog` 从 `domains/flywheel-catalog.yaml` 与真实 Ability 快照生成；手工修订后请保留真实 provenance。

- domain_id: `ecommerce`
- pattern: `transaction-fulfillment@0.4.0`（交易履约型）
- solution line: `erp`
- priority: `normal`
- status: `draft`
- snapshot domains: `ecommerce`

## Abilities（来自真实快照，不编造）

| ability_id | version | role | digest |
| --- | --- | --- | --- |
| `ecommerce-storefront-catalog` | `1.0.0` | 匿名店面商品目录 | `8af5b4317a1b5b6a231b3da696f8595a2febfd8511a9141e8b11c379027db9ba` |

## Decision points

| id | instrumentation_status | source_kind | title |
| --- | --- | --- | --- |
| `ecommerce.spawn_outcome` | `active` | `spawn_execution` | 电商任务 spawn 执行结果 |
| `ecommerce.transaction_reconciliation_verdict` | `active` | `labeled_examples` | 交易/账本与对账处置判定 |

## 常用命令

```bash
python scripts/model_flywheel.py validate-pack --pack domains/ecommerce/model-pack.yaml
python scripts/model_flywheel.py collect-spawn \
  --pack domains/ecommerce/model-pack.yaml \
  --export-dir /path/to/ability-obs-export \
  --out /path/to/domain-pack-export
python scripts/model_flywheel.py generate-synthetic \
  --pack domains/ecommerce/model-pack.yaml \
  --out /path/to/synthetic-fixture --records 600
python scripts/model_flywheel.py collect-labeled \
  --pack domains/ecommerce/model-pack.yaml \
  --decision-point ecommerce.transaction_reconciliation_verdict \
  --input /path/to/labeled-examples.jsonl \
  --out /path/to/labeled-export
```

## 边界

- 真实数据未达门禁（min_labeled_samples=200、min_per_class=20）时，训练产物只能是 `experimental_only`，`production_eligible=false`。
- 合成的 `dataset_tier=synthetic` 数据只用于验证链路与校准，不能作为真实模型效果或上线依据。
- 语义决策点 `instrumentation_status=active`；确定性验证器已实现，可按特征组校验并配合 collect-labeled 采集，达到 200/20 门禁前只能 experimental/shadow。
