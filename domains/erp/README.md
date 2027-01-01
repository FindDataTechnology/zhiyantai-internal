# ERP领域模型包

> 初版由 `scripts/model_flywheel.py scaffold-catalog` 从 `domains/flywheel-catalog.yaml` 与真实 Ability 快照生成；手工修订后请保留真实 provenance。

- domain_id: `erp`
- pattern: `transaction-fulfillment@0.4.0`（交易履约型）
- solution line: `erp`
- priority: `high`
- status: `pilot`
- snapshot domains: `erp`
- related packs: `packs/erp/pack.yaml`

## Abilities（来自真实快照，不编造）

| ability_id | version | role | digest |
| --- | --- | --- | --- |
| `erp-ledger-core` | `1.0.0` | 复式账本内核与对账 | `48f45277c785842db07f24aae89a0a30be88968904e3f6465dc9ae4a856b0750` |

## Decision points

| id | instrumentation_status | source_kind | title |
| --- | --- | --- | --- |
| `erp.spawn_outcome` | `active` | `spawn_execution` | ERP任务 spawn 执行结果 |
| `erp.transaction_reconciliation_verdict` | `active` | `labeled_examples` | 交易/账本与对账处置判定 |

## 常用命令

```bash
python scripts/model_flywheel.py validate-pack --pack domains/erp/model-pack.yaml
python scripts/model_flywheel.py collect-spawn \
  --pack domains/erp/model-pack.yaml \
  --export-dir /path/to/ability-obs-export \
  --out /path/to/domain-pack-export
python scripts/model_flywheel.py generate-synthetic \
  --pack domains/erp/model-pack.yaml \
  --out /path/to/synthetic-fixture --records 600
python scripts/model_flywheel.py collect-labeled \
  --pack domains/erp/model-pack.yaml \
  --decision-point erp.transaction_reconciliation_verdict \
  --input /path/to/labeled-examples.jsonl \
  --out /path/to/labeled-export
```

## 边界

- 真实数据未达门禁（min_labeled_samples=200、min_per_class=20）时，训练产物只能是 `experimental_only`，`production_eligible=false`。
- 合成的 `dataset_tier=synthetic` 数据只用于验证链路与校准，不能作为真实模型效果或上线依据。
- 语义决策点 `instrumentation_status=active`；确定性验证器已实现，可按特征组校验并配合 collect-labeled 采集，达到 200/20 门禁前只能 experimental/shadow。
