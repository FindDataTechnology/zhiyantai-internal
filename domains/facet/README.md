# FACET 平台领域模型包

> 初版由 `scripts/model_flywheel.py scaffold-catalog` 从 `domains/flywheel-catalog.yaml` 与真实 Ability 快照生成；手工修订后请保留真实 provenance。

- domain_id: `facet`
- pattern: `surface-entry@0.4.0`（展示入口型）
- solution line: `facet`
- priority: `normal`
- status: `draft`
- snapshot domains: `facet`

## Abilities（来自真实快照，不编造）

| ability_id | version | role | digest |
| --- | --- | --- | --- |
| `connector` | `1.0.0` | 连接器（Connector） | `2e14563ef0c31ec99864a94dd22095e34a625064c2938182384ce4c9276e2250` |
| `facet-gateway-operations` | `1.0.0` | 谦面网关目录运维 | `5ad20b5f8721cef32f753a529673cffcccb1f440afc2c857b1ca41e063d47ffd` |
| `facet-pack-acceptance` | `1.0.0` | 功能集发布后验收 | `0dc11a0231761cc6daf738889f9e19e4b2ed5ed1475ef05e8e221d10e723184c` |
| `facet-pack-forge` | `1.0.0` | 功能集铸造与合规改编 | `35d91108a0079c4a882ca26e476048cdd1db2e10936d4d920b8321839915fb8f` |
| `facet-pack-recommend` | `1.0.0` | 功能集推荐与概念解释 | `3655d39ab5fc142ce0fcbfeb7a2a029c8d7aef6eebd43a08b0d2f423a6b6e786` |
| `market-supply` | `1.0.0` | 市场供给与发布 | `ce7bd0260eabc4a9999ac80fc717c4d258e4c86053891cebb143c74076b3ae13` |

## Decision points

| id | instrumentation_status | source_kind | title |
| --- | --- | --- | --- |
| `facet.spawn_outcome` | `active` | `spawn_execution` | FACET 平台任务 spawn 执行结果 |
| `facet.entry_consistency_verdict` | `active` | `labeled_examples` | 入口展示与对外口径一致性判定 |

## 常用命令

```bash
python scripts/model_flywheel.py validate-pack --pack domains/facet/model-pack.yaml
python scripts/model_flywheel.py collect-spawn \
  --pack domains/facet/model-pack.yaml \
  --export-dir /path/to/ability-obs-export \
  --out /path/to/domain-pack-export
python scripts/model_flywheel.py generate-synthetic \
  --pack domains/facet/model-pack.yaml \
  --out /path/to/synthetic-fixture --records 600
python scripts/model_flywheel.py collect-labeled \
  --pack domains/facet/model-pack.yaml \
  --decision-point facet.entry_consistency_verdict \
  --input /path/to/labeled-examples.jsonl \
  --out /path/to/labeled-export
```

## 边界

- 真实数据未达门禁（min_labeled_samples=200、min_per_class=20）时，训练产物只能是 `experimental_only`，`production_eligible=false`。
- 合成的 `dataset_tier=synthetic` 数据只用于验证链路与校准，不能作为真实模型效果或上线依据。
- 语义决策点 `instrumentation_status=active`；确定性验证器已实现，可按特征组校验并配合 collect-labeled 采集，达到 200/20 门禁前只能 experimental/shadow。
