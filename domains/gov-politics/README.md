# 政务与政策领域模型包

> 初版由 `scripts/model_flywheel.py scaffold-catalog` 从 `domains/flywheel-catalog.yaml` 与真实 Ability 快照生成；手工修订后请保留真实 provenance。

- domain_id: `gov-politics`
- pattern: `retrieval-catalog@0.4.0`（检索目录型）
- solution line: `wire`
- priority: `normal`
- status: `draft`
- snapshot domains: `gov-politics`
- related packs: `packs/gov/pack.yaml`

## Abilities（来自真实快照，不编造）

| ability_id | version | role | digest |
| --- | --- | --- | --- |
| `policy-transmission-analysis` | `1.0.0` | 政策识别与传导分析 | `a867ce5c1e3cf302b16cbcc0512db3ac062d928378996cc8f58c82f756b727e9` |
| `source-readiness-monitoring` | `1.0.0` | 政务源水位与异常监测 | `60d9390416bc11b78760f759516a9f0974903bbb1fd81f44640acef960c42007` |

## Decision points

| id | instrumentation_status | source_kind | title |
| --- | --- | --- | --- |
| `gov-politics.spawn_outcome` | `active` | `spawn_execution` | 政务与政策任务 spawn 执行结果 |
| `gov-politics.retrieval_grounding_verdict` | `active` | `labeled_examples` | 检索结果与来源许可合规判定 |

## 常用命令

```bash
python scripts/model_flywheel.py validate-pack --pack domains/gov-politics/model-pack.yaml
python scripts/model_flywheel.py collect-spawn \
  --pack domains/gov-politics/model-pack.yaml \
  --export-dir /path/to/ability-obs-export \
  --out /path/to/domain-pack-export
python scripts/model_flywheel.py generate-synthetic \
  --pack domains/gov-politics/model-pack.yaml \
  --out /path/to/synthetic-fixture --records 600
python scripts/model_flywheel.py collect-labeled \
  --pack domains/gov-politics/model-pack.yaml \
  --decision-point gov-politics.retrieval_grounding_verdict \
  --input /path/to/labeled-examples.jsonl \
  --out /path/to/labeled-export
```

## 边界

- 真实数据未达门禁（min_labeled_samples=200、min_per_class=20）时，训练产物只能是 `experimental_only`，`production_eligible=false`。
- 合成的 `dataset_tier=synthetic` 数据只用于验证链路与校准，不能作为真实模型效果或上线依据。
- 语义决策点 `instrumentation_status=active`；确定性验证器已实现，可按特征组校验并配合 collect-labeled 采集，达到 200/20 门禁前只能 experimental/shadow。
