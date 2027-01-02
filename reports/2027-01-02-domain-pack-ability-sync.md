# 2027-01-02 领域模型包能力针脚同步

- generated_at: `2027-01-02T06:06:06Z`
- snapshot: `/Users/chengsishi/finddata/obs-training-exports/2027-01-02-ability-runtime/ability_snapshots.jsonl`
- 结构化能力缺口（同步后）: `0`
- 测试: `79 passed`（`tests/test_model_flywheel*.py tests/test_coverage_view.py`）

## 同步结果

| domain entry | pack | 更新版本/digest | 补入能力 |
|---|---|---:|---|
| `serious-text` | `domains/law-workbench/model-pack.yaml` | 7 | `policy-interpretation` |
| `law-workbench` | `domains/law-workbench/model-pack.yaml` | 0 | `batch-review`, `deliverable-export`, `matter-workspace`, `review-table-provenance`, `vertical-packs` |
| `investment-research` | `domains/finance-workbench/model-pack.yaml` | 5 | — |
| `securities-trading` | `domains/finance-workbench/model-pack.yaml` | 0 | `paper-trading-core`, `quant-compute-core` |
| `education` | `domains/education/model-pack.yaml` | 2 | — |
| `erp` | `domains/erp/model-pack.yaml` | 1 | — |

共用文件：`domains/law-workbench/model-pack.yaml`（serious-text + law-workbench）与 `domains/finance-workbench/model-pack.yaml`（investment-research + securities-trading）；实际写入 4 个不同 pack 文件（法律/严肃文本、金融/投资/证券、教育、ERP），按 catalog 条目计 6 次变更。

同步后覆盖审计仍为 4 个 `observed_unready` / 13 个 `scaffolded` / 0 ready；13 个 `no_labeled_observations` 是数据采集缺口，不是 pack 元数据缺口。
