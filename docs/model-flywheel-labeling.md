# 模型飞轮语义决策点标注接入说明（2027-01-02）

适用：`education`、`erp`、`marketing` 等高优先级领域的语义决策点已经 `instrumentation_status=active`，可以接收真实人工/AI 复核标注。数据未达到 **200 条、每类至少 20 条** 前，`collect-labeled` 仍会诚实返回 `ready=false`，训练器默认拒训；显式 `--allow-unready` 只能产出 `experimental_only` / `production_eligible=false`。

## 1. 统一 JSONL 结构

一行一条样本，UTF-8 JSON：

```json
{"example_id":"edu-0001","task_id":"task-0001","context":{...},"label":"pass","label_source":"human","dataset_tier":"gold","evidence_refs":["catalog://item-1#v3"]}
```

字段：

| 字段 | 必填 | 说明 |
| --- | --- | --- |
| `example_id` | 是 | 样本唯一 ID，去重键 |
| `task_id` | 是 | 原始任务/评测任务 ID，用于分组切分 |
| `context` | 是 | **决策前**上下文，按下方各决策点的特征组填写；不得包含 `outcome`/`verdict`/`label`/`result`/`reasoning` |
| `label` | 是 | `pass` 或 `fail` |
| `label_source` | 是 | `human` / `ai_reviewer` / `machine_self_eval`；`gold` 建议只收 `human` |
| `dataset_tier` | 是 | `gold`（人工复核）、`silver`（带依据 AI 复核）、`synthetic`（仅链路验证，不可当真实效果） |
| `evidence_refs` | 是 | 至少一条可回访依据（仓内文件、报告 URL、工单、账本记录） |

## 2. 三个优先领域的 context 最小字段

### `education.retrieval_grounding_verdict`

`education` 的 `retrieval-catalog` 模式要求：

```json
{
  "query": "高中数学 导数 授权讲义",
  "returned_items": [
    {"item_id":"item-1","source_ref":"catalog://item-1","license_tier":"allowed"}
  ],
  "provenance": ["catalog://item-1#v3"],
  "license_tier": "allowed",
  "freshness": "2026-12-31",
  "coverage": "complete"
}
```

- 无结果/源不可用：`coverage` 写 `unavailable` 或加 `source_unavailable:true`；
- 部分覆盖：`coverage:"partial"` 时必须带 `degraded:true` 或 `coverage_disclosure`，否则验证器 fail-closed；
- 许可：`license_tier` 只接受 `allowed`/`licensed`/`open`/`public_domain`/`commercial_ok` 等白名单；商业用途加 `non_commercial_only:true` 会判失败。

### `erp.transaction_reconciliation_verdict`

`erp` 的 `transaction-fulfillment` 模式要求：

```json
{
  "entity_state": "invoice_issued",
  "event": {"type":"receipt_posted","id":"evt-1"},
  "idempotency_key": "idem-20270102-001",
  "external_receipts": [{"receipt_id":"rcpt-1","amount":100.0}],
  "ledger_entries": [{"entry_id":"led-1","amount":100.0}],
  "reconciliation_diff": 0,
  "transition_valid": true,
  "reconciliation": {"status":"matched"}
}
```

- 状态跳步/不可逆点跳过：`skip_irreversible_point:true` 或 `transition_valid:false` 会被验证器判失败；
- 对账不平：`reconciliation_diff` 非 0 判失败；
- 重复入账/缺幂等键：`duplicate_posting:true` 或缺 `idempotency_key` 判失败。

### `marketing.analysis_claim_verdict`

`marketing` 的 `analysis-workbench` 模式要求：

```json
{
  "analysis_object": "2026Q3 线索转化率变化",
  "metrics_and_definitions": {"lead_to_sql_rate":"SQL线索/全部线索"},
  "evidence_refs": ["report://2026Q3-funnel#lead-to-sql"],
  "calculation_refs": ["script://calc_funnel.py"],
  "conclusion": "转化率环比提升 1.2pct",
  "risk_disclosure": "口径变更未调整",
  "reproduction_check": {"status":"passed"}
}
```

- 缺指标口径/证据/复算引用/结论/风险声明任一字段 → fail；
- 计算不可复现或 `reproduction_check.status != passed` → fail；
- `context` 任意层级出现 `outcome`/`verdict`/`label`/`result`/`reasoning` → 泄露校验 fail。

其他已激活决策点（`bench`、`data-ontology`、`commitment-market`、`ecommerce`、`facet`、`gov-politics`、`serious-social`、`video-creation`、`wanxing`、`yizuo-platform`、`finance-workbench`）字段同理，以各自 `model-pack.yaml` 的 `decision_points[].feature_groups` 与 `src/bench/model_flywheel/verifiers.py` 为准。

## 3. 采集与验收命令

```bash
cd /Users/chengsishi/finddata/law-bench-internal
# 1) 采集（导出 trace + manifest + semantic_verifiers 汇总）
uv run --frozen python scripts/model_flywheel.py collect-labeled \
  --pack domains/education/model-pack.yaml \
  --decision-point education.retrieval_grounding_verdict \
  --input /path/to/education-labels.jsonl \
  --out /Users/chengsishi/finddata/obs-training-exports/2027-01-02-education-labels

# 2) 查看 summary：ready / blocking_reasons / semantic_verifiers.agreement
# 3) 达到 200/20 后受控训练（过门禁也只会 shadow_eligible，不会自动 production）
uv run --frozen python scripts/model_flywheel.py train-baseline \
  --manifest <out>/dataset_manifest.education.retrieval_grounding_verdict.json \
  --out /Users/chengsishi/finddata/obs-training-exports/2027-01-02-education-baseline
```

验收口径：

- `summary.semantic_verifiers.implemented == true` 且 `by_verifier` 中三个验证器均出现；
- 验证器与人工标签 `disagree` 不丢弃样本，但需在审片时逐条复核；
- `ready=true` 仅表示数据量/类别满足门禁，不表示模型有效；还需冻结 held-out、分组切分、校准和 abstain 评审。
