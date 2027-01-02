# 模型卡与回滚清单（模型训练发布闸门）

用途：每个要进入 FACET 的 adapter / 选择器都必须填一张模型卡；没有模型卡和回滚清单的产物不得进入 shadow/assist/auto。模板按 `facets.model_card/1` 记录，实际值来自训练/评测实测，未执行项写 `not_run`，不得填猜测值。

## 1. 模型卡模板

```json
{
  "schema": "facet.model_card/1",
  "model_id": "<domain>/<task-plan|judge|drafter>@<semver>",
  "created_at": "YYYY-MM-DD",
  "role": "task_plan_selector | judge | drafter | teacher",
  "base_model": "Qwen/Qwen3-8B",
  "base_model_revision": "<pinned revision/commit>",
  "tokenizer": "Qwen/Qwen3-8B",
  "adapter_format": "peft-lora | cpu-logreg-json-v1",
  "training_config": "scripts/finetune/configs/qwen3-8b-qlora.json",
  "dataset": {
    "manifest_digest": "<sha256 from task_plan_dataset/1>",
    "label_snapshot": "<task_plan_export/1 manifest digest>",
    "gates": {"min_labeled_per_domain": 200, "min_failures_per_domain": 20, "min_harnesses_per_domain": 2},
    "split_policy": "split_group=task:<task_id>; frozen test split"
  },
  "hardware": {
    "device": "<GPU model>",
    "gpu_memory_gb": 0,
    "peak_training_memory_gb": null,
    "peak_inference_memory_gb": null,
    "wall_hours": null,
    "gpu_hours": null
  },
  "metrics": {
    "candidate_recall_at_k": {"k": 3, "value": null},
    "selection_accuracy": null,
    "calibration_brier": null,
    "calibration_ece": null,
    "coverage_at_accept_threshold": null,
    "accepted_accuracy": null,
    "failure_recall": null,
    "p50_latency_ms": null,
    "p95_latency_ms": null,
    "cost_per_decision_usd": null
  },
  "evaluation": {
    "eval_manifest_digest": "<sha256>",
    "compared_against": ["base_qwen3_8b", "rule_selector", "cpu_shadow"],
    "offline_report": "reports/<date>-plan-eval.json"
  },
  "limitations": ["<known failure modes / domain gaps>"],
  "owners": {"model": "finddata/<domain>", "data": "finddata/<domain>", "review": "finddata/model-training"},
  "sign_off": {"status": "pending | approved | rejected", "by": null, "at": null}
}
```

## 2. 发布前检查（必须全部成立）

- [ ] 数据集 gate `ready=true`：目标 domain ≥200 labeled、≥20 fail、≥2 harness/task 组；
- [ ] `machine_self_eval` 或 `synthetic` 没有被当作真值标签；`ai_reviewer` 只作为 silver；
- [ ] 训练配置与数据 manifest digest、代码 commit 一起写入模型卡；test split 冻结；
- [ ] 评测脚本已跑：候选 recall@K、校准 Brier/ECE、覆盖率—接受准确率、失败召回、成本/延迟；
- [ ] 回滚清单（§3）已填并且至少演练过一次 dry-run；
- [ ] 默认只进 shadow；assist/auto 需要单独的开启决策与责任人签字。

## 3. 回滚清单

**触发条件（任一命中立即回滚）**

- 线上选择错误率/未完成率相对基线显著上升，或 5xx/解析失败率异常；
- 出现越权/权限误判（选了不允许的 ability）或引用 `coverage_gap` 计划；
- 延迟/成本超过预算或 GPU 侧不可用。

**回滚开关（由快到慢）**

1. **关闭路由开关**：把该 domain 的 selector 模式从 `auto` → `assist` → `shadow` → `off`；线上保留兜底 LLM（plan fallback），不阻塞任务；
2. **切回上一个已知良好版本**：把模型卡 `model_id` 指向上一版 adapter/selector，确认 API 读取的版本号与 digest；
3. **隔离训练产物**：在模型注册表将问题版本标记 `revoked`，保留审计日志与请求样本；
4. **回滚数据/配置**：若问题来自数据或配置，冻结对应 dataset manifest 并撤回对应训练包；
5. **验证**：重跑 smoke（`train_sft.py verify --fixture` 仅验证数据管线；线上 shadow 评测验证选择行为），确认回落版本指标恢复后才关闭事故。

**回滚演练记录（每次发布前填）**

```json
{
  "schema": "facet.model_rollback_drill/1",
  "model_id": "<...>",
  "drill_at": "YYYY-MM-DD",
  "switch_tested": "auto->assist->shadow->off",
  "fallback_llm_verified": true,
  "previous_version": "<model_id@version>",
  "elapsed_seconds": null,
  "notes": ""
}
```

## 4. 当前已知边界

- Qwen3-8B QLoRA 是默认领域档；Qwen3.8-27B 只做重型判官/教师，不做日常 ability 选择；4bit 推理约 18.5GB。
- 当前 `facet chat` / `facet work` / `tide.sprint` 的 `task_plan_event` 只记录决策前快照；没有 outcome 的事件是 `pending`，不能进入有监督训练集。
- 选择器上线顺序固定为 shadow → assist → 低风险 auto；高风险 ability 仍走人工审。
