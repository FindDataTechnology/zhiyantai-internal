# Design: model-flywheel-task-plan-events

## Context

`docs/model-training-task-plan-decision.md` 定义了 `task_plan_event/1` 的字段与写入纪律，但当前仓库没有对应代码校验器。第一阶段只需要纯函数契约校验，不接数据库、不接运行时采集，便于先用单元测试锁住字段语义，再让采集端按同一份契约落盘。

## Decisions

### D1. 纯 stdlib 校验器

新增 `src/bench/model_flywheel/task_plan.py`，只依赖标准库，不读取数据库、不联网、不修改输入对象。所有校验返回 `list[str]` 错误列表；需要异常语义的调用方可自行包装。这样候选采集端、导出脚本、测试可以复用同一份规则。

### D2. 三个入口：决策快照 / 结果段 / 完整事件

- `validate_decision_snapshot(event)`：校验基础字段 + `decision`，并明确禁止出现 `execution`/`verification`/`measurements`/`attribution` 四个结果字段，防止训练时标签泄漏。
- `validate_outcome_segment(outcome)`：校验结果四段（`execution`、`verification`、`measurements`、`attribution`）。
- `validate_task_plan_event(event)`：校验完整事件；结果字段若出现则必须四段齐全，否则返回错误。

此外提供 `split_decision_and_outcome(event)`：返回 `(decision_snapshot, outcome_segment)`，其中 `decision_snapshot` 去除结果字段，`outcome_segment` 附带 `event_id`/`task_id` 以便 append-only 账本关联。

### D3. 不强制 plan_hash 重算

`plan_hash` 由候选生成器按规范化 JSON 计算，本改动只校验其为非空 `sha256:` 风格字符串，不重算具体组合结构，避免把候选生成器的内部字段选择固化进契约校验器。后续若需要强一致，可在候选生成器一侧补测试。

### D4. 枚举严格、附加字段宽松

对设计文档明确的枚举（`source`、`selector_source`、`generation_source`、`execution.status`、`verification.verdict`、`label_source`、`failure_class`、`constraints.risk`）严格校验；对未来扩展字段不拒绝，便于采集端逐步补充观测字段。

## Risks

- 真实采集端可能使用设计文档之外的 `source` 值；先以文档枚举为准，遇到真实值再通过版本化契约扩展，不在校验器里静默放行。
- 严格禁止 `machine_self_eval` 作为 `label_source`，因为设计明确它不能作为训练真值；如果历史数据已有该值，导入时应显式降级为 `none` 并记录缺口。

## Verification

- `.venv/bin/python -m pytest tests/test_task_plan_event.py -q`
- `.venv/bin/python scripts/validate_task_plan_event.py --input <fixture.json>` 对合法/非法样例返回 0/1
- `openspec validate model-flywheel-task-plan-events --strict`
