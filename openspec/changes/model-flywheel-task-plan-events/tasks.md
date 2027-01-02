# Tasks

## 1. 契约校验层（本 change）

- [x] 1.1 实现 `src/bench/model_flywheel/task_plan.py`：`validate_decision_snapshot`、`validate_outcome_segment`、`validate_task_plan_event`、`split_decision_and_outcome`
- [x] 1.2 实现 `scripts/validate_task_plan_event.py` 只读校验 CLI
- [x] 1.3 新增 `tests/test_task_plan_event.py`，覆盖合法事件、缺字段、非法枚举、候选/选中一致性、结果字段泄漏与完整事件校验
- [x] 1.4 运行 `.venv/bin/python -m pytest tests/test_task_plan_event.py -q` 并保证全绿
- [x] 1.5 运行 `openspec validate model-flywheel-task-plan-events --strict`

## 2. 后续（不在本 change）

- [ ] 2.1 将校验器接入 FACET spawn/chat/work/tide 的 `task_plan_event/1` 写入路径（跨仓）
- [x] 2.2 补 `export-plan-events` / `build-plan-dataset` 与首个 CPU 选择器 shadow 评测（`plan_exporter.py` / `plan_shadow.py`，2027-01-02）
