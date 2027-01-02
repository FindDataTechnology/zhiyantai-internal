---
stories:
  - us-task-plan-event-contract-validation
---

# Change: model-flywheel-task-plan-events

## Why

模型训练主线已经从“按领域抽标签”推进到“固定 Ability 目录下的任务—方案决策”，核心训练单元是 `task_plan_event/1`。目前只有设计文档（`docs/model-training-task-plan-decision.md`）和 runbook 里的待办，没有任何可执行校验器；采集端一旦写入缺字段、枚举越界或把执行结果混进决策前字段的事件，后续训练与审计都会被污染。先落地 schema 校验与决策/结果分层契约，是硬件到位前最优先、且完全不需要 GPU 的一步。

## What Changes

- 新增 `src/bench/model_flywheel/task_plan.py`：`task_plan_event/1` 校验器（结构、枚举、候选集一致性、决策/结果分层），以及 `split_decision_and_outcome()` 分层函数。
- 新增 `tests/test_task_plan_event.py`：覆盖合法事件、缺字段、非法枚举、候选/选中方案不一致、决策快照混入结果字段、结果段校验等场景。
- 新增 `scripts/validate_task_plan_event.py`：操作侧只读校验 CLI（输入 JSON 文件，输出错误列表，非零退出表示不合法）。
- 不修改线上采集路径、不建数据库表、不启动训练；本轮只提供可测试的契约校验层。

## Capabilities

### New Capabilities

- `task-plan-decision-ledger`: `task_plan_event/1` 的结构与语义校验、决策前/结果分层、标签与失败归因枚举约束。

### Modified Capabilities

（无）

## Impact

- 代码：`src/bench/model_flywheel/task_plan.py`、`scripts/validate_task_plan_event.py`、`tests/test_task_plan_event.py`。
- 文档：本 OpenSpec change（`proposal.md`/`design.md`/`specs/task-plan-decision-ledger/spec.md`/`tasks.md`）。
- 不改任何既有 `src/bench/model_flywheel/*` 行为，不触碰数据库或线上服务。
