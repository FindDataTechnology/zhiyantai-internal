## ADDED Requirements

### Requirement: `task_plan_event/1` 结构校验

系统 SHALL 提供一个无副作用、可重复调用的 `task_plan_event/1` 校验器，能够对单条事件返回结构化错误列表。合法事件 MUST 包含 `schema`、`event_id`、`task_id`、`tenant_id`、`domain`、`occurred_at`、`source`、`catalog_snapshot`、`task`、`candidates`、`decision`；其中 `catalog_snapshot.digest` MUST 为非空字符串，`catalog_snapshot.ability_count` MUST 为非负整数，`task.goal` 与 `task.split_group` MUST 为非空字符串，`occurred_at` MUST 为带时区的 ISO-8601 时间。

#### Scenario: 合法决策快照通过校验

- **WHEN** 输入包含完整基础字段、合法候选集和合法 `decision` 的决策快照
- **THEN** 校验器返回空错误列表

#### Scenario: 缺少必需字段被拒绝

- **WHEN** 输入缺少 `catalog_snapshot` 或 `task.goal`
- **THEN** 校验器返回非空错误列表并点名字段

#### Scenario: 非法枚举或越界值被拒绝

- **WHEN** `decision.confidence` 为 `1.5`，或 `source` / `selector_source` 不在约定枚举内
- **THEN** 校验器返回非空错误列表

### Requirement: 候选集与选中方案一致性

校验器 SHALL 校验候选集与 `decision` 的一致性：`candidates` 内 `plan_id` MUST 唯一，每个候选的 `generation_source` MUST 在 `rule|embedding|template|graph_search|llm` 内，`abilities` MUST 为非空列表；当 `decision.fallback_required` 为 `false` 时，`decision.plan_id` MUST 存在于候选中且该候选 `eligible` 必须为 `true`；候选标记 `eligible=false` 时 MUST 给出非空 `ineligible_reason`。没有候选时，`decision.fallback_required` MUST 为 `true`。

#### Scenario: 选中不存在或不可用的候选被拒绝

- **WHEN** `decision.plan_id` 不在 `candidates` 中，或指向 `eligible=false` 的候选且 `fallback_required=false`
- **THEN** 校验器返回错误，指出选中方案与候选集不一致

#### Scenario: 无可行方案允许回退

- **WHEN** `candidates` 为空且 `decision.fallback_required=true`、`decision.plan_id=null`
- **THEN** 校验器返回空错误列表

### Requirement: 决策前字段与结果字段分层

系统 SHALL 提供分层边界：决策快照 MUST NOT 包含 `execution`、`verification`、`measurements`、`attribution` 任一结果字段；完整事件中的结果字段若出现，MUST 同时具备 `execution`、`verification`、`measurements`、`attribution` 四段并通过各自校验。`verification.label_source` MUST 仅允许 `deterministic|human|ai_reviewer|none`，不得接受 `machine_self_eval` 作为训练真值标签；`attribution.failure_class` MUST 在 `coverage_gap|selection_error|candidate_recall_error|execution_error|environment_error|verification_unknown|none` 内。

#### Scenario: 决策快照混入结果字段被拒绝

- **WHEN** 传入决策快照校验且对象包含 `execution` 字段
- **THEN** 校验器返回错误并指出结果字段不得出现在决策快照中

#### Scenario: 非法标签来源被拒绝

- **WHEN** 完整事件中 `verification.label_source` 为 `machine_self_eval`
- **THEN** 校验器返回错误

#### Scenario: 完整事件通过全量校验

- **WHEN** 输入包含合法决策字段与完整的四段结果字段
- **THEN** 校验器返回空错误列表，且 `split_decision_and_outcome()` 将决策字段与结果字段分成两个互不重叠的对象
