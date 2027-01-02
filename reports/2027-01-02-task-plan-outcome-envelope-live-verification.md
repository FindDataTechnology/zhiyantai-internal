# task_plan_outcome/1 结果信封落地 + 真实流量实证（2027-01-02 晚）

> 范围：GPU/硬件之外，`task_plan` 决策账本补「结果信封」合同与平台侧落库/导出链路，并用真实 `facet chat`（豆包 ACP）在本机 work store 上实测。未伪造样本或标签；embedding 凭据卡点未变（见 `2027-01-02-plan-capture-and-embedding-live-verification.md` §3）。

## 1. 合同与平台实现（platform gitee main `074ac3078d`）

- kernel（`packages/facet-kernel/src/task-plan.js`）：`TASK_PLAN_OUTCOME_SCHEMA = "task_plan_outcome/1"`、`buildTaskPlanOutcomeEvent` / `validateTaskPlanOutcome`；枚举 fail-closed：`execution.status ∈ passed|failed|done|unavailable|forced_closed`、`verification.verdict ∈ pass|fail|unknown`、`verification.label_source ∈ deterministic|human|ai_reviewer|none`；拒绝机器自评标签（`machine_self_eval`），数值字段非负。
- service（`lib/capability-assembly-service.js`）：`appendTaskPlanOutcome()` 把信封追加进同一 work-book kind `task_plan`（用 `schema` 与决策行区分，`appendTaskPlanEvent` 的去重仍只匹配 `task_plan_event/1`，outcome 行 append-only 不去重）；`summarizeTaskPlanOutcome()` 产出 `facet chat --json` 里的一行摘要。
- chat（`lib/chat-task-plan.js` + `facet/cli/facet.js`）：`recordChatTaskPlanOutcome()` 从 `recordChatOutcome()` 调用一次，连接键为决策快照的 `event_id` + `task_id` + `domain`；只写诚实字段：
  - `execution.status = done | failed`、`harness`（acp 用 ACP harness 名）、`retries=0`、`steps=[]`；
  - `verification.verdict="unknown"`、`label_source="none"`；失败时 `failure_reasons=[错误摘要≤300字]`；
  - `measurements.latency_ms = 运行耗时`，`tokens = 本轮累计 usage`（ACP 没报 usage 时为 0），`cost=0`、`tool_calls=0`（未量到）；
  - `attribution.failure_class = failed ? execution_error : none`。
  - `--json` 输出新增 `taskPlanOutcome` 摘要（`schema/eventId/taskId/executionStatus/harness/verificationVerdict/labelSource/failureClass/persisted`），且在打印前写入。
- 提交：`074ac3078d feat(task-plan): append task_plan_outcome/1 envelope after facet chat runs`（gitee main `9379bf06b1..074ac3078d`）；同批 spec 变更 `c259c50263 spec(ability-decision-model): v9 add task-plan decision ledger story and bind tests`（gitee main `b62d218fb3..c259c50263`）：
  - `product-blueprints/ability-decision-model.yaml` v8→v9 新增 draft 故事 `us-adm-task-plan-decision-ledger`（验收场景 `ac-adm-task-plan-outcome`、`ac-adm-task-plan-export`）；`node scripts/check-product-blueprint.mjs --strict` → OK（9 stories, version 9）；`node scripts/durability.mjs check` → PASS（spec lock 提示 blueprint 8→9 待例行 `lock --write`，本次未代改锁文件）。
  - `verification/bindings/ability-decision-model.yaml` 新增两条绑定引用 `packages/facet-kernel/src/task-plan.test.js`、`lib/chat-task-plan.test.mjs`、`test/task-plan-record.test.mjs`；`node scripts/check-verifiability.mjs --base 074ac3078d~1 --head HEAD` → `verifiability: OK (9 changed files; 0 UI; 3 source; 3 tests; 0 waived)`（未用 waiver）。

## 2. 测试证据（本地实跑）

- platform：`node --test packages/facet-kernel/src/task-plan.test.js lib/chat-task-plan.test.mjs lib/task-plan-candidates.test.js test/task-plan-record.test.mjs` → 27 passed / 0 failed（含真实 `facet chat --harness acp --prompt ... --json` 假 ACP 端到端：断言 outcome 与 decision 同 `event_id`、`task_id` 以 `chat:` 开头、`execution.status=done`、`verdict=unknown`/`label_source=none`、`failure_class=none`、`catalog_snapshot.capture_reason=no_pack`、`--json` 的 `taskPlanOutcome.executionStatus=done`）。
- platform 回归：`node --test facet/cli/acp-pack-context.test.mjs` → 15 passed；`npx biome check` 7 个改动文件 → 0 error / 3 warning；`node --check facet/cli/facet.js` OK。
- lawbench：`uv run --frozen pytest -q tests/test_plan_candidates.py tests/test_plan_exporter.py tests/test_task_plan_event.py` → 42 passed（含新 `test_dataset_joins_decision_with_standalone_outcome_envelope`）。
- lawbench 代码改动：`src/bench/model_flywheel/plan_exporter.py`、`src/bench/model_flywheel/task_plan.py` 支持独立 `task_plan_outcome/1` 行（按 `schema` 分流进 `outcome_segments.jsonl`，dataset 按 `event_id` join）；`docs/model-training-task-plan-decision.md` 新增 §3.4「独立结果信封 `task_plan_outcome/1`」。

## 3. 上线态与真实流量实证

- 本机 runtime：sync 在 2027-01-02 10:47:29Z 切到 release `72e5c763de89`（含 `074ac3078d`：`grep -c recordChatTaskPlanOutcome lib/chat-task-plan.js` = 2）。此前为不打断在跑 ACP 会话，曾把 4 个文件热修到旧 release `5ec27175a3fb`（备份 `/tmp/facet-release-5ec27175a3fb-backup-20270102`），现已被正式 release 取代。
- 真实流量（本机 `facet_work?schema=fleet`，`work_records` kind=`task_plan`）：
  - 计数（截至 18:50 CST）：`task_plan_event/1` 24 行、`task_plan_outcome/1` 5 行；5 条 outcome 全部按 `event_id` 对得上既有 decision 行。
  - 真实 Tide ACP 自动收尾（3 条，release 切换后发生）：`chat:facet-acp-mye10qhp-uxhc9j`（seq 4114，pkt-017，`latency_ms=203201`）、`chat:facet-acp-mye10qhq-fytaaq`（seq 4116，pkt-022，`latency_ms=344750`）、`chat:facet-acp-mye7nck4-9ze3mk`（seq 4119，「继续」会话，`latency_ms=466456`）——均为 `execution.status=failed`、`failure_class=execution_error`、`verdict=unknown`/`label_source=none`、`tokens=0`，`failure_reasons` 是真实的 `ACP session/new ... MCP servers did not become ready in time` / `ACP_MCP_START_FAILED ... HELPER_UNAVAILABLE`。
  - 手工真实调用实测（2 次）：失败（seq 4102→4103，`task_id=chat:facet-acp-myeaiztp-w9e6d8`，`event_id=tpe_f4498ee6b3ebd60246631334`）`execution.status=failed`、`failure_class=execution_error`、`latency_ms=7070`、`failure_reasons` 为真实 `ACP_MCP_START_FAILED ... HELPER_UNAVAILABLE`（本地 shell 未带齐 Tide 的 MCP helper 环境）；成功（seq 4104→4105，`task_id=chat:facet-acp-myeajpij-jlxa72`，`event_id=tpe_c0cbe27b57647d917a446ee6`）`execution.status=done`、`failure_class=none`、`latency_ms=20239`、`tokens=0`，`facet chat --json` 的 `taskPlanEvent.persisted=true`、`taskPlanOutcome.persisted=true` 且两者 `eventId` 相同。
- 导出链路实测（18:50 CST 重跑）：`FACET_WORK_STORE_URL=...facet_work?schema=fleet node facet/cli/facet.js work task-plan-events --out /tmp/tide-plan-events-real-outcome-20270102.jsonl` → 29 行（24 decision + 5 outcome）；lawbench `scripts/plan_exporter.py export` → `valid_events=24 valid_decisions=24 valid_outcomes=5 with_outcome=5 decision_with_embedded_outcome=0 decision_only=24 rejected=0`、`label_counts={unknown:5}`、`failure_class_counts={execution_error:4, none:1}`；`dataset` → `example_count=0 labeled_count=0 ready=false`，`skipped={pending_outcome:19, fallback_without_plan:5}`。
  - 说明：`decision_only` 现口径 = 无内嵌 outcome 的决策行数（独立信封方式下等于全部决策行 24）；`with_outcome` = outcome 信封行数（5）。
  - 为什么数据集仍为 0：5 条有 outcome 的决策都是无 pack 的 `uninstrumented` 裸 chat 快照（`plan_id=null`、`candidates=[]`），按 `_example_from_joined` 记 `fallback_without_plan` 跳过（不伪造有监督样本）；另 19 条旧快照无 outcome 记 `pending_outcome`。要产出 labeled 样本仍需：带 pack/真实候选的决策快照，加上确定性 verdict（Tide gate/verifier 以同一 `event_id` 追加第二条 outcome，`label_source=deterministic`）。

## 4. 仍未接线 / 待事项

- 确定性 verdict 回填：Tide gate / verifier 结果尚未写成同 `event_id` 的第二条 `task_plan_outcome/1`；当前 `facet chat` 路径只写 `verdict=unknown` / `label_source=none`。
- 生产 `fd-prod/facet`：镜像 `ccr.ccs.tencentyun.com/finddata/zhiyantai-facet:facet-debe51b`（pod `facet-7c99d67698-ggt9b`，Running 16m）in-pod grep `/app/lib/chat-task-plan.js` 中 `recordChatTaskPlanOutcome`、`/app/lib/capability-assembly-service.js` 中 `appendTaskPlanOutcome`、`/app/packages/facet-kernel/src/task-plan.js` 中 `TASK_PLAN_OUTCOME_SCHEMA` 均为 0，即尚未含 `074ac3078d`；需按出片→ccr→GitOps→ArgoCD 常规线重建该镜像并 in-pod 复核。真实 Tide ACP 流量入口本机 runtime 已生效；其他节点（如 `win-admin-desktop-ac`）的 Tide runner 用自己的 facet 安装，随各自更新节奏从 gitee main 获取，未逐一验证。
- 真实 Qwen3-Embedding（2027-01-02 晚纠正）：前一版记为「仍卡在 `law-rag/embed-api-svc` 的 SiliconFlow 401」有误——那是 2026-09 遗留的 0.6B 手工服务，不属万星词元路径。万星词元（`sub2api`）的 `embedding-interactive` / `embedding-bulk` 分组已通过 OpenRouter 上游提供 `Qwen/Qwen3-Embedding-8B`（近 30 天 25,364 次真实调用）；已铸专用键 `lawbench-embedding` 并跑通真实向量候选召回（9 候选，embedding 源 7 条），见 `2027-01-02-embedding-route-wanxing-openrouter-verification.md` 与 `2027-01-02-plan-candidate-embedding-wanxing-live.json`。
- 训练/GPU 相关不在范围内。
