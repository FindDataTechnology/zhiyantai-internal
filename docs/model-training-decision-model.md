# Decision Model（决策模型）第 1 版：真实数据、CPU 基线、校准与回退

> 2026-12-30 在 Mac 上用 `2026-12-29-ability-v24-ready` 的真实导出数据跑通。
> 这是面向 Jev / Gemini Decision 这类「不做自由生成、只给候选项概率」的决策模型层的第一版实现，不是 LLM 微调，也不是 fixture。

## 这批实现做了什么

- 新增 `src/bench/obs/decision_model.py`，并在 `scripts/bench_obs.py` 提供 6 个命令：
  - `scan-decision-points`：盘点决策点、标签分布、分组切分与就绪状态；
  - `build-decision-dataset`：从真实导出记录构建确定性、按组隔离的决策数据集；
  - `train-decision-model`：纯 CPU（标准库）TF-IDF 词/中文字符/二元组 + 结构化特征 → L2 逻辑回归，并在 validation 上做 Platt 概率校准；
  - `evaluate-decision-model`：held-out test 的准确率、Brier、ECE、置信度阈值覆盖率/选择性准确率、CPU 延迟；
  - `predict-decision`：单条推理，返回标签、概率、置信度、`accepted` / `fallback_required`；
  - `run-decision-pipeline`：dataset → train → eval 一条命令。
- 新增 `tests/test_bench_obs_decision_model.py`（5 个测试通过，含 pilot 模式）。

## 三个内置决策点（来自真实导出盘点）

数据源：`~/finddata/obs-training-exports/2026-12-29-ability-v24-ready`

| 决策点 | 含义 | 真实标签样本 | 就绪状态 |
| --- | --- | --- | --- |
| `execution.gate_review` | 给定 wave review 的复核原因与轮次，预测 `block` / `pass` | 1,900（block 1,619 / pass 281） | ready |
| `spawn.outcome_prediction` | 给定任务与候选智能体配置，预测 spawn 是否通过验收 | 22（failed 10 / passed 12；另有 4 条 unavailable 被排除） | blocked（样本量和每类样本数不足） |
| `team.composition` | 给定多能力团队配置，预测团队是否通过验收 | 0（原始 1 条多能力 spawn 无有效 outcome） | blocked |

就绪门禁：`>=200` 条真实标签样本、每类 `>=20`、train/validation/test 都非空且每类都有样本、同一 group 不跨切分。

## 真实运行结果：`execution.gate_review`

输出目录：`~/finddata/obs-training-exports/2026-12-30-decision-model-v1/`

### 数据切分

- 分组键：`task_id|subject.id`，用 `sha256('decision-model-v1|group_key') mod 100` 确定性切分；同一 task/subject 只落一个 split，避免泄漏。
- 总样本 1,900：train 1,643（block 1,437 / pass 206）、validation 175（block 133 / pass 42）、test 82（block 49 / pass 33）。
- 数据集 id：`obs-decset-4dfa6d3b63f8be82`。

### 模型

- 纯 CPU、无预训练权重；训练 600 步 full-batch 梯度下降（lr 0.8，L2 0.001，seed 42），train loss `0.696444 → 0.074226`。
- 词表 23,587 个特征；模型 JSON 799,848 bytes。
- 在 validation 上做 Platt 校准：`a=1.3677612985`、`b=1.4277768684`；validation log loss `0.182154 → 0.1332`。

### Held-out test（82 条，未参与训练与校准）

| 指标 | 实测值 |
| --- | --- |
| accuracy | 0.878049 |
| precision (pass) | 0.925926 |
| recall (pass) | 0.757576 |
| F1 (pass) | 0.833333 |
| confusion | TP 25 / FP 2 / TN 47 / FN 8 |
| Brier score | 0.096187 |
| ECE（置信度分桶） | 0.054414 |
| 多数类基线 accuracy | 0.597561 |
| 平均延迟 / p95 | 2.169 ms / 3.231 ms（Python CPU，单核单条） |

选择性预测（低置信度回退给完整 verifier / LLM / 人工）：

| 置信度阈值 | 覆盖率 | 回退率 | 已接受样本准确率 |
| --- | --- | --- | --- |
| 0.5 | 100.0% | 0% | 87.80% |
| 0.7 | 82.9% | 17.1% | 92.65% |
| 0.8 | 45.1% | 54.9% | 100.0%（37 条） |
| 0.9 | 40.2% | 59.8% | 100.0%（33 条） |

单条推理探针（test 中一条真实 `pass` 样本）：`pass` 概率 `0.993032`，`confidence=0.993032`，`accepted=true`，`fallback_required=false`，延迟 `2.87 ms`。

## 重要边界

- **输入包含 verifier 产出的 reasons**：这个模型是 gate review 的快速分诊/复核代理，不是替代执行 file-whitelist、CI、lint 等确定性检查本身；上线必须与完整检查串联，不能跳过检查。
- 只有一份 2026-12-25~29 的导出快照（1900 条 wave_review，且 block 远多于 pass）；分布漂移或 reason 词表变化后必须重新评估。
- **Spawn 决策点**当前只有 22 条有效标签，**团队组合**只有 0 条有效标签；正式训练仍被门禁拦截，也没有编造候选团队数据。下一步需要先在 spawn/team 路径持续记录真实 outcome 的 decision event，样本达到门禁后再训练。
- 外部 Jev / Gemini Decision provider 还没有接入；当前只落本地 CPU 基线，可先作为后续外部 provider 的对照。

## 2026-12-30 追加：Spawn 小样本 Pilot 实测（不冒充生产模型）

为响应当前先“训练并试一下”的要求，新增了显式的 `--pilot` 模式（`PILOT_MIN_LABELED_SAMPLES=10`、每类至少 2 条）：

- 只在显式 `--pilot` 时允许绕过生产门禁；模型 JSON / model card / eval / predict 结果都会带 `pilot=true, production_ready=false`，最高置信度仍强制回退。
- 使用分组 5 折外层交叉验证（按 `task.id` 分组，避免同任务跨折泄漏），外层每折内部再做 3 折 Platt 校准，评估全部 22 条样本的 OOF 预测；最终模型用全部 22 条重新训练。
- 结果：`spawn.outcome_prediction` 的 OOF accuracy = **0.545455**，与多数类基线完全相同；failed 判对 0.2，passed 判对 0.833；Brier `0.257339`、ECE `0.096514`。置信度阈值 0.8/0.9/0.95 下覆盖率为 **0%**（全部回退）。
- 原因：22 条主要是 dogfood 任务，且同一任务不同 attempt 会同时出现 passed/failed，任务文本与 harness 特征的信号不足；当前模型只适合证明链路可跑，不能替代任何真实验收判断。
- 单条未标注历史 spawn（`b54df237-4008-42a7-a40e-f9c2201ac039`，outcome=unavailable）试跑：走最终模型推理，`passed=0.51971`、`confidence=0.51971`、`accepted=false`、`fallback_required=true`、延迟约 `0.88 ms`。
- `team.composition` 连 pilot 都拒绝（有效标签 0 < 10），返回 `PILOT_DATA_INSUFFICIENT`。
- 输出目录：`~/finddata/obs-training-exports/2026-12-30-decision-model-pilot-spawn/`。

## 复跑

```bash
cd ~/finddata/zhiyantai-internal-ability-obs-20261229

uv run python scripts/bench_obs.py scan-decision-points \
  --export ~/finddata/obs-training-exports/2026-12-29-ability-v24-ready

uv run python scripts/bench_obs.py run-decision-pipeline \
  --export ~/finddata/obs-training-exports/2026-12-29-ability-v24-ready \
  --point execution.gate_review \
  --out ~/finddata/obs-training-exports/2026-12-30-decision-model-v1

uv run python scripts/bench_obs.py predict-decision \
  --model ~/finddata/obs-training-exports/2026-12-30-decision-model-v1/model \
  --input /tmp/decision-probe.json
```
## 2026-12-30 数据采集审计与修复：采集器在跑，但训练样本之前没接全

### 事实核对

- `bench_obs` 已有 90,118 条 facts；其中 `facet.work_record` 1,520 条（含 364 条 run、368 条 settlement）、`facet.work_task` 546 条、`decision.event` 6,879 条（含 5,308 条 `wave_review`）、`ability.spawn_execution` 仅 26 条。
- 采集器有 LaunchAgent 每小时运行，2026-12-30 自动采集最近一次在 09:46；12:03 手工补跑 `collect-ability` / `collect-decisions` / `collect-work` 全部 `status=ok`。
- 之前问题是**训练样本导出**：旧导出只取 12-21~12-27 窗口，只有 1,900 条 wave_review；普通 FACET work run 没有进入决策样本，所以 `spawn.outcome_prediction` 只有 26 条（其中 22 条有标签）、`team.composition` 为 0。

### 本次补齐

1. **扩大真实工作窗口并重导**：`export-training --from 2026-12-11 --to 2026-12-30 --include-incomplete`，导出目录 `~/finddata/obs-training-exports/2026-12-30-ability-v25b/`，`gate_review` 样本从 1,900 条提升到 **5,308 条**（block 3,969 / pass 1,339）。
2. **新增 `work.run_outcome` 决策点**：`src/bench/obs/work_runs.py` 把已采集的 `facet.work_record` run facts 投影为 `work_runs.jsonl`（364 条 run：pass 236 / fail 126 / unlabeled 2，来自 131 个不同任务）；`export-training` 现在自动写出该文件；`work.run_outcome` 使用分组按 `task_id` 切分。
3. **新点实测边界**：`work.run_outcome` 数据门禁通过（362 条有标签），但首次 held-out test（30 条）accuracy 63.33%，低于多数类基线 66.67%，且 fail 全部误判为 pass，暂不能用于替代验收判断；需要更多非重复真实任务样本，并把 settlement/evidence 等信号纳入。
4. **Gate review 全量重训**：`~/finddata/obs-training-exports/2026-12-30-decision-model-gate-v2-full/`，615 条 test，accuracy 83.74%（多数类基线 55.93%）、Brier 0.0922、ECE 0.0669；阈值 0.8 时覆盖率 74.47%、接受样本准确率 96.29%。

### 仍未闭环

- `spawn.outcome_prediction` / `team.composition` 仍缺少普通内部 agent spawn 的结构化 outcome 记录：`ability_spawn_executions` 只在带 ability mount 的 `facet work-session` CLI spawn 时写入，普通 FACET fleet work run 不会写；因此这两个点不能靠现有 26 条 dogfood 样本训练。
- 下一步应把普通 FACET/Tide spawn 与 work run 的 outcome 持续写入 `ability_spawn_executions`（或新增独立 spawn observation collector），再按任务分组积累到 200+ 条后重训。

## 2026-12-30 续：普通 spawn/work outcome 观测链路闭环

### 进一步定位到的三个真实缺口

1. **FACET work-session 只记录带 ability mount 的 spawn**：普通无 abilityRefs 的 `facet work` 任务不写 `ability_spawn_executions`，也不挂 outcome tracker。
2. **Tide lane 走的是 `facet chat`，不是 `facet work`**：Tide `tide-run-backlog.mjs` 通过 `facet chat --harness … --json` 执行任务，之前完全不写 spawn execution。
3. **bench-obs 定时采集自身失效**：4 个 `cloud.finddata.bench-obs-*` LaunchAgent 仍指向已不存在的旧仓库路径 `zhiyantai-internal-obs-p0-wt`，`launchctl` 显示 exit 78；同时当前 FACET runtime 通过 `~/.config/fd-shared-pg/roles.env` 的 `FACET_PG_URI` 连接到共享 PG（ssh 隧道 `127.0.0.1:15432/facet`），而采集器只读本地 `5432/facet` 的旧副本，新运行根本采不到。

### 本轮已上线修复

- FACET（origin/main `e08c788390`）：`lib/ability-store.js` 增加 `no-ability-mount` 哨兵与空能力集 SHA-256 摘要；`facet/cli/work-session.mjs` 对所有 work session 都写 spawn execution（无挂载时 ability_count=0）并挂 outcome tracker。
- FACET（origin/main `1b2e1d3082`，含在后续 `d555c5aa75`）：`facet/cli/facet.js` 的 `chatRun` 为每次 `facet chat`（Tide lane 实际入口）记录零能力 spawn execution 与 turn outcome，并在 `--json` 返回 `executionId`；`scripts/tide-run-backlog.mjs` 给子进程注入 `TIDE_TASK_ID/TIDE_CHANGE_ID/TIDE_TASK_TITLE`。
- bench_obs：`collectors/ability.py` 采集 7 个 outcome 指标列，outcome 变化写新 `fact_id`（`:<sha1前12位>`）；`export.py` 支持 ability_count=0 的零能力 spawn、按 execution_id 去重取最新观测、把 FACET 观测 outcome 作为 Tide/work 结果缺失时的兜底（turn success 只记为 `done`，不冒充验收 `passed`）。
- 运维：修复 4 个 bench-obs LaunchAgent 指向新仓库并重载；`bench_obs_local_collect.sh` 自动读取 `roles.env` 的 `FACET_PG_URI` 作为 `FACET_ABILITY_DSN`（新增独立变量，避免影响其他 FACET 采集源）；`bench-obs.env` Python 指向本仓库 `.venv`。

### 真实运行验证（非编造）

- 2026-12-30 04:41–04:42 UTC 执行真实普通 FACET work 任务 `spawn-obs-smoke-b-20261230`（真实 Doubao ACP 回合）：`packs.ability_spawn_executions` 写入 1 条 `mount_id=no-ability-mount`、`ability_count=0`、`outcome=success`、`duration_ms=61007`、`turn_count=1`；bench_obs 采集为 27 条 spawn facts（26 旧 + 1 新）。
- 2026-12-30 04:56 UTC 执行真实 `facet chat --harness doubao --json`：返回 `executionId=4c563217-...`，共享 PG 写入 `runtime.source=facet.chat`、`task_id=smoke-chat-obs-20261230`、`outcome=success`、`duration_ms=35912`；再次采集后 obs 有 28 条 spawn facts。
- 导出 `~/finddata/obs-training-exports/2026-12-30-ability-v26-spawn-obs/`：新 work spawn 与 work record attempt outcome 成功关联为 `status=passed`（`source=facet.work_record`, `work_verdict=pass`）；`spawn.outcome_prediction` 现有 23 条有标签（failed 10 / passed 13，门禁仍需 200 条与每类 20 条），`team.composition` 仍 0 条。
- 共享 PG 当前由 FACET runtime 使用（`15432/facet`）；本地 `5432/facet` 是旧副本（26 条旧 dogfood），不再作为新采集源。
- `pytest tests/test_bench_obs_decision_model.py -q` → 6 passed；runtime spawn/work 采集导出相关测试 2 passed；FACET `node --test lib/ability-store.test.js facet/cli/work-session.test.mjs` → 44 passed。

## 2026-12-30 收尾：冒烟样本隔离、work v2 特征、team.composition 与 Tide sprint 结果桥接

### 本轮完成

- **冒烟/非生产样本隔离**：`src/bench/obs/decision_model.py` 新增 `NON_PRODUCTION_TASK_PREFIXES = ("spawn-obs-smoke-", "smoke-chat-obs-")` 与 `_is_non_production_task()`；`spawn.outcome_prediction` 与 `work.run_outcome` 样本构造均排除这些手工验证任务。原始事实仍保留在导出中，仅不进入训练集。
- **work.run_outcome 特征 v2**：`FEATURE_VERSION` 升级为 `word+cjk-char+bigram+structured-v2`，新增 `acceptance_ids`、`budget_present/budget_keys`、`deadline_present`、`manual`、`catch_up`、`missed`、`workbench`、`ability_refs_count`、`ability_ids`、`capability_set_count`；用最新导出重训 held-out test 30 条，accuracy 0.6333（多数类基线 0.6667，仍低于基线；fail 全误判为 pass），**未晋升生产模型**。
- **team.composition 真实采集**：在共享 PG 同款运行环境下执行真实双能力工作卡 `team-composition-legal-review-20261230b`（`legal-research@^1.2.0` + `contract-review@^1.0.0`），虽因 `ACP initialize failed: ACP agent exited (code 3, signal null)` 失败，但共享 PG 正确写入 `ability_count=2` 的 spawn execution `82eaf5d3-7b9a-4422-8509-ee0d07b999f0`；补跑 `collect-work` 后导出该样本 `outcome=failed`（source=`facet.work_record`），`team.composition` 从 raw 1/labeled 0 变为 raw 2/labeled 1（failed 1）。
- **Tide sprint packet 结果桥接**：`collectors/tide.py` 新增读取 `~/.facet/sprint/sprint-*.json`（可用 `FACET_SPRINT_DIR` 覆盖），仅为带 `session_id` 的 packet 写入 `tide.session_opened` 关联，并在 `integrated -> pass`、`failed/verify_failed/blocked -> fail` 时写入 `tide.task_event`（`task.gate_settled`）；不复制 prompt/transcript 内容。实测最新导出自动关联 6 条真实 Tide spawn（4 passed / 2 failed，source=`tide.task_event`）。

### 最新数据（2026-12-30，导出 `2026-12-30-ability-v27-team-obs`）

| 决策点 | raw | labeled | 分布 | 门禁 |
|---|---:|---:|---|---|
| spawn.outcome_prediction | 52 | 39 | failed 22 / passed 17 | 未通过：需 200 条且每类 20 |
| team.composition | 2 | 1 | failed 1 | 未通过：样本量远不足 |
| work.run_outcome | 386 | 382 | fail 135 / pass 247 | 数据门禁通过；模型 v2 仍低于多数类基线 |
| execution.gate_review | 5308 | 5308 | block 3969 / pass 1339 | 通过 |

### 边界

- 真实样本仍在增长；Tide sprint 桥接让后续内部 Tide 会话自动获得任务关联与终态标签，但当前总量离 200 条/每类 20 条的门禁仍有距离。
- `team.composition` 成功样本仍缺（当前唯一已标注样本为失败样本，失败原因是 ACP initialize code 3）；不伪造通过样本。
- `work.run_outcome` 未找到超过基线的配置，不能用于替代验收；继续积累非重复真实任务及 settlement/evidence 信号后再重训。

## 2026-12-30 续二：team 成功样本、Tide sprint 真实派发样本与 work 校准修正

### 完成事项

- **team.composition 成功样本**：排查后确认此前失败为 ACP 启动超时/初始化失败（Doubao ACP 冷启动约 49s，默认 30s 超时会报错；work 路径需留足启动时间）。以 `ACP_STARTUP_TIMEOUT_MS=120000` 重跑真实双能力任务 `team-composition-legal-review-20261230c`（`legal-research@^1.2.0` + `contract-review@^1.0.0`），执行成功并通过验收；导出后 `team.composition` 为 raw 3 / labeled 2（failed 1 / passed 1），首次具备成功与失败两类真实样本。
- **Tide sprint packet 真实派发样本接入 spawn 决策点**：`collectors/tide.py` 增加 `tide.sprint_packet` 事实（仅采集派发前字段：title/objective/scope/acceptance_ids/story/change/group/blueprint/source/mode，不采集 summary/gateResults/retry/commit 等结果字段；`integrated -> passed`，`failed/verify_failed/blocked -> failed`）。新增 `sprint_packets.py` 导出 `tide_sprint_packets.jsonl`（815 条终态：passed 746 / failed 69），`decision_model` 将它与 `spawn_executions.jsonl` 合并训练，但来源与 sample_key 独立可审计。
- **spawn.outcome_prediction 数据门禁通过**：v28 导出为 raw 875 / labeled 859（failed 93 / passed 766），达到 200 条且每类 ≥20；`spawn` 决策模型 v4 held-out test 136 条 accuracy 0.875 vs 多数类基线 0.860，仅正确识别 2/19 条 failed（failed 类召回 10.5%），质量仍不足以替代人工/生产验收。
- **work.run_outcome 校准修正**：验证集被单个高频重复任务 `steward-tide-watch`（214 条同特征、pass/fail 混合）主导，使 Platt 校准失真。新增 `_cap_validation_for_calibration`：按 group 最多取 20 条均匀样本用于校准（不改变训练拟合与完整验证集评估）。重训 v4 后 held-out test 30 条 accuracy 0.700 vs 多数类基线 0.667（tp 20 / fp 9 / tn 1 / fn 0；fail 类召回 1/10=10%）；首次超过多数类基线，但 fail 识别率仍低，只能作为实验性基线，不能替代验收。

### 最新数据（导出 `2026-12-30-ability-v28-sprint-obs`）

| 决策点 | raw | labeled | 分布 | 数据门禁 |
|---|---:|---:|---|---|
| spawn.outcome_prediction | 875 | 859 | failed 93 / passed 766 | 通过 |
| team.composition | 3 | 2 | failed 1 / passed 1 | 未通过：总量与每类样本仍不足 |
| work.run_outcome | 394 | 390 | fail 136 / pass 254 | 通过 |
| execution.gate_review | 5308 | 5308 | block 3969 / pass 1339 | 通过 |

### 产物

- 观测导出：`/Users/chengsishi/finddata/obs-training-exports/2026-12-30-ability-v28-sprint-obs/`
- spawn 模型 v4：`/Users/chengsishi/finddata/obs-training-exports/2026-12-30-decision-model-spawn-v4/`
- work 模型 v4：`/Users/chengsishi/finddata/obs-training-exports/2026-12-30-decision-model-work-run-v4/`

### 边界

- `team.composition` 已有真实成功样本，但总量仍离 200 条/每类 20 条门禁很远，不伪造样本。
- spawn/work 两个分类器虽超过多数类基线，但 failed/fail 召回都只有约 10%，尚不适合作为替代性决策依据；建议只用于低置信时的辅助预算/回退，继续积累真实任务后再迭代。
