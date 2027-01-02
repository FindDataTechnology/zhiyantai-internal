# task_plan 采集上线实证 + Embedding 源接线（2027-01-02）

> 范围：GPU/硬件之外的本轮收尾。事实均来自 2027-01-02 晚些时候的集群/仓内实证；未伪造真实数据集或真实 Qwen3-Embedding 结果。

## 1. 生产 facet 已带候选模块运行

- 线上 `fd-prod/facet` 镜像：`ccr.ccs.tencentyun.com/finddata/zhiyantai-facet:facet-4019d9a`（`facet` deployment revision 753→754；并行发布已滚到 `facet-4019d9a`）。
- pod 内实证：`/app/lib/chat-task-plan.js` 已导入并调用 `buildRuleCandidatesForTask`，`/app/lib/task-plan-candidates.js` 在位。
- 该镜像对应的 platform 源提交包含 `9d2c13597f`（`feat(task-plan): record ranked rule candidates in decision snapshots`）。

## 2. 生产启用 FACET_WORK_STORE_URL 并实证写入

- 根因：此前 `fd-prod/facet` 未配置 `FACET_WORK_STORE_URL`/`FACET_ROOT`，`facet chat` 的 `task_plan_event/1` 采集会返回 `skipped: no_work_store`。
- 变更：`fd-infra-deploy` GitHub `origin/main` 与 Gitee `main` 同时快进提交 `47e1f80f`（`deploy(facet): enable FACET_WORK_STORE_URL for task_plan_event capture`），新增 env `FACET_WORK_STORE_URL` 引用 `facet-pg-env` 的 `FACET_PG_URI`（复用 `facet` 角色 + `facet` 库，符合单 PG 实例逻辑隔离原则）。
- ArgoCD `all-services-prod` 同步成功（revision `47e1f80f`），`fd-prod/facet` deployment revision 754，pod 重新就绪；`/api/health` 200。
- pod 内普通 `node` 脚本实证（注意：探针脚本曾用 `node --input-type=module -e` 导致 worker 继承 `--input-type` 报错，被 `pg-wire` 静默吞掉后误报 `PG_TIMEOUT`；改成落 `.mjs` 文件普通 `node` 执行后正常）：
  - `openChatWorkStore(process.env)` → `opened:true, backend:"postgres", path:"postgresql://facet:***@10.43.52.25:5432/facet"`，`ledgerNow()` 正常返回，`work_*` 表初始化完成，`task_plan` 行数 0。
  - 生产库真实写入探针（`recordChatTaskPlanEvent`，2-capability pack，prompt「来了一个新需求，帮我派任务」）→ `skipped:null, persisted:true, candidateCount:3, selectorSource:"rule"`；`listRecords("task_plan")` 读到 1 行 `task_plan_event/1`、3 个候选（rule 单能力/两能力组合）。
  - 探针随后从 `work_records` 删除并复核，生产库恢复干净（无伪造训练样本残留）。
- 导出链路复核实证（同日稍晚）：`FACET_ROOT=/tmp/facet-capture-verify FACET_WORK_STORE_BACKEND=sqlite FACET_ALLOW_LOCAL_WORK_STORE=1 node facet/cli/facet.js work task-plan-events --out /tmp/facet-capture-verify/task-plan-events.jsonl` 导出 3 条；`scripts/plan_exporter.py export` 输出 `valid_events=3 with_outcome=0 rejected=0`，随后 `dataset` 输出 `example_count=0 labeled_count=0 ready=false`（决策前快照可导出，但缺 verification/outcome 标签，符合门禁设计，不能生成有监督样本）。
- 当前计数复核：生产 `fd-prod/facet` 的 `task_plan` 仍为 0 行；本机 Tide dispatch 环境配置的 `facet_work?schema=fleet`（`~/.facet` 下 LaunchAgent）`task_plan` 也为 0 行；本机 `/opt/homebrew/bin/facet`（0.5.11）已含 `captureChatTaskPlan` 代码。说明真实 pack-bound 对话流量还没发生或未经过 `facet chat --pack`，不是采集开关缺失。
- 真实 CLI 采集路径也做了本地端到端实证（2027-01-02，临时 `FACET_ROOT=/tmp/facet-capture-verify`、`FACET_ALLOW_LOCAL_WORK_STORE=1`、临时 pack 带 `capabilities[{id:triage,triggers:[任务分诊]}]`）：运行 `node facet/cli/facet.js chat --prompt "请帮我做任务分诊" --pack ... --json`，在模型回合超时前已由 CLI 真实调用 `recordChatTaskPlanEvent` 并写入 `work.sqlite` 的 `records(kind=task_plan)`：`task_plan_event/1`、`source=facet.chat`、`domain=chat`、goal「请帮我做任务分诊」、`candidates` 1 个（`generation_source=rule`）、`decision.plan_id=p_d87599363edf`、`fallback_required=false`。该条只是运维探针，不作为训练样本，也不替代真实数据。
- 仍未产出真实 `task_plan_event` 数据集：需要真实 chat 决策持续发生（或运行真实 pack 的 `facet chat` CLI）；采集配置与读写路径已就绪，但生产 facet 精简镜像内 CLI 依赖的 `/app/agent-runner/harness/acp.js` 不在镜像中，`facet chat` 只能在装齐 CLI 的运行环境使用。

## 3. 候选召回第四源 `embedding` 接线（lawbench `b064624`）

- 新增 `src/bench/model_flywheel/plan_embedding.py`：stdlib HTTP 客户端，支持 `openai`（`POST /embeddings`，Bearer，`model`，可选 `dimensions`）与 `local`（`POST /embed`，`{"input": [...]}`）两种协议、批量 64、响应向量数量/维度/数值校验，任何异常抛 `EmbeddingClientError`，不伪造向量。
- `plan_candidates.py` 新增 `embedding` 源与 `--embedding-endpoint/--embedding-model/--embedding-protocol/--embedding-api-key/--embedding-dimensions/--min-embedding-score`：任务文本与 Ability 扁平文本（id/name/description/tags/triggers/provides/keywords/contract/presentation）批量 embedding 后按 cosine 排序，`generation_source="embedding"`；无 embedder 时 `embedding_unavailable`，异常时 `embedding_failed:...`，`embedding_used` 仅真实取得合法向量时为 true，`catalog.embedding` 披露 model/dimensions/reason。
- `plan_candidate_eval.py` 新增 `--history-sources` 与同样 embedding flags；leave-one-out 评测可包含 `embedding` 并披露 `history_sources.embedding.rows_used` / `model`。
- 验证：`tests/test_plan_candidates.py` 新增 5 项（cosine 排序、缺 embedder 如实为空、embedder 失败如实披露、本地 HTTP stub 的 OpenAI 协议 + CLI 端到端、LOO embedding 评测），全量 `test_plan_candidates.py + test_task_plan_event.py + test_plan_exporter.py + test_plan_eval.py` 共 41 passed。
- 真实 Qwen3-Embedding 调用未完成：复核 `cheap` 集群 `law-rag/embed-api-svc` 日志，根因是 SiliconFlow 上游返回 401 `Token is invalid`（`secret embed-api` 的 `EMBED_API_KEY` 已失效，`EMBED_MODEL=Qwen/Qwen3-Embedding-0.6B`），pod 启动自检失败进入 `CrashLoopBackOff`；本机也未配置 embedding 凭据。需要换一个有效的 SiliconFlow key（或提供可用 gateway endpoint）才能取得真实向量；代码侧已支持 `--embedding-endpoint ... --embedding-model Qwen/Qwen3-Embedding-8B --embedding-dimensions 1024`（gateway）或 `--embedding-protocol local`（in-cluster `/embed`），拿到凭据后即可跑真实对比。

## 4. 仍待事项

- 真实 `task_plan_event` 数据集 → 首份真实候选 recall@K 报告（需真实运行流量进入 work store）。
- 真实 Qwen3-Embedding 服务/模型调用（依赖可用 embedding endpoint）。
- 训练/GPU 相关（不在本轮范围内）。

## 5. 纠正：真实 ACP 一直在跑，缺的是裸 chat 采集

- 复核进程现场发现 `facet sprint loop` 一直在通过 `facet chat --harness doubao --mode solo --json --work .../pkt-* [--resume ...] --prompt ...` 跑 ACP 会话，但**没有传 `--pack`**；`captureChatTaskPlan` 在无 pack 时直接返回 `skipped: "no_pack"`，所以 `task_plan` 一直为 0。同时这些 Tide 会话写的是本机 `FACET_WORK_STORE_URL=postgres://chengsishi@127.0.0.1:5432/facet_work?schema=fleet`，不是 `fd-prod/facet` 的生产 `facet` 库。
- 修复（platform `ee92235bb7`，gitee main `931064e350..ee92235bb7`）：`buildChatCapabilityAssembly` 在无 pack / 无能力原子时不再 skip，改为调用 `resolveAssembly(catalog=[])` 并写入合法的 `task_plan_event/1`：`catalog_snapshot.ability_count=0`、`ability_count=0`、`candidate_source="uninstrumented"`、`capture_reason="no_pack"|"no_capability_atoms"`、`candidates=[]`、`decision.plan_id=null`、`decision.fallback_required=true`；`facet chat` 的 task_id 优先用 `TIDE_TASK_ID`，否则用 ACP 会话键（`--resume` / `acpSessionId`），同会话多轮落到同一 task_id。
- 验证：平台相关 5 个测试文件 40 tests passed；用 `facet chat`（无 `--pack`）在临时 `FACET_ROOT` 实测写出 1 条 `uninstrumented/no_pack` 事件，`plan_exporter export` 接受 `valid_events=1 rejected=0`。
- 运行中 release 修复：`facet-runtime sync` 因 sprint busy（18 packets running）会延后切换 release，因此把上述 4 个文件热修到当前运行中的 release `d524f8a09023`（原文件备份在 `/tmp/facet-release-d524-backup-20270102`；正式 gitee main 已含修复，后续 sync 切换 release 会自动包含）。
- 真实流量落地（2027-01-02 16:44 CST）：下一次 `facet chat` 子进程启动后，本机 `facet_work?schema=fleet` 的 `task_plan` 从 0 变为 2 行真实 ACP 事件：`source=facet.chat`、`catalog_snapshot.candidate_source=uninstrumented`、`capture_reason=no_pack`、`candidates=[]`、`fallback_required=true`、goal 为工作包 pkt-036/pkt-037 的真实提示词；`facet work task-plan-events --store .../facet_work?schema=fleet` 导出 2 行，`plan_exporter export` 返回 `valid_events=2 with_outcome=0 rejected=0`（仍无 outcome 标签，不能进有监督训练，但真实任务与空候选原因已可审计）。
- 后续：`fd-prod/facet` 生产镜像若要覆盖 web/生产入口的裸 chat，需要把同一 platform commit 重新构建镜像并部署；当前真实 Tide ACP 流量入口在本机 runtime release，已通过热修即时生效。真实候选 recall 仍需要带 pack 的流量或后端为裸 chat 补候选生成器。
