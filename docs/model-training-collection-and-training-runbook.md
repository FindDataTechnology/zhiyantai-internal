# 模型训练数据采集与训练 Runbook（硬件到位前准备版）

> 2027-01-02。配套 `docs/model-training-task-plan-decision.md` 与 `docs/ability-system-blueprint.md`。目标：在 Ability 体系尚未完全定型、GPU 尚未到位的阶段，把所有不依赖硬件的前置工作、数据采集口径、训练流程和失败预案准备好；硬件到位后直接执行，不返工。

## 1. 先明确当前状态

- 17 个领域 `0 ready`；真实可用的带 Ability 运行时样本很少（最近一次导出中 ability_count>0 的只有 28 条）；
- 已有 `execution.gate_review`、`spawn.outcome_prediction`、`work.run_outcome`、`team.composition` 等决策点的 CPU 基线与真实证据；
- 已有 `spawn_exporter` 输出的 `observed_runtime` 上下文：任务 prompt/acceptance、pack、执行证据、逐轮 transcript 与 tool_events（有界裁剪）；
- **当前瓶颈不是 GPU，而是候选集/方案级事件与稳定标签不足。**

因此硬件到位前的目标是：把数据契约、采集、候选集、CPU 基线、评测门和训练脚本验证全部做完；硬件到位后只做“数据过门禁后的搜索与训练”。

## 2. 数据采集口径

### 2.1 必须采集的事件

核心事件为 `task_plan_event/1`（完整 schema 见任务—方案决策设计文档）。落地时拆成两段写入，保证不泄漏：

1. **决策前段**：写入 `task`、`catalog_snapshot`、`candidates`、`decision`（选中方案、选择来源、模型分数、置信度、fallback flag）；
2. **结果段**：执行结束/验收结束追加 `execution`、`verification`、`measurements`、`attribution`。

即使当前没有模型选 Ability，也必须先采候选集：

- 规则/目录匹配的候选；
- orchestrator 实际挂载的 Ability；
- 若候选生成器尚未上线，至少记录 `candidate_source=uninstrumented` 与从目录按 domain/tags 查出的候选快照（可为空，但不能不记原因）；
- 每个候选都带 `ability_id@version`、`plan_hash`、`generation_source`、`eligible`。

### 2.2 标签来源

| 标签来源 | 用途 | 是否可训练 |
|---|---|---|
| 确定性 verifier / work_verdict | 主训练标签：pass/fail、验收失败项 | 是（gold 级） |
| 人工/专家复核 | 语义分歧、verification_unknown、主动学习样本 | 是（gold） |
| `ai_reviewer` | 候选标签，需记录模型/提示版本与证据 | 仅 silver，需抽检与披露 |
| `machine_self_eval` | 失败分析、对比 | 否，禁止进入训练真值 |
| `observed_runtime` 转录/工具事件 | 特征与失败分析，有界裁剪 | 作为特征/分析，不直接当标签 |
| synthetic | 流水线/训练器测试 | 否，不得作为真实覆盖或上线证据 |

### 2.3 运行采集节奏

- **在线写入**：FACET spawn/chat/work/tide 路径写事件到共享 PG / facts 账本；append-only；
- **小时级采集**：沿用现有 `bench-obs` 小时级 LaunchAgent 采集链路，新增事件类型/导出前校验；
- **日/周导出**：按 tenant/domain 导出 `task_plan_events` 与 `dataset_manifest`，记录缺失字段与覆盖缺口；
- **脱敏与边界**：prompt/transcript 按 `observed_runtime` 规则有界裁剪；密钥、个人身份、合同原文等按现有脱敏策略处理；不把完整私有文档写入训练默认发布包。

## 3. 数据质量检查与门禁

每次导出生成 `dataset_manifest` 并跑检查：

- [ ] schema 校验通过，`event_id` 唯一，时间/tenant/domain 可追溯；
- [ ] 决策前字段不含 result/verdict/label/outcome 类泄漏；
- [ ] 候选集非空或明确记录空原因；`plan_hash` 可重算；
- [ ] 切分按 `split_group=task:<task_id>` 分组；同一任务/模板族不跨 split；
- [ ] 统计每个 domain / decision point / ability 的样本数、正负类分布、失败原因分布；
- [ ] 统计 `oracle recall@K`：已标注结果里 pass 的方案是否在候选集里；
- [ ] 标记数据缺口：`coverage_gap`、`candidate_recall_error`、`selection_error`、`execution_error`、`environment_error`、`verification_unknown`；
- [ ] 排除非生产任务（如 smoke/dogfood 前缀任务）与 synthetic；
- [ ] 冻结 test split 之前不改动；每次评测记录数据 manifest hash。

### 晋升门禁（建议，不是现状）

- plan 级有标签样本 ≥200 条；失败类 ≥20 条；至少跨 2 个 harness / 上下文组；
- 冻结 held-out test 非空，且 train/validation/test 都有两类样本；
- 数据门禁通过不等于可上线：还须过校准、选择性风险、基线对比与 shadow 评测；
- 未达门禁时只允许 CPU 基线/synthetic 链路测试，禁止宣称生产模型。

## 4. 训练流程（硬件到位后按此执行）

### Step 0：数据冻结

```text
export task_plan_events → build-plan-dataset → dataset_manifest (hash) → frozen splits
```

没有 manifest hash 不进入训练。

### Step 1：基线与候选召回

- 先用规则/目录候选 + CPU 校准模型（可复用 `src/bench/obs/decision_model.py` 的特征、Platt 校准、选择性预测）；
- 同步评估候选生成 `oracle recall@K`；召回率上不去时优化目录/标签/模板/图搜索，不先换大模型；
- 产出离线报告：候选召回、准确率、Brier/ECE、覆盖率—接受准确率、失败召回、延迟/成本。

### Step 2：Qwen3-8B 领域 LoRA（默认训练档）

- 仅在目标领域数据过门禁、且 CPU/规则基线明显不够时进行；
- 沿用 Qwen3 ChatML 模板与 `scripts/finetune/train_sft.py` 的 assistant-span-only loss、只存 adapter；
- 序列长度按实测（`inspect_sft_lengths.py`），不猜；`train_sft.py verify` 必须先通过；
- 每个领域独立 adapter，默认独立路由；不把多个领域合并训练；
- 先做 24–48GB 卡上的显存 smoke（seq 4096、batch 1 + gradient accumulation），记录真实峰值；再决定最终 batch/epochs。

### Step 3：Qwen3.8-27B 重型档（按需）

- 只给高价值、需要长文判决/起草/复杂推理的领域；
- 沿用已有 legal Judge-C / Drafter-A 配方与已验证的 80GB 级 GPU；
- 训练/评测必须与 base、规则、LLM 兜底同台对比；
- 不把 27B 用于日常 ability 选择。

### Step 4：校准、策略评测、发布

- 校准只在 validation/calibration split 拟合；test 冻结；
- 输出：`pass_prob`、`p95_latency`、`cost`、`fallback_required`；
- 评估选择性风险曲线（覆盖率 vs 接受准确率、失败类召回）、成本、延迟、兜底率；
- 发布顺序：shadow → assist → 低风险 auto；保留一键回滚；高风险永不自动。

## 5. 拆分与防泄漏协议

- 主分组：`task_id`；必要时加时间切分（避免用未来数据训练过去模型）；
- 相似模板/合同类型归入同一组或按模板族切分，避免近重复样本跨 split；
- 任何 prompt 特征不得包含最终 verdict、outcome、失败原因等结果字段；
- 训练集、校准集、test 集的数据 manifest、catalog snapshot digest、split 规则全部写入模型卡；
- 报告必须同时给 majority/规则/base 基线，以及每类样本数和失败召回；只报总体 accuracy 不允许发布。

## 6. 模型注册与可复现

每个模型/ adapter 的模型卡至少包含：

- base model 名称与精确 revision、tokenizer/chat template 版本；
- 训练数据 manifest hash、split hash、catalog snapshot digest；
- 训练脚本 commit、超参（seq、lr、epochs、batch、quantization）、随机种子；
- 评测报告路径与指标（含失败召回、校准、覆盖率、成本/延迟）；
- 产物路径与 sha256、训练耗时、峰值显存；
- 适用边界、已知失败模式、禁用的风险场景与回滚版本。

## 7. 预案：Ability 体系还会变怎么办

| 情况 | 预案 |
|---|---|
| Ability ID/分类法尚未定稿 | 先记录 manifest 原始字段 + catalog snapshot digest；模型特征用快照生成，不依赖固定领域枚举 |
| 目录里还没有正式 Ability，但已有真实任务执行 | 记录 orchestrator 实际挂载集与 `candidate_source=uninstrumented`；结果仍可进入 outcome 数据，但暂不能训练 ability 选择器 |
| Ability 改名/拆并 | 通过 `alias_of`/迁移记录映射；旧事件保留原 ID；新快照重算 embedding 后重新评测召回 |
| 新任务没有候选方案 | 记空候选集与原因，归入 `coverage_gap`；由 LLM 兜底并记录兜底方案，不伪造候选 |
| 数据未达门禁 | 只跑 CPU 基线、shadow 评测、数据补齐；不训练大模型 |
| 无 GPU | 继续 Phase 0/1：事件账本、候选集、数据集、CPU 模型、评测脚本、训练配置 dry-run/`verify`（只需 tokenizer 的步骤） |
| 模型在线上退化或失败类召回不足 | 熔断回退到规则/LLM 兜底；保留旧版本；重训前先查漂移与归因 |
| 27B 显存不够/租不到 80GB 卡 | 暂不自托管 27B，重型兜底走外部 API 或仅保留已有 adapter 推理；不降低精度硬跑 |
| 合成数据看起来能用 | 仅用于测试流水线，显式标 `synthetic/experimental_only`，不进入生产门禁或真实覆盖报告 |

## 8. 硬件到位前的准备清单

### 必须完成（不依赖 GPU）

- [x] 冻结 `facet.ability/1` 稳定字段与 catalog snapshot 格式（见 ability-system blueprint）；并落地 domain owner registry、显式 permissions、verification_policy 三档与高风险人工审（platform `9b46db9f6a`，2027-01-02）；
- [x] 落地 `task_plan_event/1` 校验器与测试（`src/bench/model_flywheel/task_plan.py`、`tests/test_task_plan_event.py`，2027-01-02）；
- [x] 在 `facet work declare`（source=`facet.work`）与 Tide goal loop（source=`tide.sprint`）写入 `task_plan_event/1` 决策快照；spawn 沿用已声明快照，`facet work task-plan-events` 导出 JSONL（platform `74c85cd23b`，2027-01-02）；
- [x] FACET chat 路径记录候选集：带 pack 的 chat 走 `lib/chat-task-plan.js` 把 pack capability atoms 装配为 capability-set 并写 `task_plan_event/1`（source=`facet.chat`）；无 pack / 无能力原子时也写一条诚实的 `uninstrumented` 决策快照（空候选、`fallback_required=true`、`catalog_snapshot.candidate_source=uninstrumented`、`capture_reason=no_pack|no_capability_atoms`），不再静默跳过；仅无 work store / 空 prompt / 无 task_id 仍显式 skipped；platform `9b46db9f6a`（2027-01-02）+ `ee92235bb7`（2027-01-02 裸 chat 采集修复）；
- [x] 写 `export-plan-events` / `build-plan-dataset` / `dataset_manifest`（`src/bench/model_flywheel/plan_exporter.py`、`scripts/plan_exporter.py`，2027-01-02）；
- [x] 落 CPU 基线 scorer 与 shadow 推理（`src/bench/model_flywheel/plan_shadow.py`，纯 Python 哈希特征逻辑回归，仅 shadow/离线；未接线上推理）；
- [x] 评测脚本：候选 recall@K、校准 Brier/ECE、覆盖率—接受准确率、失败召回、成本/延迟（`src/bench/model_flywheel/plan_eval.py`、`scripts/plan_eval.py`、`tests/test_plan_eval.py`，2027-01-02；方法 caveat 见报告）；
- [x] 规则/目录候选召回生成器基线：`src/bench/model_flywheel/plan_candidates.py` + `scripts/plan_candidates.py` + `tests/test_plan_candidates.py`（BM25 中英词法 + 精确名称加权；按领域 model pack 的 abilities 列表限定范围；输出 `task_plan_event/1` 候选结构，`generation_source=rule`，`plan_hash` 可重算；2027-01-02；合成 smoke 见 `reports/2027-01-02-plan-candidate-generator-smoke.{json,md}`；离线评测入口 `scripts/plan_candidate_eval.py` 统计覆盖率与已观测 pass 方案 recall@K，单/多能力分开披露）；
- [x] 历史模板召回 + 能力共现图搜索（2027-01-02）：`plan_candidates.py` 新增 `template`（pass `plan_examples.jsonl` 的模板文本 TF-IDF cosine，保留多能力方案）与 `graph_search`（pass 模板能力共现图从 rule seed 扩展 2 能力组合）两源，轮转合并去重、来源计数、缺历史时如实为空；离线评测新增 leave-one-out 回放（排除当前样本自身模板防泄漏），按来源与单/多能力分桶披露；Qwen3-Embedding 与真实数据集 oracle recall@K 仍待接；
- [x] Embedding 召回源 HTTP 接线（2027-01-02）：新增 `src/bench/model_flywheel/plan_embedding.py`（stdlib `openai`/`local` 两种协议、批量、`dimensions` 固定、响应校验、密钥走 env 不落盘）+ `plan_candidates.py`/`plan_candidate_eval.py` 的 `--embedding-endpoint/--embedding-model/--embedding-protocol/--embedding-dimensions/--min-embedding-score`；无 embedder/失败时如实 `embedding_unavailable`/`embedding_failed:...` 并 `embedding_used=false`；已用本地 HTTP stub 跑通 CLI 与 leave-one-out 评测（`tests/test_plan_candidates.py` 41 项含相关 5 项通过）。真实 Qwen3-Embedding 调用已跑通（2027-01-02 晚纠正：走万星词元 gateway `router.finddatatech.cloud/v1` + OpenRouter 上游 `Qwen/Qwen3-Embedding-8B` dims=1024，专用键 `lawbench-embedding`；见 `reports/2027-01-02-embedding-route-wanxing-openrouter-verification.md`，旧 `law-rag` SiliconFlow 0.6B 服务是 2026-09 遗留、不能直接改指词元 8B）；
- [x] 准备 `train_sft.py verify --fixture`（无需下载 tokenizer 的合成 fixture）与 pytest（`scripts/finetune/train_sft.py`、`tests/test_train_sft_fixture.py`，2027-01-02）；
- [x] 写 8B/27B 训练配置模板、硬件 smoke 清单、模型卡/回滚清单（`scripts/finetune/configs/qwen3-8b-qlora.json`、`scripts/finetune/configs/qwen3.8-27b-qlora.json`、`docs/model-training-model-card-and-rollback.md`，2027-01-02）；
- [x] 写自动采集/导出/告警的 launchd/systemd 运行手册（`docs/model-training-host-runbook.md`、`scripts/finetune/deploy/*`、`scripts/finetune/run_flywheel_cycle.sh`，2027-01-02；systemd 模板已在 Linux systemd 249 做静态 verify，未在 GPU 宿主机实装）；
- [x] 领域 `model-pack.yaml` 能力针脚与真实运行时快照对齐（`sync-pack-abilities`，2027-01-02：4 个 pack 更新 15 条版本/digest、补入 8 个缺失能力，结构性能力缺口清零；见 `docs/model-flywheel.md` §7.3.2 与 `reports/2027-01-02-domain-pack-ability-sync.{json,md}`）；
- [x] 生成当前能力目录盘点、三边对账与 `coverage_gap` backlog（`reports/2027-01-02-ability-inventory.{json,md}` + `reports/2027-01-02-ability-catalog-reconciliation.{json,md}` + `reports/2027-01-02-ability-manifest-backfill.{json,md}`：104 manifests / 73 catalog 全覆盖 / known 104；catalog-only 0；owner/permissions/verifier/contract 缺口均 0（deterministic 27 / manual 76 / unknown 1 已弃用；published_candidate 102 / deprecated 2）；7 个高风险已按用户委托完成代理复核（approved 7 / required 0）；40 个 catalog-only 已补 25 live 恢复 + 6 pack skills + 9 board-ops）。

### 硬件到位后立刻做（按顺序）

- [ ] 跑一次 8B QLoRA 显存 smoke（24–48GB 卡，记录峰值；若 OOM 降 batch/seq 或换卡）；
- [ ] 跑一次 27B 只读推理 smoke（4bit 18.5GB 量级，记录长上下文峰值）；
- [ ] 用真实过门禁数据集训练首个 8B 领域 adapter；
- [ ] 冻结 eval 集上对比 base/规则/CPU/8B/LLM；
- [ ] shadow 上线，收集真实推荐与采纳/结果，再决定是否 assist/auto。

## 9. 现在的最短行动路径

1. 先做 **P0 数据契约 + 采集**：事件 schema、catalog snapshot、候选集日志、导出器；
2. 再做 **P1 CPU 基线与 shadow 评测**：没有 GPU 也能证明候选召回/校准/回退链路；
3. 用真实数据检查 17 个领域的覆盖缺口与 `coverage_gap`，反推能力建设优先级；
4. 数据过门禁且硬件到位后，才进 8B LoRA / 27B 重型档训练；
5. 任何阶段都不使用 synthetic/machine_self_eval 冒充真实效果，不提前 merge adapter。

## 10. 相关文档

- `docs/model-training-task-plan-decision.md`：任务—方案决策系统完整设计；
- `docs/ability-system-blueprint.md`：能力体系稳定内核与演进规则；
- `docs/model-flywheel.md`：现有运行时采集、语义验证器与覆盖门禁；
- `docs/model-training-decision-model.md`：CPU 决策模型实测与边界；
- `docs/model-training-cpu-loop.md`：CPU-first 训练/评测/注册闭环；
- `docs/finetune-data.md`：Qwen3 SFT/QLoRA 数据、训练与 A/B 评测记录。
