# Embedding 路由纠正：万星词元（OpenRouter `Qwen/Qwen3-Embedding-8B`）实测可用

> 日期：2027-01-02（CST）｜触发：用户质疑「Embedding 为什么用 SiliconFlow 的 key，不是应该走 OpenRouter 的 embedding 模型吗，万星词元之前不是已处理了吗」。
> 结论：**用户记忆正确**。生产万星词元（`cheap` 集群 `sub2api`）已有两个正在真实承载流量的 embedding 分组，模型为 `Qwen/Qwen3-Embedding-8B`，上游账号 `base_url` 全是 `https://openrouter.ai/api/v1`。此前报告里的 SiliconFlow 401 来自 2026-09 遗留的手工 `law-rag/embed-api-svc`（0.6B），不是万星词元路径；前一报告把该旧服务的 401 误写成「真实 embedding 不可用」，现纠正。

## 1. 为什么会出现 SiliconFlow 的 key

- `cheap` 集群 `law-rag/embed-api-svc`（deploy 由 `kubectl apply` 手工建、last-applied 里镜像是 `node:22-bookworm-slim`，仓库内无源码/清单出处）的 env 全部来自 secret `embed-api`：
  - `EMBED_API_BASE=https://api.siliconflow.cn/v1`
  - `EMBED_MODEL=Qwen/Qwen3-Embedding-0.6B`
  - `EMBED_API_KEY`：一把已失效的 51 位 key，上游返回 401 `Token is invalid`，pod 处于 CrashLoopBackOff。
- 该 secret 115 天前创建（约 2026-09-10，早于万星词元 embedding 分组的时间）：
  - `groups` id=8 `embedding-interactive` 创建于 2026-10-12；
  - `groups` id=12 `embedding-bulk` 创建于 2026-10-26。
- 所以它不是「选型选了 SiliconFlow、没用 OpenRouter」，而是一个早于词元 embedding 能力的旧手工服务，后来没有迁移；lawbench 自身的 `plan_candidates.py` 默认模型就是 `Qwen/Qwen3-Embedding-8B`、`src/search/embedders.py` 的 gateway 默认 base 就是 `https://router.finddatatech.cloud/v1`，只有 `--embedding-protocol openai` 的凭据当时未提供。

## 2. 万星词元里的 embedding 现状（生产实证，只读查询）

查询方式：`kubectl --context cheap -n sub2api exec -i sub2api-postgres-0 -- … psql -U sub2api -d sub2api`。

| 项 | 值 |
|---|---|
| 分组 | `embedding-interactive` id=8（active）、`embedding-bulk` id=12（active） |
| 组内账号 | id=8 ← accounts 32、48；id=12 ← account 47 |
| 上游 base_url | 32/47/48 的 `credentials_meta.base_url` 全部为 `https://openrouter.ai/api/v1` |
| 近 30 天真实调用 | `Qwen/Qwen3-Embedding-8B`：group 8 = 21,755 次（最近 2027-01-02 11:46:43Z）、group 12 = 3,609 次（最近 11:43:41Z）；合计 25,364 次 |
| 按上游账号分布（近 30 天，同模型） | account 32 = 10,890；account 48 = 10,865；account 47 = 3,609；endpoint 均为 `/v1/embeddings` |

分组不存在「只开 8B」以外的 embedding 模型（近 30 天 usage_logs 中 group 8/12 只有 `Qwen/Qwen3-Embedding-8B`）。

## 3. 专用凭据与实时探测

- 通过词元 admin 端点 `POST /api/v1/admin/users/2/api-keys`（`x-api-key`，不落日志）铸了一把专用键：
  - 名称 `lawbench-embedding`，id=509，user_id=2（`aloadtree@gmail.com`，与 `lawbench-assistant` 同属主），`group_id=8`（`embedding-interactive`），状态 active。
  - 明文 key 仅写入本机 `~/.facet/lawbench-embedding.key`（0600），并写入 `cheap` 集群 `law-bench` namespace 的 secret `lawbench-embedding-gateway`（key 名 `LIBRARY_EMBED_GATEWAY_KEY`）；本报告与仓库内不出现明文。
- 实时探测（2027-01-02 CST）：

```
POST https://router.finddatatech.cloud/v1/embeddings
Authorization: Bearer <~/.facet/lawbench-embedding.key>
{"model":"Qwen/Qwen3-Embedding-8B","input":["合同解除的条件包括哪些？"],"dimensions":1024}
→ HTTP 200
→ model=Qwen/Qwen3-Embedding-8B, dims=1024, L2 norm=1.0, provider=DeepInfra（OpenRouter 路由到的实际推理方）, usage.prompt_tokens=8
```

## 4. 用真实向量跑通候选召回（此前被 401 阻塞的验证）

用刚铸的万星词元键跑真实 `scripts/plan_candidates.py`（命令不写 key 明文，从 `~/.facet/lawbench-embedding.key` 注入环境变量）：

```
export LIBRARY_EMBED_GATEWAY_KEY=$(cat ~/.facet/lawbench-embedding.key)
python3 scripts/plan_candidates.py \
  --abilities-dir ~/finddata/paas-task-plan-wt/abilities \
  --model-pack domains/law-workbench/model-pack.yaml \
  --goal "审查这份采购合同的付款、违约和交付条款，输出风险清单和修改建议" \
  --sources rule,embedding \
  --embedding-endpoint https://router.finddatatech.cloud/v1/embeddings \
  --embedding-model Qwen/Qwen3-Embedding-8B --embedding-dimensions 1024 \
  --top-k 10 --out reports/2027-01-02-plan-candidate-embedding-wanxing-live.json
```

结果（落盘 `reports/2027-01-02-plan-candidate-embedding-wanxing-live.json`）：

- `ok=true`, `candidate_count=9`, `eligible_catalog_count=9`（law-workbench model pack 范围）
- `catalog.embedding = {enabled: true, used: true, model: "Qwen/Qwen3-Embedding-8B", dimensions: 1024, reason: null}`
- `source_counts = {rule: 2, embedding: 7}`（`source_generated_counts = {rule: 3, embedding: 9}`）
- 排名前 5：`contract-review`（rule）、`matter-workspace`（embedding）、`litigation-docs`（rule）、`legal-selfhelp`（embedding）、`legal-research`（embedding）
- 仍是**合成提示词 smoke，不是 recall 评测**，不能当训练标签；但它证明此前卡住的真实 Qwen3-Embedding 向量链路已走通（且走的是万星词元 → OpenRouter 账号）。

## 5. 旧 `law-rag/embed-api-svc`（0.6B）为什么不能直接改指词元

- 词元 embedding 分组实测不支持 0.6B：带同一把 key 请求 `Qwen/Qwen3-Embedding-0.6B`（含小写写法）返回 `HTTP 404 model_not_found: Model "Qwen/Qwen3-Embedding-0.6B" is not supported by any configured account in this group`。
- `law-rag` 的 Qdrant 法律语料（364,916 chunks）现有向量是 0.6B 1024 维空间；`src/search/embedders.py` 明确记录 0.6B 与 8B(dims=1024) 是两个不同向量空间，直接换模型会造成静默降质，因此**不能**只改 env 把 embed-api-svc 指到 8B。
- 可选路径（未擅自执行整库迁移）：
  1. **推荐**：用万星词元 8B（`dimensions=1024`）重嵌 Qdrant 法律语料，更新 library 的 `embedding_model` 并切到 gateway，彻底去掉 0.6B/SiliconFlow 依赖（按探测价 8 token = $8e-8 估算，成本很小，但属于数据迁移，需要专门跑一次重嵌与校验）。
  2. 若短期只想恢复旧 0.6B 服务：需要一把有效的 SiliconFlow key 替换 secret `embed-api`（本机与集群均没有可用的新 key）。
