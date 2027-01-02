# 模型飞轮宿主机运行手册（launchd / systemd）

本手册覆盖 GPU 到位前后都可运行的周期任务：采集导出（`plan_exporter.py export`）→ 数据集门禁（`dataset`）→ CPU shadow（`shadow`）→ 盘点/对账（`ability_inventory.py` + `reconcile_ability_catalog.py`）→ 告警。GPU 到位后，把训练命令加入同一调度节奏，但先跑 `train_sft.py verify --fixture` 与显存 smoke。

## 0. 环境变量与目录

```bash
export FACET_REPO=/Users/chengsishi/finddata/law-bench-internal-flywheel-wt
export FACET_PY=/Users/chengsishi/finddata/law-bench-internal/.venv/bin/python
export FACET_WORK_STORE_URL='postgres://...'   # FACET work store（facet work task-plan-events 使用）
export FACET_PLATFORM=/Users/chengsishi/finddata/paas-task-plan-wt
export FACET_PACKS=/tmp/fleet-packs-origin-main
export FACET_REPORTS=/Users/chengsishi/finddata/model-flywheel-reports
mkdir -p "$FACET_REPORTS"
```

> 禁止在日志/模型卡中打印 `FACET_WORK_STORE_URL` 或 token；使用用户级环境文件（chmod 600）加载。

## 1. 每轮固定顺序（在 `$FACET_REPO` 下）

```bash
# 1) 导出 work-store 里的 task_plan 事件（JSONL）
facet work task-plan-events --out "$FACET_REPORTS/plan-events-$(date +%F).jsonl"

# 2) 校验 + 拆决策/结果
$FACET_PY scripts/plan_exporter.py export \
  --events "$FACET_REPORTS/plan-events-$(date +%F).jsonl" \
  --out "$FACET_REPORTS/export-$(date +%F)"

# 3) 建数据集并看门禁（未 ready 只允许 shadow/CPU，不得启动 GPU 训练）
$FACET_PY scripts/plan_exporter.py dataset \
  --export-dir "$FACET_REPORTS/export-$(date +%F)" \
  --out "$FACET_REPORTS/dataset-$(date +%F)"

# 4) CPU shadow 基线（仅离线/shadow，不参与线上决策）
$FACET_PY scripts/plan_exporter.py shadow \
  --dataset-dir "$FACET_REPORTS/dataset-$(date +%F)" \
  --out "$FACET_REPORTS/shadow-$(date +%F)"

# 4b) 离线评测（校准/覆盖率/失败召回/成本延迟；无 model 时只算 logged-order recall）
$FACET_PY scripts/plan_eval.py \
  --dataset-dir "$FACET_REPORTS/dataset-$(date +%F)" \
  --model "$FACET_REPORTS/shadow-$(date +%F)/model.json" \
  --out "$FACET_REPORTS/eval-$(date +%F)"

# 4c) 领域 pack 能力针脚同步（有新的 bench-obs ability 导出时；先不加 --write 审阅 diff）
$FACET_PY scripts/model_flywheel.py sync-pack-abilities \
  --catalog domains/flywheel-catalog.yaml \
  --snapshot /path/to/ability_snapshots.jsonl \
  --out-root "$FACET_REPO" --write

# 5) 盘点与 catalog 对账
$FACET_PY scripts/ability_inventory.py \
  --src "$FACET_PLATFORM/abilities" \
  --extra-dir "$FACET_PLATFORM/docs/ability-portfolio/ability-manifests" \
  --catalog-json "$FACET_PLATFORM/web/public/domains.json" \
  --domain-owners "$FACET_PLATFORM/abilities/domain-owners.json" \
  --contract-policy "$FACET_PLATFORM/docs/ability-portfolio/ability-contract-policy.json" \
  --packs-src "$FACET_PACKS" \
  --out-json "$FACET_REPORTS/inventory-$(date +%F).json" \
  --out-md "$FACET_REPORTS/inventory-$(date +%F).md"
$FACET_PY scripts/reconcile_ability_catalog.py \
  --inventory "$FACET_REPORTS/inventory-$(date +%F).json" \
  --api-base https://facet.finddatatech.cloud \
  --out-json "$FACET_REPORTS/reconcile-$(date +%F).json" \
  --out-md "$FACET_REPORTS/reconcile-$(date +%F).md"
```

门禁行为：`dataset` 的 manifest `gate.ready=false` 时只允许 CPU shadow 与评测准备；`reconcile` 出现 `live_published_missing_manifest` / `consumer_referenced_missing_manifest` 时责任人补 manifest 或从 catalog 移除，不自动造空壳；`inventory` 的 `owner_review_required` 通知领域 owner 人工审。

## 2. macOS launchd 模板

模板文件：`scripts/finetune/deploy/com.finddata.facet-model-flywheel.plist`。安装（用户级）：

```bash
mkdir -p ~/Library/LaunchAgents ~/Library/Logs/facet-model-flywheel
cp scripts/finetune/deploy/com.finddata.facet-model-flywheel.plist ~/Library/LaunchAgents/
# 编辑其中的 FACET_* 路径/URL（不要提交真实凭据）
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.finddata.facet-model-flywheel.plist
launchctl kickstart -k gui/$(id -u)/com.finddata.facet-model-flywheel
launchctl print gui/$(id -u)/com.finddata.facet-model-flywheel | head -40
```

卸载/停用：`launchctl bootout gui/$(id -u)/com.finddata.facet-model-flywheel`。
日志：`~/Library/Logs/facet-model-flywheel/stdout.log` / `stderr.log`。

## 3. Linux systemd 模板

模板文件：`scripts/finetune/deploy/facet-model-flywheel.service` 与 `.timer`。安装（用户级或系统级，按宿主机权限）：

```bash
sudo cp scripts/finetune/deploy/facet-model-flywheel.service /etc/systemd/system/
sudo cp scripts/finetune/deploy/facet-model-flywheel.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now facet-model-flywheel.timer
systemctl list-timers facet-model-flywheel.timer
journalctl -u facet-model-flywheel.service -n 80 --no-pager
```

停用：`sudo systemctl disable --now facet-model-flywheel.timer`。
注意：`ExecStart` 里的用户、路径必须按 GPU 宿主机实际账号修改；未在 Linux 实机验证前，只能算模板，不得声称已上线。
静态校验（2027-01-02，Ubuntu / systemd 249）：`systemd-analyze verify` 对 `.service` + `.timer` 退出 0，`systemd-analyze calendar '*-*-* 03:20:00'` 可解析（下一次 2027-01-03 03:20 +08）；这验证的是 unit 语法与日历表达式，不代表 GPU 宿主机上已安装或跑过。

## 4. GPU 训练接入（到位后）

```bash
# 数据管线离线自检（不下载 tokenizer）
$FACET_PY scripts/finetune/train_sft.py verify --fixture

# 真实 verify（需要能拉取 Qwen tokenizer）
$FACET_PY scripts/finetune/train_sft.py verify --leg all --tokenizer Qwen/Qwen3-8B

# 8B QLoRA smoke：按 config 模板运行，记录峰值显存与 gpu-hours
$FACET_PY scripts/finetune/train_sft.py --help
```

2027-01-02 无 GPU 环境预检：用 `HF_ENDPOINT=https://hf-mirror.com` 在临时 venv（transformers 5.27.1 + jinja2，无 PyTorch）成功加载 `Qwen/Qwen3-8B` tokenizer（vocab=151669）；随后 `verify --leg all` 在读取 `data/finetune/sft/judge_c_train.jsonl` 时报告 `no records ... — run export_sft_dataset.py all first`。另用真实 Qwen3 tokenizer 跑 `--fixture` 同款 3 条记录（judge_c / drafter_a × train/val）：全部 kept=3，`mask_mismatch=0`、`mask_shape_bad=0`。也就是说 tokenizer 与 loss-mask 通道已验证，真实 leg 校验必须等真实数据导出并通过门禁后再跑；当前 `--fixture` 通过只证明数据管线与 loss mask 逻辑。

训练前必须完成：8B QLoRA 24–48GB 卡 smoke、27B 4bit 只读推理 smoke、过门禁数据集冻结、模型卡与回滚清单填写。任何一项为 `not_run` 时不进入训练。

## 5. 告警规则（最小集）

- `export` 退出码非 0（存在 rejected event）→ 通知数据 owner；
- `dataset` `gate.ready=false` 且目标 domain 样本连续 2 天下滑 → 通知领域 owner；
- `reconcile` 新增 `live_published_missing_manifest` 或 `consumer_referenced_missing_manifest` → 通知对应领域 owner；
- `inventory` `missing_domain_owner > 0` → 阻塞该 domain 的新训练；`owner_review_required` 未批准 → 高风险 ability 不进入 auto；
- GPU 训练任务非 0 退出或峰值显存超过卡容量 90% → 自动停用该任务并保留日志。
