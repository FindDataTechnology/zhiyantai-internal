# CPU-first 真实训练闭环（model-training pack 第 1 项实证）

> 2026-12-30 在 Windows admin 机器 `DESKTOP-F05D818`（Tailscale `100.64.0.5`，`D:\facet-model-training`，无 GPU）跑通。本文件记录真实执行的命令与产物位置；不是契约 fixture。

## 组成

- 训练包：`2026-12-29-ability-v24-ready-package`（5 train / 1 validation / 3 held-out test rows）。
- 真实 CPU trainer：`scripts/finetune/trainer_cpu_logreg.py`
  - 从 `splits/train.jsonl` 读取观测标签 `training_sample.has_tool_events`（是否发生工具调用），只用 prompt 文本做词/中文字符/字符二元组特征。
  - 纯 Python + `math` 从零实现 L2 正则逻辑回归，full-batch 梯度下降 600 步，真实学习 172 个非零权重并写入 `model.json`。
- 真实 held-out evaluator：`scripts/finetune/evaluator_cpu_logreg.py`
  - 读取 `training_run.json` 指向的训练包 `splits/test.jsonl` 标签和冻结 eval set，逐样本推理并写 `accuracy` / `confidence` / `tool_use_probability`。
- 配置样例：`scripts/finetune/cpu_training_config.example.json`、`scripts/finetune/cpu_training_gate.example.json`。
- 闭环命令：`python scripts/bench_obs.py run-training-pipeline`（内部复用 `prepare-training-job → run-training-job → export-eval-set → run-eval → apply-eval-gate`）。

## 复跑命令（Windows admin，PowerShell）

```powershell
$env:PYTHONPATH = 'D:\facet-model-training\pydeps;D:\facet-model-training\repo'
$py = 'C:\Users\Admin\AppData\Local\Programs\Python\Python312\python.exe'
& $py D:\facet-model-training\repo\scripts\bench_obs.py run-training-pipeline `
  --package D:\facet-model-training\package\2026-12-29-ability-v24-ready-package `
  --config D:\facet-model-training\config\training-config.json `
  --eval-set D:\facet-model-training\run\eval-set `
  --trainer-command "C:/Users/Admin/AppData/Local/Programs/Python/Python312/python.exe D:/facet-model-training/scripts/trainer_cpu_logreg.py" `
  --evaluator-command "C:/Users/Admin/AppData/Local/Programs/Python/Python312/python.exe D:/facet-model-training/scripts/evaluator_cpu_logreg.py" `
  --gate D:\facet-model-training\config\gate.json `
  --registry D:\facet-model-training\run\registry `
  --out D:\facet-model-training\run\pipeline
```

注意：`--trainer-command` / `--evaluator-command` 在内部经过 `shlex.split`，Windows 路径请写正斜杠（`C:/...`）。

## 实测结果（2026-12-30）

- pipeline `status = completed`，退出码 0。
- trainer：`mode=command`，exit 0；初始 loss `0.693863` → 最终 `0.016702`；172 个非零权重；train accuracy `1.0`（n=5）、validation accuracy `1.0`（n=1）。
- held-out eval：accuracy `1.0`（3/3，全部真实计算且样本均来自 package test split）。
- gate：`passed=true`（threshold accuracy >= 0.6，min_samples_per_ability=1）。
- adapter：`obs-adapter-b92efbfdf50ac7c9`，digest `b92efbfdf50ac7c989505889e2cdcddce7b6a135c85a8c01ddad5b98df33bd1a`，写入 registry `active.json`；`validate-adapter-registry` / `resolve-active-adapter` 均通过。
- 消费验证：解析 active adapter 后加载 `model.json` 做 3 个探针，无工具 prompt 概率 `0.020239`→0，读取文件 prompt 概率 `0.977148`→1，英文读取 prompt 概率 `0.942453`→1，`all_probes_match=true`。
- 重要声明：这是一个**pilot 规模**（9 行数据）工具使用路由决策模型，用于证明训练/评估/门禁/adapter 注册与消费闭环真实可跑；不代表生产质量模型。权重是真实 float 参数，不是 fixture 哈希；GPU/LoRA 训练不在本次范围。

## 证据位置

- 运行机：`D:\facet-model-training\run\`（pipeline、registry、resolved）
- Mac 归档：`~/finddata/obs-training-exports/2026-12-30-cpu-logreg-real-loop/`
