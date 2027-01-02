# Ability registry 线上同步（2027-01-02）

目标：`https://facet.finddatatech.cloud/api/abilities`（线上 PG `facet`，schema `packs`，`ability_*` 表）。
源：platform `6c15f817ec`（2027-01-02），发布者 `ability-sync-main-20270102`，channel `stable`。

## 结果

| 项 | 同步前 | 同步后 |
|---|---:|---:|
| 线上 abilities | 61 | **105** |
| 线上 deprecated | 1 | 3（`commercial-analysis-pilot`、`erp-ledger`、`meeting-stt`） |
| 仓库 canonical 缺失 | — | **0**（除 1 个 live 更新版本，见下） |

- 计划发布 **102** 个版本：`missing` 44、`newer` 58；全部先通过 `facet ability validate`（0 失败），逐条 `facet ability publish --channel stable` 成功，0 失败 / 0 unchanged。
- 跳过：`browser-control` 1.0.0 与线上一致；`legal-research` 线上 1.2.1 比仓库 canonical（`abilities/legal-research/ability.json` 1.1.2）更新，保留线上版本（portfolio 重复快照 `docs/ability-portfolio/ability-manifests/legal-research.ability.json` 是 1.2.1）。这是已知的 portfolio 重复快照漂移，不覆盖线上。
- 线上多出 1 个 `erp-ledger`（未在 104 个仓库 manifest 中；不删除、不自动造 manifest）。
- 抽检：`content-production-team` 200 / 1.0.0；`model-training-job` 200 / 1.1.1；`meeting-stt` 200 / 2.0.2 deprecated；`commercial-analysis-pilot` 200 / 0.2.0 deprecated。
- 线上 `/api/health` 200。

## 备份与回滚

发布前对 `packs.ability_*` + `packs.abilities` 做了 `pg_dump`：

- 本地备份：`/Users/chengsishi/finddata/ability-registry-backups/2027-01-02-prod-ability-before-sync.sql`（8,114,976 bytes，sha256 `f47e570b472f7efeb74ace1669df96c034f2edb2a236ec839b5d6298cecc5e74`；生成时路径为 `/tmp/prod-ability-backup-20270102.sql`）
- 回滚：以备份恢复 `packs.ability_*` / `packs.abilities`（或对单条 ability 走 channel rollback 到旧稳定版本）。

## 运行时代码面

当前线上 facet Deployment 镜像为 `ccr.ccs.tencentyun.com/finddata/zhiyantai-facet:facet-p5data`；容器内实测：
`/app/lib/chat-task-plan.js`（含 `task_plan_event/1`、`source=facet.chat`）和 `/app/lib/ability-owner-registry.js` 已存在。
`abilities/domain-owners.json`、`docs/ability-portfolio/ability-contract-policy.json` 是治理/盘点文件，不进 runtime 镜像；manifest 已在上述 registry 同步中入库。
