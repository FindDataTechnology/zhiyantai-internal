# legal-research 线上/仓库 manifest 对齐（2027-01-02）

- 问题：canonical 仓库 1.1.2，线上 registry 与 portfolio 快照 1.2.1；线上 manifest 缺 `presentation` 与显式 `verification_policy`。
- 处理：以线上 1.2.1 manifest 为基线合入 canonical 的 `presentation` 与 `verification_policy`，patch 抬到 **1.2.2**（platform `2d44b62bfe`）。
- 发布：`stable` 1.2.2，digest `e06f77a7…`，发布时间 `2027-01-02T06:31:32Z`。
- 线上复核：`/api/abilities/legal-research` latest/stable/manifest=1.2.2，policy/presentation 均存在；`/api/abilities` count=105。
- 发布前备份：`/Users/chengsishi/finddata/ability-registry-backups/2027-01-02-prod-ability-before-legal-research-122.sql`，sha256 `bf55323e…`。
- 保留：`erp-ledger` 仍为线上独有 deprecated 版本，不删除。
