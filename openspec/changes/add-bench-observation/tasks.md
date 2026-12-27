# Tasks

## 1. P0 契约与目录映射（本 change）

- [x] 1.1 编写 `docs/bench-observation-contract.md`：归属/不变量、`bench_obs` 表边界、`obs.fact/v1` 信封、`MetricDefinition`/catalog release、`obs.snapshot/v1` append-only、`eval-verdict-ledger` 桥接、采集健康/重放/重建、分级 trace 与隐私、新域接入、P0–P3 边界
- [x] 1.2 编写 `docs/bench-observation-catalog-map.yaml`：映射 `facet-metric-ontology/v1`（62）、`tide-eval/v2`（日/批字段）、`tide-retro`、legacy `tide_metric_snapshots`、`collab-metric-catalog/v1`（35，available/partial/planned）、`solution-ops/v1`（5 域）与源表盘点/空表缺口/P1–P2 优先级
- [x] 1.3 编写本 change 的 `proposal.md`（frontmatter stories + P0 范围）、`design.md`（D1–D8 决策/风险/迁移/验证）与 `specs/bench-observation/spec.md`
- [x] 1.4 运行 `openspec validate add-bench-observation --strict` 并把结果记入交付说明（结果：`Change 'add-bench-observation' is valid`）
- [x] 1.5 YAML 解析校验 `docs/bench-observation-catalog-map.yaml` 与本 change 文件；核对 `git diff --stat` 仅 docs + openspec（无业务代码/写路径改动）
- [x] 1.6 与 `paas-tide:product-blueprints/bench-observation.yaml`、`paas-tide:openspec/changes/facet-bench-observation-consumer` 做跨仓 story 关系校验（已推 `zhiyantai-internal` origin/main `81261ae`；`node scripts/check-product-blueprint.mjs changes --strict --repo zhiyantai-internal=...` → `✔ strict 通过`）

## 2. 后续 change（不在本 change 实现）

- [x] 2.1 P1 `bench-observation-runtime`：`bench_obs` 库/role + 幂等 DDL、契约校验器、collector runtime/health/checkpoint/rebuild、`/api/v1/obs/*` + MCP、Tide 30 天回填与实时双跑对拍、契约层已落 `openspec/changes/bench-observation-runtime/` 与 `docs/bench-observation-dogfood.md`（FACET 读面开关默认 legacy；线上部署/停写 legacy 见 P3 与 `paas-tide:facet-bench-observation-client`）
- [ ] 2.2 P2 `bench-observation-expand`：collab 35 指标、solution-ops 5 域、平台 host/facet 运维指标、成本/token 与空表补齐；逐域过统一验收门
- [ ] 2.3 P3 `bench-observation-enterprise`：多租户 RLS/保留删除、Agent Context Pack/工具面、旧采集（legacy `tide_metric_snapshots`、请求现算 ops 等）停用归档

## Workflow follow-up

- 归档时把 `specs/bench-observation/spec.md` 合并到 `openspec/specs/bench-observation/spec.md`；P0 契约字段变更须先改 `docs/bench-observation-contract.md` 并评审，再在后续 change 中实现。