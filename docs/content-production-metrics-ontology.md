# 内容制作指标本体（知验台）

通用内容制作团队（`content-production-fleet`）的 22 项监控指标，其机器可读语义真源是知验台
`data-ontology` 模板下的 `content-production-metrics` 域；fleet pack 的 `monitoring.metrics`
与静态监控看板是消费侧投影，不得自行改口径。

## 发布信息（2026-12-27）

- domain：`content-production-metrics`（路径 `data-ontology/content-production-metrics`）
- template：`data-ontology` v4（含 `metric` 实体类型与封闭字段集）
- publication：v1
- digest：`8090c477c1ec74d171dc6522fc9ec2e4849f31ecc188623f58886a238eba068e`
- 规模：22 个 `metric` 单元 + 3 个分层 `concept` + 27 条 `references` 边（22 条指标→层 + 5 条派生依赖）
- metric_id 前缀：`fleet-packs.content-production.`
- 分发端点：`GET https://zhiyantai.finddatatech.cloud/api/v1/distribution/content-production-metrics/ontology`
  （需要绑定该域的 `X-Consumer-Token`）
- 消费方（2026-12-27 生产登记）：`content-production-fleet`（machine，id 17，仅绑定
  `content-production-metrics`）；令牌明文只在签发时保存到本机 0600 文件，库里只存 sha256 哈希。
  带该令牌实测分发端点返回 HTTP 200，74,184 bytes，payload 与 fleet 内嵌快照逐字段一致
  （25 entities / 27 relationships，digest `8090c477…`）。

## 结构

- 产出量层（9）：`topics_picked`、`scripts_done`、`materials_done`、`issues_caught`、
  `distributions_done`、`replies_sent`、`leads_found`、`metrics_collected`、`lessons_distilled`
- 质量与门禁层（10）：`gate_first_pass_rate`、`gate_reject_rate`、`gate_escalations`、
  `gate_violations`、`evidence_coverage_rate`、`missing_data_rate`、`snapshot_24h_coverage`、
  `report_missing_streak`、`run_failure_rate`、`review_turnaround_hours`
- 效果层（3）：`material_views`、`engagement_rate`、`conversion_rate`

每项指标固定字段：`metric_id / key / name / layer / definition / formula / unit / grain /
window / sources / owner / polarity / threshold_policy / aggregation / rounding /
null_semantics / trust_levels / excluded_sources / comparable_dimensions / caveats / status /
definition_version / definition_reviewed_at / data_source_verified_at / code_binding`。

## 注册与导出

```bash
uv run python scripts/register_content_production_metrics.py --dry-run
uv run python scripts/register_content_production_metrics.py \
  --actor operator:content-production-metrics-ontology \
  --export-snapshot /tmp/content-production-metrics-snapshot.json
```

幂等：内容不变时重复运行不会产生新 publication，digest 不变；模板升级与域创建是硬停动作，
必须由 operator/human actor 执行。

## 边界

- `data_source_verified_at` 为 `null`：fleet pack 当前只定义口径与读取面，未验证对平台后台的直接抓取。
- 效果指标只允许 `platform_backend` / `authorized_export` 来源；`demo:*`、`seed:*`、`estimated:*`、
  `placeholder:*`、`internal_db`、`manual:*` 排除。
- 消费侧必须按 `metric_id@definition_version` 引用；缺失/口径不可得写入 `unavailable` 与
  `missing_reason`，不估算、不补零。