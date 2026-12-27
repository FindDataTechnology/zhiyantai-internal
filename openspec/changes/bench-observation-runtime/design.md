# Design — bench-observation-runtime

## 1. 存储与隔离

- 单 PostgreSQL 实例（本地 5432）内新建 `bench_obs` role + `bench_obs` database；不新开实例。
- DDL 全部 `CREATE TABLE IF NOT EXISTS` / `CREATE OR REPLACE VIEW`，bootstrap 幂等；应用 `bench_obs` role 拥有库内对象。
- `obs_fact_events` 主键 `(tenant_id, fact_id)`，唯一 `(tenant_id, event_id)`，`ON CONFLICT DO NOTHING` 实现重放幂等。
- `obs_metric_snapshots` 主键 `(tenant_id, snapshot_id, revision)`；`obs_metric_snapshots_latest` 视图取每个逻辑快照最大 revision 且未 invalidated；重算/迟到修正追加 revision，不更新旧行。
- 数字比较签名统一转 float，避免 PostgreSQL `DOUBLE PRECISION` 与 Python `int` 的 `0` / `0.0` 误判导致每次重算都插新 revision。

## 2. 事实模型（Tide 首域）

- `tide.task_event`：`task.done`、`task.gate_settled`（含 `verdict`、`ci_bad`）、`task.skip_ci_pending`、`task.wave_forced_closed`；`event_id=task_events:<id>`。
- `tide.session_opened`：`event_id=session_budget:<id>:opened`；`tide.session_closed`：`event_id=session_budget:<id>:closed:<closed_at_ms>`。会话拆成 open / close 两个不可变事实，close 晚到不会改写 open；损坏行（close < open）保留原始事实，由 evaluator 排除。
- 事实校验器 fail-closed：未知 schema、缺 tenant/owner/source/subject、payload 缺字段均拒写。

## 3. 评估器（Tide parity）

- 只读 `obs_fact_events`，不直接查 Tide 表；按 Asia/Shanghai 自然日 `[dayStart, dayStart+24h)` 分桶。
- 9 个定义：`tide.done_cards`、`tide.sessions`、`tide.sessions_per_done_card`、`retro.gate_total`、`retro.gate_pass`、`retro.gate_pass_code`、`tide.stale_reap`、`tide.eval.slot_hours_per_card_attributed`、`tide.eval.slot_hours_per_card_attributed_effective`。
- 与 `lib/tide-eval-v2.js` 对齐的关键点：
  - done 计数按事件数、排除 `--merge`；归因取每个非 merge task 最早 done；
  - gate_infra_red = 非 pass 且 ci check 有 `unknown`/`fail`，`gate_pass_code = round1(pass / (total - infra_red) * 100)`；
  - session 有效性 `closed_at is null or closed_at >= opened_at`；未闭会话按 `now` 计时长；
  - 归因分钟与 stale 分钟先 `round1`，再算 `round2(minutes/60/cards)`，与 v2 一致；
  - JS 风格 half-up rounding（`floor(x*10^n + 0.5)/10^n`）。
- 分母为 0 时 `value=null`、`quality.status=no_denominator` 并带 gap；计数型空窗口写 0 但标记 sample_count=0。

## 4. 采集、健康与重放

- checkpoints：`task_events` 记录 `last_id` + `max_at_ms`；`session_budget.opened` 记录 `last_opened_ms`；`session_budget.closed` 记录 `last_closed_ms`。
- 首次回填：task_events 按 `at in [range_start, range_end_exclusive)`；会话 open/close 从 0 扫到 range_end，保证跨日归因完整。
- 增量：task_events 按 `id > last_id`；若新事件 `at < previous max_at_ms` 标记 `late_arrival_detected=true`；会话按 open/close 水位。
- `obs_collector_health` 记录 declared/produced dimensions、source reconciliation、facts count、catalog digest、run_id；`status=ok`，真实 gap 显式列出。
- `rebuild` 仅从 obs 事实重算并追加 revision；`collect` 幂等重跑 0 新事实、270 快照 unchanged。

## 5. 统一读面与 MCP

- `src/web/routes/obs_api.py` 挂 kernel app `/api/v1/obs/*`，所有读接口依赖 `require_scope("content:read")`；数据库连接独立 `bench_obs`，不可用时 503。
- 响应快照带 `definition_version`、`catalog_digest`、`window`、`sample_count`、`quality`、`source`、`source_reconciliation`、`computed_at`、`revision`。
- MCP 5 个工具与 kernel API 共用 `src/bench/obs/query.py`，不通过 HTTP 也不复制公式；`tool-surface.json` 标为 internal 只读并同步 annotations。
- 读面上限：本地/单租户；多租户 RLS（P3）尚未启用，但所有查询已按 `tenant_id` 参数过滤。

## 6. FACET 薄客户端与读面开关

- `paas-tide:lib/bench-obs-client.js` 只做 HTTP + 响应契约校验，不含公式；`snapshotsSafe`/`timelineSafe` 对缺字段/传输错误 fail-closed 返回 `available:false` + gap，不静默回退旧公式。
- `lib/bench-obs-read-switch.js` 默认 legacy；`BENCH_OBS_READ_GROUPS=tide_eval_v2` 才启用统一读面；失败返回 unavailable，不偷偷回退。
- `scripts/bench-obs-dual-run.mjs` 对拍 legacy 快照并输出具名 mismatch/legacy_taken_at；通过范围 12-18..12-27 90/90，完整重叠 96/108（12-16/17 stale legacy，当前源重算一致）。

## 7. 验证记录

- `pytest tests/test_bench_obs_contracts.py tests/test_bench_obs_runtime.py` → 9 passed。
- `pytest fd-coding-law-bench-mcp/tests/test_tools_registration.py fd-coding-law-bench-mcp/tests/test_server.py` → 5 passed。
- `scripts/selfcheck_surface.py` → manifest 71 / runtime 71 / annotations 71，通过。
- `node --test scripts/bench-obs-client.test.mjs` → 5 passed。
- 本地 uvicorn `127.0.0.1:8110` kernel API 实测 health/definitions/snapshots 200；MCP Client 调 `obs_definitions/obs_snapshot/obs_health` 与 API 同值；`tide.done_cards` 2026-12-20 = 80。
- `openspec validate bench-observation-runtime --strict` 通过。