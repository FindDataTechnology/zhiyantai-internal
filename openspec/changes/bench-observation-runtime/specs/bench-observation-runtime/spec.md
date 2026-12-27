# Spec Delta — bench-observation-runtime

## Purpose

P1 runtime: turn the frozen P0 observation contract into a running, testable kernel-owned observation store, Tide first-domain collector/evaluator, unified read API/MCP and FACET thin consumer client. P2/P3 extension and enterprise hardening remain out of scope.

## ADDED Requirements

### Requirement: `bench_obs` logical database and idempotent bootstrap

The kernel SHALL provide an idempotent bootstrap that creates role/database `bench_obs` in the shared PostgreSQL instance and applies `obs_catalog_releases`, `obs_fact_events`, `obs_metric_snapshots`, `obs_metric_snapshots_latest`, `obs_ingest_checkpoints`, `obs_collector_health`. Bootstrap MUST be safe to rerun and MUST NOT create a new PostgreSQL instance.

#### Scenario: bootstrap rerun is a no-op
- **WHEN** `scripts/bench_obs.py bootstrap-schema` runs twice
- **THEN** the second run succeeds without error and existing tables/rows are preserved

#### Scenario: role isolation
- **WHEN** the runtime connects as `bench_obs`
- **THEN** it writes only `bench_obs` database tables; the knowledge kernel main database is untouched

### Requirement: append-only facts and snapshots

Facts SHALL be validated against `obs.fact/v1` before insert and deduplicated by `(tenant_id, fact_id)` / `(tenant_id, event_id)`. Snapshots SHALL be keyed by logical `snapshot_id` plus increasing `revision`; recalculations with different values MUST insert a new revision rather than overwrite. Unchanged recalculation MUST NOT create a revision. Zero denominator MUST produce `value=null` and `quality.status="no_denominator"` with a gap.

#### Scenario: replay is idempotent
- **WHEN** Tide collection runs twice with no new source rows
- **THEN** fact count is unchanged and every snapshot reports unchanged with no new revision

#### Scenario: denominator-zero is not coerced to zero
- **WHEN** a bucket has no done cards, eligible gates, or attributed cards
- **THEN** the corresponding ratio snapshot has `value=null`, `quality.status="no_denominator"`, non-empty `gaps`, and `sample_count` reflects observations

### Requirement: Tide first-domain collector and evaluator parity

The collector SHALL write Tide task events and session open/close facts from source tables into `bench_obs`, track checkpoints and late arrivals, and the evaluator SHALL compute the 9 Tide/retro definitions from facts only with Asia/Shanghai natural-day buckets. Its output SHALL match the Tide `tide-eval-v2` formulas for value, numerator, denominator, sample_count, quality where source semantics are comparable.

#### Scenario: dual-run matches legacy snapshots on stable buckets
- **WHEN** FACET dual-run compares `bench_obs` snapshots with legacy `tide_eval_v2_snapshots` for 2026-12-18..2026-12-27
- **THEN** all 90 definition-bucket points match exactly and the report passes

#### Scenario: legacy stale snapshot drift is named, not hidden
- **WHEN** dual-run includes 2026-12-16/17 legacy captures that predate late events/attribution fields
- **THEN** the report lists each mismatch with legacy value, bench_obs value and legacy `taken_at`, and the FACET read switch remains default off

### Requirement: unified read API and same-source MCP

The kernel SHALL serve `/api/v1/obs/definitions`, `/snapshots`, `/timeline`, `/compare`, `/health`, `/catalog-release` under `content:read`, and SHALL expose read-only MCP tools `obs_definitions`, `obs_snapshot`, `obs_health`, `obs_compare`, `obs_catalog` using the same query layer. Snapshot responses MUST carry `definition_version`, `catalog_digest`, `window`, `sample_count`, `quality`, `source`.

#### Scenario: API and MCP return the same snapshot
- **WHEN** `/api/v1/obs/snapshots?definition=tide.done_cards&from=2026-12-20&to=2026-12-20` and MCP `obs_snapshot` are called for the same tenant
- **THEN** both return value 80.0 with the same catalog digest, definition version, window, sample count, quality and source

#### Scenario: unknown / missing catalog is explicit
- **WHEN** `/api/v1/obs/catalog-release` is queried with an unknown release id
- **THEN** the API returns 404 rather than fabricating definitions

### Requirement: FACET thin client fail-closed and gated read switch

FACET/Tide SHALL consume the unified API only through a thin client without local formulas; the client MUST validate required snapshot fields and fail closed on transport errors or missing fields. The read switch SHALL default to the legacy backend per metric group, enable only through explicit configuration, and return unavailable/gap rather than silently falling back on failure.

#### Scenario: contract violation fails closed
- **WHEN** a snapshot response is missing `window` or `source`, or has a non-null value with `no_denominator`
- **THEN** `snapshotsSafe` returns `available=false`, empty snapshots and a named gap, without guessing values

#### Scenario: switch defaults off and activates per group
- **WHEN** `BENCH_OBS_READ_GROUPS` is unset
- **THEN** `readSwitchState('tide_eval_v2')` returns `backend="legacy"`; when set to `tide_eval_v2`, it returns `backend="bench_obs"`