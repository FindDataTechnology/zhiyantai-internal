"""Deterministic training-data export over bench_obs metric snapshots.

The export is the boundary between observation (bench_obs) and downstream
decision-model training.  It does not invent labels: every record carries the
observed metric value (or null), the quality status/gaps, the frozen catalog
definition metadata, and full provenance.  Real decision/outcome facts
(``decision.event``) are exported alongside as ``decisions.jsonl`` with a
deterministic ``(tenant_id, domain, bucket)`` aggregate view in
``decision_summaries.jsonl`` and join metadata in ``manifest.decision_join``;
metric record labels still stay observed values/proxies and do not auto-rewrite
from decisions.
"""

from __future__ import annotations

import copy
import hashlib
import json
import unicodedata
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Optional
from zoneinfo import ZoneInfo

from psycopg.rows import dict_row

from src.bench.obs import store
from src.bench.obs.contracts import iso_utc

TRAINING_RECORD_SCHEMA = "bench-observation-training-record.v1"
DECISION_RECORD_SCHEMA = "bench-observation-decision-label.v1"
DECISION_SUMMARY_SCHEMA = "bench-observation-decision-summary.v1"
ABILITY_SNAPSHOT_RECORD_SCHEMA = "bench-observation-ability-snapshot.v1"
ABILITY_LINEAGE_RECORD_SCHEMA = "bench-observation-ability-lineage.v1"
SPAWN_EXECUTION_RECORD_SCHEMA = "bench-observation-spawn-execution.v1"
TRAINING_MANIFEST_SCHEMA = "bench-observation-training-manifest.v1"
TRAINING_SAMPLE_SCHEMA = "bench-observation-training-sample.v1"
TRAINING_SIGNALS_SCHEMA = "bench-observation-training-signals.v1"
TRAINING_GROUP_SCHEMA = "bench-observation-training-group.v1"
TRAINING_ROW_SCHEMA = "bench-observation-training-row.v1"
TRAINING_ELIGIBILITY_SCHEMA = "bench-observation-training-eligibility.v1"
TRAINING_SPLIT_SCHEMA = "bench-observation-training-split.v1"
CONTENT_FINGERPRINT_SCHEMA = "bench-observation-content-fingerprint.v1"
ABILITY_ATTRIBUTION_SCHEMA = "bench-observation-ability-attribution.v1"
ABILITY_COMPARABILITY_SCHEMA = "bench-observation-ability-comparability.v1"
TRAINING_VALIDATION_SCHEMA = "bench-observation-training-validation.v1"
SPLIT_COVERAGE_SCHEMA = "bench-observation-split-coverage.v1"
TRAINING_READY_POLICY = {
    "schema_version": "training-row.v1",
    "eligible_when": [
        "training_sample.tier == complete",
        "training_sample.single_ability == true",
        "training_sample.has_error_transcript == false",
        "training_sample.transcript_truncated == false",
        "training_sample.evidence_truncated == false",
    ],
    "exclusion_reasons": [
        "tier_partial",
        "tier_unusable",
        "multi_ability_unattributed",
        "transcript_error",
        "transcript_truncated",
        "evidence_truncated",
    ],
    "never_eligible_when": "observations are missing or truncated; excluded samples remain in spawn_executions with explicit exclusion_reasons and are never silently dropped or repaired",
    "row_fields": "self-contained prompt/acceptance/response/turns/outcome/signals/ability metadata; row.sample_key == spawn_execution_id; row.split is inherited from training_split.split (with split_group_key recorded for the configured split basis)",
    "messages": "training_rows[].messages is a deterministic text-only role/content array derived from observed runtime.promptText (system, when present) and observed transcript turn prompt/response pairs; missing system prompt stays null and is never fabricated",
    "tool_events": "provider-agnostic transcript tool events remain in training_rows[].turns[].tool_events; they are not converted to provider-specific tool_call schema",
    "truncation": "eligible rows are guaranteed untruncated by v16 eligibility; training_rows[].fidelity records observed/returned/omitted counts and booleans explicitly",
}
SPLIT_BASIS_VALUES = ("group_key", "task_input", "prompt")
TRAINING_SPLIT_POLICY = {
    "schema_version": "training-split.v2",
    "algorithm": "bucket = int(sha256(seed + ':' + split_group_key)[:8]) % 10000; test if bucket < round(test_ratio*10000); validation if bucket < round((test_ratio+validation_ratio)*10000); else train",
    "grouping": "all samples sharing training_group.group_key share one split; when split_basis is task_input or prompt, task groups connected by the same exact fingerprint are merged into one split component (deterministic union-find) so both task attempts and duplicate content stay in the same split; default ratios 0.8/0.1/0.1 and seed are recorded in manifest.split_manifest",
    "basis_values": list(SPLIT_BASIS_VALUES),
    "note": "deterministic assignment for reproducible exports; tiny datasets may legitimately have zero samples in a split (explicit counts + split_coverage warns), never fabricate rows",
}
SPLIT_COVERAGE_POLICY = {
    "schema_version": "split-coverage.v1",
    "scope": "eligible training_rows only; computed after split assignment from training_rows[].split",
    "rule": "for each of train/validation/test report eligible row count, unique task groups, unique split components, minimum_rows_per_split threshold, status ok|empty|below_minimum and shortfall; never fabricate rows or rewrite splits",
    "validation": "validate-export reconciles split_coverage with actual training_rows and emits explicit warnings for empty/below-minimum splits; warnings never make an export invalid by themselves",
}
CONTENT_DEDUPE_POLICY = {
    "fingerprint": "prompt_sha256 = sha256(raw task_input.prompt); acceptance_sha256 = sha256(canonical JSON task_input.acceptance); task_input_sha256 = sha256(canonical JSON {prompt, acceptance})",
    "scope": "exact observed bytes/canonical JSON only; no semantic or normalized-text equivalence is claimed",
    "action": "diagnostics only: duplicate content across training_group keys is reported as a leakage warning; groups are never merged automatically",
}
CONTENT_NORMALIZATION_POLICY = (
    "Unicode NFKC -> casefold -> collapse all whitespace runs to a single ASCII space -> strip; "
    "applied to prompt and recursively to string values inside acceptance JSON"
)
TRAINING_LENGTH_PROFILE_SCHEMA = "bench-observation-training-length-profile.v1"
TRAINING_LENGTH_BUCKETS = (
    {"key": "<=2k", "max_chars": 2000},
    {"key": "2k-8k", "max_chars": 8000},
    {"key": "8k-32k", "max_chars": 32000},
    {"key": "32k-128k", "max_chars": 128000},
    {"key": ">128k", "max_chars": None},
)
TRAINING_LENGTH_PROFILE_POLICY = {
    "schema_version": "training-length-profile.v1",
    "measure": "deterministic Unicode code-point character counts over observed training_rows[].messages and turns[].prompt/response plus tool_events counts; never estimates tokens",
    "context_chars": "total_message_chars when messages are present; otherwise turn_prompt_chars + turn_response_chars as an explicit legacy fallback (budget_basis records which was used)",
    "buckets": list(TRAINING_LENGTH_BUCKETS),
    "percentiles": "nearest-rank over per-row context_chars (p50/p90/p95); stats are null when there are zero rows in a group",
    "tokens": "only counts rows whose signals.tokens is non-null; never converts credit/points to tokens or fabricates missing token usage",
    "grouping": "by_split covers train/validation/test explicitly (unknown split -> unknown); by_ability_version keys are <ability_id>@<version> or unknown; by_harness counts each row once per distinct observed turns[].harness and maps rows with no harness to unknown",
}
TRAINING_NORMALIZED_LEAKAGE_SCHEMA = "bench-observation-normalized-leakage.v1"
TRAINING_NORMALIZED_LEAKAGE_POLICY = {
    "schema_version": "training-normalized-leakage.v1",
    "scope": "eligible training_rows only; normalized fingerprints are an auxiliary diagnostic alongside exact training_leakage",
    "normalization": CONTENT_NORMALIZATION_POLICY,
    "fingerprints": "normalized_task_input_sha256 and normalized_prompt_sha256 from row.content_fingerprint; legacy rows without normalized hashes are recomputed from row.prompt/acceptance; rows without either stay unclustered",
    "action": "diagnostic only: exact training_leakage remains primary; splits and rows are never rewritten automatically",
    "semantic_equivalence": "normalization does not claim semantic equivalence; it only exposes simple case/whitespace/unicode-width rewrites",
}
TRAINING_AGENTIC_ROW_SCHEMA = "bench-observation-training-agentic-row.v1"
TRAINING_AGENTIC_PROJECTION_POLICY = {
    "schema_version": "training-agentic-projection.v1",
    "scope": "deterministic provider-agnostic projection of training_rows[].messages plus turns[].prompt/response/tool_events",
    "message_mapping": "system prompt -> system message; each turn prompt -> user message; when tool_events exist -> assistant message with tool_calls (content null) + one role=tool message per observed event (tool_call_id/name/content/is_error when observed); then observed non-empty turn response -> assistant message",
    "tool_call_shape": "tool_calls[].type=function; function.name=tool_name; function.arguments=observed args value or null (no JSON re-encoding, no invented arguments); call id preserved or null; raw event types counted in observed_event_types",
    "no_fabrication": "missing args/result_text/call_id/name stay null; no assistant text or tool result is invented around events; raw events remain exact in splits/<split>.jsonl turns[].tool_events",
    "provider_adaptation": "provider-specific serialization (for example arguments JSON strings or vendor tool_call schemas) is left to the training consumer; this projection does not claim any provider schema",
}
TRAINING_LEAKAGE_SCHEMA = "bench-observation-training-leakage.v1"
TRAINING_LEAKAGE_POLICY = {
    "schema_version": "training-leakage.v1",
    "scope": "eligible training_rows only; splits/groups come from the deterministic training_split assignment",
    "fingerprints": "task_input_sha256 and prompt_sha256 from row.content_fingerprint; rows without a fingerprint are counted in without_fingerprint and never clustered",
    "definition": "a duplicate cluster is cross-split when its rows carry at least two distinct split values (train/validation/test/unassigned)",
    "action": "diagnostic warning only: cross-split clusters are reported explicitly; splits and rows are never rewritten automatically",
    "semantic_equivalence": "none; exact observed bytes/canonical JSON only",
}
INCREMENTAL_EXPORT_POLICY = {
    "row_keys": {
        "records": "record_id",
        "decisions": "decision_id",
        "ability_snapshots": "(ability_id, version, digest)",
        "spawn_executions": "spawn_execution_id",
        "ability_lineage": "relation_id",
        "training_rows": "sample_key",
    },
    "incremental_since": "when set, exports only rows whose own observation/computation timestamp is >= incremental_since; apply the same filter to metric snapshots (computed_at), decisions (decided_at), ability snapshots (published_at), lineage (created_at), spawns (created_at); counts record skipped rows per layer",
    "merge_rule": "consumers merge by row_keys with prior dataset; parent_dataset_id records export lineage metadata only and is never guessed",
    "note": "snapshots/lineage older than incremental_since are not repeated in an incremental export; missing referenced snapshots are reported explicitly by ability_audit",
}
TRAINING_SAMPLE_FLAGS = (
    "single_ability",
    "multi_ability",
    "outcome_passed",
    "outcome_failed",
    "with_acceptance",
    "with_error_transcript",
    "with_truncated_transcript",
    "with_truncated_evidence",
    "with_tool_events",
    "with_observed_usage",
    "with_observed_cost",
    "with_observed_latency",
    "with_build_sha",
    "with_prompt_digest",
)
TRAINING_SAMPLE_POLICY = {
    "required_for_complete": [
        "task_input_prompt",
        "outcome",
        "transcript_response",
    ],
    "tier_rules": {
        "complete": "task_input_prompt observed + outcome observed + transcript response observed (no transcript error)",
        "partial": "at least one of task_input prompt, outcome or transcript observed, but not complete",
        "unusable": "none of task_input prompt, outcome or transcript observed",
    },
    "optional_signals": [
        "latency_ms",
        "tokens",
        "cost",
        "tool_events",
        "build_sha",
        "prompt_digest",
    ],
    "fidelity_fields": {
        "has_acceptance": "task_input carries explicit non-empty acceptance criteria",
        "transcript_truncated": "execution_transcript.truncated is true (older turns were not exported)",
        "evidence_truncated": "execution_evidence.truncated is true (older evidence/ledger rows were not exported)",
    },
    "fidelity_flag_policy": "acceptance presence and transcript/evidence truncation are explicit metadata and flags; tier reflects required component presence only and is not lowered by truncation, but truncated samples must be filtered downstream when full trajectory fidelity is required; missing turns are never reconstructed or fabricated",
    "optional_signal_absence_impact": "none: tokens/cost are harness-dependent observations (for example credit-based harnesses may not expose token usage); missing values stay null and never lower training_sample.tier or enter training_sample.missing",
    "outcome_scope_policy": "attempt when executionId-matched work records exist; explicit task fallback for legacy task-level records; unavailable when unobserved",
    "ability_domain_attribution": "ability_domains are derived by joining spawn abilities to immutable snapshots; a spawn is counted in every derived domain bucket it belongs to (multi-domain spawns may exceed total executions); missing snapshot -> missing_snapshot, missing snapshot domain -> unrecorded; ability domains are independent from the observation domains export filter",
    "ability_version_attribution": "by_ability_version keys are <ability_id>@<version> from immutable spawn ability references; every published snapshot version is seeded so zero-count buckets explicitly show versions with no spawn samples; a spawn is counted once per referenced ability version (multi-ability spawns count in each version bucket; bucket totals may exceed total executions); digest remains on spawn.abilities and ability_snapshots",
    "ability_lineage_family_attribution": "ability_lineage_families group immutable versions into weakly connected components of append-only ability_lineage edges (split/merge/rename); family_key is lineage:<roots joined by |> derived from versions without incoming edges (merges list all roots; unrooted cycles fall back to lineage:cycle:<smallest member>); versions without lineage edges are singleton families rooted at themselves; a spawn is counted once per family even when it references multiple versions in the same family; missing version references get singleton lineage:<ability_id>@<version> families; family aggregates contextualize data across version history and never imply definitions are equivalent",
    "single_ability_attribution": "every per-harness / per-ability-domain / per-ability-version matrix bucket also carries single_ability_total, single_ability_tier_counts, single_ability_outcome_scope_counts and single_ability_outcome_status_counts for spawns with ability_count == 1; multi-ability spawns stay in bucket total by membership but never enter the single-ability breakdown, because a multi-ability spawn outcome cannot be attributed to one ability",
    "diagnostic_fields": {
        "failure_class": "structured failure class copied from execution_evidence.latest_evidence.failure_class, falling back to latest_evidence.facts.failureClass; null when no structured class was observed; never inferred from free-text error strings and never a success label (passed runs normally carry null)",
        "quality_issue_codes": "deterministic list of observed data-quality gaps and fidelity warnings: missing_task_input_prompt, missing_outcome, missing_transcript, missing_transcript_response, transcript_error, transcript_truncated, evidence_truncated; requirement gaps mirror training_sample.missing, fidelity warnings do not lower tier",
    },
    "quality_issue_combination_policy": "every matrix bucket counts exact sorted '+' joined quality_issue_codes combinations (or 'none' when empty) across all samples so partial/unusable/truncated composition is auditable per harness/domain/version; combinations are derived only from observed fields",
    "failure_class_counts_policy": "every matrix bucket counts observed failure_class values plus explicit 'unobserved' (= total - observed); unobserved includes passed runs and runs whose evidence carries no structured failure_class and never means success or failure by itself",
    "split_grouping": {
        "sample_key": "spawn_execution_id",
        "group_key_field": "spawn_executions[].training_group.group_key",
        "group_key_rule": "task:<task_id> when task_id is observed (execution task_id or explicit tide.session_opened inference), else execution:<spawn_execution_id>",
        "rule": "keep all samples sharing a group_key in the same train/validation/test split so repeated attempts of one task cannot leak across splits; never collapse missing-task samples into a shared unknown group; grouping is guidance only and this export never assigns splits",
        "basis_labels": {
            "task_id": "task_id observed on the spawn or inferred via explicit tide.session_opened lookup; multiple attempts of the same task share task:<task_id>",
            "execution_fallback": "task_id unobserved; group_key is execution:<spawn_execution_id>, unique per sample; this prevents collapsing unrelated unknown tasks but does not prove independence from unlinked work records",
        },
    },
}

DEFAULT_QUALITY_STATUSES = ("ok", "partial")

CATALOG_DOMAINS = {
    "tide-observation": "tide",
    "platform-observation": "platform",
    "collab-observation": "collab",
    "solution-ops-observation": "solution_ops",
    "pack-observation": "pack_agent",
}

DOMAIN_ABILITIES = {
    "tide": "tide_delivery",
    "platform": "platform_ops",
    "collab": "collab_coordination",
    "solution_ops": "solution_ops",
    "pack_agent": "agent_runtime",
}

EXPORT_LIMITATIONS = [
    "指标记录 label 仍不自动写入 decision/outcome：当前记录是观测样例（label.value 是观测值/代理标签）；真实 decision.event facts 已导出为 decisions.jsonl，并按 (tenant_id, domain, bucket) 生成 decision_summaries.jsonl 聚合摘要及 manifest.decision_join 关联元数据，下游可按 join key 关联决策层。",
    "数据集按当前 active 快照导出，不含历史 revision 或已失效快照。",
    "默认仅导出已收口完整日（Asia/Shanghai 桶结束时间 <= generated_at）；当日进行中桶需显式 include_incomplete 才会纳入，且记录 time.bucket_complete=false。",
    "不复制任何原始租户会话正文或用户身份；仅包含 bench_obs 已存指标快照的 value/quality/dimensions/payload。",
    "ability_snapshots.jsonl / spawn_executions.jsonl / ability_lineage.jsonl 为跨领域能力层执行证据，按时间范围导出、不受 domains 过滤影响；不强制 spawn 与 ability 一一绑定，单能力样本由下游按 ability_count == 1 过滤。",
    "ability_snapshots 只导出内容摘要（skill/mcp/permission 计数与 digest）和 contract，不复制 skill 正文；spawn 样本关联 work task 卡（含 input.prompt/acceptance）、work evidence/ledger 输出、runtime（新执行含 promptText）与 execution_transcript（按 execution_id 对齐的逐轮 prompt/response、tool events、usage/cost 观测，最多保留最新 50 轮并标注 truncated）；不复制租户任意会话正文，outcome/证据/转录缺少观测时显式 unavailable，不伪造成功/失败或 0 值。tokens/cost 是依赖 harness 能力的可选观测信号（例如按积分计费、不暴露 token usage 的 harness）；缺失保持 null，既不进入 training_sample.missing，也不降低 training_sample.tier，manifest.ability_training_quality.training_sample_policy 与 per-harness 矩阵显式区分样本完整性与可选信号可用性。",
    "ability 层领域（spawn_executions[].ability_domains）由 spawn abilities 与不可变 ability_snapshots 的 manifest.domain 联表派生，missing_snapshot/unrecorded 为显式哨兵；多领域多能力 spawn 按成员关系计入各领域矩阵（各领域 total 之和可能大于 spawn 总数），且能力领域与观测域导出参数 domains（tide/platform/collab/solution_ops/pack_agent）分属不同体系，domains 参数不裁剪 ability 层导出。training_sample 显式保留 has_acceptance、transcript_truncated、evidence_truncated 及对应 flags；truncated 不会重建或伪造缺失轮次，也不会被静默当作完整轨迹。by_ability_version 以 <ability_id>@<version> 为键并按成员关系计数，所有已发布 snapshot 版本（包括零 spawn 样本的版本）预置为零计数桶；digest 保留在 spawn.abilities 与 ability_snapshots 中用于精确版本溯源。每个矩阵桶同时给出 single_ability_total / single_ability_tier_counts / single_ability_outcome_scope_counts / single_ability_outcome_status_counts（仅 ability_count == 1 的样本），多能力 spawn 不进入单能力细分。spawn_executions[].training_group 给出按任务分组的 split 键：有 task_id 时为 task:<task_id>，缺失时为 execution:<spawn_execution_id> 唯一回退组；导出不分配 train/validation/test，下游应按 group_key 整组划分，不能把无任务样本折叠到同一未知组，也不能把 fallback 组视为已证明独立。training_sample.failure_class 只复制 work evidence 中结构化 failure_class/facts.failureClass（缺失为 null，不从错误文本推断）；training_sample.quality_issue_codes 汇总观察到的缺失/错误/截断问题，manifest.ability_training_quality.training_samples.quality_issue_combination_counts 与 failure_class_counts（含每 harness/domain/version 桶）给出可审计组合分布，unobserved 显式计入且绝不代表成功或失败。ability_lineage_families 与 by_ability_lineage_family 矩阵按 append-only ability_lineage 弱连通分量汇聚版本历史：family_key 取 lineage:<无入边根版本，多个根用 |> 连接>，无环根时用 lineage:cycle:<最小成员>，无谱系边版本为自身单例；多能力 spawn 在同一家族内只计一次（不同于 by_ability_version 的逐版本成员计数）；家族聚合只提供跨版本历史上下文，不代表各版本定义等价。",
]

SH_TZ = ZoneInfo("Asia/Shanghai")


def _parse_iso(value: str) -> datetime:
    text = value.strip().replace("Z", "+00:00")
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _canonical_sha256(value: Any) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


def _iso_ms(value: Any) -> Optional[int]:
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value).strip()
    if not text:
        return None
    try:
        return int(_parse_iso(text).timestamp() * 1000)
    except ValueError:
        return None


def bucket_end_utc(bucket: str) -> Optional[datetime]:
    """Exclusive UTC end of a YYYY-MM-DD Asia/Shanghai bucket (None if unparsable)."""
    try:
        day = date.fromisoformat(str(bucket))
    except (TypeError, ValueError):
        return None
    end_sh = datetime.combine(day + timedelta(days=1), time.min, tzinfo=SH_TZ)
    return end_sh.astimezone(timezone.utc)


def bucket_is_complete(bucket: str, generated_at: datetime) -> bool:
    end = bucket_end_utc(bucket)
    if end is None:
        return False
    if generated_at.tzinfo is None:
        generated_at = generated_at.replace(tzinfo=timezone.utc)
    return end <= generated_at.astimezone(timezone.utc)


def _definition_index(conn) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    """Return definition_id -> metadata and the catalog digest summary list."""
    catalogs = store.latest_catalogs(conn)
    definitions: dict[str, dict[str, Any]] = {}
    catalog_summary: list[dict[str, Any]] = []
    for row in catalogs:
        payload = row.get("payload") or {}
        catalog_summary.append(
            {
                "catalog_id": row["catalog_id"],
                "version": row["version"],
                "digest": row["digest"],
                "published_at": row["published_at"],
            }
        )
        domain_default = CATALOG_DOMAINS.get(row["catalog_id"])
        for defn in payload.get("definitions", []):
            owner = defn.get("owner") if isinstance(defn.get("owner"), dict) else {}
            domain = owner.get("domain_id") or domain_default
            definitions[defn["id"]] = {
                "id": defn["id"],
                "version": defn.get("version", 1),
                "title": defn.get("title"),
                "description": defn.get("description"),
                "kind": defn.get("kind"),
                "unit": defn.get("unit"),
                "owner": owner or None,
                "domain": domain,
                "decision_use": defn.get("decision_use"),
                "null_policy": defn.get("null_policy"),
                "exclusions": defn.get("exclusions"),
            }
    catalog_summary.sort(key=lambda c: c["catalog_id"])
    return definitions, catalog_summary


def _snapshot_rows(
    conn,
    *,
    tenant_id: str,
    from_date: str,
    to_date: str,
    since_computed_at: Optional[str],
) -> list[dict[str, Any]]:
    store.set_tenant(conn, tenant_id)
    where = ["tenant_id = %s", "bucket >= %s", "bucket <= %s"]
    params: list[Any] = [tenant_id, from_date, to_date]
    if since_computed_at:
        where.append("computed_at >= %s")
        params.append(_parse_iso(since_computed_at))
    sql = f"""
        SELECT snapshot_id, revision, definition_id, definition_version,
               catalog_digest, tenant_id, window_start, window_end, bucket,
               cohort_key, value, numerator, denominator, sample_count,
               quality, source_reconciliation, dimensions, computed_at,
               payload
        FROM obs_metric_snapshots_latest
        WHERE {' AND '.join(where)}
        ORDER BY definition_id, bucket, cohort_key, snapshot_id
    """
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(sql, params)
        return [dict(r) for r in cur.fetchall()]


def _decision_facts(
    conn,
    *,
    tenant_id: str,
    from_date: str,
    to_date: str,
    domains: Optional[set[str]] = None,
) -> list[dict[str, Any]]:
    """Read real decision.event facts in bucket range (tenant-scoped)."""
    store.set_tenant(conn, tenant_id)
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT fact_id, event_id, schema_name, schema_version, occurred_at,
                   recorded_at, subject, dimensions, payload, source, evidence_refs
            FROM obs_fact_events
            WHERE tenant_id = %s
              AND schema_name = 'decision.event'
              AND payload->>'bucket' >= %s
              AND payload->>'bucket' <= %s
            ORDER BY occurred_at, fact_id
            """,
            (tenant_id, from_date, to_date),
        )
        rows = cur.fetchall()
    out: list[dict[str, Any]] = []
    for row in rows:
        payload = row.get("payload") or {}
        domain = str(payload.get("domain") or "")
        if domains is not None and domain not in domains:
            continue
        out.append(
            {
                "fact_id": row["fact_id"],
                "event_id": row["event_id"],
                "occurred_at": row["occurred_at"],
                "subject": row.get("subject") or {},
                "dimensions": row.get("dimensions") or {},
                "payload": payload,
                "source": row.get("source") or {},
                "evidence_refs": row.get("evidence_refs") or [],
            }
        )
    return out


def _ability_facts(
    conn,
    *,
    tenant_id: str,
    schema_name: str,
) -> list[dict[str, Any]]:
    """Read ability facts (tenant-scoped) in deterministic fact order."""
    store.set_tenant(conn, tenant_id)
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            SELECT fact_id, event_id, schema_name, schema_version, occurred_at,
                   recorded_at, subject, dimensions, payload, source, evidence_refs
            FROM obs_fact_events
            WHERE tenant_id = %s
              AND schema_name = %s
            ORDER BY occurred_at, fact_id
            """,
            (tenant_id, schema_name),
        )
        return [dict(r) for r in cur.fetchall()]


def _ability_content_summary(manifest: dict[str, Any]) -> dict[str, Any]:
    """Summarize an ability manifest without copying skill prompt bodies."""
    skills_raw = manifest.get("skills") if isinstance(manifest.get("skills"), list) else []
    skills = []
    for skill in skills_raw:
        if not isinstance(skill, dict):
            continue
        content = skill.get("content") if isinstance(skill.get("content"), str) else ""
        skills.append(
            {
                "name": skill.get("name"),
                "content_chars": len(content),
                "content_digest": hashlib.sha256(content.encode("utf-8")).hexdigest() if content else None,
            }
        )
    mcp_raw = manifest.get("mcpServers") if isinstance(manifest.get("mcpServers"), list) else []
    mcp_servers = []
    for server in mcp_raw:
        if not isinstance(server, dict):
            continue
        allow_tools = server.get("allowTools")
        mcp_servers.append(
            {
                "registry_name": server.get("registryName"),
                "allow_tools": list(allow_tools) if isinstance(allow_tools, list) else [],
            }
        )
    permissions_raw = manifest.get("permissions") if isinstance(manifest.get("permissions"), list) else []
    return {
        "skill_count": len(skills),
        "skills": skills,
        "mcp_server_count": len(mcp_servers),
        "mcp_servers": mcp_servers,
        "permissions": [str(p) for p in permissions_raw],
        "has_contract": isinstance(manifest.get("contract"), dict),
    }


def _ability_domains(
    spawn: dict[str, Any],
    snapshot_index: dict[tuple[str, str, str], dict[str, Any]],
) -> list[str]:
    """Derive ability domains solely from immutable snapshot references.

    Missing snapshots and snapshots without a manifest domain remain explicit
    sentinels instead of being guessed from ability ids.
    """
    abilities = spawn.get("abilities") if isinstance(spawn.get("abilities"), list) else []
    domains: set[str] = set()
    for ability in abilities:
        if not isinstance(ability, dict):
            domains.add("missing_snapshot")
            continue
        key = (
            str(ability.get("ability_id") or ""),
            str(ability.get("version") or ""),
            str(ability.get("digest") or ""),
        )
        snapshot = snapshot_index.get(key)
        if not isinstance(snapshot, dict):
            domains.add("missing_snapshot")
            continue
        domain = snapshot.get("domain")
        if isinstance(domain, str) and domain.strip():
            domains.add(domain.strip())
        else:
            domains.add("unrecorded")
    return sorted(domains) if domains else ["unrecorded"]


def _ability_version_key_from_ref(item: Any) -> Optional[str]:
    if not isinstance(item, dict):
        return None
    ability_id = item.get("ability_id") or item.get("id")
    version = item.get("version")
    if ability_id in (None, "") or version in (None, ""):
        return None
    return f"{ability_id}@{version}"


def _ability_lineage_family_index(
    version_keys: Iterable[str],
    ability_lineage: list[dict[str, Any]],
) -> tuple[dict[str, str], dict[str, dict[str, Any]]]:
    """Group immutable ability versions into weakly connected lineage families.

    Edges come from append-only ability_lineage relations that carry both a
    ``from`` and a ``to`` version reference (for example split/merge/rename).
    Family key is derived from version keys that have no incoming lineage edge
    inside the component (roots): ``lineage:<root>`` or
    ``lineage:<root1>|<root2>`` for merges.  A cyclic component without roots
    falls back to ``lineage:cycle:<lexicographically smallest member>``.
    Versions without lineage edges are singleton families rooted at themselves.
    """
    nodes: set[str] = {str(key) for key in version_keys if key}
    directed_edges: list[tuple[str, str]] = []
    for relation in ability_lineage:
        if not isinstance(relation, dict):
            continue
        from_key = _ability_version_key_from_ref(relation.get("from"))
        to_key = _ability_version_key_from_ref(relation.get("to"))
        if from_key:
            nodes.add(from_key)
        if to_key:
            nodes.add(to_key)
        if from_key and to_key:
            directed_edges.append((from_key, to_key))
    adjacency: dict[str, set[str]] = {node: set() for node in nodes}
    incoming: dict[str, set[str]] = {node: set() for node in nodes}
    for from_key, to_key in directed_edges:
        adjacency[from_key].add(to_key)
        adjacency[to_key].add(from_key)
        incoming[to_key].add(from_key)
    version_family_index: dict[str, str] = {}
    families: dict[str, dict[str, Any]] = {}
    visited: set[str] = set()
    for start in sorted(nodes):
        if start in visited:
            continue
        component: list[str] = []
        stack = [start]
        visited.add(start)
        while stack:
            node = stack.pop()
            component.append(node)
            for neighbor in sorted(adjacency[node]):
                if neighbor not in visited:
                    visited.add(neighbor)
                    stack.append(neighbor)
        component = sorted(component)
        component_set = set(component)
        roots = sorted(
            node for node in component if not (incoming[node] & component_set)
        )
        if roots:
            family_key = "lineage:" + "|".join(roots)
        else:
            family_key = "lineage:cycle:" + component[0]
        families[family_key] = {"roots": roots, "members": component}
        for node in component:
            version_family_index[node] = family_key
    return version_family_index, families


def _ability_lineage_families(
    spawn: dict[str, Any],
    version_family_index: dict[str, str],
) -> list[str]:
    """Derive deduplicated lineage family keys for a spawn's abilities.

    Multiple abilities from the same lineage family count once per spawn in
    family matrices, unlike per-version membership which counts every version.
    Missing references still get an explicit singleton family key instead of
    being dropped.
    """
    abilities = spawn.get("abilities") if isinstance(spawn.get("abilities"), list) else []
    families: set[str] = set()
    for ability in abilities:
        version_key = _ability_version_key_from_ref(ability)
        if not version_key:
            families.add("unrecorded")
            continue
        families.add(version_family_index.get(version_key, f"lineage:{version_key}"))
    return sorted(families) if families else ["unrecorded"]


def _tide_task_outcomes(
    conn,
    *,
    tenant_id: str,
    task_ids: set[str],
) -> dict[str, dict[str, Any]]:
    """Derive per-task outcomes from already-collected tide.task_event facts."""
    if not task_ids:
        return {}
    store.set_tenant(conn, tenant_id)
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            SELECT fact_id, occurred_at, payload
            FROM obs_fact_events
            WHERE tenant_id = %s
              AND schema_name = 'tide.task_event'
              AND payload->>'task_id' = ANY(%s)
            ORDER BY occurred_at, fact_id
            """,
            (tenant_id, sorted(task_ids)),
        )
        rows = [dict(r) for r in cur.fetchall()]
    events: dict[str, dict[str, Any]] = {}
    for row in rows:
        payload = row.get("payload") or {}
        task_id = str(payload.get("task_id") or "")
        if not task_id:
            continue
        entry = events.setdefault(
            task_id,
            {
                "count": 0,
                "done_at_ms": None,
                "gate": None,
                "forced_closed_at_ms": None,
                "skip_ci_at_ms": None,
            },
        )
        entry["count"] += 1
        event_type = payload.get("event_type")
        at_ms = payload.get("at_ms")
        if at_ms is None:
            at_ms = _iso_ms(row.get("occurred_at"))
        if at_ms is None:
            continue
        at_ms = int(at_ms)
        if event_type == "task.done":
            entry["done_at_ms"] = at_ms
        elif event_type == "task.gate_settled":
            prior = entry["gate"]
            if prior is None or at_ms >= prior["at_ms"]:
                entry["gate"] = {"at_ms": at_ms, "verdict": payload.get("verdict")}
        elif event_type == "task.wave_forced_closed":
            entry["forced_closed_at_ms"] = at_ms
        elif event_type == "task.skip_ci_pending":
            entry["skip_ci_at_ms"] = at_ms

    def iso_ms(value: Optional[int]) -> Optional[str]:
        if value is None:
            return None
        return iso_utc(datetime.fromtimestamp(value / 1000.0, tz=timezone.utc))

    out: dict[str, dict[str, Any]] = {}
    for task_id in sorted(task_ids):
        entry = events.get(task_id)
        if entry is None:
            out[task_id] = {
                "status": "unavailable",
                "gate_verdict": None,
                "done": False,
                "done_at": None,
                "gate_settled_at": None,
                "source": "tide.task_event",
                "observed_events": 0,
                "scope": "task",
            }
            continue
        gate = entry["gate"]
        verdict = gate.get("verdict") if gate else None
        if gate is not None:
            if verdict == "pass":
                status = "passed"
            elif verdict == "fail":
                status = "failed"
            else:
                status = "gate_settled"
        elif entry["done_at_ms"] is not None:
            status = "done"
        elif entry["forced_closed_at_ms"] is not None:
            status = "forced_closed"
        elif entry["skip_ci_at_ms"] is not None:
            status = "ci_pending_skipped"
        else:
            status = "unknown"
        out[task_id] = {
            "status": status,
            "gate_verdict": verdict,
            "scope": "task",
            "done": entry["done_at_ms"] is not None,
            "done_at": iso_ms(entry["done_at_ms"]),
            "gate_settled_at": iso_ms(gate["at_ms"]) if gate else None,
            "source": "tide.task_event",
            "observed_events": entry["count"],
        }
    return out


_WORK_DETAIL_LIMIT = 20
_WORK_EMPTY_COUNTS = {"evidence": 0, "ledger": 0, "run": 0, "settlement": 0}


def _work_evidence_item(item: dict[str, Any], iso_ms) -> dict[str, Any]:
    record = item.get("record") if isinstance(item.get("record"), dict) else {}
    evidence = record.get("evidence") if isinstance(record.get("evidence"), dict) else {}
    verdict = record.get("verdict") if isinstance(record.get("verdict"), dict) else {}
    failed = verdict.get("failed") if isinstance(verdict.get("failed"), list) else []
    unknown = verdict.get("unknown") if isinstance(verdict.get("unknown"), list) else []
    facts = evidence.get("facts") if isinstance(evidence.get("facts"), dict) else {}
    return {
        "record_seq": item.get("seq"),
        "source_fact_id": item.get("fact_id"),
        "at": iso_ms(item.get("at_ms")),
        "executor": record.get("executor"),
        "kind": record.get("kind"),
        "success": evidence.get("success"),
        "output": evidence.get("output"),
        "failure_class": evidence.get("failureClass") or record.get("failureClass"),
        "retryable": (
            evidence.get("retryable")
            if evidence.get("retryable") is not None
            else record.get("retryable")
        ),
        "error": evidence.get("error") or record.get("error"),
        "facts": facts,
        "verdict_outcome": verdict.get("outcome"),
        "verdict_failed_ids": [
            str(v.get("id"))
            for v in failed
            if isinstance(v, dict) and v.get("id") is not None
        ],
        "verdict_unknown_ids": [
            str(v.get("id"))
            for v in unknown
            if isinstance(v, dict) and v.get("id") is not None
        ],
    }


def _work_ledger_item(item: dict[str, Any], iso_ms) -> dict[str, Any]:
    record = item.get("record") if isinstance(item.get("record"), dict) else {}
    return {
        "record_seq": item.get("seq"),
        "source_fact_id": item.get("fact_id"),
        "at": iso_ms(item.get("at_ms")),
        "run_id": record.get("run") or record.get("id"),
        "outcome": record.get("outcome"),
        "tool": record.get("tool"),
        "kind": record.get("kind"),
        "executor": record.get("executor"),
        "provider": record.get("provider"),
        "model": record.get("model"),
        "tokens_in": record.get("tokensIn"),
        "tokens_out": record.get("tokensOut"),
        "tokens_total": record.get("tokens"),
        "cost_usd": record.get("costUsd"),
        "latency_ms": record.get("latency"),
        "output": record.get("output"),
        "started_at": record.get("startedAt"),
        "ended_at": record.get("endedAt"),
        "ts": record.get("ts"),
        "source": record.get("source"),
    }


def _work_empty_evidence(task_id: Optional[str]) -> dict[str, Any]:
    return {
        "source": None,
        "task_id": task_id,
        "status": "unavailable",
        "records_observed": 0,
        "counts": dict(_WORK_EMPTY_COUNTS),
        "latest_evidence": None,
        "latest_ledger": None,
        "evidence": [],
        "ledger": [],
        "truncated": False,
    }


def _work_task_prompt(card: Any) -> Optional[str]:
    if not isinstance(card, dict):
        return None
    raw_input = card.get("input") if isinstance(card.get("input"), dict) else {}
    prompt = raw_input.get("prompt")
    if isinstance(prompt, str):
        return prompt
    if prompt is None:
        return None
    try:
        return json.dumps(prompt, ensure_ascii=False)
    except (TypeError, ValueError):
        return str(prompt)


def _work_empty_task_input(task_id: Optional[str]) -> dict[str, Any]:
    return {
        "source": None,
        "status": "unavailable",
        "task_id": task_id,
        "space": None,
        "state": None,
        "updated_at": None,
        "prompt": None,
        "prompt_chars": 0,
        "card": None,
        "acceptance": None,
        "ability_refs": None,
        "task_snapshot": None,
    }


def _work_task_inputs(
    conn,
    *,
    tenant_id: str,
    task_ids: set[str],
) -> dict[str, dict[str, Any]]:
    """Load the latest collected work task card snapshot per task_id.

    Task cards live in ``fleet.work_tasks`` and are collected as
    ``facet.work_task`` facts. Newest ``(updated_at_ms, fact_id)`` wins; no
    task fact returns no entry so callers emit explicit ``unavailable``.
    """
    if not task_ids:
        return {}
    store.set_tenant(conn, tenant_id)
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            SELECT fact_id, payload
            FROM obs_fact_events
            WHERE tenant_id = %s
              AND schema_name = 'facet.work_task'
              AND payload->>'task_id' = ANY(%s)
            ORDER BY (payload->>'updated_at_ms')::bigint, fact_id
            """,
            (tenant_id, sorted(task_ids)),
        )
        rows = [dict(r) for r in cur.fetchall()]

    def iso_ms(value: Optional[int]) -> Optional[str]:
        if value is None:
            return None
        return iso_utc(datetime.fromtimestamp(value / 1000.0, tz=timezone.utc))

    latest: dict[str, tuple[int, str, dict[str, Any]]] = {}
    for row in rows:
        payload = row.get("payload") or {}
        task_id = str(payload.get("task_id") or "")
        if not task_id:
            continue
        updated_ms = payload.get("updated_at_ms")
        try:
            updated_int = int(updated_ms)
        except (TypeError, ValueError):
            continue
        fact_id = str(row.get("fact_id") or "")
        prev = latest.get(task_id)
        if prev is None or (updated_int, fact_id) >= (prev[0], prev[1]):
            latest[task_id] = (updated_int, fact_id, payload)

    out: dict[str, dict[str, Any]] = {}
    for task_id, (updated_int, _fact_id, payload) in latest.items():
        task = payload.get("task") if isinstance(payload.get("task"), dict) else {}
        card = task.get("card") if isinstance(task.get("card"), dict) else None
        prompt = _work_task_prompt(card)
        acceptance = task.get("acceptance")
        if not isinstance(acceptance, list) and isinstance(card, dict):
            acceptance = card.get("acceptance")
        ability_refs = card.get("abilityRefs") if isinstance(card, dict) else None
        out[task_id] = {
            "source": "facet.work_task",
            "status": "available",
            "task_id": task_id,
            "space": payload.get("space") or task.get("space"),
            "state": payload.get("state") or task.get("state"),
            "updated_at": iso_ms(updated_int),
            "prompt": prompt,
            "prompt_chars": len(prompt) if isinstance(prompt, str) else 0,
            "card": card,
            "acceptance": acceptance,
            "ability_refs": ability_refs if isinstance(ability_refs, list) else None,
            "task_snapshot": task,
        }
    return out


def _work_task_details(
    conn,
    *,
    tenant_id: str,
    task_ids: set[str],
    evidence_limit: int = _WORK_DETAIL_LIMIT,
) -> tuple[
    dict[str, dict[str, Any]],
    dict[str, dict[str, Any]],
    dict[str, dict[str, dict[str, Any]]],
    dict[str, dict[str, dict[str, Any]]],
]:
    """Derive per-task and per-attempt outcomes/evidence from work records.

    `facet work` runs produce evidence/ledger/run/settlement records in the
    shared work ledger keyed by task_id. Newer rows carry `executionId` copied
    from the ability spawn execution; those rows are grouped per
    `(task_id, execution_id)` so each spawn can be attributed its own attempt
    outcome/evidence instead of the task's latest verdict. Rows without
    executionId remain task-scoped fallback (`scope="task"`). The latest run's
    explicit verdict (pass/fail) is authoritative; settlement state is a
    fallback (`committed` -> done, `predicate_failed` -> failed). Evidence and
    ledger records are capped to the newest records per kind with an explicit
    `truncated` flag; missing observations stay explicit/unavailable.
    """
    if not task_ids:
        return {}, {}, {}, {}
    if evidence_limit < 1:
        raise ValueError("evidence_limit must be >= 1")
    store.set_tenant(conn, tenant_id)
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            SELECT fact_id, occurred_at, payload
            FROM obs_fact_events
            WHERE tenant_id = %s
              AND schema_name = 'facet.work_record'
              AND payload->>'task_id' = ANY(%s)
            ORDER BY occurred_at, fact_id
            """,
            (tenant_id, sorted(task_ids)),
        )
        rows = [dict(r) for r in cur.fetchall()]

    def iso_ms(value: Optional[int]) -> Optional[str]:
        if value is None:
            return None
        return iso_utc(datetime.fromtimestamp(value / 1000.0, tz=timezone.utc))

    def new_group() -> dict[str, Any]:
        return {
            "count": 0,
            "runs": [],
            "settlements": [],
            "evidences": [],
            "ledgers": [],
        }

    grouped: dict[str, dict[str, Any]] = {}
    exec_grouped: dict[str, dict[str, dict[str, Any]]] = {}
    for row in rows:
        payload = row.get("payload") or {}
        task_id = str(payload.get("task_id") or "")
        if not task_id:
            continue
        kind = str(payload.get("kind") or "")
        if kind not in ("run", "settlement", "evidence", "ledger"):
            continue
        record = payload.get("record") if isinstance(payload.get("record"), dict) else {}
        at_ms = payload.get("at_ms")
        if at_ms is None:
            at_ms = _iso_ms(row.get("occurred_at"))
        if at_ms is None:
            continue
        seq = payload.get("record_seq")
        try:
            seq_int = int(seq) if seq is not None else 0
        except (TypeError, ValueError):
            seq_int = 0
        entry = grouped.setdefault(task_id, new_group())
        entry["count"] += 1
        item = {
            "at_ms": int(at_ms),
            "seq": seq_int,
            "record": record,
            "fact_id": row.get("fact_id"),
        }
        exec_id = record.get("executionId")
        if exec_id is None:
            exec_id = record.get("execution_id")
        exec_key = str(exec_id) if exec_id not in (None, "") else None
        targets = [entry]
        if exec_key:
            exec_entry = exec_grouped.setdefault(task_id, {}).setdefault(exec_key, new_group())
            exec_entry["count"] += 1
            targets.append(exec_entry)
        for target in targets:
            if kind == "run":
                target["runs"].append(item)
            elif kind == "settlement":
                target["settlements"].append(item)
            elif kind == "evidence":
                target["evidences"].append(item)
            elif kind == "ledger":
                target["ledgers"].append(item)

    def by_time(item: dict[str, Any]) -> tuple[int, int]:
        return (item["at_ms"], item["seq"])

    def summarize_group(
        entry: dict[str, Any],
        task_id: str,
        *,
        execution_id: Optional[str] = None,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        runs = sorted(entry["runs"], key=by_time)
        settlements = sorted(entry["settlements"], key=by_time)
        evidences = sorted(entry["evidences"], key=by_time)
        ledgers = sorted(entry["ledgers"], key=by_time)
        latest_run = runs[-1]["record"] if runs else {}
        latest_run_at = runs[-1]["at_ms"] if runs else None
        latest_settlement = settlements[-1]["record"] if settlements else {}
        latest_settlement_at = settlements[-1]["at_ms"] if settlements else None
        work_verdict = (
            latest_run.get("verdict") if latest_run.get("verdict") in ("pass", "fail") else None
        )
        work_state = latest_run.get("state") or latest_settlement.get("state")
        latest_at = max(
            [v for v in (latest_run_at, latest_settlement_at) if v is not None],
            default=None,
        )
        settlement_state = latest_settlement.get("state")
        if work_verdict == "pass":
            status = "passed"
        elif work_verdict == "fail":
            status = "failed"
        elif work_state == "predicate_failed" or settlement_state == "predicate_failed":
            status = "failed"
        elif work_state == "committed" or settlement_state == "committed":
            status = "done"
        else:
            status = "unknown"
        done = status in ("passed", "failed", "done")
        executor_kind = latest_run.get("executorKind")
        if executor_kind is None:
            executor_kind = latest_run.get("executor_kind")
        outcome: dict[str, Any] = {
            "status": status,
            "gate_verdict": work_verdict,
            "done": done,
            "done_at": iso_ms(latest_at) if done else None,
            "gate_settled_at": iso_ms(latest_run_at) if work_verdict else None,
            "source": "facet.work_record",
            "observed_events": entry["count"],
            "work_state": work_state,
            "work_verdict": work_verdict,
            "executor": latest_run.get("executor"),
            "executor_kind": executor_kind,
            "reason": latest_settlement.get("reason") if settlements else None,
            "latest_at": iso_ms(latest_at),
            "scope": "attempt" if execution_id else "task",
        }
        if execution_id:
            outcome["execution_id"] = execution_id
        evidence_items = [_work_evidence_item(item, iso_ms) for item in evidences]
        ledger_items = [_work_ledger_item(item, iso_ms) for item in ledgers]
        evidence_out = evidence_items[-evidence_limit:]
        ledger_out = ledger_items[-evidence_limit:]
        detail: dict[str, Any] = {
            "source": "facet.work_record",
            "task_id": task_id,
            "status": "available" if evidence_items or ledger_items else "unavailable",
            "records_observed": entry["count"],
            "counts": {
                "evidence": len(evidence_items),
                "ledger": len(ledger_items),
                "run": len(runs),
                "settlement": len(settlements),
            },
            "evidence": evidence_out,
            "ledger": ledger_out,
            "latest_evidence": evidence_out[-1] if evidence_out else None,
            "latest_ledger": ledger_out[-1] if ledger_out else None,
            "truncated": len(evidence_items) > len(evidence_out)
            or len(ledger_items) > len(ledger_out),
            "scope": "attempt" if execution_id else "task",
            "preservation": {
                "limit": evidence_limit,
                "evidence_observed": len(evidence_items),
                "evidence_returned": len(evidence_out),
                "evidence_omitted": max(0, len(evidence_items) - len(evidence_out)),
                "ledger_observed": len(ledger_items),
                "ledger_returned": len(ledger_out),
                "ledger_omitted": max(0, len(ledger_items) - len(ledger_out)),
                "full_evidence_sha256": _canonical_sha256(evidence_items),
                "full_ledger_sha256": _canonical_sha256(ledger_items),
                "source_table": "bench_obs.obs_fact_events",
                "source_schema": "facet.work_record",
                "recovery": "full evidence/ledger remain in obs_fact_events; re-export with a larger evidence_limit or fetch source_fact_id rows to recover omitted entries",
            },
        }
        if execution_id:
            detail["execution_id"] = execution_id
        return outcome, detail

    out: dict[str, dict[str, Any]] = {}
    details: dict[str, dict[str, Any]] = {}
    execution_outcomes: dict[str, dict[str, dict[str, Any]]] = {}
    execution_details: dict[str, dict[str, dict[str, Any]]] = {}
    for task_id in sorted(task_ids):
        entry = grouped.get(task_id)
        if entry is None:
            continue
        outcome, detail = summarize_group(entry, task_id)
        out[task_id] = outcome
        details[task_id] = detail
        for execution_id in sorted(exec_grouped.get(task_id, {})):
            attempt_outcome, attempt_detail = summarize_group(
                exec_grouped[task_id][execution_id],
                task_id,
                execution_id=execution_id,
            )
            execution_outcomes.setdefault(task_id, {})[execution_id] = attempt_outcome
            execution_details.setdefault(task_id, {})[execution_id] = attempt_detail
    return out, details, execution_outcomes, execution_details


_WORK_TRANSCRIPT_LIMIT = 50


def _work_transcript_item(item: dict[str, Any], iso_ms) -> dict[str, Any]:
    record = item.get("record") if isinstance(item.get("record"), dict) else {}
    raw_tools = record.get("toolEvents") if isinstance(record.get("toolEvents"), list) else []
    tool_events: list[dict[str, Any]] = []
    for ev in raw_tools:
        if not isinstance(ev, dict):
            continue
        out = {
            "type": ev.get("type"),
            "call_id": ev.get("callId"),
            "tool_name": ev.get("toolName"),
        }
        if ev.get("args") is not None:
            out["args"] = ev.get("args")
        if ev.get("resultText") is not None:
            out["result_text"] = ev.get("resultText")
        if ev.get("isError") is not None:
            out["is_error"] = bool(ev.get("isError"))
        tool_events.append(out)
    return {
        "record_seq": item.get("seq"),
        "source_fact_id": item.get("fact_id"),
        "at": iso_ms(item.get("at_ms")),
        "started_at": iso_ms(record.get("startedAt")) or iso_ms(item.get("at_ms")),
        "ended_at": iso_ms(record.get("endedAt")),
        "duration_ms": record.get("durationMs"),
        "execution_id": record.get("executionId"),
        "mount_id": record.get("mountId"),
        "ability_digest": record.get("abilityDigest"),
        "session_id": record.get("sessionId"),
        "session_key": record.get("sessionKey"),
        "harness": record.get("harness"),
        "model": record.get("model"),
        "space": record.get("space"),
        "node": record.get("node"),
        "surface": record.get("surface"),
        "role": record.get("role"),
        "build_sha": record.get("buildSha"),
        "built_at": record.get("builtAt"),
        "prompt_renderer": record.get("promptRenderer"),
        "runtime_assembly_id": record.get("runtimeAssemblyId"),
        "runtime_assembly_digest": record.get("runtimeAssemblyDigest"),
        "system_prompt_digest": record.get("systemPromptDigest"),
        "system_prompt_chars": record.get("systemPromptChars"),
        "attempt": record.get("attempt"),
        "turn_index": record.get("turnIndex"),
        "prompt": record.get("prompt"),
        "prompt_chars": record.get("promptChars"),
        "response": record.get("response"),
        "response_chars": record.get("responseChars"),
        "stop_reason": record.get("stopReason"),
        "usage": record.get("usage"),
        "context_window": record.get("contextWindow"),
        "cost": record.get("cost"),
        "cancelled": record.get("cancelled") is True,
        "resumed": record.get("resumed"),
        "resume_degraded": record.get("resumeDegraded") is True,
        "tool_events": tool_events,
        "tool_event_count": len(tool_events),
        "error": record.get("error"),
        "error_code": record.get("errorCode"),
    }


def _work_empty_transcript(task_id: Optional[str], execution_id: Optional[str]) -> dict[str, Any]:
    return {
        "source": None,
        "task_id": task_id,
        "execution_id": execution_id,
        "status": "unavailable",
        "matched_by": None,
        "records_observed": 0,
        "task_transcript_records": 0,
        "entries": [],
        "truncated": False,
        "reason": "no_transcript_observations",
    }


def _execution_transcript(
    task_id: Optional[str],
    execution_id: Optional[str],
    transcripts_by_task: dict[str, dict[Optional[str], list[dict[str, Any]]]],
    iso_ms,
    limit: int = _WORK_TRANSCRIPT_LIMIT,
) -> dict[str, Any]:
    if limit < 1:
        raise ValueError("transcript_limit must be >= 1")
    task_map = transcripts_by_task.get(task_id or "") or {}
    task_total = sum(len(entries) for entries in task_map.values())
    selected = task_map.get(execution_id, []) if execution_id else []
    if not selected:
        out = _work_empty_transcript(task_id, execution_id)
        if task_total:
            out.update(
                {
                    "source": "facet.work_record",
                    "task_transcript_records": task_total,
                    "reason": "no_transcript_for_execution" if execution_id else "no_execution_id",
                }
            )
        return out
    items = sorted(selected, key=lambda item: (item["at_ms"], item["seq"]))
    all_entries = [_work_transcript_item(item, iso_ms) for item in items]
    entries = all_entries[-limit:]
    return {
        "source": "facet.work_record",
        "task_id": task_id,
        "execution_id": execution_id,
        "status": "available",
        "matched_by": "execution_id",
        "records_observed": len(items),
        "task_transcript_records": task_total,
        "entries": entries,
        "truncated": len(items) > len(entries),
        "reason": None,
        "preservation": {
            "limit": limit,
            "entries_observed": len(items),
            "entries_returned": len(entries),
            "entries_omitted": max(0, len(items) - len(entries)),
            "full_entries_sha256": _canonical_sha256(all_entries),
            "source_table": "bench_obs.obs_fact_events",
            "source_schema": "facet.work_record",
            "recovery": "full transcript rows remain in obs_fact_events (kind=transcript); entries[].source_fact_id pinpoints returned rows and re-export with a larger transcript_limit recovers omitted turns",
        },
    }


def _work_task_transcripts(
    conn,
    *,
    tenant_id: str,
    task_ids: set[str],
) -> dict[str, dict[Optional[str], list[dict[str, Any]]]]:
    """Load collected work `transcript` records grouped by task_id and execution_id.

    Transcript rows are append-only `facet.work_record` facts with
    `payload.kind == "transcript"`; entries for a task but a different ability
    spawn execution stay in a separate bucket so attempts are never mixed.
    """
    if not task_ids:
        return {}
    store.set_tenant(conn, tenant_id)
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            SELECT fact_id, payload
            FROM obs_fact_events
            WHERE tenant_id = %s
              AND schema_name = 'facet.work_record'
              AND payload->>'kind' = 'transcript'
              AND payload->>'task_id' = ANY(%s)
            ORDER BY occurred_at, fact_id
            """,
            (tenant_id, sorted(task_ids)),
        )
        rows = [dict(r) for r in cur.fetchall()]
    out: dict[str, dict[Optional[str], list[dict[str, Any]]]] = {}
    for row in rows:
        payload = row.get("payload") or {}
        task_id = str(payload.get("task_id") or "")
        if not task_id:
            continue
        record = payload.get("record") if isinstance(payload.get("record"), dict) else {}
        at_ms = payload.get("at_ms")
        if at_ms is None:
            at_ms = _iso_ms(row.get("occurred_at"))
        if at_ms is None:
            continue
        seq = payload.get("record_seq")
        try:
            seq_int = int(seq) if seq is not None else 0
        except (TypeError, ValueError):
            seq_int = 0
        execution_id = record.get("executionId")
        execution_key = str(execution_id) if execution_id not in (None, "") else None
        out.setdefault(task_id, {}).setdefault(execution_key, []).append(
            {
                "at_ms": int(at_ms),
                "seq": seq_int,
                "record": record,
                "fact_id": row.get("fact_id"),
            }
        )
    return out


def _tide_session_task_ids(
    conn,
    *,
    tenant_id: str,
    session_ids: set[str],
) -> dict[str, str]:
    """Resolve session_id -> task_id from collected tide.session_opened facts.

    Spawn snapshots normally carry task_id directly; this fallback is explicit
    (recorded as task_id_source=tide.session_opened) for executions recorded
    with only a session link.
    """
    if not session_ids:
        return {}
    store.set_tenant(conn, tenant_id)
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            SELECT payload->>'session_id' AS session_id,
                   payload->>'task_id' AS task_id
            FROM obs_fact_events
            WHERE tenant_id = %s
              AND schema_name = 'tide.session_opened'
              AND payload->>'session_id' = ANY(%s)
            ORDER BY occurred_at DESC, fact_id DESC
            """,
            (tenant_id, sorted(session_ids)),
        )
        rows = [dict(r) for r in cur.fetchall()]
    out: dict[str, str] = {}
    for row in rows:
        sid = str(row.get("session_id") or "")
        tid = str(row.get("task_id") or "")
        if sid and tid and sid not in out:
            out[sid] = tid
    return out


def _jsonl_digest(records: list[dict[str, Any]]) -> tuple[str, str]:
    lines = [
        json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        for record in records
    ]
    text = ("\n".join(lines) + "\n") if lines else ""
    return text, hashlib.sha256(text.encode("utf-8")).hexdigest()


def _build_decision_summaries(
    decisions: list[dict[str, Any]],
    records: list[dict[str, Any]],
    *,
    tenant_id: str,
) -> list[dict[str, Any]]:
    """Deterministic (domain, bucket) aggregation over exported decisions and records."""
    cells: dict[tuple[str, str], dict[str, Any]] = {}

    def cell_for(domain: str, bucket: str) -> dict[str, Any]:
        key = (domain, bucket)
        if key not in cells:
            cells[key] = {
                "metric_records": 0,
                "metric_definitions": set(),
                "decisions": [],
            }
        return cells[key]

    for record in records:
        cell = cell_for(record["domain"], record["time"]["bucket"])
        cell["metric_records"] += 1
        cell["metric_definitions"].add(record["metric"]["definition_id"])
    for decision in decisions:
        cell_for(decision["domain"], decision["bucket"])["decisions"].append(decision)

    summaries: list[dict[str, Any]] = []
    for domain, bucket in sorted(cells):
        cell = cells[(domain, bucket)]
        by_type: dict[str, dict[str, Any]] = {}
        for decision in cell["decisions"]:
            dtype = str(decision.get("decision_type") or "unknown")
            entry = by_type.setdefault(
                dtype,
                {"count": 0, "by_decision": {}, "by_outcome": {}},
            )
            entry["count"] += 1
            decision_value = str(decision.get("decision") or "unknown")
            outcome_value = str(decision.get("outcome") or "unknown")
            entry["by_decision"][decision_value] = entry["by_decision"].get(decision_value, 0) + 1
            entry["by_outcome"][outcome_value] = entry["by_outcome"].get(outcome_value, 0) + 1
        for entry in by_type.values():
            entry["by_decision"] = dict(sorted(entry["by_decision"].items()))
            entry["by_outcome"] = dict(sorted(entry["by_outcome"].items()))
        summaries.append(
            {
                "schema": DECISION_SUMMARY_SCHEMA,
                "tenant_id": tenant_id,
                "domain": domain,
                "ability": DOMAIN_ABILITIES.get(domain, "unknown"),
                "bucket": bucket,
                "decision_count": len(cell["decisions"]),
                "decision_types": dict(sorted(by_type.items())),
                "metric_record_count": cell["metric_records"],
                "metric_definition_count": len(cell["metric_definitions"]),
            }
        )
    return summaries




def _obs_number(value: Any) -> Optional[float]:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return value


def _training_signals(spawn: dict[str, Any]) -> dict[str, Any]:
    """Normalize observed latency/tokens/cost with explicit provenance.

    Transcript observations take precedence over work-ledger observations;
    a missing value stays null.  Zero values reported by a harness (e.g.
    opencode) are preserved as observed zeros and distinguishable by source.
    """
    transcript = (
        spawn.get("execution_transcript")
        if isinstance(spawn.get("execution_transcript"), dict)
        else {}
    )
    entries = (
        transcript.get("entries") if isinstance(transcript.get("entries"), list) else []
    )
    dict_entries = [entry for entry in entries if isinstance(entry, dict)]

    latency_ms: Optional[float] = None
    latency_source: Optional[str] = None
    observed_durations = []
    for entry in dict_entries:
        value = _obs_number(entry.get("duration_ms"))
        if value is not None and value >= 0:
            observed_durations.append(value)
    if observed_durations:
        latency_ms = sum(observed_durations)
        latency_source = "transcript.duration_ms"
    else:
        evidence = (
            spawn.get("execution_evidence")
            if isinstance(spawn.get("execution_evidence"), dict)
            else {}
        )
        latest_ledger = (
            evidence.get("latest_ledger")
            if isinstance(evidence.get("latest_ledger"), dict)
            else {}
        )
        value = _obs_number(latest_ledger.get("latency_ms"))
        if value is not None:
            latency_ms = value
            latency_source = "execution_evidence.latest_ledger.latency_ms"

    tokens: Optional[dict[str, Any]] = None
    tokens_source: Optional[str] = None
    token_input: list[float] = []
    token_output: list[float] = []
    token_total: list[float] = []
    turns_with_usage = 0
    for entry in dict_entries:
        usage = entry.get("usage")
        if not isinstance(usage, dict):
            continue
        inp = _obs_number(usage.get("inputTokens"))
        if inp is None:
            inp = _obs_number(usage.get("input_tokens"))
        out = _obs_number(usage.get("outputTokens"))
        if out is None:
            out = _obs_number(usage.get("output_tokens"))
        total = _obs_number(usage.get("totalTokens"))
        if total is None:
            total = _obs_number(usage.get("total_tokens"))
        if inp is None and out is None and total is None:
            continue
        turns_with_usage += 1
        if inp is not None:
            token_input.append(inp)
        if out is not None:
            token_output.append(out)
        if total is not None:
            token_total.append(total)
    if turns_with_usage:
        tokens = {
            "input": sum(token_input) if token_input else None,
            "output": sum(token_output) if token_output else None,
            "total": sum(token_total) if token_total else None,
            "turns_observed": turns_with_usage,
        }
        tokens_source = "transcript.usage"
    else:
        evidence = (
            spawn.get("execution_evidence")
            if isinstance(spawn.get("execution_evidence"), dict)
            else {}
        )
        latest_ledger = (
            evidence.get("latest_ledger")
            if isinstance(evidence.get("latest_ledger"), dict)
            else {}
        )
        inp = _obs_number(latest_ledger.get("tokens_in"))
        out = _obs_number(latest_ledger.get("tokens_out"))
        total = _obs_number(latest_ledger.get("tokens_total"))
        if inp is not None or out is not None or total is not None:
            tokens = {
                "input": inp,
                "output": out,
                "total": total,
                "turns_observed": None,
            }
            tokens_source = "execution_evidence.latest_ledger.tokens"

    cost: Optional[dict[str, Any]] = None
    cost_source: Optional[str] = None
    cost_amounts: list[float] = []
    cost_currencies: set[str] = set()
    for entry in dict_entries:
        raw_cost = entry.get("cost")
        amount: Optional[float] = None
        currency: Optional[str] = None
        if isinstance(raw_cost, dict):
            amount = _obs_number(raw_cost.get("amount"))
            raw_currency = raw_cost.get("currency")
            if isinstance(raw_currency, str) and raw_currency:
                currency = raw_currency
        else:
            amount = _obs_number(raw_cost)
        if amount is None:
            continue
        cost_amounts.append(amount)
        if currency:
            cost_currencies.add(currency)
    if cost_amounts:
        if len(cost_currencies) <= 1:
            cost = {
                "amount": sum(cost_amounts),
                "currency": next(iter(cost_currencies)) if cost_currencies else None,
            }
        else:
            cost = {
                "amount": None,
                "currency": None,
                "currencies": sorted(cost_currencies),
            }
        cost_source = "transcript.cost"
    else:
        evidence = (
            spawn.get("execution_evidence")
            if isinstance(spawn.get("execution_evidence"), dict)
            else {}
        )
        latest_ledger = (
            evidence.get("latest_ledger")
            if isinstance(evidence.get("latest_ledger"), dict)
            else {}
        )
        amount = _obs_number(latest_ledger.get("cost_usd"))
        if amount is not None:
            cost = {"amount": amount, "currency": "USD"}
            cost_source = "execution_evidence.latest_ledger.cost_usd"

    return {
        "schema": TRAINING_SIGNALS_SCHEMA,
        "latency_ms": latency_ms,
        "latency_source": latency_source,
        "tokens": tokens,
        "tokens_source": tokens_source,
        "cost": cost,
        "cost_source": cost_source,
    }


def _training_group(spawn: dict[str, Any]) -> dict[str, Any]:
    """Split-safe sample grouping key for downstream train/val/test splits.

    Multiple attempts of the same task must stay in one split, so a spawn
    inherits ``task:<task_id>`` whenever task_id is observed (directly or via
    explicit tide.session_opened inference).  Missing task_id never collapses
    into one shared unknown bucket: each execution gets its own unique
    ``execution:<spawn_execution_id>`` fallback group.
    """
    execution_id = spawn.get("spawn_execution_id")
    sample_key = str(execution_id) if execution_id not in (None, "") else None
    task_id = spawn.get("task_id")
    if task_id not in (None, ""):
        return {
            "schema": TRAINING_GROUP_SCHEMA,
            "sample_key": sample_key,
            "group_key": f"task:{task_id}",
            "group_key_basis": "task_id",
            "task_group": str(task_id),
            "task_group_source": spawn.get("task_id_source") or "execution",
        }
    return {
        "schema": TRAINING_GROUP_SCHEMA,
        "sample_key": sample_key,
        "group_key": f"execution:{sample_key}" if sample_key else None,
        "group_key_basis": "execution_fallback",
        "task_group": None,
        "task_group_source": None,
    }


def _training_sample(spawn: dict[str, Any]) -> dict[str, Any]:
    """Deterministic training-sample completeness classification.

    complete: task input prompt + observed outcome + transcript response with
    no transcript error.
    partial: at least one of task input prompt, observed outcome or transcript
    is present, but the sample is not complete (missing component, error turn,
    empty response or unavailable outcome).
    unusable: none of task input prompt, observed outcome or transcript exists.
    The tier is derived only from observed fields; ability_count == 1 is
    reported separately as a flag/filter, never baked into the tier.
    outcome_scope reflects whether the outcome came from executionId-matched
    attempt records (`attempt`) or task-level fallback (`task`).
    """
    task_input = (
        spawn.get("task_input") if isinstance(spawn.get("task_input"), dict) else {}
    )
    prompt = task_input.get("prompt")
    has_task_input = (
        task_input.get("status") == "available"
        and isinstance(prompt, str)
        and bool(prompt.strip())
    )
    acceptance = task_input.get("acceptance")
    has_acceptance = (
        task_input.get("status") == "available"
        and isinstance(acceptance, list)
        and bool(acceptance)
    )
    outcome = spawn.get("outcome") if isinstance(spawn.get("outcome"), dict) else {}
    outcome_status = str(outcome.get("status") or "unavailable")
    has_outcome = outcome_status not in ("", "unknown", "unavailable")
    raw_scope = outcome.get("scope") if isinstance(outcome.get("scope"), str) else None
    outcome_scope = "attempt" if raw_scope == "attempt" else "task"
    transcript = (
        spawn.get("execution_transcript")
        if isinstance(spawn.get("execution_transcript"), dict)
        else {}
    )
    entries = (
        transcript.get("entries") if isinstance(transcript.get("entries"), list) else []
    )
    dict_entries = [entry for entry in entries if isinstance(entry, dict)]
    has_transcript = transcript.get("status") == "available" and bool(dict_entries)
    transcript_truncated = transcript.get("truncated") is True
    evidence = (
        spawn.get("execution_evidence")
        if isinstance(spawn.get("execution_evidence"), dict)
        else {}
    )
    evidence_truncated = evidence.get("truncated") is True
    has_response = any(
        isinstance(entry.get("response"), str) and entry.get("response").strip()
        for entry in dict_entries
    )
    has_error = any(bool(entry.get("error")) for entry in dict_entries)
    has_tool_events = any(bool(entry.get("tool_events")) for entry in dict_entries)
    has_build_sha = any(bool(entry.get("build_sha")) for entry in dict_entries)
    has_prompt_digest = any(
        bool(entry.get("system_prompt_digest")) for entry in dict_entries
    )
    latest_evidence = (
        evidence.get("latest_evidence")
        if isinstance(evidence.get("latest_evidence"), dict)
        else {}
    )
    raw_failure_class = latest_evidence.get("failure_class")
    if not (isinstance(raw_failure_class, str) and raw_failure_class.strip()):
        evidence_facts = (
            latest_evidence.get("facts")
            if isinstance(latest_evidence.get("facts"), dict)
            else {}
        )
        raw_failure_class = evidence_facts.get("failureClass")
    failure_class = (
        raw_failure_class.strip()
        if isinstance(raw_failure_class, str) and raw_failure_class.strip()
        else None
    )

    missing: list[str] = []
    if not has_task_input:
        missing.append("task_input_prompt")
    if not has_outcome:
        missing.append("outcome")
    if not has_transcript:
        missing.append("transcript")
    elif not has_response:
        missing.append("transcript_response")
    quality_issue_codes: list[str] = []
    if not has_task_input:
        quality_issue_codes.append("missing_task_input_prompt")
    if not has_outcome:
        quality_issue_codes.append("missing_outcome")
    if not has_transcript:
        quality_issue_codes.append("missing_transcript")
    elif not has_response:
        quality_issue_codes.append("missing_transcript_response")
    if has_error:
        quality_issue_codes.append("transcript_error")
    if transcript_truncated:
        quality_issue_codes.append("transcript_truncated")
    if evidence_truncated:
        quality_issue_codes.append("evidence_truncated")

    if has_task_input and has_outcome and has_response and not has_error:
        tier = "complete"
    elif has_task_input or has_outcome or has_transcript:
        tier = "partial"
    else:
        tier = "unusable"

    signals = (
        spawn.get("training_signals")
        if isinstance(spawn.get("training_signals"), dict)
        else _training_signals(spawn)
    )
    flags: set[str] = set()
    if spawn.get("ability_count") == 1:
        flags.add("single_ability")
    else:
        flags.add("multi_ability")
    if has_outcome:
        if outcome_status == "passed":
            flags.add("outcome_passed")
        elif outcome_status == "failed":
            flags.add("outcome_failed")
    if has_acceptance:
        flags.add("with_acceptance")
    if has_error:
        flags.add("with_error_transcript")
    if transcript_truncated:
        flags.add("with_truncated_transcript")
    if evidence_truncated:
        flags.add("with_truncated_evidence")
    if has_tool_events:
        flags.add("with_tool_events")
    if isinstance(signals.get("tokens"), dict):
        flags.add("with_observed_usage")
    if isinstance(signals.get("cost"), dict):
        flags.add("with_observed_cost")
    if signals.get("latency_ms") is not None:
        flags.add("with_observed_latency")
    if has_build_sha:
        flags.add("with_build_sha")
    if has_prompt_digest:
        flags.add("with_prompt_digest")

    return {
        "schema": TRAINING_SAMPLE_SCHEMA,
        "tier": tier,
        "single_ability": spawn.get("ability_count") == 1,
        "has_task_input": has_task_input,
        "has_acceptance": has_acceptance,
        "has_outcome": has_outcome,
        "outcome_status": outcome_status if has_outcome else None,
        "outcome_scope": outcome_scope if has_outcome else None,
        "has_transcript": has_transcript,
        "transcript_truncated": transcript_truncated,
        "evidence_truncated": evidence_truncated,
        "has_response": has_response,
        "has_tool_events": has_tool_events,
        "has_error_transcript": has_error,
        "missing": missing,
        "quality_issue_codes": quality_issue_codes,
        "failure_class": failure_class,
        "flags": sorted(flags),
    }



def _normalize_content_text(value: str) -> str:
    return " ".join(unicodedata.normalize("NFKC", value).casefold().split())


def _normalize_acceptance_value(value: Any) -> Any:
    if isinstance(value, str):
        return _normalize_content_text(value)
    if isinstance(value, list):
        return [_normalize_acceptance_value(item) for item in value]
    if isinstance(value, dict):
        return {
            str(key): _normalize_acceptance_value(item)
            for key, item in value.items()
        }
    return value


def _normalized_fingerprints_for_values(
    prompt: Optional[str], acceptance: Any
) -> dict[str, Optional[str]]:
    normalized_prompt_raw = (
        _normalize_content_text(prompt) if isinstance(prompt, str) else ""
    )
    normalized_prompt = normalized_prompt_raw or None
    normalized_acceptance = (
        _normalize_acceptance_value(acceptance) if acceptance is not None else None
    )
    return {
        "normalized_prompt_sha256": (
            hashlib.sha256(normalized_prompt.encode("utf-8")).hexdigest()
            if normalized_prompt is not None
            else None
        ),
        "normalized_acceptance_sha256": (
            _canonical_sha256(normalized_acceptance)
            if acceptance is not None
            else None
        ),
        "normalized_task_input_sha256": (
            _canonical_sha256(
                {
                    "prompt": normalized_prompt,
                    "acceptance": normalized_acceptance,
                }
            )
            if normalized_prompt is not None or normalized_acceptance is not None
            else None
        ),
    }


def _content_fingerprint(spawn: dict[str, Any]) -> dict[str, Any]:
    task_input = (
        spawn.get("task_input") if isinstance(spawn.get("task_input"), dict) else {}
    )
    prompt_raw = task_input.get("prompt")
    prompt = (
        prompt_raw
        if task_input.get("status") == "available"
        and isinstance(prompt_raw, str)
        and prompt_raw.strip()
        else None
    )
    acceptance_raw = task_input.get("acceptance")
    acceptance = (
        acceptance_raw
        if task_input.get("status") == "available" and acceptance_raw is not None
        else None
    )
    prompt_sha = (
        hashlib.sha256(prompt.encode("utf-8")).hexdigest() if prompt is not None else None
    )
    acceptance_sha = (
        _canonical_sha256(acceptance) if acceptance is not None else None
    )
    task_input_sha = (
        _canonical_sha256({"prompt": prompt, "acceptance": acceptance})
        if prompt is not None or acceptance is not None
        else None
    )
    normalized = _normalized_fingerprints_for_values(prompt, acceptance)
    return {
        "schema": CONTENT_FINGERPRINT_SCHEMA,
        "prompt_sha256": prompt_sha,
        "acceptance_sha256": acceptance_sha,
        "task_input_sha256": task_input_sha,
        "normalized_prompt_sha256": normalized["normalized_prompt_sha256"],
        "normalized_acceptance_sha256": normalized["normalized_acceptance_sha256"],
        "normalized_task_input_sha256": normalized["normalized_task_input_sha256"],
        "normalization": CONTENT_NORMALIZATION_POLICY,
        "basis": "exact_raw_prompt_and_canonical_acceptance_json"
        if prompt is not None or acceptance is not None
        else "unavailable",
    }


def _ability_attribution(spawn: dict[str, Any]) -> dict[str, Any]:
    abilities = spawn.get("abilities") if isinstance(spawn.get("abilities"), list) else []
    normalized = [a for a in abilities if isinstance(a, dict)]
    single = spawn.get("ability_count") == 1 and len(normalized) == 1
    primary = (
        {
            "ability_id": normalized[0].get("ability_id"),
            "version": normalized[0].get("version"),
            "digest": normalized[0].get("digest"),
        }
        if single
        else None
    )
    return {
        "schema": ABILITY_ATTRIBUTION_SCHEMA,
        "scope": "single_ability" if single else "multi_ability_unattributed",
        "attributable": single,
        "primary_ability": primary,
        "ability_versions": sorted(
            {
                f"{a.get('ability_id')}@{a.get('version')}"
                for a in normalized
                if a.get("ability_id") and a.get("version")
            }
        ),
        "limit": None
        if single
        else "outcome/tier are execution-level for multi-ability spawns and are not attributed to any single ability; training_rows only includes single-ability samples",
    }


def _training_eligibility(spawn: dict[str, Any]) -> dict[str, Any]:
    sample = (
        spawn.get("training_sample")
        if isinstance(spawn.get("training_sample"), dict)
        else {}
    )
    tier = str(sample.get("tier") or "unusable")
    reasons: list[str] = []
    if tier != "complete":
        reasons.append(f"tier_{tier}")
    if sample.get("single_ability") is not True:
        reasons.append("multi_ability_unattributed")
    if sample.get("has_error_transcript") is True:
        reasons.append("transcript_error")
    if sample.get("transcript_truncated") is True:
        reasons.append("transcript_truncated")
    if sample.get("evidence_truncated") is True:
        reasons.append("evidence_truncated")
    return {
        "schema": TRAINING_ELIGIBILITY_SCHEMA,
        "policy_version": TRAINING_READY_POLICY["schema_version"],
        "eligible": len(reasons) == 0,
        "exclusion_reasons": sorted(reasons),
    }


def _split_bucket(group_key: str, seed: str) -> int:
    digest = hashlib.sha256(f"{seed}:{group_key}".encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") % 10000


def _normalize_split_ratios(
    train_ratio: float,
    validation_ratio: float,
    test_ratio: float,
) -> tuple[float, float, float]:
    values = {
        "train": float(train_ratio),
        "validation": float(validation_ratio),
        "test": float(test_ratio),
    }
    for name, value in values.items():
        if value < 0 or value > 1:
            raise ValueError(f"split ratio out of range: {name}={value}")
    total = values["train"] + values["validation"] + values["test"]
    if abs(total - 1.0) > 1e-6:
        raise ValueError(f"split ratios must sum to 1.0; got {total}")
    return values["train"], values["validation"], values["test"]


def _split_group_components(
    spawns: list[dict[str, Any]],
    split_basis: str,
) -> tuple[dict[str, str], dict[str, Any]]:
    """Map task group keys to split component keys.

    ``group_key`` keeps the legacy one-component-per-task-group behavior.
    ``task_input`` / ``prompt`` additionally union task groups whose eligible
    execution content fingerprints are identical, so the same task input or
    prompt can never land in two different splits.
    """
    if split_basis not in SPLIT_BASIS_VALUES:
        raise ValueError(
            f"split_basis must be one of {list(SPLIT_BASIS_VALUES)}; got {split_basis!r}"
        )
    group_keys = sorted(
        {
            str(group.get("group_key"))
            for spawn in spawns
            for group in [spawn.get("training_group")]
            if isinstance(group, dict) and group.get("group_key")
        }
    )
    if split_basis == "group_key":
        mapping = {key: key for key in group_keys}
        return mapping, {
            "basis": split_basis,
            "cluster_count": len(mapping),
            "multi_group_cluster_count": 0,
            "merged_group_count": 0,
            "clusters": [],
            "clusters_truncated": False,
        }

    parent = {key: key for key in group_keys}

    def find(key: str) -> str:
        while parent[key] != key:
            parent[key] = parent[parent[key]]
            key = parent[key]
        return key

    def union(a: str, b: str) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            if ra < rb:
                parent[rb] = ra
            else:
                parent[ra] = rb

    fp_field = "task_input_sha256" if split_basis == "task_input" else "prompt_sha256"
    groups_by_fp: dict[str, set[str]] = {}
    without_fp_groups: set[str] = set()
    for spawn in spawns:
        group = spawn.get("training_group") if isinstance(spawn.get("training_group"), dict) else {}
        group_key = group.get("group_key")
        if not group_key:
            continue
        fingerprint = spawn.get("content_fingerprint") if isinstance(spawn.get("content_fingerprint"), dict) else {}
        value = fingerprint.get(fp_field)
        if value:
            groups_by_fp.setdefault(str(value), set()).add(str(group_key))
        else:
            without_fp_groups.add(str(group_key))
    for groups in groups_by_fp.values():
        ordered = sorted(groups)
        for other in ordered[1:]:
            union(ordered[0], other)
    components: dict[str, list[str]] = {}
    for key in group_keys:
        components.setdefault(find(key), []).append(key)
    mapping: dict[str, str] = {}
    clusters = []
    for members in components.values():
        members_sorted = sorted(members)
        if len(members_sorted) == 1:
            component_key = members_sorted[0]
        else:
            digest = hashlib.sha256("|".join(members_sorted).encode("utf-8")).hexdigest()[:16]
            component_key = f"leak:{digest}"
            clusters.append(
                {
                    "split_group_key": component_key,
                    "group_keys": members_sorted,
                    "group_count": len(members_sorted),
                }
            )
        for key in members_sorted:
            mapping[key] = component_key
    clusters.sort(key=lambda c: (-c["group_count"], c["split_group_key"]))
    multi_count = len(clusters)
    return mapping, {
        "basis": split_basis,
        "fingerprint_field": fp_field,
        "cluster_count": len(components),
        "multi_group_cluster_count": multi_count,
        "merged_group_count": sum(c["group_count"] for c in clusters),
        "clusters": clusters[:50],
        "clusters_truncated": multi_count > 50,
        "groups_without_fingerprint": sorted(without_fp_groups),
        "note": "union-find over task group keys: groups sharing an exact fingerprint are merged into one split component; groups without a fingerprint keep their own group key",
    }


def _training_split(
    spawn: dict[str, Any],
    split_seed: str,
    train_ratio: float,
    validation_ratio: float,
    test_ratio: float,
    *,
    split_basis: str = "group_key",
    split_group_key: Optional[str] = None,
) -> dict[str, Any]:
    group = (
        spawn.get("training_group") if isinstance(spawn.get("training_group"), dict) else {}
    )
    group_key = group.get("group_key")
    component_key = split_group_key or group_key
    split: Optional[str] = None
    bucket: Optional[int] = None
    if component_key:
        bucket = _split_bucket(str(component_key), split_seed)
        test_bp = round(test_ratio * 10000)
        validation_bp = round(validation_ratio * 10000)
        if bucket < test_bp:
            split = "test"
        elif bucket < test_bp + validation_bp:
            split = "validation"
        else:
            split = "train"
    return {
        "schema": TRAINING_SPLIT_SCHEMA,
        "split": split,
        "group_key": group_key,
        "split_group_key": component_key,
        "basis": split_basis,
        "seed": split_seed,
        "bucket": bucket,
    }


def _split_coverage_summary(
    training_rows: list[dict[str, Any]],
    min_rows_per_split: int,
) -> dict[str, Any]:
    split_names = ("train", "validation", "test")
    counts = {name: 0 for name in split_names}
    groups: dict[str, set[str]] = {name: set() for name in split_names}
    components: dict[str, set[str]] = {name: set() for name in split_names}
    unassigned_rows = 0
    for row in training_rows:
        split = row.get("split")
        if split not in counts:
            unassigned_rows += 1
            continue
        counts[split] += 1
        if row.get("group_key"):
            groups[split].add(str(row.get("group_key")))
        component = row.get("split_group_key") or row.get("group_key")
        if component:
            components[split].add(str(component))
    splits: dict[str, Any] = {}
    empty_splits = []
    below_minimum_splits = []
    warnings = []
    for name in split_names:
        eligible_rows = counts[name]
        if eligible_rows == 0:
            status = "empty"
            empty_splits.append(name)
            below_minimum_splits.append(name)
        elif eligible_rows < min_rows_per_split:
            status = "below_minimum"
            below_minimum_splits.append(name)
        else:
            status = "ok"
        shortfall = max(0, min_rows_per_split - eligible_rows)
        splits[name] = {
            "eligible_rows": eligible_rows,
            "unique_groups": len(groups[name]),
            "unique_split_components": len(components[name]),
            "minimum_rows_per_split": min_rows_per_split,
            "status": status,
            "shortfall": shortfall,
        }
        if status == "empty":
            warnings.append(
                f"split {name} has 0 eligible training rows (minimum {min_rows_per_split})"
            )
        elif status == "below_minimum":
            warnings.append(
                f"split {name} has {eligible_rows} eligible training rows, below minimum {min_rows_per_split}"
            )
    return {
        "schema": SPLIT_COVERAGE_SCHEMA,
        "policy": SPLIT_COVERAGE_POLICY,
        "minimum_rows_per_split": min_rows_per_split,
        "eligible_rows_total": len(training_rows),
        "unassigned_rows": unassigned_rows,
        "splits": splits,
        "empty_splits": empty_splits,
        "below_minimum_splits": below_minimum_splits,
        "warnings": warnings,
    }


def _training_row(spawn: dict[str, Any]) -> Optional[dict[str, Any]]:
    eligibility = (
        spawn.get("training_eligibility")
        if isinstance(spawn.get("training_eligibility"), dict)
        else {}
    )
    sample_key = spawn.get("spawn_execution_id")
    if eligibility.get("eligible") is not True or sample_key in (None, ""):
        return None
    task_input = (
        spawn.get("task_input") if isinstance(spawn.get("task_input"), dict) else {}
    )
    transcript = (
        spawn.get("execution_transcript")
        if isinstance(spawn.get("execution_transcript"), dict)
        else {}
    )
    entries = [
        entry
        for entry in (transcript.get("entries") if isinstance(transcript.get("entries"), list) else [])
        if isinstance(entry, dict)
    ]
    response = None
    for entry in reversed(entries):
        value = entry.get("response")
        if isinstance(value, str) and value.strip():
            response = value
            break
    group = (
        spawn.get("training_group") if isinstance(spawn.get("training_group"), dict) else {}
    )
    split = (
        spawn.get("training_split") if isinstance(spawn.get("training_split"), dict) else {}
    )
    attribution = (
        spawn.get("ability_attribution")
        if isinstance(spawn.get("ability_attribution"), dict)
        else {}
    )
    ability = attribution.get("primary_ability")
    runtime = spawn.get("runtime") if isinstance(spawn.get("runtime"), dict) else {}
    raw_system_prompt = runtime.get("promptText")
    system_prompt = (
        raw_system_prompt
        if isinstance(raw_system_prompt, str) and raw_system_prompt.strip()
        else None
    )
    messages: list[dict[str, Any]] = []
    if system_prompt is not None:
        messages.append({"role": "system", "content": system_prompt})
    for entry in entries:
        prompt_value = entry.get("prompt")
        if isinstance(prompt_value, str) and prompt_value != "":
            messages.append({"role": "user", "content": prompt_value})
        response_value = entry.get("response")
        if isinstance(response_value, str) and response_value != "":
            messages.append({"role": "assistant", "content": response_value})
    transcript_preservation = (
        transcript.get("preservation")
        if isinstance(transcript.get("preservation"), dict)
        else {}
    )
    evidence = (
        spawn.get("execution_evidence")
        if isinstance(spawn.get("execution_evidence"), dict)
        else {}
    )
    evidence_preservation = (
        evidence.get("preservation")
        if isinstance(evidence.get("preservation"), dict)
        else {}
    )
    fidelity = {
        "transcript_truncated": transcript.get("truncated") is True,
        "evidence_truncated": evidence.get("truncated") is True,
        "turns_observed": transcript_preservation.get("entries_observed"),
        "turns_returned": transcript_preservation.get(
            "entries_returned", len(entries)
        ),
        "turns_omitted": transcript_preservation.get("entries_omitted"),
        "evidence_items_observed": evidence_preservation.get("evidence_observed"),
        "evidence_items_returned": evidence_preservation.get("evidence_returned"),
        "evidence_items_omitted": evidence_preservation.get("evidence_omitted"),
    }
    return {
        "schema": TRAINING_ROW_SCHEMA,
        "sample_key": str(sample_key),
        "group_key": group.get("group_key"),
        "split_group_key": split.get("split_group_key") or group.get("group_key"),
        "split": split.get("split"),
        "task_id": spawn.get("task_id"),
        "bucket": spawn.get("bucket"),
        "ability": ability,
        "ability_domains": list(spawn.get("ability_domains") or []),
        "ability_lineage_families": list(spawn.get("ability_lineage_families") or []),
        "system_prompt": system_prompt,
        "system_prompt_source": "spawn_runtime.promptText" if system_prompt is not None else None,
        "system_prompt_sha256": (
            hashlib.sha256(system_prompt.encode("utf-8")).hexdigest()
            if system_prompt is not None
            else None
        ),
        "messages": messages,
        "prompt": task_input.get("prompt"),
        "acceptance": task_input.get("acceptance"),
        "response": response,
        "turns": copy.deepcopy(entries),
        "fidelity": fidelity,
        "outcome": copy.deepcopy(spawn.get("outcome")),
        "signals": copy.deepcopy(spawn.get("training_signals")),
        "training_sample": copy.deepcopy(spawn.get("training_sample")),
        "content_fingerprint": copy.deepcopy(spawn.get("content_fingerprint")),
        "provenance": {
            "spawn_execution_id": str(sample_key),
            "created_at": spawn.get("created_at"),
            "task_id_source": spawn.get("task_id_source"),
            "related_decision_ids": list(spawn.get("related_decision_ids") or []),
        },
    }


def _content_dedupe_summary(spawns: list[dict[str, Any]]) -> dict[str, Any]:
    def summarize(cluster_map: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
        duplicate_clusters = []
        duplicate_spawns = 0
        cross_group_clusters = []
        cross_group_spawns = 0
        with_fp = sum(len(v) for v in cluster_map.values())
        for fp, items in cluster_map.items():
            if len(items) < 2:
                continue
            sample_keys = sorted(
                str(s.get("spawn_execution_id")) for s in items if s.get("spawn_execution_id")
            )
            group_keys = sorted(
                {
                    str(
                        (s.get("training_group") or {}).get("group_key")
                    )
                    for s in items
                    if isinstance(s.get("training_group"), dict)
                    and (s.get("training_group") or {}).get("group_key")
                }
            )
            duplicate_spawns += len(sample_keys)
            cluster = {
                "fingerprint": fp,
                "spawn_count": len(sample_keys),
                "group_count": len(group_keys),
                "sample_keys": sample_keys,
                "group_keys": group_keys,
            }
            duplicate_clusters.append(cluster)
            if len(group_keys) >= 2:
                cross_group_spawns += len(sample_keys)
                cross_group_clusters.append(cluster)
        duplicate_clusters.sort(key=lambda c: (-c["spawn_count"], c["fingerprint"]))
        cross_group_clusters.sort(key=lambda c: (-c["spawn_count"], c["fingerprint"]))
        return {
            "with_fingerprint": with_fp,
            "without_fingerprint": len(spawns) - with_fp,
            "distinct_fingerprints": len(cluster_map),
            "duplicate_cluster_count": len(duplicate_clusters),
            "duplicate_spawn_count": duplicate_spawns,
            "cross_group_cluster_count": len(cross_group_clusters),
            "cross_group_spawn_count": cross_group_spawns,
            "cross_group_clusters": cross_group_clusters[:50],
            "clusters_truncated": len(cross_group_clusters) > 50,
        }

    by_task_input: dict[str, list[dict[str, Any]]] = {}
    by_prompt: dict[str, list[dict[str, Any]]] = {}
    for spawn in spawns:
        fp = spawn.get("content_fingerprint") if isinstance(spawn.get("content_fingerprint"), dict) else {}
        task_fp = fp.get("task_input_sha256")
        prompt_fp = fp.get("prompt_sha256")
        if task_fp:
            by_task_input.setdefault(str(task_fp), []).append(spawn)
        if prompt_fp:
            by_prompt.setdefault(str(prompt_fp), []).append(spawn)
    return {
        "schema": "bench-observation-content-dedupe.v1",
        "policy": CONTENT_DEDUPE_POLICY,
        "task_input": summarize(by_task_input),
        "prompt": summarize(by_prompt),
    }


def _summarize_leakage_clusters(
    rows: list[dict[str, Any]], cluster_map: dict[str, list[dict[str, Any]]]
) -> dict[str, Any]:
    duplicate_clusters = 0
    duplicate_rows = 0
    cross_group_clusters = 0
    cross_group_rows = 0
    cross_split_clusters = []
    cross_split_rows = 0
    with_fp = sum(len(v) for v in cluster_map.values())
    for fp, items in cluster_map.items():
        if len(items) < 2:
            continue
        duplicate_clusters += 1
        duplicate_rows += len(items)
        sample_keys = sorted(
            str(r.get("sample_key")) for r in items if r.get("sample_key")
        )
        group_keys = sorted(
            {str(r.get("group_key")) for r in items if r.get("group_key")}
        )
        splits = sorted({str(r.get("split") or "unassigned") for r in items})
        if len(group_keys) >= 2:
            cross_group_clusters += 1
            cross_group_rows += len(items)
        if len(splits) >= 2:
            cross_split_rows += len(items)
            cross_split_clusters.append(
                {
                    "fingerprint": fp,
                    "row_count": len(items),
                    "group_count": len(group_keys),
                    "split_count": len(splits),
                    "splits": splits,
                    "sample_keys": sample_keys,
                    "group_keys": group_keys,
                }
            )
    cross_split_clusters.sort(
        key=lambda c: (-c["row_count"], c["fingerprint"])
    )
    return {
        "with_fingerprint": with_fp,
        "without_fingerprint": len(rows) - with_fp,
        "distinct_fingerprints": len(cluster_map),
        "duplicate_cluster_count": duplicate_clusters,
        "duplicate_row_count": duplicate_rows,
        "cross_group_cluster_count": cross_group_clusters,
        "cross_group_row_count": cross_group_rows,
        "cross_split_cluster_count": len(cross_split_clusters),
        "cross_split_row_count": cross_split_rows,
        "cross_split_clusters": cross_split_clusters[:50],
        "clusters_truncated": len(cross_split_clusters) > 50,
    }


def _training_leakage_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    by_task_input: dict[str, list[dict[str, Any]]] = {}
    by_prompt: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        fp = row.get("content_fingerprint") if isinstance(row.get("content_fingerprint"), dict) else {}
        task_fp = fp.get("task_input_sha256")
        prompt_fp = fp.get("prompt_sha256")
        if task_fp:
            by_task_input.setdefault(str(task_fp), []).append(row)
        if prompt_fp:
            by_prompt.setdefault(str(prompt_fp), []).append(row)
    return {
        "schema": TRAINING_LEAKAGE_SCHEMA,
        "policy": TRAINING_LEAKAGE_POLICY,
        "rows_total": len(rows),
        "task_input": _summarize_leakage_clusters(rows, by_task_input),
        "prompt": _summarize_leakage_clusters(rows, by_prompt),
    }


def _normalized_fingerprints_for_row(
    row: dict[str, Any],
) -> tuple[Optional[str], Optional[str]]:
    fp = (
        row.get("content_fingerprint")
        if isinstance(row.get("content_fingerprint"), dict)
        else {}
    )
    if "normalized_task_input_sha256" in fp or "normalized_prompt_sha256" in fp:
        task_value = fp.get("normalized_task_input_sha256")
        prompt_value = fp.get("normalized_prompt_sha256")
        return (
            str(task_value) if task_value else None,
            str(prompt_value) if prompt_value else None,
        )
    acceptance = row.get("acceptance")
    prompt = row.get("prompt")
    computed = _normalized_fingerprints_for_values(
        prompt if isinstance(prompt, str) and prompt.strip() else None,
        acceptance if acceptance is not None else None,
    )
    task_value = computed.get("normalized_task_input_sha256")
    prompt_value = computed.get("normalized_prompt_sha256")
    return (
        str(task_value) if task_value else None,
        str(prompt_value) if prompt_value else None,
    )


def _normalized_leakage_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    by_task_input: dict[str, list[dict[str, Any]]] = {}
    by_prompt: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        task_fp, prompt_fp = _normalized_fingerprints_for_row(row)
        if task_fp:
            by_task_input.setdefault(task_fp, []).append(row)
        if prompt_fp:
            by_prompt.setdefault(prompt_fp, []).append(row)
    return {
        "schema": TRAINING_NORMALIZED_LEAKAGE_SCHEMA,
        "policy": TRAINING_NORMALIZED_LEAKAGE_POLICY,
        "rows_total": len(rows),
        "task_input": _summarize_leakage_clusters(rows, by_task_input),
        "prompt": _summarize_leakage_clusters(rows, by_prompt),
    }


def _ability_ref_version_key(value: Any) -> Optional[str]:
    if not isinstance(value, dict):
        return None
    aid = value.get("ability_id") or value.get("id") or value.get("ability")
    version = value.get("version")
    if aid and version:
        return f"{aid}@{version}"
    return None


def _ability_comparability(
    snapshots: list[dict[str, Any]],
    lineage: list[dict[str, Any]],
) -> dict[str, Any]:
    by_ability: dict[str, list[dict[str, Any]]] = {}
    for snapshot in snapshots:
        aid = snapshot.get("ability_id")
        if aid:
            by_ability.setdefault(str(aid), []).append(snapshot)
    out_by_ability: dict[str, Any] = {}
    multi_version_ids: list[str] = []
    for ability_id in sorted(by_ability):
        versions = sorted(
            by_ability[ability_id],
            key=lambda s: (int(s.get("published_at_ms") or 0), str(s.get("version") or ""), str(s.get("digest") or "")),
        )
        entries = []
        for snapshot in versions:
            contract = snapshot.get("contract")
            content_summary = snapshot.get("content_summary")
            contract_sha = _canonical_sha256(contract)
            content_sha = _canonical_sha256(content_summary)
            semantic_fp = _canonical_sha256(
                {
                    "contract": contract,
                    "content_summary": content_summary,
                    "domain": snapshot.get("domain"),
                }
            )
            version = str(snapshot.get("version") or "")
            incoming = []
            outgoing = []
            for edge in lineage:
                on_from = _ability_ref_version_key(edge.get("from"))
                on_to = _ability_ref_version_key(edge.get("to"))
                record = {
                    "relation_id": edge.get("relation_id"),
                    "relation": edge.get("relation"),
                    "from": on_from,
                    "to": on_to,
                }
                if on_to == f"{ability_id}@{version}":
                    incoming.append(record)
                if on_from == f"{ability_id}@{version}":
                    outgoing.append(record)
            entries.append(
                {
                    "version": version,
                    "digest": snapshot.get("digest"),
                    "published_at": snapshot.get("published_at"),
                    "deprecated": snapshot.get("deprecated") is True,
                    "contract_sha256": contract_sha,
                    "content_summary_sha256": content_sha,
                    "semantic_fingerprint": semantic_fp,
                    "incoming_relations": sorted(
                        incoming, key=lambda r: (str(r.get("relation_id")), str(r.get("relation")))
                    ),
                    "outgoing_relations": sorted(
                        outgoing, key=lambda r: (str(r.get("relation_id")), str(r.get("relation")))
                    ),
                }
            )
        comparisons = []
        for prev, current in zip(entries, entries[1:]):
            lineage_relations = []
            for edge in lineage:
                on_from = _ability_ref_version_key(edge.get("from"))
                on_to = _ability_ref_version_key(edge.get("to"))
                if {on_from, on_to} & {f"{ability_id}@{prev['version']}", f"{ability_id}@{current['version']}"}:
                    if on_from in (f"{ability_id}@{prev['version']}", f"{ability_id}@{current['version']}") and on_to in (f"{ability_id}@{prev['version']}", f"{ability_id}@{current['version']}"):
                        lineage_relations.append(
                            {
                                "relation_id": edge.get("relation_id"),
                                "relation": edge.get("relation"),
                                "from": on_from,
                                "to": on_to,
                            }
                        )
            comparisons.append(
                {
                    "from": prev["version"],
                    "to": current["version"],
                    "digest_equal": prev["digest"] == current["digest"],
                    "contract_equal": prev["contract_sha256"] == current["contract_sha256"],
                    "content_summary_equal": prev["content_summary_sha256"]
                    == current["content_summary_sha256"],
                    "semantic_fingerprint_equal": prev["semantic_fingerprint"]
                    == current["semantic_fingerprint"],
                    "lineage_relations": sorted(
                        lineage_relations,
                        key=lambda r: (str(r.get("relation_id")), str(r.get("relation"))),
                    ),
                }
            )
        if len(entries) > 1:
            multi_version_ids.append(ability_id)
        out_by_ability[ability_id] = {
            "versions": entries,
            "comparisons": comparisons,
        }
    return {
        "schema": ABILITY_COMPARABILITY_SCHEMA,
        "policy": "deterministic structural comparison of exported immutable snapshots: contract_sha256, content_summary_sha256 and semantic_fingerprint cover exported contract, skill/mcp/permission summary and domain; equality does not claim semantic equivalence or score comparability, and explicit lineage relations are reported verbatim without inferring compatibility",
        "by_ability_id": out_by_ability,
        "multi_version_ability_ids": multi_version_ids,
    }


def _split_manifest(
    spawns: list[dict[str, Any]],
    split_seed: str,
    train_ratio: float,
    validation_ratio: float,
    test_ratio: float,
    *,
    split_basis: str = "group_key",
    split_components: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    sample_counts = {"train": 0, "validation": 0, "test": 0}
    group_splits: dict[str, dict[str, Any]] = {}
    component_groups: dict[str, dict[str, Any]] = {}
    unassigned = 0
    for spawn in spawns:
        split_info = spawn.get("training_split") if isinstance(spawn.get("training_split"), dict) else {}
        split = split_info.get("split")
        if split not in sample_counts:
            unassigned += 1
            continue
        sample_counts[split] += 1
        group_key = split_info.get("group_key")
        component_key = split_info.get("split_group_key") or group_key
        if group_key:
            entry = group_splits.setdefault(
                str(group_key),
                {"group_key": str(group_key), "split": split, "sample_count": 0},
            )
            entry["sample_count"] += 1
        if component_key:
            centry = component_groups.setdefault(
                str(component_key),
                {
                    "split_group_key": str(component_key),
                    "split": split,
                    "sample_count": 0,
                    "group_keys": set(),
                },
            )
            centry["sample_count"] += 1
            if group_key:
                centry["group_keys"].add(str(group_key))
    group_counts = {"train": 0, "validation": 0, "test": 0}
    for entry in group_splits.values():
        group_counts[entry["split"]] += 1
    component_counts = {"train": 0, "validation": 0, "test": 0}
    components_sorted = []
    for entry in component_groups.values():
        component_counts[entry["split"]] += 1
        components_sorted.append(
            {
                "split_group_key": entry["split_group_key"],
                "split": entry["split"],
                "sample_count": entry["sample_count"],
                "group_keys": sorted(entry["group_keys"]),
            }
        )
    components_sorted.sort(key=lambda c: c["split_group_key"])
    groups_sorted = sorted(group_splits.values(), key=lambda g: g["group_key"])
    return {
        "schema": "bench-observation-split-manifest.v1",
        "policy": TRAINING_SPLIT_POLICY,
        "basis": split_basis,
        "split_components": split_components or {},
        "seed": split_seed,
        "ratios": {
            "train": train_ratio,
            "validation": validation_ratio,
            "test": test_ratio,
        },
        "sample_counts": sample_counts,
        "group_counts": group_counts,
        "group_count": len(groups_sorted),
        "component_counts": component_counts,
        "component_count": len(components_sorted),
        "unassigned_samples": unassigned,
        "groups": groups_sorted[:500],
        "groups_truncated": len(groups_sorted) > 500,
        "components": components_sorted[:500],
        "components_truncated": len(components_sorted) > 500,
        "join_field": "spawn_executions[].training_split.split",
    }


def _truncation_preservation_summary(
    spawns: list[dict[str, Any]],
    transcript_limit: int,
    evidence_limit: int,
) -> dict[str, Any]:
    out = {
        "schema": "bench-observation-truncation-preservation.v1",
        "transcript_limit": transcript_limit,
        "evidence_limit": evidence_limit,
        "transcript_truncated_executions": 0,
        "transcript_entries_returned": 0,
        "transcript_entries_omitted": 0,
        "transcript_full_digests_recorded": 0,
        "transcript_entries_with_source_fact_id": 0,
        "evidence_truncated_executions": 0,
        "evidence_items_returned": 0,
        "evidence_items_omitted": 0,
        "ledger_items_returned": 0,
        "ledger_items_omitted": 0,
        "evidence_full_digests_recorded": 0,
        "recovery": "full source rows remain in bench_obs.obs_fact_events (facet.work_record); omitted counts + full_*_sha256 + source_fact_id allow verification and re-export recovery without loss",
    }
    for spawn in spawns:
        transcript = spawn.get("execution_transcript") if isinstance(spawn.get("execution_transcript"), dict) else {}
        t_pres = transcript.get("preservation") if isinstance(transcript.get("preservation"), dict) else {}
        if transcript.get("truncated") is True:
            out["transcript_truncated_executions"] += 1
        out["transcript_entries_returned"] += int(t_pres.get("entries_returned") or 0)
        out["transcript_entries_omitted"] += int(t_pres.get("entries_omitted") or 0)
        if t_pres.get("full_entries_sha256"):
            out["transcript_full_digests_recorded"] += 1
        for entry in transcript.get("entries") if isinstance(transcript.get("entries"), list) else []:
            if isinstance(entry, dict) and entry.get("source_fact_id"):
                out["transcript_entries_with_source_fact_id"] += 1
        evidence = spawn.get("execution_evidence") if isinstance(spawn.get("execution_evidence"), dict) else {}
        e_pres = evidence.get("preservation") if isinstance(evidence.get("preservation"), dict) else {}
        if evidence.get("truncated") is True:
            out["evidence_truncated_executions"] += 1
        out["evidence_items_returned"] += int(e_pres.get("evidence_returned") or 0)
        out["evidence_items_omitted"] += int(e_pres.get("evidence_omitted") or 0)
        out["ledger_items_returned"] += int(e_pres.get("ledger_returned") or 0)
        out["ledger_items_omitted"] += int(e_pres.get("ledger_omitted") or 0)
        if e_pres.get("full_evidence_sha256") or e_pres.get("full_ledger_sha256"):
            out["evidence_full_digests_recorded"] += 1
    return out



def _ability_quality_rollup(
    spawn_executions: list[dict[str, Any]],
    ability_snapshots: list[dict[str, Any]],
    ability_lineage: list[dict[str, Any]],
    lineage_family_index: dict[str, str],
    lineage_families: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Recompute ability_summary and full ability_training_quality matrices from exported rows."""
    lineage_by_relation: dict[str, int] = {}
    for edge in ability_lineage:
        relation = str(edge.get("relation") or "unknown")
        lineage_by_relation[relation] = lineage_by_relation.get(relation, 0) + 1
    outcome_status_counts: dict[str, int] = {}
    outcome_source_counts: dict[str, int] = {}
    evidence_status_counts: dict[str, int] = {}
    evidence_feature_counts = {
        "with_output": 0,
        "with_failure_evidence": 0,
        "with_tokens": 0,
        "with_cost_usd": 0,
        "with_latency_ms": 0,
    }
    task_input_status_counts: dict[str, int] = {}
    task_input_feature_counts = {
        "with_prompt": 0,
        "with_acceptance": 0,
        "with_ability_refs": 0,
    }
    transcript_status_counts: dict[str, int] = {}
    transcript_feature_counts = {
        "with_turns": 0,
        "with_tool_events": 0,
        "with_usage": 0,
        "with_context_window": 0,
        "with_cost": 0,
        "with_multi_turn": 0,
        "with_error_transcript": 0,
        "total_turns": 0,
    }
    runtime_prompt_counts: dict[str, int] = {"prompt_text": 0, "digest_only": 0, "none": 0}
    prompt_renderer_counts: dict[str, int] = {}
    transcript_quality = {
        "work_outcome_executions": 0,
        "transcript_available_executions": 0,
        "work_outcome_without_transcript": 0,
        "transcript_without_work_outcome": 0,
        "other_execution_transcript_only": 0,
        "truncated_executions": 0,
        "error_turns": 0,
        "entries_with_build_sha": 0,
        "entries_with_prompt_renderer": 0,
        "entries_with_system_prompt_digest": 0,
        "entries_with_surface": 0,
    }
    transcript_coverage: dict[str, dict[str, dict[str, int]]] = {
        "by_space": {},
        "by_surface": {},
        "by_harness": {},
        "by_ability": {},
        "by_ability_domain": {},
        "by_ability_version": {},
        "by_ability_lineage_family": {},
    }
    sample_tier_counts = {"complete": 0, "partial": 0, "unusable": 0}
    sample_single_tier_counts = {"complete": 0, "partial": 0, "unusable": 0}
    sample_missing_counts = {
        "task_input_prompt": 0,
        "outcome": 0,
        "transcript": 0,
        "transcript_response": 0,
    }
    sample_failure_class_counts: dict[str, int] = {}
    sample_quality_issue_combination_counts: dict[str, int] = {}
    sample_flag_counts = {flag: 0 for flag in TRAINING_SAMPLE_FLAGS}
    sample_outcome_scope_counts = {"attempt": 0, "task": 0, "unavailable": 0}
    signal_feature_counts = {"with_latency": 0, "with_tokens": 0, "with_cost": 0}
    signal_source_counts: dict[str, dict[str, int]] = {
        "latency": {},
        "tokens": {},
        "cost": {},
    }
    sample_harness_stats: dict[str, dict[str, Any]] = {}
    signal_harness_stats: dict[str, dict[str, int]] = {}
    sample_domain_stats: dict[str, dict[str, Any]] = {}
    signal_domain_stats: dict[str, dict[str, int]] = {}
    sample_ability_version_stats: dict[str, dict[str, Any]] = {}
    signal_ability_version_stats: dict[str, dict[str, int]] = {}
    sample_lineage_family_stats: dict[str, dict[str, Any]] = {}
    signal_lineage_family_stats: dict[str, dict[str, int]] = {}
    training_group_sizes: dict[str, int] = {}
    training_group_bases: dict[str, str] = {}

    def _cov_inc(dim: str, key: Any, status: str) -> None:
        name = str(key) if key not in (None, "") else "unknown"
        bucket = transcript_coverage[dim].setdefault(
            name, {"available": 0, "unavailable": 0, "total": 0}
        )
        if status == "available":
            bucket["available"] += 1
        else:
            bucket["unavailable"] += 1
        bucket["total"] += 1

    def _new_sample_stats_bucket() -> dict[str, Any]:
        return {
            "total": 0,
            "tier_counts": {"complete": 0, "partial": 0, "unusable": 0},
            "outcome_scope_counts": {"attempt": 0, "task": 0, "unavailable": 0},
            "outcome_status_counts": {},
            "single_ability_total": 0,
            "single_ability_tier_counts": {"complete": 0, "partial": 0, "unusable": 0},
            "single_ability_outcome_scope_counts": {
                "attempt": 0,
                "task": 0,
                "unavailable": 0,
            },
            "single_ability_outcome_status_counts": {},
            "failure_class_counts": {},
            "quality_issue_combination_counts": {},
        }

    def _record_sample_stats(
        stats: dict[str, dict[str, Any]],
        key: str,
        sample: dict[str, Any],
        tier: str,
    ) -> None:
        bucket = stats.setdefault(key, _new_sample_stats_bucket())
        bucket["total"] += 1
        bucket["tier_counts"][tier] += 1
        if sample.get("has_outcome") is True:
            scope = "attempt" if sample.get("outcome_scope") == "attempt" else "task"
            status = str(sample.get("outcome_status") or "unavailable")
        else:
            scope = "unavailable"
            status = "unavailable"
        bucket["outcome_scope_counts"][scope] += 1
        bucket["outcome_status_counts"][status] = (
            bucket["outcome_status_counts"].get(status, 0) + 1
        )
        if sample.get("single_ability") is True:
            bucket["single_ability_total"] += 1
            bucket["single_ability_tier_counts"][tier] += 1
            bucket["single_ability_outcome_scope_counts"][scope] += 1
            bucket["single_ability_outcome_status_counts"][status] = (
                bucket["single_ability_outcome_status_counts"].get(status, 0) + 1
            )
        failure_class_value = sample.get("failure_class")
        failure_class_key = (
            str(failure_class_value).strip()
            if isinstance(failure_class_value, str) and failure_class_value.strip()
            else "unobserved"
        )
        bucket["failure_class_counts"][failure_class_key] = (
            bucket["failure_class_counts"].get(failure_class_key, 0) + 1
        )
        issue_codes = (
            sample.get("quality_issue_codes")
            if isinstance(sample.get("quality_issue_codes"), list)
            else []
        )
        issue_combo = (
            "+".join(sorted(str(code) for code in issue_codes if str(code))) or "none"
        )
        bucket["quality_issue_combination_counts"][issue_combo] = (
            bucket["quality_issue_combination_counts"].get(issue_combo, 0) + 1
        )

    def _sample_stats_manifest(bucket: dict[str, Any]) -> dict[str, Any]:
        failure_class_counts = dict(bucket["failure_class_counts"])
        failure_class_counts.setdefault("unobserved", 0)
        return {
            "total": bucket["total"],
            "tier_counts": dict(sorted(bucket["tier_counts"].items())),
            "outcome_scope_counts": dict(sorted(bucket["outcome_scope_counts"].items())),
            "outcome_status_counts": dict(sorted(bucket["outcome_status_counts"].items())),
            "single_ability_total": bucket["single_ability_total"],
            "single_ability_tier_counts": dict(
                sorted(bucket["single_ability_tier_counts"].items())
            ),
            "single_ability_outcome_scope_counts": dict(
                sorted(bucket["single_ability_outcome_scope_counts"].items())
            ),
            "single_ability_outcome_status_counts": dict(
                sorted(bucket["single_ability_outcome_status_counts"].items())
            ),
            "failure_class_counts": dict(sorted(failure_class_counts.items())),
            "quality_issue_combination_counts": dict(
                sorted(bucket["quality_issue_combination_counts"].items())
            ),
        }

    def _record_signal_stats(
        stats: dict[str, dict[str, int]],
        key: str,
        signals: dict[str, Any],
    ) -> None:
        bucket = stats.setdefault(
            key,
            {
                "total": 0,
                "with_latency": 0,
                "without_observed_latency": 0,
                "with_tokens": 0,
                "without_observed_tokens": 0,
                "with_cost": 0,
                "without_observed_cost": 0,
            },
        )
        bucket["total"] += 1
        if signals.get("latency_ms") is not None:
            bucket["with_latency"] += 1
        else:
            bucket["without_observed_latency"] += 1
        if isinstance(signals.get("tokens"), dict):
            bucket["with_tokens"] += 1
        else:
            bucket["without_observed_tokens"] += 1
        if isinstance(signals.get("cost"), dict):
            bucket["with_cost"] += 1
        else:
            bucket["without_observed_cost"] += 1

    def _seed_ability_version(version_key: str) -> None:
        sample_ability_version_stats.setdefault(
            version_key, _new_sample_stats_bucket()
        )
        signal_ability_version_stats.setdefault(
            version_key,
            {
                "total": 0,
                "with_latency": 0,
                "without_observed_latency": 0,
                "with_tokens": 0,
                "without_observed_tokens": 0,
                "with_cost": 0,
                "without_observed_cost": 0,
            },
        )
        transcript_coverage["by_ability_version"].setdefault(
            version_key, {"available": 0, "unavailable": 0, "total": 0}
        )

    def _seed_lineage_family(family_key: str) -> None:
        sample_lineage_family_stats.setdefault(
            family_key, _new_sample_stats_bucket()
        )
        signal_lineage_family_stats.setdefault(
            family_key,
            {
                "total": 0,
                "with_latency": 0,
                "without_observed_latency": 0,
                "with_tokens": 0,
                "without_observed_tokens": 0,
                "with_cost": 0,
                "without_observed_cost": 0,
            },
        )
        transcript_coverage["by_ability_lineage_family"].setdefault(
            family_key, {"available": 0, "unavailable": 0, "total": 0}
        )

    # Seed every published snapshot version (including versions without spawns)
    # so absence of training samples is explicit rather than silently omitted.
    for snapshot in ability_snapshots:
        snapshot_ability_id = snapshot.get("ability_id")
        snapshot_version = snapshot.get("version")
        if snapshot_ability_id and snapshot_version:
            snapshot_version_key = f"{snapshot_ability_id}@{snapshot_version}"
            _seed_ability_version(snapshot_version_key)
            snapshot_family = lineage_family_index.get(snapshot_version_key)
            if snapshot_family:
                _seed_lineage_family(snapshot_family)
    for family_key in lineage_families:
        _seed_lineage_family(family_key)

    for spawn in spawn_executions:
        outcome = spawn.get("outcome") or {}
        outcome_status = str(outcome.get("status") or "unknown")
        outcome_status_counts[outcome_status] = outcome_status_counts.get(outcome_status, 0) + 1
        outcome_source = str(outcome.get("source") or "unknown")
        outcome_source_counts[outcome_source] = outcome_source_counts.get(outcome_source, 0) + 1
        runtime = spawn.get("runtime") if isinstance(spawn.get("runtime"), dict) else {}
        renderer = str(runtime.get("abilityPromptRenderer") or "unrecorded")
        prompt_renderer_counts[renderer] = prompt_renderer_counts.get(renderer, 0) + 1
        evidence = (
            spawn.get("execution_evidence")
            if isinstance(spawn.get("execution_evidence"), dict)
            else {}
        )
        evidence_status = str(evidence.get("status") or "unavailable")
        evidence_status_counts[evidence_status] = evidence_status_counts.get(evidence_status, 0) + 1
        latest_evidence = evidence.get("latest_evidence") or {}
        latest_ledger = evidence.get("latest_ledger") or {}
        ledger_records = evidence.get("ledger") if isinstance(evidence.get("ledger"), list) else []
        if latest_evidence.get("output") or latest_ledger.get("output"):
            evidence_feature_counts["with_output"] += 1
        if latest_evidence.get("success") is False:
            evidence_feature_counts["with_failure_evidence"] += 1
        if any(
            record.get("tokens_in") is not None
            or record.get("tokens_out") is not None
            or record.get("tokens_total") is not None
            for record in ledger_records
            if isinstance(record, dict)
        ):
            evidence_feature_counts["with_tokens"] += 1
        if any(
            record.get("cost_usd") is not None
            for record in ledger_records
            if isinstance(record, dict)
        ):
            evidence_feature_counts["with_cost_usd"] += 1
        if any(
            record.get("latency_ms") is not None
            for record in ledger_records
            if isinstance(record, dict)
        ):
            evidence_feature_counts["with_latency_ms"] += 1
        task_input = (
            spawn.get("task_input") if isinstance(spawn.get("task_input"), dict) else {}
        )
        task_input_status = str(task_input.get("status") or "unavailable")
        task_input_status_counts[task_input_status] = (
            task_input_status_counts.get(task_input_status, 0) + 1
        )
        if isinstance(task_input.get("prompt"), str) and task_input.get("prompt"):
            task_input_feature_counts["with_prompt"] += 1
        if isinstance(task_input.get("acceptance"), list) and task_input.get("acceptance"):
            task_input_feature_counts["with_acceptance"] += 1
        if isinstance(task_input.get("ability_refs"), list) and task_input.get("ability_refs"):
            task_input_feature_counts["with_ability_refs"] += 1
        transcript = (
            spawn.get("execution_transcript")
            if isinstance(spawn.get("execution_transcript"), dict)
            else {}
        )
        transcript_status = str(transcript.get("status") or "unavailable")
        transcript_status_counts[transcript_status] = (
            transcript_status_counts.get(transcript_status, 0) + 1
        )
        transcript_entries = (
            transcript.get("entries") if isinstance(transcript.get("entries"), list) else []
        )
        if transcript_entries:
            transcript_feature_counts["with_turns"] += 1
            transcript_feature_counts["total_turns"] += len(transcript_entries)
            if any(
                isinstance(entry.get("tool_events"), list) and entry.get("tool_events")
                for entry in transcript_entries
                if isinstance(entry, dict)
            ):
                transcript_feature_counts["with_tool_events"] += 1
            if any(
                entry.get("usage") is not None
                for entry in transcript_entries
                if isinstance(entry, dict)
            ):
                transcript_feature_counts["with_usage"] += 1
            if any(
                entry.get("context_window") is not None
                for entry in transcript_entries
                if isinstance(entry, dict)
            ):
                transcript_feature_counts["with_context_window"] += 1
            if any(
                entry.get("cost") is not None
                for entry in transcript_entries
                if isinstance(entry, dict)
            ):
                transcript_feature_counts["with_cost"] += 1
            if len(transcript_entries) > 1:
                transcript_feature_counts["with_multi_turn"] += 1
            if any(
                entry.get("error")
                for entry in transcript_entries
                if isinstance(entry, dict)
            ):
                transcript_feature_counts["with_error_transcript"] += 1
        # Collection quality / coverage matrix: explicit visibility into where
        # transcripts are missing, truncated, mismatched to another attempt, or
        # lacking provenance. Never turns missing data into a zero-success row.
        if outcome_source == "facet.work_record":
            transcript_quality["work_outcome_executions"] += 1
        if transcript_status == "available":
            transcript_quality["transcript_available_executions"] += 1
            if outcome_source != "facet.work_record":
                transcript_quality["transcript_without_work_outcome"] += 1
        elif outcome_source == "facet.work_record":
            transcript_quality["work_outcome_without_transcript"] += 1
        if transcript.get("reason") == "no_transcript_for_execution":
            transcript_quality["other_execution_transcript_only"] += 1
        if transcript.get("truncated") is True:
            transcript_quality["truncated_executions"] += 1
        first_entry = next(
            (e for e in transcript_entries if isinstance(e, dict)), {}
        )
        for entry in transcript_entries:
            if not isinstance(entry, dict):
                continue
            if entry.get("error"):
                transcript_quality["error_turns"] += 1
            if entry.get("build_sha"):
                transcript_quality["entries_with_build_sha"] += 1
            if entry.get("prompt_renderer"):
                transcript_quality["entries_with_prompt_renderer"] += 1
            if entry.get("system_prompt_digest"):
                transcript_quality["entries_with_system_prompt_digest"] += 1
            if entry.get("surface"):
                transcript_quality["entries_with_surface"] += 1
        space_key = (
            task_input.get("space")
            or first_entry.get("space")
            or "unknown"
        )
        _cov_inc("by_space", space_key, transcript_status)
        _cov_inc("by_surface", first_entry.get("surface") or "unrecorded", transcript_status)
        card = task_input.get("card") if isinstance(task_input.get("card"), dict) else {}
        card_input = card.get("input") if isinstance(card.get("input"), dict) else {}
        harness_key = (
            first_entry.get("harness")
            or card_input.get("harness")
            or "unrecorded"
        )
        _cov_inc("by_harness", harness_key, transcript_status)
        abilities = spawn.get("abilities") if isinstance(spawn.get("abilities"), list) else []
        if spawn.get("ability_count") == 1 and abilities and isinstance(abilities[0], dict):
            _cov_inc("by_ability", abilities[0].get("ability_id"), transcript_status)
        ability_domains = (
            spawn.get("ability_domains")
            if isinstance(spawn.get("ability_domains"), list)
            and spawn.get("ability_domains")
            else ["unrecorded"]
        )
        for ability_domain in ability_domains:
            _cov_inc("by_ability_domain", ability_domain, transcript_status)
        ability_version_keys: list[str] = []
        for ability in abilities:
            if not isinstance(ability, dict):
                continue
            version_ability_id = ability.get("ability_id") or ability.get("id")
            version_value = ability.get("version")
            if version_ability_id and version_value:
                ability_version_keys.append(f"{version_ability_id}@{version_value}")
        ability_version_keys = sorted(set(ability_version_keys))
        for version_key in ability_version_keys:
            _seed_ability_version(version_key)
            _cov_inc("by_ability_version", version_key, transcript_status)
        ability_lineage_families_for_spawn = (
            spawn.get("ability_lineage_families")
            if isinstance(spawn.get("ability_lineage_families"), list)
            and spawn.get("ability_lineage_families")
            else ["unrecorded"]
        )
        for family_key in ability_lineage_families_for_spawn:
            family_key = str(family_key)
            _seed_lineage_family(family_key)
            _cov_inc("by_ability_lineage_family", family_key, transcript_status)
        group = (
            spawn.get("training_group")
            if isinstance(spawn.get("training_group"), dict)
            else {}
        )
        group_key = group.get("group_key")
        if group_key:
            group_key = str(group_key)
            training_group_sizes[group_key] = training_group_sizes.get(group_key, 0) + 1
            training_group_bases[group_key] = str(
                group.get("group_key_basis") or "unknown"
            )
        sample = (
            spawn.get("training_sample")
            if isinstance(spawn.get("training_sample"), dict)
            else {}
        )
        tier = str(sample.get("tier") or "unusable")
        if tier not in sample_tier_counts:
            tier = "unusable"
        sample_tier_counts[tier] += 1
        if sample.get("single_ability") is True:
            sample_single_tier_counts[tier] += 1
        if sample.get("has_outcome") is True:
            scope = "attempt" if sample.get("outcome_scope") == "attempt" else "task"
            sample_outcome_scope_counts[scope] += 1
        else:
            sample_outcome_scope_counts["unavailable"] += 1
        for item in sample.get("missing") if isinstance(sample.get("missing"), list) else []:
            if item in sample_missing_counts:
                sample_missing_counts[item] += 1
        raw_failure_class = sample.get("failure_class")
        failure_class_key = (
            str(raw_failure_class).strip()
            if isinstance(raw_failure_class, str) and raw_failure_class.strip()
            else "unobserved"
        )
        sample_failure_class_counts[failure_class_key] = (
            sample_failure_class_counts.get(failure_class_key, 0) + 1
        )
        sample_issue_codes = (
            sample.get("quality_issue_codes")
            if isinstance(sample.get("quality_issue_codes"), list)
            else []
        )
        sample_issue_combo = (
            "+".join(sorted(str(code) for code in sample_issue_codes if str(code)))
            or "none"
        )
        sample_quality_issue_combination_counts[sample_issue_combo] = (
            sample_quality_issue_combination_counts.get(sample_issue_combo, 0) + 1
        )
        for flag in sample.get("flags") if isinstance(sample.get("flags"), list) else []:
            if flag in sample_flag_counts:
                sample_flag_counts[flag] += 1
        signals = (
            spawn.get("training_signals")
            if isinstance(spawn.get("training_signals"), dict)
            else {}
        )
        if signals.get("latency_ms") is not None:
            signal_feature_counts["with_latency"] += 1
        if signals.get("latency_source"):
            src = str(signals["latency_source"])
            signal_source_counts["latency"][src] = (
                signal_source_counts["latency"].get(src, 0) + 1
            )
        if isinstance(signals.get("tokens"), dict):
            signal_feature_counts["with_tokens"] += 1
        if signals.get("tokens_source"):
            src = str(signals["tokens_source"])
            signal_source_counts["tokens"][src] = (
                signal_source_counts["tokens"].get(src, 0) + 1
            )
        if isinstance(signals.get("cost"), dict):
            signal_feature_counts["with_cost"] += 1
        if signals.get("cost_source"):
            src = str(signals["cost_source"])
            signal_source_counts["cost"][src] = (
                signal_source_counts["cost"].get(src, 0) + 1
            )
        harness_name = (
            str(harness_key) if harness_key not in (None, "") else "unrecorded"
        )
        _record_sample_stats(sample_harness_stats, harness_name, sample, tier)
        _record_signal_stats(signal_harness_stats, harness_name, signals)
        for ability_domain in ability_domains:
            domain_name = str(ability_domain) if ability_domain not in (None, "") else "unrecorded"
            _record_sample_stats(sample_domain_stats, domain_name, sample, tier)
            _record_signal_stats(signal_domain_stats, domain_name, signals)
        for version_key in ability_version_keys:
            _record_sample_stats(sample_ability_version_stats, version_key, sample, tier)
            _record_signal_stats(signal_ability_version_stats, version_key, signals)
        for family_key in ability_lineage_families_for_spawn:
            family_key = str(family_key)
            _record_sample_stats(sample_lineage_family_stats, family_key, sample, tier)
            _record_signal_stats(signal_lineage_family_stats, family_key, signals)
        prompt_text = runtime.get("promptText")
        if isinstance(prompt_text, str) and prompt_text.strip():
            runtime_prompt_counts["prompt_text"] += 1
        elif runtime.get("promptDigest"):
            runtime_prompt_counts["digest_only"] += 1
        else:
            runtime_prompt_counts["none"] += 1
    training_group_basis_counts: dict[str, int] = {}
    for basis in training_group_bases.values():
        training_group_basis_counts[basis] = training_group_basis_counts.get(basis, 0) + 1
    training_group_sample_basis_counts: dict[str, int] = {}
    for spawn in spawn_executions:
        group = spawn.get("training_group") if isinstance(spawn.get("training_group"), dict) else {}
        basis = str(group.get("group_key_basis") or "unknown")
        training_group_sample_basis_counts[basis] = (
            training_group_sample_basis_counts.get(basis, 0) + 1
        )
    group_size_counts: dict[str, int] = {}
    for size in training_group_sizes.values():
        group_size_counts[str(size)] = group_size_counts.get(str(size), 0) + 1
    training_groups = {
        "sample_key": "spawn_execution_id",
        "group_key_field": "spawn_executions[].training_group.group_key",
        "distinct_groups": len(training_group_sizes),
        "sample_basis_counts": dict(sorted(training_group_sample_basis_counts.items())),
        "group_basis_counts": dict(sorted(training_group_basis_counts.items())),
        "multi_execution_groups": sum(1 for size in training_group_sizes.values() if size > 1),
        "executions_in_multi_execution_groups": sum(
            size for size in training_group_sizes.values() if size > 1
        ),
        "max_group_size": max(training_group_sizes.values(), default=0),
        "group_size_counts": {
            key: group_size_counts[key]
            for key in sorted(group_size_counts, key=lambda value: int(value))
        },
    }
    ability_summary = {
        "executions": len(spawn_executions),
        "single_ability_executions": sum(1 for s in spawn_executions if s.get("ability_count") == 1),
        "multi_ability_executions": sum(
            1 for s in spawn_executions if int(s.get("ability_count") or 0) > 1
        ),
        "outcome_status_counts": dict(sorted(outcome_status_counts.items())),
        "outcome_source_counts": dict(sorted(outcome_source_counts.items())),
        "outcome_scope_counts": dict(sorted(sample_outcome_scope_counts.items())),
        "execution_evidence_status_counts": dict(sorted(evidence_status_counts.items())),
        "execution_evidence": dict(evidence_feature_counts),
        "task_input_status_counts": dict(sorted(task_input_status_counts.items())),
        "task_input": dict(task_input_feature_counts),
        "execution_transcript_status_counts": dict(sorted(transcript_status_counts.items())),
        "execution_transcript": dict(transcript_feature_counts),
        "runtime_prompt_counts": dict(runtime_prompt_counts),
        "executions_with_decisions": sum(
            1 for s in spawn_executions if s.get("related_decision_ids")
        ),
        "executions_with_inferred_task_link": sum(
            1 for s in spawn_executions if s.get("task_id_source") == "tide.session_opened"
        ),
        "prompt_renderer_counts": dict(sorted(prompt_renderer_counts.items())),
        "ability_domain_counts": {
            k: v["total"] for k, v in sorted(sample_domain_stats.items())
        },
        "ability_version_counts": {
            k: v["total"] for k, v in sorted(sample_ability_version_stats.items())
        },
        "ability_lineage_family_counts": {
            k: v["total"] for k, v in sorted(sample_lineage_family_stats.items())
        },
        "ability_lineage_families": {
            k: {
                "roots": list(v["roots"]),
                "members": list(v["members"]),
            }
            for k, v in sorted(lineage_families.items())
        },
        "lineage_edges": len(ability_lineage),
        "lineage_by_relation": dict(sorted(lineage_by_relation.items())),
    }
    return {
        "ability_summary": ability_summary,
        "ability_training_quality": {
            "execution_transcript": transcript_quality,
            "training_sample_policy": TRAINING_SAMPLE_POLICY,
            "training_groups": training_groups,
            "training_samples": {
                "tier_counts": dict(sorted(sample_tier_counts.items())),
                "single_ability_tier_counts": dict(sorted(sample_single_tier_counts.items())),
                "outcome_scope_counts": dict(sorted(sample_outcome_scope_counts.items())),
                "missing_counts": dict(sorted(sample_missing_counts.items())),
                "quality_issue_combination_counts": dict(
                    sorted(sample_quality_issue_combination_counts.items())
                ),
                "failure_class_counts": dict(sorted(sample_failure_class_counts.items())),
                "flag_counts": dict(sorted(sample_flag_counts.items())),
                "by_harness": {
                    k: _sample_stats_manifest(v)
                    for k, v in sorted(sample_harness_stats.items())
                },
                "by_ability_domain": {
                    k: _sample_stats_manifest(v)
                    for k, v in sorted(sample_domain_stats.items())
                },
                "by_ability_version": {
                    k: _sample_stats_manifest(v)
                    for k, v in sorted(sample_ability_version_stats.items())
                },
                "by_ability_lineage_family": {
                    k: _sample_stats_manifest(v)
                    for k, v in sorted(sample_lineage_family_stats.items())
                },
            },
            "training_signals": {
                **signal_feature_counts,
                "latency_source_counts": dict(sorted(signal_source_counts["latency"].items())),
                "tokens_source_counts": dict(sorted(signal_source_counts["tokens"].items())),
                "cost_source_counts": dict(sorted(signal_source_counts["cost"].items())),
                "by_harness": {
                    k: dict(sorted(v.items()))
                    for k, v in sorted(signal_harness_stats.items())
                },
                "by_ability_domain": {
                    k: dict(sorted(v.items()))
                    for k, v in sorted(signal_domain_stats.items())
                },
                "by_ability_version": {
                    k: dict(sorted(v.items()))
                    for k, v in sorted(signal_ability_version_stats.items())
                },
                "by_ability_lineage_family": {
                    k: dict(sorted(v.items()))
                    for k, v in sorted(signal_lineage_family_stats.items())
                },
            },
            "by_space": {
                k: dict(sorted(v.items()))
                for k, v in sorted(transcript_coverage["by_space"].items())
            },
            "by_surface": {
                k: dict(sorted(v.items()))
                for k, v in sorted(transcript_coverage["by_surface"].items())
            },
            "by_harness": {
                k: dict(sorted(v.items()))
                for k, v in sorted(transcript_coverage["by_harness"].items())
            },
            "by_ability": {
                k: dict(sorted(v.items()))
                for k, v in sorted(transcript_coverage["by_ability"].items())
            },
            "by_ability_domain": {
                k: dict(sorted(v.items()))
                for k, v in sorted(transcript_coverage["by_ability_domain"].items())
            },
            "by_ability_version": {
                k: dict(sorted(v.items()))
                for k, v in sorted(transcript_coverage["by_ability_version"].items())
            },
            "by_ability_lineage_family": {
                k: dict(sorted(v.items()))
                for k, v in sorted(
                    transcript_coverage["by_ability_lineage_family"].items()
                )
            },
        },
    }


def build_training_dataset(
    conn,
    *,
    tenant_id: str = "finddata",
    from_date: str,
    to_date: str,
    domains: Optional[Iterable[str]] = None,
    include_quality_statuses: Iterable[str] = DEFAULT_QUALITY_STATUSES,
    include_stale: bool = False,
    since_computed_at: Optional[str] = None,
    max_records: Optional[int] = None,
    generated_at: Optional[str] = None,
    include_incomplete: bool = False,
    incremental_since: Optional[str] = None,
    parent_dataset_id: Optional[str] = None,
    split_seed: str = "bench-obs-default-v1",
    train_ratio: float = 0.8,
    validation_ratio: float = 0.1,
    test_ratio: float = 0.1,
    split_basis: str = "group_key",
    min_rows_per_split: int = 1,
    transcript_limit: int = _WORK_TRANSCRIPT_LIMIT,
    evidence_limit: int = _WORK_DETAIL_LIMIT,
) -> dict[str, Any]:
    """Build a deterministic training export from active bench_obs snapshots.

    Returns ``{"manifest": {...}, "records": [...]}`` without writing files.
    Empty datasets are valid (manifest counts.records == 0, digest of empty
    payload) and never padded with synthetic rows.  By default only complete
    natural-day buckets are exported; incomplete (in-progress) buckets are
    skipped and counted unless ``include_incomplete=True``.
    """
    store.set_tenant(conn, tenant_id)
    if not from_date or not to_date or from_date > to_date:
        raise ValueError("from_date and to_date are required and from_date <= to_date")
    generated_dt = _parse_iso(generated_at) if generated_at else datetime.now(timezone.utc)
    if generated_dt.tzinfo is None:
        generated_dt = generated_dt.replace(tzinfo=timezone.utc)
    incremental_dt = _parse_iso(incremental_since) if incremental_since else None
    if incremental_dt is not None and incremental_dt.tzinfo is None:
        incremental_dt = incremental_dt.replace(tzinfo=timezone.utc)
    incremental_ms = int(incremental_dt.timestamp() * 1000) if incremental_dt else None
    effective_since_computed_at = since_computed_at or (
        iso_utc(incremental_dt) if incremental_dt else None
    )
    split_seed = str(split_seed).strip() if split_seed is not None else ""
    if not split_seed:
        raise ValueError("split_seed must be non-empty")
    split_basis = str(split_basis).strip() if split_basis is not None else ""
    if split_basis not in SPLIT_BASIS_VALUES:
        raise ValueError(
            f"split_basis must be one of {list(SPLIT_BASIS_VALUES)}; got {split_basis!r}"
        )
    if min_rows_per_split < 0:
        raise ValueError("min_rows_per_split must be >= 0")
    train_ratio, validation_ratio, test_ratio = _normalize_split_ratios(
        train_ratio, validation_ratio, test_ratio
    )
    if transcript_limit < 1:
        raise ValueError("transcript_limit must be >= 1")
    if evidence_limit < 1:
        raise ValueError("evidence_limit must be >= 1")
    parent_dataset_id = (
        str(parent_dataset_id).strip() if parent_dataset_id not in (None, "") else None
    )
    statuses = set(include_quality_statuses)
    if include_stale:
        statuses.add("stale")
    domain_filter = set(domains) if domains else None
    allowed_domains = set(DOMAIN_ABILITIES)
    if domain_filter and not domain_filter <= allowed_domains:
        unknown = sorted(domain_filter - allowed_domains)
        raise ValueError(f"unknown domains: {unknown}; allowed={sorted(allowed_domains)}")

    definitions, catalog_summary = _definition_index(conn)
    rows = _snapshot_rows(
        conn,
        tenant_id=tenant_id,
        from_date=from_date,
        to_date=to_date,
        since_computed_at=effective_since_computed_at,
    )

    records: list[dict[str, Any]] = []
    skipped_quality = 0
    skipped_domain = 0
    skipped_incomplete = 0
    for row in rows:
        bucket_complete = bucket_is_complete(row["bucket"], generated_dt)
        if not bucket_complete and not include_incomplete:
            skipped_incomplete += 1
            continue
        meta = definitions.get(row["definition_id"], {})
        domain = meta.get("domain") or "unknown"
        if domain_filter and domain not in domain_filter:
            skipped_domain += 1
            continue
        quality = row.get("quality") or {}
        quality_status = quality.get("status") or "unknown"
        if quality_status not in statuses:
            skipped_quality += 1
            continue
        row["computed_at"] = iso_utc(row["computed_at"])
        row["window_start"] = iso_utc(row["window_start"])
        row["window_end"] = iso_utc(row["window_end"])
        dimensions = row.get("dimensions") or {}
        record = {
            "schema": TRAINING_RECORD_SCHEMA,
            "record_id": (
                f"{row['tenant_id']}:{row['definition_id']}:{row['bucket']}:"
                f"{row['cohort_key']}:{row['snapshot_id']}:r{row['revision']}"
            ),
            "tenant_id": row["tenant_id"],
            "domain": domain,
            "ability": DOMAIN_ABILITIES.get(domain, "unknown"),
            "metric": {
                "definition_id": row["definition_id"],
                "definition_version": row["definition_version"],
                "kind": meta.get("kind"),
                "unit": meta.get("unit"),
                "title": meta.get("title"),
                "description": meta.get("description"),
                "owner": meta.get("owner"),
                "decision_use": meta.get("decision_use"),
            },
            "time": {
                "bucket": row["bucket"],
                "window_start": row["window_start"],
                "window_end": row["window_end"],
                "computed_at": row["computed_at"],
                "cohort_key": row["cohort_key"],
                "bucket_complete": bucket_complete,
            },
            "label": {
                "value": row["value"],
                "numerator": row["numerator"],
                "denominator": row["denominator"],
                "denominator_known": row["denominator"] is not None,
                "sample_count": row["sample_count"],
                "quality_status": quality_status,
                "quality_gaps": quality.get("gaps") or [],
            },
            "features": {
                "dimensions": dimensions,
                "source_reconciliation": row.get("source_reconciliation") or {},
                "observation_payload": row.get("payload") or {},
            },
            "provenance": {
                "snapshot_id": row["snapshot_id"],
                "revision": row["revision"],
                "catalog_digest": row["catalog_digest"],
                "catalog_id": row["definition_id"].split(".", 1)[0],
            },
        }
        records.append(record)
        if max_records is not None and len(records) >= max_records:
            break

    records.sort(key=lambda r: (r["domain"], r["time"]["bucket"], r["metric"]["definition_id"], r["record_id"]))
    lines = [
        json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        for record in records
    ]
    jsonl = ("\n".join(lines) + "\n") if lines else ""
    digest = hashlib.sha256(jsonl.encode("utf-8")).hexdigest()

    decision_rows = _decision_facts(
        conn,
        tenant_id=tenant_id,
        from_date=from_date,
        to_date=to_date,
        domains=domain_filter,
    )
    decisions: list[dict[str, Any]] = []
    decisions_skipped_incomplete = 0
    decisions_skipped_since = 0
    decision_audit_checked = 0
    decision_audit_valid = 0
    decision_audit_invalid = 0
    decision_audit_invalid_by_code: dict[str, int] = {}
    decision_audit_samples: list[dict[str, Any]] = []
    for row in decision_rows:
        decision_audit_checked += 1
        payload = row["payload"]
        bucket = str(payload.get("bucket") or "")
        decided_at_raw = row["occurred_at"]
        codes: list[str] = []
        required_values = (
            payload.get("decision_id"),
            payload.get("domain"),
            payload.get("decision_type"),
            payload.get("subject_type"),
            payload.get("subject_id"),
            payload.get("bucket"),
            payload.get("decision"),
            payload.get("outcome"),
        )
        if decided_at_raw is None or any(v in (None, "") for v in required_values):
            codes.append("decision_required_field_missing")
        if decided_at_raw is not None:
            decided_at = decided_at_raw
            if decided_at.tzinfo is None:
                decided_at = decided_at.replace(tzinfo=timezone.utc)
            expected_bucket = decided_at.astimezone(SH_TZ).date().isoformat()
            if bucket and bucket != expected_bucket:
                codes.append("bucket_time_mismatch")
            if decided_at > generated_dt:
                codes.append("decided_at_in_future")
        else:
            decided_at = None
        domain = str(payload.get("domain") or "unknown")
        if domain not in DOMAIN_ABILITIES:
            codes.append("decision_domain_unknown")
        if codes:
            decision_audit_invalid += 1
            for code in codes:
                decision_audit_invalid_by_code[code] = (
                    decision_audit_invalid_by_code.get(code, 0) + 1
                )
            if len(decision_audit_samples) < 5:
                decision_audit_samples.append(
                    {
                        "fact_id": row["fact_id"],
                        "decision_id": payload.get("decision_id"),
                        "codes": codes,
                    }
                )
            continue
        decision_audit_valid += 1
        bucket_complete = bucket_is_complete(bucket, generated_dt)
        if not bucket_complete and not include_incomplete:
            decisions_skipped_incomplete += 1
            continue
        if incremental_dt is not None and decided_at < incremental_dt:
            decisions_skipped_since += 1
            continue
        if max_records is not None and len(decisions) >= max_records:
            break
        assert decided_at is not None
        decisions.append(
            {
                "schema": DECISION_RECORD_SCHEMA,
                "decision_id": payload.get("decision_id"),
                "tenant_id": tenant_id,
                "domain": domain,
                "ability": DOMAIN_ABILITIES.get(domain, "unknown"),
                "bucket": bucket,
                "decided_at": iso_utc(decided_at),
                "decision_type": payload.get("decision_type"),
                "subject": {
                    "type": payload.get("subject_type"),
                    "id": payload.get("subject_id"),
                },
                "decision": payload.get("decision"),
                "outcome": payload.get("outcome"),
                "actor": payload.get("actor") or "",
                "reason": payload.get("reason") or "",
                "context": payload.get("context") or {},
                "provenance": {
                    "fact_id": row["fact_id"],
                    "event_id": row["event_id"],
                    "source": row.get("source") or {},
                    "evidence_refs": row.get("evidence_refs") or [],
                },
            }
        )
    decisions.sort(key=lambda r: (r["domain"], r["bucket"], r["decided_at"], str(r["decision_id"])))
    decision_lines = [
        json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        for record in decisions
    ]
    decisions_jsonl = ("\n".join(decision_lines) + "\n") if decision_lines else ""
    decisions_digest = hashlib.sha256(decisions_jsonl.encode("utf-8")).hexdigest()
    decision_summaries = _build_decision_summaries(decisions, records, tenant_id=tenant_id)
    decision_summary_lines = [
        json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        for record in decision_summaries
    ]
    decision_summaries_jsonl = ("\n".join(decision_summary_lines) + "\n") if decision_summary_lines else ""
    decision_summaries_digest = hashlib.sha256(
        decision_summaries_jsonl.encode("utf-8")
    ).hexdigest()

    # ── Ability layer: snapshots, append-only lineage, spawn executions ──────
    ability_snapshot_rows = _ability_facts(
        conn, tenant_id=tenant_id, schema_name="ability.snapshot"
    )
    ability_lineage_rows = _ability_facts(
        conn, tenant_id=tenant_id, schema_name="ability.relation"
    )
    spawn_fact_rows = _ability_facts(
        conn, tenant_id=tenant_id, schema_name="ability.spawn_execution"
    )

    ability_snapshots: list[dict[str, Any]] = []
    snapshot_index: dict[tuple[str, str, str], dict[str, Any]] = {}
    ability_snapshots_skipped_since = 0
    for row in ability_snapshot_rows:
        payload = row.get("payload") or {}
        ability_id = str(payload.get("ability_id") or "")
        version = str(payload.get("version") or "")
        digest_value = str(payload.get("digest") or "")
        published_ms = payload.get("published_at_ms")
        if published_ms is None:
            published_ms = _iso_ms(row.get("occurred_at"))
        if not ability_id or not version or not digest_value or published_ms is None:
            continue
        key = (ability_id, version, digest_value)
        if key in snapshot_index:
            continue
        manifest = payload.get("manifest") if isinstance(payload.get("manifest"), dict) else {}
        if incremental_ms is not None and int(published_ms) < incremental_ms:
            ability_snapshots_skipped_since += 1
            continue
        published_at = iso_utc(datetime.fromtimestamp(int(published_ms) / 1000.0, tz=timezone.utc))
        bucket = str(payload.get("bucket") or published_at[:10])
        record = {
            "schema": ABILITY_SNAPSHOT_RECORD_SCHEMA,
            "ability_id": ability_id,
            "version": version,
            "digest": digest_value,
            "published_at": published_at,
            "published_at_ms": int(published_ms),
            "published_by": payload.get("published_by"),
            "bucket": bucket,
            "name": manifest.get("name"),
            "description": manifest.get("description"),
            "owner": manifest.get("owner"),
            "domain": manifest.get("domain"),
            "deprecated": bool(manifest.get("deprecated") is True),
            "contract": manifest.get("contract") if isinstance(manifest.get("contract"), dict) else None,
            "content_summary": _ability_content_summary(manifest),
            "provenance": {
                "fact_id": row["fact_id"],
                "event_id": row["event_id"],
                "source": row.get("source") or {},
                "evidence_refs": row.get("evidence_refs") or [],
            },
        }
        snapshot_index[key] = record
        ability_snapshots.append(record)
    ability_snapshots.sort(key=lambda r: (r["ability_id"], r["version"], r["digest"]))
    ability_snapshots_jsonl, ability_snapshots_digest = _jsonl_digest(ability_snapshots)

    ability_lineage: list[dict[str, Any]] = []
    ability_lineage_skipped_since = 0
    for row in ability_lineage_rows:
        payload = row.get("payload") or {}
        relation_id = str(payload.get("relation_id") or "")
        relation = str(payload.get("relation") or "")
        on_from = payload.get("from") if isinstance(payload.get("from"), dict) else None
        created_ms = payload.get("created_at_ms")
        if created_ms is None:
            created_ms = _iso_ms(row.get("occurred_at"))
        if not relation_id or not relation or on_from is None or created_ms is None:
            continue
        if incremental_ms is not None and int(created_ms) < incremental_ms:
            ability_lineage_skipped_since += 1
            continue
        created_at = iso_utc(datetime.fromtimestamp(int(created_ms) / 1000.0, tz=timezone.utc))
        ability_lineage.append(
            {
                "schema": ABILITY_LINEAGE_RECORD_SCHEMA,
                "relation_id": relation_id,
                "relation": relation,
                "from": on_from,
                "to": payload.get("to") if isinstance(payload.get("to"), dict) else None,
                "reason": payload.get("reason"),
                "created_by": payload.get("created_by"),
                "created_at": created_at,
                "bucket": str(payload.get("bucket") or created_at[:10]),
                "provenance": {
                    "fact_id": row["fact_id"],
                    "event_id": row["event_id"],
                    "source": row.get("source") or {},
                    "evidence_refs": row.get("evidence_refs") or [],
                },
            }
        )
    ability_lineage.sort(key=lambda r: (r["created_at"], r["relation_id"]))
    ability_lineage_jsonl, ability_lineage_digest = _jsonl_digest(ability_lineage)

    spawn_executions: list[dict[str, Any]] = []
    spawn_records_by_execution: dict[str, tuple[tuple[int, str, str], dict[str, Any]]] = {}
    spawn_skipped_incomplete = 0
    spawn_skipped_since = 0
    ability_audit_checked = 0
    ability_audit_valid = 0
    ability_audit_invalid = 0
    ability_audit_invalid_by_code: dict[str, int] = {}
    ability_audit_samples: list[dict[str, Any]] = []
    for row in spawn_fact_rows:
        payload = row.get("payload") or {}
        created_ms = payload.get("created_at_ms")
        if created_ms is None:
            created_ms = _iso_ms(row.get("occurred_at"))
        bucket = str(payload.get("bucket") or "")
        if created_ms is not None and not bucket:
            bucket = datetime.fromtimestamp(int(created_ms) / 1000.0, tz=timezone.utc).astimezone(SH_TZ).date().isoformat()
        if bucket and (bucket < from_date or bucket > to_date):
            continue
        if incremental_ms is not None and created_ms is not None and int(created_ms) < incremental_ms:
            spawn_skipped_since += 1
            continue
        ability_audit_checked += 1
        codes: list[str] = []
        abilities_raw = payload.get("abilities")
        normalized_abilities: list[dict[str, str]] = []
        if not isinstance(abilities_raw, list):
            codes.append("abilities_not_list")
        else:
            for item in abilities_raw:
                if not isinstance(item, dict):
                    codes.append("ability_entry_invalid")
                    continue
                aid = item.get("ability_id") or item.get("id")
                ver = item.get("version")
                dig = item.get("digest")
                if not aid or not ver or not dig:
                    codes.append("ability_entry_invalid")
                    continue
                normalized_abilities.append(
                    {"ability_id": str(aid), "version": str(ver), "digest": str(dig)}
                )
        try:
            declared_count = int(payload.get("ability_count"))
        except (TypeError, ValueError):
            declared_count = None
            codes.append("ability_count_invalid")
        # Ordinary work sessions intentionally spawn with zero mounted
        # abilities; abilities=[] is only invalid when the declared count
        # disagrees with that zero.
        if not normalized_abilities and declared_count != 0:
            codes.append("abilities_empty")
        if declared_count is not None and declared_count != len(normalized_abilities):
            codes.append("ability_count_mismatch")
        execution_id = str(payload.get("execution_id") or "")
        mount_id = str(payload.get("mount_id") or "")
        ability_set_digest = str(payload.get("ability_set_digest") or "")
        if not execution_id:
            codes.append("execution_id_missing")
        if not mount_id:
            codes.append("mount_id_missing")
        if not ability_set_digest:
            codes.append("ability_set_digest_missing")
        if created_ms is None:
            codes.append("created_at_missing")
        if codes:
            ability_audit_invalid += 1
            for code in codes:
                ability_audit_invalid_by_code[code] = (
                    ability_audit_invalid_by_code.get(code, 0) + 1
                )
            if len(ability_audit_samples) < 5:
                ability_audit_samples.append(
                    {"fact_id": row["fact_id"], "execution_id": execution_id or None, "codes": codes}
                )
            continue
        ability_audit_valid += 1
        bucket_complete = bucket_is_complete(bucket, generated_dt)
        if not bucket_complete and not include_incomplete:
            spawn_skipped_incomplete += 1
            continue
        if max_records is not None and len(spawn_records_by_execution) >= max_records:
            break
        created_at = iso_utc(datetime.fromtimestamp(int(created_ms) / 1000.0, tz=timezone.utc))
        task_id = payload.get("task_id")
        session_id = payload.get("session_id")
        runtime = payload.get("runtime") if isinstance(payload.get("runtime"), dict) else {}
        task = payload.get("task") if isinstance(payload.get("task"), dict) else None
        observed_execution = {
            "outcome": payload.get("outcome"),
            "duration_ms": payload.get("duration_ms"),
            "tokens": payload.get("tokens"),
            "cost_usd": payload.get("cost_usd"),
            "turn_count": payload.get("turn_count"),
            "finished_at": payload.get("finished_at"),
            "error": payload.get("error"),
        }
        spawn_record = {
            "schema": SPAWN_EXECUTION_RECORD_SCHEMA,
            "spawn_execution_id": execution_id,
            "tenant_id": tenant_id,
            "bucket": bucket,
            "created_at": created_at,
            "created_at_ms": int(created_ms),
            "mount_id": mount_id,
            "task_id": str(task_id) if task_id not in (None, "") else None,
            "session_id": str(session_id) if session_id not in (None, "") else None,
            "agent_id": payload.get("agent_id"),
            "harness": payload.get("harness"),
            "model": payload.get("model"),
            "mode": payload.get("mode") or "spawn",
            "ability_count": len(normalized_abilities),
            "ability_set_digest": ability_set_digest,
            "abilities": normalized_abilities,
            "runtime": runtime,
            "task": task,
            "observed_execution": observed_execution,
            "outcome": {
                "status": "unavailable",
                "gate_verdict": None,
                "done": False,
                "done_at": None,
                "gate_settled_at": None,
                "source": "tide.task_event",
                "observed_events": 0,
            },
            "related_decision_ids": [],
            "provenance": {
                "fact_id": row["fact_id"],
                "event_id": row["event_id"],
                "source": row.get("source") or {},
                "evidence_refs": row.get("evidence_refs") or [],
            },
        }
        # Spawn facts can arrive in two revisions: spawn-time (no outcome)
        # and outcome-time (after the turn finishes). Keep the latest observed
        # snapshot per execution while staying deterministic across equal rows.
        has_observation = (
            observed_execution["outcome"] is not None
            or observed_execution["finished_at"] is not None
            or observed_execution["error"] is not None
        )
        rank = (
            1 if has_observation else 0,
            str(row.get("recorded_at") or ""),
            str(row.get("fact_id") or ""),
        )
        previous = spawn_records_by_execution.get(execution_id)
        if previous is None or rank >= previous[0]:
            spawn_records_by_execution[execution_id] = (rank, spawn_record)

    spawn_executions = list(
        sorted(
            (record for _, record in spawn_records_by_execution.values()),
            key=lambda r: (r["bucket"], r["created_at"], r["spawn_execution_id"]),
        )
    )

    missing_session_task_ids = {
        s["session_id"] for s in spawn_executions if s.get("session_id") and not s.get("task_id")
    }
    session_task_ids = _tide_session_task_ids(
        conn, tenant_id=tenant_id, session_ids=missing_session_task_ids
    )
    for spawn in spawn_executions:
        if spawn.get("task_id"):
            spawn["task_id_source"] = "execution"
            continue
        inferred_task_id = session_task_ids.get(spawn.get("session_id") or "")
        if inferred_task_id:
            spawn["task_id"] = inferred_task_id
            spawn["task_id_source"] = "tide.session_opened"
        else:
            spawn["task_id_source"] = None

    decision_ids_by_task: dict[str, list[str]] = {}
    decision_ids_by_session: dict[str, list[str]] = {}
    for decision in decisions:
        linked_tasks: set[str] = set()
        linked_sessions: set[str] = set()
        subject = decision.get("subject") if isinstance(decision.get("subject"), dict) else {}
        subject_id = subject.get("id")
        if subject_id not in (None, ""):
            if str(subject.get("type") or "") == "session":
                linked_sessions.add(str(subject_id))
            else:
                linked_tasks.add(str(subject_id))
        context = decision.get("context") if isinstance(decision.get("context"), dict) else {}
        for key in ("task_id", "taskId"):
            value = context.get(key)
            if value not in (None, ""):
                linked_tasks.add(str(value))
        for key in ("session_id", "sessionId"):
            value = context.get(key)
            if value not in (None, ""):
                linked_sessions.add(str(value))
        for linked_task in linked_tasks:
            decision_ids_by_task.setdefault(linked_task, []).append(str(decision["decision_id"]))
        for linked_session in linked_sessions:
            decision_ids_by_session.setdefault(linked_session, []).append(str(decision["decision_id"]))
    spawn_task_ids = {s["task_id"] for s in spawn_executions if s.get("task_id")}
    work_outcomes, work_details, work_attempt_outcomes, work_attempt_details = (
        _work_task_details(
            conn,
            tenant_id=tenant_id,
            task_ids=spawn_task_ids,
            evidence_limit=evidence_limit,
        )
    )
    work_task_inputs = _work_task_inputs(
        conn, tenant_id=tenant_id, task_ids=spawn_task_ids
    )
    work_transcripts = _work_task_transcripts(
        conn, tenant_id=tenant_id, task_ids=spawn_task_ids
    )
    tide_outcomes = _tide_task_outcomes(conn, tenant_id=tenant_id, task_ids=spawn_task_ids)
    lineage_version_keys: set[str] = set()
    for snapshot in ability_snapshots:
        snapshot_version_key = _ability_version_key_from_ref(
            {"ability_id": snapshot.get("ability_id"), "version": snapshot.get("version")}
        )
        if snapshot_version_key:
            lineage_version_keys.add(snapshot_version_key)
    for spawn in spawn_executions:
        for ability in spawn.get("abilities") if isinstance(spawn.get("abilities"), list) else []:
            version_key = _ability_version_key_from_ref(ability)
            if version_key:
                lineage_version_keys.add(version_key)
    lineage_family_index, lineage_families = _ability_lineage_family_index(
        lineage_version_keys, ability_lineage
    )
    for spawn in spawn_executions:
        task_id = spawn.get("task_id")
        execution_id = str(spawn.get("spawn_execution_id") or "")
        attempt_outcome = (
            work_attempt_outcomes.get(task_id, {}).get(execution_id)
            if task_id and execution_id
            else None
        )
        attempt_detail = (
            work_attempt_details.get(task_id, {}).get(execution_id)
            if task_id and execution_id
            else None
        )
        if attempt_outcome is not None:
            spawn["outcome"] = attempt_outcome
        elif task_id and task_id in work_outcomes:
            spawn["outcome"] = work_outcomes[task_id]
        elif task_id and task_id in tide_outcomes:
            spawn["outcome"] = tide_outcomes[task_id]
        else:
            observation = (
                spawn.get("observed_execution")
                if isinstance(spawn.get("observed_execution"), dict)
                else {}
            )
            observed = str(observation.get("outcome") or "").strip().lower()
            if observed in ("success", "failed", "cancelled", "unknown"):
                status = {
                    # `success` means the harness turn completed, not that the
                    # task passed its gate; keep it distinct so only Tide gate
                    # verdicts / work verdicts produce passed/failed labels.
                    "success": "done",
                    "failed": "failed",
                    "cancelled": "cancelled",
                    "unknown": "unavailable",
                }[observed]
                spawn["outcome"] = {
                    "status": status,
                    "gate_verdict": None,
                    "done": status == "passed",
                    "done_at": observation.get("finished_at"),
                    "gate_settled_at": None,
                    "source": "facet.ability_spawn_executions",
                    "observed_events": 1,
                    "error": observation.get("error"),
                }
        if attempt_detail is not None:
            spawn["execution_evidence"] = attempt_detail
        else:
            spawn["execution_evidence"] = (
                work_details.get(task_id) if task_id else None
            ) or _work_empty_evidence(task_id)
        spawn["task_input"] = (
            work_task_inputs.get(task_id) if task_id else None
        ) or _work_empty_task_input(task_id)
        spawn["execution_transcript"] = _execution_transcript(
            task_id,
            spawn.get("spawn_execution_id"),
            work_transcripts,
            _iso_ms,
            limit=transcript_limit,
        )
        related: set[str] = set(decision_ids_by_task.get(task_id, [])) if task_id else set()
        session_id = spawn.get("session_id")
        if session_id:
            related.update(decision_ids_by_session.get(session_id, []))
        spawn["related_decision_ids"] = sorted(related)
        spawn["ability_domains"] = _ability_domains(spawn, snapshot_index)
        spawn["ability_lineage_families"] = _ability_lineage_families(
            spawn, lineage_family_index
        )
        spawn["training_group"] = _training_group(spawn)
        spawn["training_signals"] = _training_signals(spawn)
        spawn["training_sample"] = _training_sample(spawn)
        spawn["content_fingerprint"] = _content_fingerprint(spawn)
        spawn["ability_attribution"] = _ability_attribution(spawn)
        spawn["training_eligibility"] = _training_eligibility(spawn)
    split_group_map, split_components = _split_group_components(
        spawn_executions, split_basis
    )
    for spawn in spawn_executions:
        group = spawn.get("training_group") if isinstance(spawn.get("training_group"), dict) else {}
        group_key = group.get("group_key")
        spawn["training_split"] = _training_split(
            spawn,
            split_seed,
            train_ratio,
            validation_ratio,
            test_ratio,
            split_basis=split_basis,
            split_group_key=split_group_map.get(str(group_key)) if group_key else None,
        )
    spawn_executions.sort(
        key=lambda r: (r["bucket"], r["created_at"], r["spawn_execution_id"])
    )
    spawn_executions_jsonl, spawn_executions_digest = _jsonl_digest(spawn_executions)
    training_rows = [
        row
        for row in (_training_row(spawn) for spawn in spawn_executions)
        if row is not None
    ]
    training_rows_jsonl, training_rows_digest = _jsonl_digest(training_rows)
    split_coverage = _split_coverage_summary(training_rows, min_rows_per_split)

    missing_snapshot_keys: set[tuple[str, str, str]] = set()
    for spawn in spawn_executions:
        for ability in spawn["abilities"]:
            key = (ability["ability_id"], ability["version"], ability["digest"])
            if key not in snapshot_index:
                missing_snapshot_keys.add(key)
    missing_referenced_snapshots = [
        {"ability_id": aid, "version": ver, "digest": dig}
        for aid, ver, dig in sorted(missing_snapshot_keys)
    ]
    ability_audit = {
        "spawn_executions": {
            "checked": ability_audit_checked,
            "valid": ability_audit_valid,
            "exported": len(spawn_executions),
            "invalid": ability_audit_invalid,
            "invalid_by_code": dict(sorted(ability_audit_invalid_by_code.items())),
            "sample_invalid": ability_audit_samples,
        },
        "missing_referenced_snapshot_count": len(missing_referenced_snapshots),
        "missing_referenced_snapshots": missing_referenced_snapshots[:20],
    }
    quality_rollup = _ability_quality_rollup(
        spawn_executions,
        ability_snapshots,
        ability_lineage,
        lineage_family_index,
        lineage_families,
    )
    ability_summary = quality_rollup["ability_summary"]
    ability_training_quality = quality_rollup["ability_training_quality"]

    by_domain: dict[str, int] = {}
    by_ability: dict[str, int] = {}
    by_quality: dict[str, int] = {}
    by_metric: dict[str, int] = {}
    gap_counts: dict[str, int] = {}
    complete_records = 0
    incomplete_records = 0
    for rec in records:
        if rec["time"]["bucket_complete"]:
            complete_records += 1
        else:
            incomplete_records += 1
        by_domain[rec["domain"]] = by_domain.get(rec["domain"], 0) + 1
        by_ability[rec["ability"]] = by_ability.get(rec["ability"], 0) + 1
        qs = rec["label"]["quality_status"]
        by_quality[qs] = by_quality.get(qs, 0) + 1
        mid = rec["metric"]["definition_id"]
        by_metric[mid] = by_metric.get(mid, 0) + 1
        for gap in rec["label"]["quality_gaps"]:
            code = gap.get("code") if isinstance(gap, dict) else str(gap)
            gap_counts[code] = gap_counts.get(code, 0) + 1

    decisions_by_domain: dict[str, int] = {}
    decisions_by_type: dict[str, int] = {}
    for dec in decisions:
        dec_domain = dec["domain"]
        decisions_by_domain[dec_domain] = decisions_by_domain.get(dec_domain, 0) + 1
        dec_type = str(dec.get("decision_type") or "unknown")
        decisions_by_type[dec_type] = decisions_by_type.get(dec_type, 0) + 1
    computed = [r["time"]["computed_at"] for r in records if r.get("time", {}).get("computed_at")]
    buckets = sorted({r["time"]["bucket"] for r in records})
    decision_buckets = sorted({d["bucket"] for d in decisions})
    joined_cells = [
        {"domain": s["domain"], "bucket": s["bucket"]}
        for s in decision_summaries
        if s["decision_count"] > 0 and s["metric_record_count"] > 0
    ]
    decision_only_cells = [
        {"domain": s["domain"], "bucket": s["bucket"]}
        for s in decision_summaries
        if s["decision_count"] > 0 and s["metric_record_count"] == 0
    ]
    metric_only_cells = [
        {"domain": s["domain"], "bucket": s["bucket"]}
        for s in decision_summaries
        if s["decision_count"] == 0 and s["metric_record_count"] > 0
    ]
    spawn_buckets = sorted({s["bucket"] for s in spawn_executions})
    ready_exclusion_reason_counts: dict[str, int] = {}
    ready_by_split = {"train": 0, "validation": 0, "test": 0}
    ready_by_ability_version: dict[str, int] = {}
    attribution_scope_counts = {"single_ability_attributable": 0, "multi_ability_unattributed": 0}
    for spawn in spawn_executions:
        eligibility = spawn.get("training_eligibility") if isinstance(spawn.get("training_eligibility"), dict) else {}
        for reason in eligibility.get("exclusion_reasons") or []:
            ready_exclusion_reason_counts[str(reason)] = (
                ready_exclusion_reason_counts.get(str(reason), 0) + 1
            )
        attribution = spawn.get("ability_attribution") if isinstance(spawn.get("ability_attribution"), dict) else {}
        scope = attribution.get("scope")
        if scope == "single_ability":
            attribution_scope_counts["single_ability_attributable"] += 1
        else:
            attribution_scope_counts["multi_ability_unattributed"] += 1
    for row in training_rows:
        ability = row.get("ability") if isinstance(row.get("ability"), dict) else {}
        if ability.get("ability_id") and ability.get("version"):
            key = f"{ability['ability_id']}@{ability['version']}"
            ready_by_ability_version[key] = ready_by_ability_version.get(key, 0) + 1
        split = row.get("split")
        if split in ready_by_split:
            ready_by_split[split] += 1
    training_ready = {
        "schema": "bench-observation-training-ready.v1",
        "policy": TRAINING_READY_POLICY,
        "eligible_count": len(training_rows),
        "excluded_count": len(spawn_executions) - len(training_rows),
        "exclusion_reason_counts": dict(sorted(ready_exclusion_reason_counts.items())),
        "rows_count": len(training_rows),
        "rows_by_split": ready_by_split,
        "rows_by_ability_version": dict(sorted(ready_by_ability_version.items())),
        "join_key": "sample_key == spawn_execution_id",
        "spawn_eligibility_field": "spawn_executions[].training_eligibility",
        "row_schema": TRAINING_ROW_SCHEMA,
        "rows_file": "training_rows.jsonl",
        "rows_digest": training_rows_digest,
        "note": "training_rows.jsonl contains only eligible complete single-ability samples with no error/truncation; excluded samples stay in spawn_executions with explicit exclusion_reasons",
    }
    dataset_seed = json.dumps(
        {
            "tenant_id": tenant_id,
            "from_date": from_date,
            "to_date": to_date,
            "domains": sorted(domain_filter) if domain_filter else None,
            "include_quality_statuses": sorted(statuses),
            "since_computed_at": effective_since_computed_at,
            "include_incomplete": bool(include_incomplete),
            "incremental_since": iso_utc(incremental_dt) if incremental_dt else None,
            "split_seed": split_seed,
            "train_ratio": train_ratio,
            "validation_ratio": validation_ratio,
            "test_ratio": test_ratio,
            "split_basis": split_basis,
            "min_rows_per_split": min_rows_per_split,
            "transcript_limit": transcript_limit,
            "evidence_limit": evidence_limit,
            "digest": digest,
            "decisions_digest": decisions_digest,
            "decision_summaries_digest": decision_summaries_digest,
            "decision_audit_invalid": decision_audit_invalid,
            "ability_snapshots_digest": ability_snapshots_digest,
            "spawn_executions_digest": spawn_executions_digest,
            "ability_lineage_digest": ability_lineage_digest,
            "training_rows_digest": training_rows_digest,
            "ability_audit_invalid": ability_audit_invalid,
        },
        ensure_ascii=False,
        sort_keys=True,
    )
    dataset_id = "obs-train-" + hashlib.sha256(dataset_seed.encode("utf-8")).hexdigest()[:16]
    manifest = {
        "schema": TRAINING_MANIFEST_SCHEMA,
        "dataset_id": dataset_id,
        "generated_at": iso_utc(generated_dt),
        "tenant_id": tenant_id,
        "filters": {
            "from_date": from_date,
            "to_date": to_date,
            "domains": sorted(domain_filter) if domain_filter else None,
            "include_quality_statuses": sorted(statuses),
            "since_computed_at": effective_since_computed_at,
            "incremental_since": iso_utc(incremental_dt) if incremental_dt else None,
            "parent_dataset_id": parent_dataset_id,
            "max_records": max_records,
            "include_incomplete": bool(include_incomplete),
            "split_seed": split_seed,
            "train_ratio": train_ratio,
            "validation_ratio": validation_ratio,
            "test_ratio": test_ratio,
            "split_basis": split_basis,
            "min_rows_per_split": min_rows_per_split,
            "transcript_limit": transcript_limit,
            "evidence_limit": evidence_limit,
        },
        "catalogs": catalog_summary,
        "counts": {
            "records": len(records),
            "by_domain": dict(sorted(by_domain.items())),
            "by_ability": dict(sorted(by_ability.items())),
            "by_quality_status": dict(sorted(by_quality.items())),
            "by_metric": dict(sorted(by_metric.items())),
            "skipped_by_quality": skipped_quality,
            "skipped_by_domain": skipped_domain,
            "skipped_incomplete": skipped_incomplete,
            "complete_records": complete_records,
            "incomplete_records": incomplete_records,
            "quality_gaps": dict(sorted(gap_counts.items())),
            "decisions": len(decisions),
            "decisions_by_domain": dict(sorted(decisions_by_domain.items())),
            "decisions_by_type": dict(sorted(decisions_by_type.items())),
            "decisions_skipped_incomplete": decisions_skipped_incomplete,
            "decisions_skipped_since": decisions_skipped_since,
            "decisions_invalid_skipped": decision_audit_invalid,
            "decision_summaries": len(decision_summaries),
            "ability_snapshots": len(ability_snapshots),
            "ability_snapshots_skipped_since": ability_snapshots_skipped_since,
            "ability_lineage": len(ability_lineage),
            "ability_lineage_skipped_since": ability_lineage_skipped_since,
            "spawn_executions": len(spawn_executions),
            "spawn_executions_skipped_incomplete": spawn_skipped_incomplete,
            "spawn_executions_skipped_since": spawn_skipped_since,
            "spawn_executions_invalid_skipped": ability_audit_invalid,
            "training_rows": len(training_rows),
        },
        "decision_audit": {
            "checked": decision_audit_checked,
            "valid": decision_audit_valid,
            "invalid": decision_audit_invalid,
            "invalid_by_code": dict(sorted(decision_audit_invalid_by_code.items())),
            "sample_invalid": decision_audit_samples,
        },
        "ability_audit": ability_audit,
        "ability_summary": ability_summary,
        "ability_training_quality": ability_training_quality,
        "contract_version": {
            "manifest_schema": TRAINING_MANIFEST_SCHEMA,
            "record_schema": TRAINING_RECORD_SCHEMA,
            "decision_schema": DECISION_RECORD_SCHEMA,
            "ability_snapshot_schema": ABILITY_SNAPSHOT_RECORD_SCHEMA,
            "ability_lineage_schema": ABILITY_LINEAGE_RECORD_SCHEMA,
            "spawn_execution_schema": SPAWN_EXECUTION_RECORD_SCHEMA,
            "training_sample_schema": TRAINING_SAMPLE_SCHEMA,
            "training_row_schema": TRAINING_ROW_SCHEMA,
            "training_leakage_schema": TRAINING_LEAKAGE_SCHEMA,
            "training_length_profile_schema": TRAINING_LENGTH_PROFILE_SCHEMA,
            "normalized_leakage_schema": TRAINING_NORMALIZED_LEAKAGE_SCHEMA,
            "training_agentic_row_schema": TRAINING_AGENTIC_ROW_SCHEMA,
            "split_coverage_schema": SPLIT_COVERAGE_SCHEMA,
            "export_contract": "v16",
            "compatibility_policy": "additive fields only within the same schema string; breaking changes require a new schema string; consumers must ignore unknown fields and validate manifest/digests via validate-export",
        },
        "dataset_versioning": {
            "schema": "bench-observation-dataset-versioning.v1",
            "dataset_id_basis": "sha256 of deterministic content/config (tenant, date range, filters, split config, per-file digests); generated_at excluded so identical content yields the same dataset_id",
            "export_mode": "incremental" if incremental_dt else "full",
            "incremental_since": iso_utc(incremental_dt) if incremental_dt else None,
            "parent_dataset_id": parent_dataset_id,
            "row_keys": INCREMENTAL_EXPORT_POLICY["row_keys"],
            "policy": INCREMENTAL_EXPORT_POLICY,
            "counts_skipped_since": {
                "decisions": decisions_skipped_since,
                "ability_snapshots": ability_snapshots_skipped_since,
                "ability_lineage": ability_lineage_skipped_since,
                "spawn_executions": spawn_skipped_since,
            },
        },
        "training_ready": training_ready,
        "training_leakage": _training_leakage_summary(training_rows),
        "normalized_leakage": _normalized_leakage_summary(training_rows),
        "length_profile": _training_length_profile(training_rows),
        "agentic_projection": _agentic_projection_summary(training_rows),
        "content_dedupe": _content_dedupe_summary(spawn_executions),
        "split_manifest": _split_manifest(
            spawn_executions,
            split_seed,
            train_ratio,
            validation_ratio,
            test_ratio,
            split_basis=split_basis,
            split_components=split_components,
        ),
        "split_coverage": split_coverage,
        "ability_attribution": {
            "schema": "bench-observation-ability-attribution-summary.v1",
            "schema_version": ABILITY_ATTRIBUTION_SCHEMA,
            "scope_counts": attribution_scope_counts,
            "multi_ability_policy": "multi-ability spawns are execution-level only; they are excluded from training_rows and never attributed to a single ability without per-ability observations",
            "field": "spawn_executions[].ability_attribution",
        },
        "truncation_preservation": _truncation_preservation_summary(
            spawn_executions,
            transcript_limit,
            evidence_limit,
        ),
        "ability_version_comparability": _ability_comparability(
            ability_snapshots,
            ability_lineage,
        ),
        "decision_join": {
            "keys": ["tenant_id", "domain", "bucket"],
            "scope": "exported_dataset",
            "summary_file": "decision_summaries.jsonl",
            "summary_digest": decision_summaries_digest,
            "cells": len(decision_summaries),
            "joined_cells": len(joined_cells),
            "decision_only_cells": len(decision_only_cells),
            "metric_only_cells": len(metric_only_cells),
            "decision_only_samples": decision_only_cells[:10],
            "metric_only_samples": metric_only_cells[:10],
        },
        "ability_join": {
            "primary_key": "spawn_execution_id",
            "ability_domain_field": "spawn_executions[].ability_domains = sorted unique domains derived by joining abilities to ability_snapshots[].domain; missing_snapshot/unrecorded are explicit sentinels; multi-domain spawns list every domain; independent from observation domains export filter",
            "ability_domain_taxonomy": "ability domains come from ability snapshot manifest.domain; observation domains (tide/platform/collab/solution_ops/pack_agent) drive metric/decision filters and do not restrict ability layer exports; manifest.ability_training_quality.training_samples.by_ability_domain and training_signals.by_ability_domain count spawn memberships (multi-domain spawns count once per domain)",
            "ability_version_key": "<ability_id>@<version>",
            "ability_version_matrix": "manifest.ability_training_quality.training_samples.by_ability_version, training_signals.by_ability_version and transcript coverage by_ability_version are keyed by <ability_id>@<version>; all published snapshot versions are seeded (zero-count buckets show published versions with no spawn samples); spawn memberships count once per referenced ability version (multi-ability spawns count in each bucket); digest remains on spawn.abilities and ability_snapshots for exact provenance",
            "ability_lineage_family_field": "spawn_executions[].ability_lineage_families = sorted unique weakly connected lineage family keys derived from append-only ability_lineage edges over immutable <ability_id>@<version> nodes; family_key=lineage:<roots joined by |> (merges list every root; cycle fallback lineage:cycle:<smallest member>); no-edge versions are singleton lineage:<version> families; a spawn counts once per family even if it references multiple versions in the same family; missing references yield explicit singleton families",
            "ability_lineage_family_matrix": "manifest.ability_training_quality.training_samples.by_ability_lineage_family, training_signals.by_ability_lineage_family and transcript coverage by_ability_lineage_family aggregate across lineage family members (seeded for every published snapshot family); manifest.ability_summary.ability_lineage_families lists roots/members per family; family aggregates provide historical context and never imply member definitions are equivalent",
            "execution_file": "spawn_executions.jsonl",
            "snapshot_file": "ability_snapshots.jsonl",
            "lineage_file": "ability_lineage.jsonl",
            "snapshot_key": ["ability_id", "version", "digest"],
            "execution_snapshot_refs": "abilities",
            "task_join_key": "task_id",
            "session_join_key": "session_id",
            "decision_links": "spawn_executions[].related_decision_ids links decisions by task_id (subject.id/context.task_id) or session_id (subject.type=session/context.session_id); decisions.jsonl carries task_id/session_id context for direct join",
            "outcome_source": "facet.work_record attempt-scoped first when work evidence/ledger/run rows carry executionId matching the spawn execution (latest run verdict pass/fail, settlement state fallback); then task-scoped facet.work_record latest run for legacy rows; then tide.task_event facts joined by resolved task_id (execution task_id or explicit tide.session_opened lookup for missing task_id); unavailable is explicit when unobserved",
            "outcome_sources": ["facet.work_record", "tide.task_event"],
            "outcome_scope_field": "spawn_executions[].outcome.scope = attempt | task; attempt means executionId-matched work rows, task means task-level latest verdict (not attempt-scoped)",
            "execution_evidence_scope_field": "spawn_executions[].execution_evidence.scope = attempt | task; attempt rows only include work records carrying the matching executionId",
            "execution_evidence_field": "execution_evidence (per-task work evidence/ledger records joined by task_id; unavailable is explicit; newest 20 records per kind kept with truncated flag)",
            "execution_evidence_sources": ["facet.work_record"],
            "execution_evidence_kinds": ["evidence", "ledger"],
            "task_input_field": "task_input (fleet.work_tasks card snapshot joined by task_id: prompt/card/acceptance/ability_refs/task_snapshot; unavailable is explicit)",
            "task_input_sources": ["facet.work_task"],
            "execution_transcript_field": "execution_transcript (per-turn work transcript entries aligned by execution_id: actual prompt/response, stop_reason, usage/context_window/cost, model, normalized tool_call/tool_result events; newest 50 turns kept with truncated flag; unavailable is explicit)",
            "execution_transcript_sources": ["facet.work_record"],
            "execution_transcript_kinds": ["transcript"],
            "execution_transcript_match": "execution_id (transcripts for other attempts of the same task are not mixed into this spawn)",
            "prompt_text_field": "runtime.promptText (captured at spawn for new executions; older executions retain runtime.promptDigest/promptChars only)",
            "task_id_source": "spawn_executions[].task_id_source = execution | tide.session_opened | null",
            "prompt_renderer_field": "runtime.abilityPromptRenderer (unrecorded for older executions)",
            "training_sample_field": "spawn_executions[].training_sample (deterministic completeness tier complete/partial/unusable from required components task_input prompt + observed outcome + transcript response/error; outcome_scope=attempt when work rows matched executionId, task when task-level fallback, null when unavailable; has_acceptance and transcript_truncated/evidence_truncated are explicit fidelity fields; flags expose single_ability/acceptance/truncation/tool_events/provenance; quality_issue_codes and failure_class are explicit diagnostics derived only from observed fields; tokens/cost are optional harness-dependent signals and never affect tier; no synthetic labels). manifest.ability_training_quality.training_sample_policy records the rules and training_samples.by_harness / by_ability_domain / by_ability_version record tier/outcome distribution plus single-ability-only breakdowns in every bucket",
            "training_sample_diagnostics_field": "spawn_executions[].training_sample.quality_issue_codes + failure_class (structured evidence failureClass only; null when unobserved; never inferred from error text); manifest.ability_training_quality.training_samples.quality_issue_combination_counts and failure_class_counts (also in every per-harness/domain/version bucket) summarize exact observed issue combinations and failure classes with explicit unobserved counts",
            "training_group_field": "spawn_executions[].training_group (schema bench-observation-training-group.v1) = {sample_key, group_key, group_key_basis, task_group, task_group_source}; group_key=task:<task_id> when task_id is observed (execution or tide.session_opened inference) else execution:<spawn_execution_id> unique fallback; downstream train/validation/test splits must group by group_key so repeated attempts of the same task stay in one split; manifest.ability_training_quality.training_groups summarizes distinct groups, basis counts and group-size distribution",
            "training_signals_field": "spawn_executions[].training_signals (observed latency_ms/tokens/cost normalized with explicit source precedence transcript -> execution_evidence.latest_ledger; missing stays null and is not a defect for harnesses that do not expose token usage, observed zero preserved). manifest.ability_training_quality.training_signals.by_harness, by_ability_domain and by_ability_version record observed vs without_observed counts per harness, derived ability domain and ability version",
            "single_ability_filter": "ability_count == 1",
            "multi_ability_supported": True,
            "enforced_binding": "none",
        },
        "watermark": {
            "min_bucket": buckets[0] if buckets else None,
            "max_bucket": buckets[-1] if buckets else None,
            "max_computed_at": max(computed) if computed else None,
            "min_computed_at": min(computed) if computed else None,
        },
        "decisions_watermark": {
            "min_bucket": decision_buckets[0] if decision_buckets else None,
            "max_bucket": decision_buckets[-1] if decision_buckets else None,
        },
        "ability_watermark": {
            "min_bucket": spawn_buckets[0] if spawn_buckets else None,
            "max_bucket": spawn_buckets[-1] if spawn_buckets else None,
        },
        "files": {
            "records": "records.jsonl",
            "decisions": "decisions.jsonl",
            "decision_summaries": "decision_summaries.jsonl",
            "ability_snapshots": "ability_snapshots.jsonl",
            "spawn_executions": "spawn_executions.jsonl",
            "ability_lineage": "ability_lineage.jsonl",
            "training_rows": "training_rows.jsonl",
            "manifest": "manifest.json",
        },
        "digest": {
            "algorithm": "sha256",
            "records_jsonl": digest,
            "decisions_jsonl": decisions_digest,
            "decision_summaries_jsonl": decision_summaries_digest,
            "ability_snapshots_jsonl": ability_snapshots_digest,
            "spawn_executions_jsonl": spawn_executions_digest,
            "ability_lineage_jsonl": ability_lineage_digest,
            "training_rows_jsonl": training_rows_digest,
        },
        "limitations": EXPORT_LIMITATIONS,
    }
    return {
        "manifest": manifest,
        "records": records,
        "jsonl": jsonl,
        "decisions": decisions,
        "decisions_jsonl": decisions_jsonl,
        "decision_summaries": decision_summaries,
        "decision_summaries_jsonl": decision_summaries_jsonl,
        "ability_snapshots": ability_snapshots,
        "ability_snapshots_jsonl": ability_snapshots_jsonl,
        "spawn_executions": spawn_executions,
        "spawn_executions_jsonl": spawn_executions_jsonl,
        "ability_lineage": ability_lineage,
        "ability_lineage_jsonl": ability_lineage_jsonl,
        "training_rows": training_rows,
        "training_rows_jsonl": training_rows_jsonl,
    }


def write_training_dataset(
    dataset: dict[str, Any],
    out_dir: str | Path,
    *,
    manifest_name: str = "manifest.json",
    records_name: str = "records.jsonl",
    decisions_name: str = "decisions.jsonl",
    decision_summaries_name: str = "decision_summaries.jsonl",
    ability_snapshots_name: str = "ability_snapshots.jsonl",
    spawn_executions_name: str = "spawn_executions.jsonl",
    ability_lineage_name: str = "ability_lineage.jsonl",
    training_rows_name: str = "training_rows.jsonl",
) -> dict[str, str]:
    """Write a built dataset to ``out_dir`` and return the file paths."""
    directory = Path(out_dir)
    directory.mkdir(parents=True, exist_ok=True)
    records_path = directory / records_name
    manifest_path = directory / manifest_name
    decisions_path = directory / decisions_name
    decision_summaries_path = directory / decision_summaries_name
    ability_snapshots_path = directory / ability_snapshots_name
    spawn_executions_path = directory / spawn_executions_name
    ability_lineage_path = directory / ability_lineage_name
    training_rows_path = directory / training_rows_name
    records_path.write_text(dataset["jsonl"], encoding="utf-8")
    decisions_path.write_text(dataset.get("decisions_jsonl") or "", encoding="utf-8")
    decision_summaries_path.write_text(
        dataset.get("decision_summaries_jsonl") or "", encoding="utf-8"
    )
    ability_snapshots_path.write_text(
        dataset.get("ability_snapshots_jsonl") or "", encoding="utf-8"
    )
    spawn_executions_path.write_text(
        dataset.get("spawn_executions_jsonl") or "", encoding="utf-8"
    )
    ability_lineage_path.write_text(
        dataset.get("ability_lineage_jsonl") or "", encoding="utf-8"
    )
    training_rows_path.write_text(
        dataset.get("training_rows_jsonl") or "", encoding="utf-8"
    )
    manifest = dict(dataset["manifest"])
    manifest["files"] = {
        "records": records_name,
        "decisions": decisions_name,
        "decision_summaries": decision_summaries_name,
        "ability_snapshots": ability_snapshots_name,
        "spawn_executions": spawn_executions_name,
        "ability_lineage": ability_lineage_name,
        "training_rows": training_rows_name,
        "manifest": manifest_name,
    }
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return {
        "out_dir": str(directory),
        "records_path": str(records_path),
        "decisions_path": str(decisions_path),
        "decision_summaries_path": str(decision_summaries_path),
        "ability_snapshots_path": str(ability_snapshots_path),
        "spawn_executions_path": str(spawn_executions_path),
        "ability_lineage_path": str(ability_lineage_path),
        "training_rows_path": str(training_rows_path),
        "manifest_path": str(manifest_path),
        "dataset_id": manifest["dataset_id"],
        "records": manifest["counts"]["records"],
        "decisions": manifest["counts"].get("decisions", 0),
        "decision_summaries": manifest["counts"].get("decision_summaries", 0),
        "ability_snapshots": manifest["counts"].get("ability_snapshots", 0),
        "spawn_executions": manifest["counts"].get("spawn_executions", 0),
        "ability_lineage": manifest["counts"].get("ability_lineage", 0),
        "training_rows": manifest["counts"].get("training_rows", 0),
    }



def _read_jsonl_records(path: Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    if not path.exists():
        return records
    for line_no, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        if not line.strip():
            continue
        try:
            value = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"{path.name}:{line_no}: invalid JSON: {exc}") from exc
        if not isinstance(value, dict):
            raise ValueError(f"{path.name}:{line_no}: expected JSON object")
        records.append(value)
    return records


def validate_training_export(export_dir: str | Path) -> dict[str, Any]:
    """Validate an exported training dataset directory against its manifest.

    Deterministic, read-only audit: recomputes per-file sha256 digests, counts,
    training_row eligibility/joins, split group consistency, manifest matrix
    totals, exclusion reason counts, duplicate diagnostics and dataset-id
    metadata. Legacy manifests without training_rows are validated with an
    explicit warning instead of being treated as corrupted. Cross-split content
    leakage clusters are reconciled and reported as warnings, never auto-rewritten.
    """
    directory = Path(export_dir)
    checks: list[dict[str, Any]] = []
    warnings: list[str] = []

    def add(name: str, ok: bool, detail: Any = None) -> None:
        check: dict[str, Any] = {"name": name, "ok": bool(ok)}
        if detail is not None:
            check["detail"] = detail
        checks.append(check)

    manifest_path = directory / "manifest.json"
    if not manifest_path.exists():
        return {
            "schema": TRAINING_VALIDATION_SCHEMA,
            "valid": False,
            "export_dir": str(directory),
            "dataset_id": None,
            "checks": [{"name": "manifest_exists", "ok": False, "detail": "manifest.json missing"}],
            "failed_checks": ["manifest_exists"],
            "warnings": [],
        }
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        add("manifest_json_parse", True)
    except Exception as exc:
        add("manifest_json_parse", False, str(exc))
        return {
            "schema": TRAINING_VALIDATION_SCHEMA,
            "valid": False,
            "export_dir": str(directory),
            "dataset_id": None,
            "checks": checks,
            "failed_checks": [c["name"] for c in checks if not c["ok"]],
            "warnings": warnings,
        }
    files = manifest.get("files") if isinstance(manifest.get("files"), dict) else {}
    digest = manifest.get("digest") if isinstance(manifest.get("digest"), dict) else {}
    counts = manifest.get("counts") if isinstance(manifest.get("counts"), dict) else {}
    file_specs = [
        ("records", "records_jsonl", "records"),
        ("decisions", "decisions_jsonl", "decisions"),
        ("decision_summaries", "decision_summaries_jsonl", "decision_summaries"),
        ("ability_snapshots", "ability_snapshots_jsonl", "ability_snapshots"),
        ("spawn_executions", "spawn_executions_jsonl", "spawn_executions"),
        ("ability_lineage", "ability_lineage_jsonl", "ability_lineage"),
        ("training_rows", "training_rows_jsonl", "training_rows"),
    ]
    loaded: dict[str, list[dict[str, Any]]] = {}
    for file_key, digest_key, count_key in file_specs:
        file_name = files.get(file_key)
        if not file_name:
            if file_key == "training_rows":
                warnings.append("legacy manifest has no training_rows file")
                add("file_present:training_rows", True, "legacy export without training_rows")
            else:
                add(f"file_present:{file_key}", False, "file key missing from manifest.files")
            continue
        path = directory / str(file_name)
        if not path.exists():
            add(f"file_present:{file_key}", False, str(path))
            continue
        add(f"file_present:{file_key}", True)
        raw = path.read_bytes()
        actual_sha = hashlib.sha256(raw).hexdigest()
        expected_sha = digest.get(digest_key)
        add(f"digest:{digest_key}", actual_sha == expected_sha, {"expected": expected_sha, "actual": actual_sha})
        try:
            records = _read_jsonl_records(path)
        except ValueError as exc:
            add(f"jsonl_parse:{file_key}", False, str(exc))
            continue
        add(f"jsonl_parse:{file_key}", True)
        loaded[file_key] = records
        if count_key in counts:
            add(
                f"count:{count_key}",
                len(records) == counts.get(count_key),
                {"count": len(records), "manifest": counts.get(count_key)},
            )
        elif file_key == "training_rows":
            warnings.append("legacy manifest has no counts.training_rows")
        else:
            add(f"count:{count_key}", False, "count key missing from manifest.counts")

    spawns = loaded.get("spawn_executions", [])
    rows = loaded.get("training_rows")
    if rows is not None:
        by_sample = {str(row.get("sample_key")): row for row in rows}
        add("training_rows_sample_key_unique", len(by_sample) == len(rows))
        eligible_spawns = []
        for spawn in spawns:
            eligibility = spawn.get("training_eligibility") if isinstance(spawn.get("training_eligibility"), dict) else {}
            if eligibility.get("eligible") is True:
                eligible_spawns.append(spawn)
        eligible_ids = {str(s.get("spawn_execution_id")) for s in eligible_spawns}
        row_ids = {str(r.get("sample_key")) for r in rows if r.get("sample_key") not in (None, "")}
        add("training_rows_match_eligible_spawns", eligible_ids == row_ids, {"eligible": len(eligible_ids), "rows": len(row_ids), "missing_rows": sorted(eligible_ids - row_ids)[:10], "extra_rows": sorted(row_ids - eligible_ids)[:10]})
        bad_joins = []
        for spawn in spawns:
            sid = str(spawn.get("spawn_execution_id"))
            eligibility = spawn.get("training_eligibility") if isinstance(spawn.get("training_eligibility"), dict) else {}
            if eligibility.get("eligible") is True and sid not in by_sample:
                bad_joins.append({"sample_key": sid, "reason": "missing_row"})
            if sid in by_sample:
                row = by_sample[sid]
                split_info = spawn.get("training_split") if isinstance(spawn.get("training_split"), dict) else {}
                group = spawn.get("training_group") if isinstance(spawn.get("training_group"), dict) else {}
                if row.get("split") != split_info.get("split") or row.get("group_key") != group.get("group_key"):
                    bad_joins.append({"sample_key": sid, "reason": "split_or_group_mismatch"})
                elif (
                    row.get("split_group_key") is not None
                    or split_info.get("split_group_key") is not None
                ) and row.get("split_group_key") != split_info.get("split_group_key"):
                    bad_joins.append({"sample_key": sid, "reason": "split_group_key_mismatch"})
        add("training_rows_join_consistency", not bad_joins, bad_joins[:10])
        ready_block = manifest.get("training_ready") if isinstance(manifest.get("training_ready"), dict) else {}
        if ready_block:
            add("training_ready_rows_count", ready_block.get("rows_count") == len(rows), {"rows": len(rows), "manifest": ready_block.get("rows_count")})
            add("training_ready_rows_digest", ready_block.get("rows_digest") == digest.get("training_rows_jsonl"))

    # Split consistency: every sample in one group_key must share a split; counts must reconcile.
    group_split: dict[str, str] = {}
    component_split: dict[str, str] = {}
    component_conflicts = []
    missing_split_components = []
    split_sample_counts = {"train": 0, "validation": 0, "test": 0}
    split_group_keys: dict[str, set[str]] = {"train": set(), "validation": set(), "test": set()}
    split_conflicts = []
    split_manifest = manifest.get("split_manifest") if isinstance(manifest.get("split_manifest"), dict) else {}
    split_basis = str(split_manifest.get("basis") or "group_key")
    uses_split_components = any(
        isinstance(spawn.get("training_split"), dict)
        and spawn.get("training_split", {}).get("split_group_key") is not None
        for spawn in spawns
    )
    for spawn in spawns:
        group = spawn.get("training_group") if isinstance(spawn.get("training_group"), dict) else {}
        split_info = spawn.get("training_split") if isinstance(spawn.get("training_split"), dict) else {}
        gk = group.get("group_key")
        sp = split_info.get("split")
        if sp in split_sample_counts:
            split_sample_counts[sp] += 1
            if gk:
                split_group_keys[sp].add(str(gk))
        if gk:
            if str(gk) in group_split and group_split[str(gk)] != sp:
                split_conflicts.append({"group_key": gk, "splits": [group_split[str(gk)], sp]})
            else:
                group_split[str(gk)] = sp
        if uses_split_components or split_basis != "group_key":
            ck = split_info.get("split_group_key")
            if not ck:
                missing_split_components.append(str(spawn.get("spawn_execution_id")))
            else:
                if str(ck) in component_split and component_split[str(ck)] != sp:
                    component_conflicts.append({"split_group_key": ck, "splits": [component_split[str(ck)], sp]})
                else:
                    component_split[str(ck)] = sp
    add("split_group_consistency", not split_conflicts, split_conflicts[:10])
    if uses_split_components or split_basis != "group_key":
        add("split_component_consistency", not component_conflicts and not missing_split_components, {"conflicts": component_conflicts[:10], "missing": missing_split_components[:10]})
    if split_manifest:
        add("split_sample_counts", split_manifest.get("sample_counts") == split_sample_counts, {"actual": split_sample_counts, "manifest": split_manifest.get("sample_counts")})
        expected_group_counts = {k: len(v) for k, v in split_group_keys.items()}
        add("split_group_counts", split_manifest.get("group_counts") == expected_group_counts, {"actual": expected_group_counts, "manifest": split_manifest.get("group_counts")})

    # Manifest training-sample matrix reconciliation from spawn rows.
    tier_counts = {"complete": 0, "partial": 0, "unusable": 0}
    single_tier_counts = {"complete": 0, "partial": 0, "unusable": 0}
    flag_counts = {flag: 0 for flag in TRAINING_SAMPLE_FLAGS}
    exclusion_counts: dict[str, int] = {}
    for spawn in spawns:
        sample = spawn.get("training_sample") if isinstance(spawn.get("training_sample"), dict) else {}
        tier = str(sample.get("tier") or "unusable")
        if tier not in tier_counts:
            tier = "unusable"
        tier_counts[tier] += 1
        if sample.get("single_ability") is True:
            single_tier_counts[tier] += 1
        for flag in sample.get("flags") if isinstance(sample.get("flags"), list) else []:
            if flag in flag_counts:
                flag_counts[flag] += 1
        eligibility = spawn.get("training_eligibility") if isinstance(spawn.get("training_eligibility"), dict) else {}
        for reason in eligibility.get("exclusion_reasons") or []:
            exclusion_counts[str(reason)] = exclusion_counts.get(str(reason), 0) + 1
    quality = manifest.get("ability_training_quality") if isinstance(manifest.get("ability_training_quality"), dict) else {}
    samples_block = quality.get("training_samples") if isinstance(quality.get("training_samples"), dict) else {}
    if samples_block:
        add("matrix_tier_counts", samples_block.get("tier_counts") == tier_counts, {"actual": tier_counts, "manifest": samples_block.get("tier_counts")})
        add("matrix_single_ability_tier_counts", samples_block.get("single_ability_tier_counts") == single_tier_counts, {"actual": single_tier_counts, "manifest": samples_block.get("single_ability_tier_counts")})
        add("matrix_flag_counts", samples_block.get("flag_counts") == flag_counts, {"actual": flag_counts, "manifest": samples_block.get("flag_counts")})
    ready_block = manifest.get("training_ready") if isinstance(manifest.get("training_ready"), dict) else {}
    if ready_block:
        add("training_ready_eligible_count", ready_block.get("eligible_count") == len(loaded.get("training_rows", [])) if rows is not None else ready_block.get("eligible_count") == 0)
        add("training_ready_exclusion_reasons", ready_block.get("exclusion_reason_counts") == dict(sorted(exclusion_counts.items())))

    # Content-dedupe diagnostics reconciliation.
    dedupe = manifest.get("content_dedupe") if isinstance(manifest.get("content_dedupe"), dict) else {}
    task_fp_block = dedupe.get("task_input") if isinstance(dedupe.get("task_input"), dict) else {}
    if task_fp_block:
        clusters: dict[str, list[dict[str, Any]]] = {}
        for spawn in spawns:
            fp = spawn.get("content_fingerprint") if isinstance(spawn.get("content_fingerprint"), dict) else {}
            value = fp.get("task_input_sha256")
            if value:
                clusters.setdefault(str(value), []).append(spawn)
        cross_clusters = 0
        cross_spawns = 0
        duplicate_clusters = 0
        duplicate_spawns = 0
        for items in clusters.values():
            if len(items) < 2:
                continue
            duplicate_clusters += 1
            duplicate_spawns += len(items)
            groups = {
                str((s.get("training_group") or {}).get("group_key"))
                for s in items
                if isinstance(s.get("training_group"), dict)
                and (s.get("training_group") or {}).get("group_key")
            }
            if len(groups) >= 2:
                cross_clusters += 1
                cross_spawns += len(items)
        expected = {
            "distinct_fingerprints": len(clusters),
            "duplicate_cluster_count": duplicate_clusters,
            "duplicate_spawn_count": duplicate_spawns,
            "cross_group_cluster_count": cross_clusters,
            "cross_group_spawn_count": cross_spawns,
        }
        actual = {k: task_fp_block.get(k) for k in expected}
        add("content_dedupe_task_input_counts", actual == expected, {"actual": expected, "manifest": actual})

    # Training-row cross-split content leakage diagnostics reconciliation.
    leakage = manifest.get("training_leakage")
    if isinstance(leakage, dict):
        if rows is not None:
            expected_leakage = _training_leakage_summary(rows)
            add("training_leakage_reconciles", leakage == expected_leakage)
            for fp_key in ("task_input", "prompt"):
                block = leakage.get(fp_key) if isinstance(leakage.get(fp_key), dict) else {}
                count = block.get("cross_split_cluster_count") or 0
                if count:
                    warnings.append(
                        f"training content leakage: {count} cross-split {fp_key} cluster(s), "
                        f"{block.get('cross_split_row_count', 0)} eligible training row(s)"
                    )
        else:
            add("training_leakage_reconciles", False, "training_rows unavailable")
    elif rows is not None:
        warnings.append("manifest has no training_leakage block (legacy export)")

    # Auxiliary normalized-content leakage diagnostics reconciliation.
    normalized_leakage = manifest.get("normalized_leakage")
    if isinstance(normalized_leakage, dict):
        if rows is not None:
            add(
                "normalized_leakage_reconciles",
                normalized_leakage == _normalized_leakage_summary(rows),
            )
            for fp_key in ("task_input", "prompt"):
                block = (
                    normalized_leakage.get(fp_key)
                    if isinstance(normalized_leakage.get(fp_key), dict)
                    else {}
                )
                count = block.get("cross_split_cluster_count") or 0
                if count:
                    warnings.append(
                        f"normalized training content leakage: {count} cross-split {fp_key} cluster(s), "
                        f"{block.get('cross_split_row_count', 0)} eligible training row(s)"
                    )
        else:
            add(
                "normalized_leakage_reconciles",
                False,
                "training_rows unavailable",
            )
    elif rows is not None:
        warnings.append("manifest has no normalized_leakage block (legacy export)")

    # Length profile reconciliation (character counts, never token estimates).
    length_profile = manifest.get("length_profile")
    if isinstance(length_profile, dict):
        if rows is not None:
            add(
                "length_profile_reconciles",
                length_profile == _training_length_profile(rows),
            )
        else:
            add("length_profile_reconciles", False, "training_rows unavailable")
    elif rows is not None:
        warnings.append("manifest has no length_profile block (legacy export)")

    agentic_projection = manifest.get("agentic_projection")
    if isinstance(agentic_projection, dict):
        if rows is not None:
            add(
                "agentic_projection_reconciles",
                agentic_projection == _agentic_projection_summary(rows),
            )
        else:
            add("agentic_projection_reconciles", False, "training_rows unavailable")
    elif rows is not None:
        warnings.append("manifest has no agentic_projection block (legacy export)")

    # Split coverage diagnostics reconciliation (warnings only, never invalid by emptiness).
    coverage = manifest.get("split_coverage")
    if isinstance(coverage, dict):
        if rows is not None:
            try:
                min_rows = int(coverage.get("minimum_rows_per_split"))
                if min_rows < 0:
                    raise ValueError("min_rows_per_split must be >= 0")
                expected_coverage = _split_coverage_summary(rows, min_rows)
                add("split_coverage_reconciles", coverage == expected_coverage)
                for warning in expected_coverage.get("warnings") or []:
                    warnings.append(str(warning))
            except (TypeError, ValueError) as exc:
                add("split_coverage_reconciles", False, str(exc))
        else:
            add("split_coverage_reconciles", False, "training_rows unavailable")
    elif rows is not None:
        warnings.append("manifest has no split_coverage block (legacy export)")
    add("manifest_schema_present", isinstance(manifest.get("schema"), str) and bool(manifest.get("schema")), manifest.get("schema"))
    add("contract_version_present", isinstance(manifest.get("contract_version"), dict) and bool(manifest.get("contract_version", {}).get("export_contract")))
    failed = [c["name"] for c in checks if not c["ok"]]
    return {
        "schema": TRAINING_VALIDATION_SCHEMA,
        "valid": not failed,
        "export_dir": str(directory),
        "dataset_id": manifest.get("dataset_id"),
        "export_contract": (manifest.get("contract_version") or {}).get("export_contract") if isinstance(manifest.get("contract_version"), dict) else None,
        "checks": checks,
        "failed_checks": failed,
        "warnings": warnings,
    }

MERGE_FILE_SPECS = (
    ("records", "records", ("record_id",)),
    ("decisions", "decisions", ("decision_id",)),
    ("ability_snapshots", "ability_snapshots", ("ability_id", "version", "digest")),
    ("ability_lineage", "ability_lineage", ("relation_id",)),
    ("spawn_executions", "spawn_executions", ("spawn_execution_id",)),
    ("training_rows", "training_rows", ("sample_key",)),
)
MERGE_SUMMARY_KEYS = ("tenant_id", "domain", "bucket")


def _merge_record_key(record: dict[str, Any], fields: tuple[str, ...]) -> str:
    parts = []
    for field in fields:
        value = record.get(field)
        if value in (None, ""):
            raise ValueError(f"merge row missing key field {field!r}: {record.get('schema')}")
        parts.append(str(value))
    return json.dumps(parts, ensure_ascii=False, separators=(",", ":"))


def _merge_jsonl_rows(
    base_rows: list[dict[str, Any]],
    delta_rows: list[dict[str, Any]],
    *,
    file_key: str,
    key_fields: tuple[str, ...],
    on_conflict: str,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    merged: dict[str, dict[str, Any]] = {}
    for record in base_rows:
        merged[_merge_record_key(record, key_fields)] = record
    added = 0
    deduped = 0
    replaced = 0
    for record in delta_rows:
        key = _merge_record_key(record, key_fields)
        if key not in merged:
            merged[key] = record
            added += 1
            continue
        if merged[key] == record:
            deduped += 1
            continue
        if on_conflict == "delta":
            merged[key] = record
            replaced += 1
            continue
        raise ValueError(
            f"merge conflict in {file_key} for key {key}: content differs "
            "(use on_conflict='delta' to replace explicitly)"
        )
    ordered = [merged[key] for key in sorted(merged)]
    return ordered, {
        "base_rows": len(base_rows),
        "delta_rows": len(delta_rows),
        "added": added,
        "deduped": deduped,
        "replaced": replaced,
        "merged_rows": len(ordered),
    }


def merge_training_exports(
    base_dir: str | Path,
    delta_dir: str | Path,
    out_dir: str | Path,
    *,
    generated_at: Optional[str] = None,
    allow_unrelated: bool = False,
    on_conflict: str = "error",
) -> dict[str, Any]:
    """Materialize a merged training dataset from a base and incremental delta.

    Both source exports are validated first. The delta must explicitly declare
    ``dataset_versioning.parent_dataset_id == base.dataset_id`` unless
    ``allow_unrelated=True``. Rows are merged by the documented row keys,
    decision summaries are recomputed from merged records/decisions, and the
    merged manifest's validated blocks (counts/digests/training readiness/split
    assignment/leakage/coverage) are recomputed deterministically. Blocks that
    cannot be recomputed without re-querying source facts are omitted and
    listed explicitly in ``merge_provenance.omitted_manifest_blocks``.
    """
    if on_conflict not in ("error", "delta"):
        raise ValueError("on_conflict must be 'error' or 'delta'")
    base_path = Path(base_dir)
    delta_path = Path(delta_dir)
    base_validation = validate_training_export(base_path)
    delta_validation = validate_training_export(delta_path)
    if not base_validation.get("valid"):
        raise ValueError(f"base export invalid: {base_validation.get('failed_checks')}")
    if not delta_validation.get("valid"):
        raise ValueError(f"delta export invalid: {delta_validation.get('failed_checks')}")
    base_manifest = json.loads((base_path / "manifest.json").read_text(encoding="utf-8"))
    delta_manifest = json.loads((delta_path / "manifest.json").read_text(encoding="utf-8"))
    base_id = str(base_manifest.get("dataset_id") or "")
    delta_id = str(delta_manifest.get("dataset_id") or "")
    delta_versioning = (
        delta_manifest.get("dataset_versioning")
        if isinstance(delta_manifest.get("dataset_versioning"), dict)
        else {}
    )
    base_versioning = (
        base_manifest.get("dataset_versioning")
        if isinstance(base_manifest.get("dataset_versioning"), dict)
        else {}
    )
    delta_parent = delta_versioning.get("parent_dataset_id")
    parent_chain_verified = bool(delta_parent and str(delta_parent) == base_id)
    if not parent_chain_verified and not allow_unrelated:
        raise ValueError(
            "parent chain mismatch: delta dataset_versioning.parent_dataset_id="
            f"{delta_parent!r} != base dataset_id={base_id!r} "
            "(pass allow_unrelated=True to merge anyway)"
        )
    base_split = base_manifest.get("split_manifest") if isinstance(base_manifest.get("split_manifest"), dict) else {}
    delta_split = delta_manifest.get("split_manifest") if isinstance(delta_manifest.get("split_manifest"), dict) else {}
    base_config = {
        "seed": base_split.get("seed"),
        "ratios": base_split.get("ratios"),
        "basis": base_split.get("basis", "group_key"),
    }
    delta_config = {
        "seed": delta_split.get("seed"),
        "ratios": delta_split.get("ratios"),
        "basis": delta_split.get("basis", "group_key"),
    }
    if base_split and delta_split and base_config != delta_config:
        raise ValueError(
            f"split_config_mismatch: base={base_config} delta={delta_config}"
        )
    base_filters = base_manifest.get("filters") if isinstance(base_manifest.get("filters"), dict) else {}
    delta_filters = delta_manifest.get("filters") if isinstance(delta_manifest.get("filters"), dict) else {}
    limit_mismatches: list[str] = []
    for limit_key in ("transcript_limit", "evidence_limit"):
        base_limit = base_filters.get(limit_key)
        delta_limit = delta_filters.get(limit_key)
        if (
            isinstance(base_limit, int)
            and isinstance(delta_limit, int)
            and base_limit != delta_limit
        ):
            limit_mismatches.append(f"{limit_key}: base={base_limit} delta={delta_limit}")
    if limit_mismatches:
        raise ValueError(
            "truncation_limit_mismatch: " + "; ".join(limit_mismatches)
        )
    base_tenant = base_manifest.get("tenant_id")
    delta_tenant = delta_manifest.get("tenant_id")
    if base_tenant and delta_tenant and base_tenant != delta_tenant:
        raise ValueError(f"tenant_mismatch: base={base_tenant} delta={delta_tenant}")
    tenant_id = str(base_tenant or delta_tenant or "finddata")

    def _file_path(root: Path, manifest: dict[str, Any], file_key: str) -> Path:
        files = manifest.get("files") if isinstance(manifest.get("files"), dict) else {}
        name = files.get(file_key) or f"{file_key}.jsonl"
        return root / str(name)

    spec_by_key = {spec[0]: spec for spec in MERGE_FILE_SPECS}

    def _read_pair(file_key: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        _, manifest_file_key, _ = spec_by_key[file_key]
        return (
            _read_jsonl_records(_file_path(base_path, base_manifest, manifest_file_key)),
            _read_jsonl_records(_file_path(delta_path, delta_manifest, manifest_file_key)),
        )

    merged_rows_by_file: dict[str, list[dict[str, Any]]] = {}
    merge_counts: dict[str, Any] = {}
    for file_key in ("records", "decisions", "ability_snapshots", "ability_lineage"):
        _, _, keys = spec_by_key[file_key]
        base_rows, delta_rows = _read_pair(file_key)
        merged_rows, stats = _merge_jsonl_rows(
            base_rows,
            delta_rows,
            file_key=file_key,
            key_fields=keys,
            on_conflict=on_conflict,
        )
        merged_rows_by_file[file_key] = merged_rows
        merge_counts[file_key] = stats

    records = merged_rows_by_file["records"]
    decisions = merged_rows_by_file["decisions"]
    decision_summaries = _build_decision_summaries(
        decisions, records, tenant_id=tenant_id
    )
    ability_snapshots = merged_rows_by_file["ability_snapshots"]
    ability_lineage = merged_rows_by_file["ability_lineage"]

    # Incremental deltas may not include older ability snapshots/lineage rows, so
    # their spawn-derived ability_domains/ability_lineage_families can carry a
    # transient missing_snapshot/unrooted context. Reconcile both sides against
    # the merged snapshot + lineage set before conflict checks.
    snapshot_index: dict[tuple[str, str, str], dict[str, Any]] = {}
    for snapshot in ability_snapshots:
        if not isinstance(snapshot, dict):
            continue
        key = (
            str(snapshot.get("ability_id") or ""),
            str(snapshot.get("version") or ""),
            str(snapshot.get("digest") or ""),
        )
        snapshot_index[key] = snapshot
    base_spawns, delta_spawns = _read_pair("spawn_executions")
    version_keys: set[str] = set()
    for snapshot in ability_snapshots:
        if isinstance(snapshot, dict):
            version_key = _ability_version_key_from_ref(snapshot)
            if version_key:
                version_keys.add(version_key)
    for spawn in base_spawns + delta_spawns:
        if not isinstance(spawn, dict):
            continue
        for ability in spawn.get("abilities") if isinstance(spawn.get("abilities"), list) else []:
            version_key = _ability_version_key_from_ref(ability)
            if version_key:
                version_keys.add(version_key)
    lineage_family_index, lineage_families = _ability_lineage_family_index(
        version_keys, ability_lineage
    )

    def _reconcile_spawn_rows(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
        reconciled: list[dict[str, Any]] = []
        changed = 0
        for row in rows:
            updated = dict(row)
            domains = _ability_domains(updated, snapshot_index)
            families = _ability_lineage_families(updated, lineage_family_index)
            if (
                updated.get("ability_domains") != domains
                or updated.get("ability_lineage_families") != families
            ):
                changed += 1
            updated["ability_domains"] = domains
            updated["ability_lineage_families"] = families
            reconciled.append(updated)
        return reconciled, changed

    base_spawns, base_reconciled = _reconcile_spawn_rows(base_spawns)
    delta_spawns, delta_reconciled = _reconcile_spawn_rows(delta_spawns)
    _, _, spawn_keys = spec_by_key["spawn_executions"]
    spawn_executions, spawn_stats = _merge_jsonl_rows(
        base_spawns,
        delta_spawns,
        file_key="spawn_executions",
        key_fields=spawn_keys,
        on_conflict=on_conflict,
    )
    spawn_stats["ability_context_reconciled_rows"] = {
        "base": base_reconciled,
        "delta": delta_reconciled,
    }
    merged_rows_by_file["spawn_executions"] = spawn_executions
    merge_counts["spawn_executions"] = spawn_stats

    base_training_rows, delta_training_rows = _read_pair("training_rows")
    merged_spawn_by_key = {
        str(spawn.get("spawn_execution_id")): spawn
        for spawn in spawn_executions
        if spawn.get("spawn_execution_id") not in (None, "")
    }

    def _reconcile_training_rows(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
        reconciled: list[dict[str, Any]] = []
        changed = 0
        for row in rows:
            updated = dict(row)
            spawn = merged_spawn_by_key.get(str(updated.get("sample_key") or ""))
            if isinstance(spawn, dict):
                domains = list(spawn.get("ability_domains") or [])
                families = list(spawn.get("ability_lineage_families") or [])
                if (
                    updated.get("ability_domains") != domains
                    or updated.get("ability_lineage_families") != families
                ):
                    changed += 1
                updated["ability_domains"] = domains
                updated["ability_lineage_families"] = families
            reconciled.append(updated)
        return reconciled, changed

    base_training_rows, base_rows_reconciled = _reconcile_training_rows(base_training_rows)
    delta_training_rows, delta_rows_reconciled = _reconcile_training_rows(delta_training_rows)
    _, _, row_keys = spec_by_key["training_rows"]
    training_rows, row_stats = _merge_jsonl_rows(
        base_training_rows,
        delta_training_rows,
        file_key="training_rows",
        key_fields=row_keys,
        on_conflict=on_conflict,
    )
    row_stats["ability_context_reconciled_rows"] = {
        "base": base_rows_reconciled,
        "delta": delta_rows_reconciled,
    }
    merged_rows_by_file["training_rows"] = training_rows
    merge_counts["training_rows"] = row_stats
    merged_rows_by_file["decision_summaries"] = decision_summaries
    merge_counts["decision_summaries"] = {
        "base_rows": (
            base_manifest.get("counts", {}).get("decision_summaries", 0)
            if isinstance(base_manifest.get("counts"), dict)
            else 0
        ),
        "delta_rows": (
            delta_manifest.get("counts", {}).get("decision_summaries", 0)
            if isinstance(delta_manifest.get("counts"), dict)
            else 0
        ),
        "added": len(decision_summaries),
        "deduped": 0,
        "replaced": 0,
        "merged_rows": len(decision_summaries),
        "recomputed_from_merged_records_and_decisions": True,
    }

    jsonl_by_file: dict[str, str] = {}
    digest_by_file: dict[str, str] = {}
    for key, rows in merged_rows_by_file.items():
        text, sha = _jsonl_digest(rows)
        jsonl_by_file[key] = text
        digest_by_file[f"{key}_jsonl"] = sha

    # Recompute validated training readiness / split / diagnostics blocks.
    exclusion_counts: dict[str, int] = {}
    tier_counts = {"complete": 0, "partial": 0, "unusable": 0}
    single_tier_counts = {"complete": 0, "partial": 0, "unusable": 0}
    flag_counts = {flag: 0 for flag in TRAINING_SAMPLE_FLAGS}
    attribution_scope_counts = {
        "single_ability_attributable": 0,
        "multi_ability_unattributed": 0,
    }
    for spawn in spawn_executions:
        eligibility = spawn.get("training_eligibility") if isinstance(spawn.get("training_eligibility"), dict) else {}
        for reason in eligibility.get("exclusion_reasons") or []:
            exclusion_counts[str(reason)] = exclusion_counts.get(str(reason), 0) + 1
        attribution = spawn.get("ability_attribution") if isinstance(spawn.get("ability_attribution"), dict) else {}
        scope = attribution.get("scope")
        if scope == "single_ability":
            attribution_scope_counts["single_ability_attributable"] += 1
        else:
            attribution_scope_counts["multi_ability_unattributed"] += 1
        sample = spawn.get("training_sample") if isinstance(spawn.get("training_sample"), dict) else {}
        tier = str(sample.get("tier") or "unusable")
        if tier not in tier_counts:
            tier = "unusable"
        tier_counts[tier] += 1
        if sample.get("single_ability") is True:
            single_tier_counts[tier] += 1
        for flag in sample.get("flags") if isinstance(sample.get("flags"), list) else []:
            if flag in flag_counts:
                flag_counts[flag] += 1
    rows_by_split = {"train": 0, "validation": 0, "test": 0}
    rows_by_ability_version: dict[str, int] = {}
    for row in training_rows:
        split = row.get("split")
        if split in rows_by_split:
            rows_by_split[split] += 1
        ability = row.get("ability") if isinstance(row.get("ability"), dict) else {}
        if ability.get("ability_id") and ability.get("version"):
            key = f"{ability['ability_id']}@{ability['version']}"
            rows_by_ability_version[key] = rows_by_ability_version.get(key, 0) + 1
    base_ready = base_manifest.get("training_ready") if isinstance(base_manifest.get("training_ready"), dict) else {}
    training_ready = {
        "schema": base_ready.get("schema") or "bench-observation-training-ready.v1",
        "policy": TRAINING_READY_POLICY,
        "eligible_count": len(training_rows),
        "excluded_count": sum(
            1
            for spawn in spawn_executions
            if not (
                isinstance(spawn.get("training_eligibility"), dict)
                and spawn["training_eligibility"].get("eligible") is True
            )
        ),
        "exclusion_reason_counts": dict(sorted(exclusion_counts.items())),
        "rows_count": len(training_rows),
        "rows_by_split": rows_by_split,
        "rows_by_ability_version": dict(sorted(rows_by_ability_version.items())),
        "join_key": "sample_key == spawn_execution_id",
        "spawn_eligibility_field": "spawn_executions[].training_eligibility",
        "row_schema": TRAINING_ROW_SCHEMA,
        "rows_file": "training_rows.jsonl",
        "rows_digest": digest_by_file["training_rows_jsonl"],
        "note": "merged export: training_rows.jsonl contains the union of eligible rows from base and delta by sample_key",
    }
    seed = base_split.get("seed") or "bench-obs-default-v1"
    ratios = base_split.get("ratios") if isinstance(base_split.get("ratios"), dict) else {}
    train_ratio = float(ratios.get("train", 0.8))
    validation_ratio = float(ratios.get("validation", 0.1))
    test_ratio = float(ratios.get("test", 0.1))
    basis = str(base_config.get("basis") or "group_key")
    split_manifest = _split_manifest(
        spawn_executions,
        seed,
        train_ratio,
        validation_ratio,
        test_ratio,
        split_basis=basis,
        split_components=base_split.get("split_components") if isinstance(base_split.get("split_components"), dict) else {},
    )
    base_coverage = base_manifest.get("split_coverage") if isinstance(base_manifest.get("split_coverage"), dict) else {}
    delta_coverage = delta_manifest.get("split_coverage") if isinstance(delta_manifest.get("split_coverage"), dict) else {}
    min_rows = int(
        base_coverage.get("minimum_rows_per_split", delta_coverage.get("minimum_rows_per_split", 1))
    )
    split_coverage = _split_coverage_summary(training_rows, min_rows)

    # Full manifest aggregation parity: derive all data-derived blocks from merged rows
    # instead of omitting them or re-querying source facts.
    transcript_limit = base_filters.get("transcript_limit")
    if not isinstance(transcript_limit, int):
        transcript_limit = delta_filters.get("transcript_limit")
    if not isinstance(transcript_limit, int):
        transcript_limit = 50
    evidence_limit = base_filters.get("evidence_limit")
    if not isinstance(evidence_limit, int):
        evidence_limit = delta_filters.get("evidence_limit")
    if not isinstance(evidence_limit, int):
        evidence_limit = 20
    quality_rollup = _ability_quality_rollup(
        spawn_executions,
        ability_snapshots,
        ability_lineage,
        lineage_family_index,
        lineage_families,
    )
    ability_version_comparability = _ability_comparability(
        ability_snapshots, ability_lineage
    )
    truncation_preservation = _truncation_preservation_summary(
        spawn_executions, transcript_limit, evidence_limit
    )
    missing_snapshot_keys_merged: set[tuple[str, str, str]] = set()
    for spawn in spawn_executions:
        abilities = spawn.get("abilities") if isinstance(spawn.get("abilities"), list) else []
        for ability in abilities:
            if not isinstance(ability, dict):
                continue
            snapshot_key = (
                ability.get("ability_id"),
                ability.get("version"),
                ability.get("digest"),
            )
            if snapshot_key not in snapshot_index:
                missing_snapshot_keys_merged.add(snapshot_key)
    missing_referenced_snapshots_merged = [
        {"ability_id": aid, "version": ver, "digest": dig}
        for aid, ver, dig in sorted(
            missing_snapshot_keys_merged, key=lambda item: tuple(str(v) for v in item)
        )
    ]
    ability_audit = {
        "basis": "merged_exported_rows",
        "spawn_executions": {
            "checked": len(spawn_executions),
            "valid": len(spawn_executions),
            "exported": len(spawn_executions),
            "invalid": 0,
            "invalid_by_code": {},
            "sample_invalid": [],
        },
        "missing_referenced_snapshot_count": len(missing_referenced_snapshots_merged),
        "missing_referenced_snapshots": missing_referenced_snapshots_merged[:20],
        "upstream": {
            "base": base_manifest.get("ability_audit"),
            "delta": delta_manifest.get("ability_audit"),
        },
    }
    decision_audit = {
        "basis": "merged_exported_rows",
        "checked": len(decisions),
        "valid": len(decisions),
        "invalid": 0,
        "invalid_by_code": {},
        "sample_invalid": [],
        "note": "invalid/skipped decisions were excluded by the source exports before merge; upstream audit blocks are preserved under upstream",
        "upstream": {
            "base": base_manifest.get("decision_audit"),
            "delta": delta_manifest.get("decision_audit"),
        },
    }
    joined_cells_merged = [
        {"domain": summary["domain"], "bucket": summary["bucket"]}
        for summary in decision_summaries
        if summary.get("decision_count", 0) > 0 and summary.get("metric_record_count", 0) > 0
    ]
    decision_only_cells_merged = [
        {"domain": summary["domain"], "bucket": summary["bucket"]}
        for summary in decision_summaries
        if summary.get("decision_count", 0) > 0 and summary.get("metric_record_count", 0) == 0
    ]
    metric_only_cells_merged = [
        {"domain": summary["domain"], "bucket": summary["bucket"]}
        for summary in decision_summaries
        if summary.get("decision_count", 0) == 0 and summary.get("metric_record_count", 0) > 0
    ]
    decision_join = {
        "keys": ["tenant_id", "domain", "bucket"],
        "scope": "exported_dataset",
        "summary_file": "decision_summaries.jsonl",
        "summary_digest": digest_by_file["decision_summaries_jsonl"],
        "cells": len(decision_summaries),
        "joined_cells": len(joined_cells_merged),
        "decision_only_cells": len(decision_only_cells_merged),
        "metric_only_cells": len(metric_only_cells_merged),
        "decision_only_samples": decision_only_cells_merged[:10],
        "metric_only_samples": metric_only_cells_merged[:10],
    }
    catalog_entries: dict[tuple[str, str, str], dict[str, Any]] = {}
    for manifest_source in (base_manifest, delta_manifest):
        catalogs_value = manifest_source.get("catalogs")
        if not isinstance(catalogs_value, list):
            continue
        for catalog in catalogs_value:
            if not isinstance(catalog, dict):
                continue
            catalog_key = (
                str(catalog.get("catalog_id") or ""),
                str(catalog.get("version") or ""),
                str(catalog.get("digest") or ""),
            )
            catalog_entries[catalog_key] = catalog
    merged_catalogs = [catalog_entries[key] for key in sorted(catalog_entries)]
    catalog_versions_by_id: dict[str, set[str]] = {}
    for catalog, key in zip(
        merged_catalogs,
        sorted(catalog_entries),
    ):
        catalog_versions_by_id.setdefault(key[0], set()).add(key[1])
    catalog_version_conflicts = sorted(
        catalog_id
        for catalog_id, versions in catalog_versions_by_id.items()
        if len(versions) > 1
    )

    merged_counts = dict(base_manifest.get("counts") or {})
    for file_key, rows in merged_rows_by_file.items():
        merged_counts[file_key] = len(rows)
    merged_counts.update(
        {
            "records": len(records),
            "decisions": len(decisions),
            "decision_summaries": len(decision_summaries),
            "ability_snapshots": len(ability_snapshots),
            "spawn_executions": len(spawn_executions),
            "ability_lineage": len(ability_lineage),
            "training_rows": len(training_rows),
        }
    )
    # Recompute simple record/decision breakdowns from merged rows.
    by_domain: dict[str, int] = {}
    by_ability: dict[str, int] = {}
    by_quality: dict[str, int] = {}
    by_metric: dict[str, int] = {}
    gap_counts: dict[str, int] = {}
    complete_records = 0
    incomplete_records = 0
    for rec in records:
        by_domain[rec.get("domain")] = by_domain.get(rec.get("domain"), 0) + 1
        ability = rec.get("ability")
        by_ability[ability] = by_ability.get(ability, 0) + 1
        quality = (rec.get("label") or {}).get("quality_status")
        by_quality[quality] = by_quality.get(quality, 0) + 1
        metric = (rec.get("metric") or {}).get("definition_id")
        by_metric[metric] = by_metric.get(metric, 0) + 1
        if (rec.get("time") or {}).get("bucket_complete"):
            complete_records += 1
        else:
            incomplete_records += 1
        for gap in (rec.get("label") or {}).get("quality_gaps") or []:
            gap_counts[str(gap)] = gap_counts.get(str(gap), 0) + 1
    decisions_by_domain: dict[str, int] = {}
    decisions_by_type: dict[str, int] = {}
    for decision in decisions:
        domain = str(decision.get("domain") or "unknown")
        decisions_by_domain[domain] = decisions_by_domain.get(domain, 0) + 1
        dtype = str(decision.get("decision_type") or "unknown")
        decisions_by_type[dtype] = decisions_by_type.get(dtype, 0) + 1
    merged_counts.update(
        {
            "by_domain": dict(sorted(by_domain.items())),
            "by_ability": dict(sorted(by_ability.items())),
            "by_quality_status": dict(sorted(by_quality.items())),
            "by_metric": dict(sorted(by_metric.items())),
            "quality_gaps": dict(sorted(gap_counts.items())),
            "complete_records": complete_records,
            "incomplete_records": incomplete_records,
            "decisions_by_domain": dict(sorted(decisions_by_domain.items())),
            "decisions_by_type": dict(sorted(decisions_by_type.items())),
        }
    )
    for skipped_key in (
        "skipped_by_quality",
        "skipped_by_domain",
        "skipped_incomplete",
        "decisions_skipped_incomplete",
        "decisions_skipped_since",
        "decisions_invalid_skipped",
        "ability_snapshots_skipped_since",
        "ability_lineage_skipped_since",
        "spawn_executions_skipped_incomplete",
        "spawn_executions_skipped_since",
        "spawn_executions_invalid_skipped",
    ):
        base_value = (base_manifest.get("counts") or {}).get(skipped_key)
        if isinstance(base_value, int):
            delta_value = (delta_manifest.get("counts") or {}).get(skipped_key)
            merged_counts[skipped_key] = base_value + (delta_value if isinstance(delta_value, int) else 0)

    generated_dt = _parse_iso(generated_at) if generated_at else datetime.now(timezone.utc)
    if generated_dt.tzinfo is None:
        generated_dt = generated_dt.replace(tzinfo=timezone.utc)
    merge_seed_payload = {
        "base_dataset_id": base_id,
        "delta_dataset_id": delta_id,
        "base_digest": base_manifest.get("digest"),
        "delta_digest": delta_manifest.get("digest"),
        "merged_digests": digest_by_file,
        "split_seed": seed,
        "split_basis": basis,
        "ratios": {"train": train_ratio, "validation": validation_ratio, "test": test_ratio},
        "min_rows_per_split": min_rows,
    }
    merged_dataset_id = "obs-train-" + hashlib.sha256(
        json.dumps(merge_seed_payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
    ).hexdigest()[:16]
    merged_manifest = copy.deepcopy(base_manifest)
    merged_manifest.update(
        {
            "schema": TRAINING_MANIFEST_SCHEMA,
            "dataset_id": merged_dataset_id,
            "generated_at": iso_utc(generated_dt),
            "tenant_id": tenant_id,
            "counts": merged_counts,
            "files": {
                "records": "records.jsonl",
                "decisions": "decisions.jsonl",
                "decision_summaries": "decision_summaries.jsonl",
                "ability_snapshots": "ability_snapshots.jsonl",
                "spawn_executions": "spawn_executions.jsonl",
                "ability_lineage": "ability_lineage.jsonl",
                "training_rows": "training_rows.jsonl",
                "manifest": "manifest.json",
            },
            "digest": {
                "algorithm": "sha256",
                **digest_by_file,
            },
            "training_ready": training_ready,
            "split_manifest": split_manifest,
            "split_coverage": split_coverage,
            "content_dedupe": _content_dedupe_summary(spawn_executions),
            "training_leakage": _training_leakage_summary(training_rows),
            "normalized_leakage": _normalized_leakage_summary(training_rows),
            "length_profile": _training_length_profile(training_rows),
            "agentic_projection": _agentic_projection_summary(training_rows),
            "contract_version": {
                **(
                    base_manifest.get("contract_version")
                    if isinstance(base_manifest.get("contract_version"), dict)
                    else {}
                ),
                "training_length_profile_schema": TRAINING_LENGTH_PROFILE_SCHEMA,
                "normalized_leakage_schema": TRAINING_NORMALIZED_LEAKAGE_SCHEMA,
                "training_agentic_row_schema": TRAINING_AGENTIC_ROW_SCHEMA,
            },
            "catalogs": merged_catalogs,
            "decision_audit": decision_audit,
            "ability_audit": ability_audit,
            "ability_summary": quality_rollup["ability_summary"],
            "ability_training_quality": quality_rollup["ability_training_quality"],
            "ability_version_comparability": ability_version_comparability,
            "truncation_preservation": truncation_preservation,
            "decision_join": decision_join,
            "ability_attribution": {
                "schema": "bench-observation-ability-attribution-summary.v1",
                "schema_version": ABILITY_ATTRIBUTION_SCHEMA,
                "scope_counts": attribution_scope_counts,
                "multi_ability_policy": "multi-ability spawns are execution-level only; they are excluded from training_rows and never attributed to a single ability without per-ability observations",
                "field": "spawn_executions[].ability_attribution",
            },
            "dataset_versioning": {
                **base_versioning,
                "export_mode": "merged",
                "merged_from": [base_id, delta_id],
                "parent_dataset_id": delta_parent,
                "merge_policy": {
                    "row_keys": {**INCREMENTAL_EXPORT_POLICY["row_keys"], "decision_summaries": "(tenant_id, domain, bucket) recomputed from merged decisions+records"},
                    "conflict_policy": on_conflict,
                    "parent_chain_verified": parent_chain_verified,
                },
            },
            "merge_provenance": {
                "schema": "bench-observation-training-merge.v1",
                "base_dataset_id": base_id,
                "delta_dataset_id": delta_id,
                "delta_export_mode": delta_versioning.get("export_mode"),
                "delta_parent_dataset_id": delta_parent,
                "parent_chain_verified": parent_chain_verified,
                "allow_unrelated": bool(allow_unrelated),
                "split_config_verified": bool(not base_split or not delta_split or base_config == delta_config),
                "conflict_policy": on_conflict,
                "row_merge_counts": merge_counts,
                "decision_summaries_recomputed": True,
                "truncation_limits": {
                    "transcript_limit": transcript_limit,
                    "evidence_limit": evidence_limit,
                },
                "catalog_merge": {
                    "base_count": len(base_manifest.get("catalogs") or []),
                    "delta_count": len(delta_manifest.get("catalogs") or []),
                    "merged_count": len(merged_catalogs),
                    "version_conflicts": catalog_version_conflicts,
                },
                "recomputed_manifest_blocks": [
                    "counts",
                    "digest",
                    "catalogs (deduped union of base/delta catalog summaries)",
                    "decision_audit (merged exported rows + upstream source audits)",
                    "ability_audit (merged exported rows + upstream source audits)",
                    "ability_summary",
                    "ability_training_quality (execution_transcript, training_groups, full training_samples/training_signals by_harness/by_ability_domain/by_ability_version/by_ability_lineage_family, transcript coverage by_*)",
                    "ability_version_comparability",
                    "truncation_preservation",
                    "decision_join",
                    "ability_attribution.scope_counts",
                    "training_ready",
                    "split_manifest",
                    "split_coverage",
                    "content_dedupe",
                    "training_leakage",
                    "normalized_leakage",
                    "length_profile",
                    "agentic_projection",
                ],
                "omitted_manifest_blocks": [],
                "omitted_blocks_note": "none for data-derived blocks; merged export recomputes all manifest aggregates from merged rows and preserves upstream decision/ability audit blocks under *.upstream",
            },
        }
    )
    dataset = {
        "manifest": merged_manifest,
        "records": records,
        "jsonl": jsonl_by_file["records"],
        "decisions": decisions,
        "decisions_jsonl": jsonl_by_file["decisions"],
        "decision_summaries": decision_summaries,
        "decision_summaries_jsonl": jsonl_by_file["decision_summaries"],
        "ability_snapshots": ability_snapshots,
        "ability_snapshots_jsonl": jsonl_by_file["ability_snapshots"],
        "spawn_executions": spawn_executions,
        "spawn_executions_jsonl": jsonl_by_file["spawn_executions"],
        "ability_lineage": ability_lineage,
        "ability_lineage_jsonl": jsonl_by_file["ability_lineage"],
        "training_rows": training_rows,
        "training_rows_jsonl": jsonl_by_file["training_rows"],
    }
    written = write_training_dataset(dataset, out_dir)
    validation = validate_training_export(written["out_dir"])
    return {
        **written,
        "manifest": merged_manifest,
        "merge_provenance": merged_manifest["merge_provenance"],
        "validation": validation,
    }


TRAINING_DIFF_SCHEMA = "bench-observation-training-diff.v1"
TRAINING_DIFF_POLICY = {
    "scope": "content-level diff of two validated training export directories (left=old, right=new); no semantic equivalence or quality judgement",
    "row_keys": INCREMENTAL_EXPORT_POLICY["row_keys"],
    "decision_summary_keys": ["tenant_id", "domain", "bucket"],
    "changed_row_fields": "top-level field names whose JSON values differ between left and right for the same row key",
    "split_changes": "training_rows with same sample_key whose split/group_key/split_group_key differs between left and right",
    "regression_rules": [
        "eligible_rows_decreased",
        "leakage_cross_split_increased",
        "new_empty_splits",
        "new_below_minimum_splits",
        "right_export_invalid",
    ],
    "sample_limit": 50,
}
DIFF_SAMPLE_LIMIT = 50
DIFF_FILE_SPECS = (
    ("records", "records", ("record_id",)),
    ("decisions", "decisions", ("decision_id",)),
    ("decision_summaries", "decision_summaries", ("tenant_id", "domain", "bucket")),
    ("ability_snapshots", "ability_snapshots", ("ability_id", "version", "digest")),
    ("ability_lineage", "ability_lineage", ("relation_id",)),
    ("spawn_executions", "spawn_executions", ("spawn_execution_id",)),
    ("training_rows", "training_rows", ("sample_key",)),
)


def _diff_key_list(keys: list[str], limit: int = DIFF_SAMPLE_LIMIT) -> tuple[list[str], bool]:
    return keys[:limit], len(keys) > limit


def _diff_jsonl_rows(
    left_rows: list[dict[str, Any]],
    right_rows: list[dict[str, Any]],
    *,
    key_fields: tuple[str, ...],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    left_map = {_merge_record_key(row, key_fields): row for row in left_rows}
    right_map = {_merge_record_key(row, key_fields): row for row in right_rows}
    added = sorted(set(right_map) - set(left_map))
    removed = sorted(set(left_map) - set(right_map))
    changed_items: list[dict[str, Any]] = []
    unchanged = 0
    for key in sorted(set(left_map) & set(right_map)):
        if left_map[key] == right_map[key]:
            unchanged += 1
            continue
        left = left_map[key]
        right = right_map[key]
        changed_fields = sorted(
            field
            for field in set(left) | set(right)
            if left.get(field) != right.get(field)
        )
        changed_items.append(
            {
                "key": json.loads(key),
                "changed_fields": changed_fields,
            }
        )
    added_samples, added_truncated = _diff_key_list(added)
    removed_samples, removed_truncated = _diff_key_list(removed)
    changed_samples = changed_items[:DIFF_SAMPLE_LIMIT]
    summary = {
        "key_fields": list(key_fields),
        "left_rows": len(left_rows),
        "right_rows": len(right_rows),
        "added_count": len(added),
        "removed_count": len(removed),
        "changed_count": len(changed_items),
        "unchanged_count": unchanged,
        "added_keys": added_samples,
        "added_keys_truncated": added_truncated,
        "removed_keys": removed_samples,
        "removed_keys_truncated": removed_truncated,
        "changed_samples": changed_samples,
        "changed_samples_truncated": len(changed_items) > DIFF_SAMPLE_LIMIT,
    }
    return summary, changed_items


def _manifest_diff_summary(manifest: dict[str, Any]) -> dict[str, Any]:
    counts = manifest.get("counts") if isinstance(manifest.get("counts"), dict) else {}
    ready = manifest.get("training_ready") if isinstance(manifest.get("training_ready"), dict) else {}
    split_manifest = (
        manifest.get("split_manifest") if isinstance(manifest.get("split_manifest"), dict) else {}
    )
    coverage = (
        manifest.get("split_coverage") if isinstance(manifest.get("split_coverage"), dict) else {}
    )
    leakage = (
        manifest.get("training_leakage")
        if isinstance(manifest.get("training_leakage"), dict)
        else {}
    )
    normalized_leakage = (
        manifest.get("normalized_leakage")
        if isinstance(manifest.get("normalized_leakage"), dict)
        else {}
    )
    length_profile = (
        manifest.get("length_profile")
        if isinstance(manifest.get("length_profile"), dict)
        else {}
    )
    dedupe = (
        manifest.get("content_dedupe") if isinstance(manifest.get("content_dedupe"), dict) else {}
    )
    versioning = (
        manifest.get("dataset_versioning")
        if isinstance(manifest.get("dataset_versioning"), dict)
        else {}
    )

    def _leak_bucket_from(
        source: dict[str, Any], kind: str
    ) -> dict[str, Any]:
        block = source.get(kind) if isinstance(source.get(kind), dict) else {}
        return {
            "cross_split_cluster_count": block.get("cross_split_cluster_count"),
            "cross_split_row_count": block.get("cross_split_row_count"),
        }

    def _leak_bucket(kind: str) -> dict[str, Any]:
        return _leak_bucket_from(leakage, kind)

    def _dedupe_bucket(kind: str) -> dict[str, Any]:
        block = dedupe.get(kind) if isinstance(dedupe.get(kind), dict) else {}
        return {
            k: block.get(k)
            for k in (
                "with_fingerprint",
                "without_fingerprint",
                "distinct_fingerprints",
                "duplicate_cluster_count",
                "duplicate_spawn_count",
                "cross_group_cluster_count",
                "cross_group_spawn_count",
            )
        }

    coverage_splits = {}
    for split_name in ("train", "validation", "test"):
        block = (
            coverage.get("splits", {}).get(split_name)
            if isinstance(coverage.get("splits"), dict)
            else None
        )
        if isinstance(block, dict):
            coverage_splits[split_name] = {
                "status": block.get("status"),
                "eligible_rows": block.get("eligible_rows"),
                "shortfall": block.get("shortfall"),
            }
    components = (
        split_manifest.get("split_components")
        if isinstance(split_manifest.get("split_components"), dict)
        else {}
    )
    return {
        "dataset_id": manifest.get("dataset_id"),
        "generated_at": manifest.get("generated_at"),
        "export_mode": versioning.get("export_mode"),
        "export_contract": (
            manifest.get("contract_version", {}).get("export_contract")
            if isinstance(manifest.get("contract_version"), dict)
            else None
        ),
        "counts": {
            k: counts.get(k)
            for k in (
                "records",
                "decisions",
                "decision_summaries",
                "ability_snapshots",
                "spawn_executions",
                "ability_lineage",
                "training_rows",
            )
        },
        "training_ready": {
            "eligible_count": ready.get("eligible_count"),
            "excluded_count": ready.get("excluded_count"),
            "rows_by_split": dict(sorted((ready.get("rows_by_split") or {}).items())),
            "rows_by_ability_version": dict(
                sorted((ready.get("rows_by_ability_version") or {}).items())
            ),
            "exclusion_reason_counts": dict(
                sorted((ready.get("exclusion_reason_counts") or {}).items())
            ),
        },
        "split": {
            "seed": split_manifest.get("seed"),
            "basis": split_manifest.get("basis") or ("group_key" if split_manifest else None),
            "ratios": split_manifest.get("ratios"),
            "sample_counts": dict(sorted((split_manifest.get("sample_counts") or {}).items())),
            "group_counts": dict(sorted((split_manifest.get("group_counts") or {}).items())),
            "component_count": split_manifest.get("component_count"),
            "multi_group_cluster_count": components.get("multi_group_cluster_count"),
        },
        "split_coverage": {
            "present": bool(coverage),
            "minimum_rows_per_split": coverage.get("minimum_rows_per_split"),
            "empty_splits": list(coverage.get("empty_splits") or []),
            "below_minimum_splits": list(coverage.get("below_minimum_splits") or []),
            "splits": coverage_splits,
        },
        "training_leakage": {
            "present": bool(leakage),
            "task_input": _leak_bucket("task_input"),
            "prompt": _leak_bucket("prompt"),
        },
        "normalized_leakage": {
            "present": bool(normalized_leakage),
            "task_input": _leak_bucket_from(normalized_leakage, "task_input"),
            "prompt": _leak_bucket_from(normalized_leakage, "prompt"),
        },
        "length_profile": {
            "present": bool(length_profile),
            "rows_total": length_profile.get("rows_total"),
            "context_chars": (
                (length_profile.get("summary") or {}).get("context_chars")
                if isinstance(length_profile.get("summary"), dict)
                else None
            ),
            "context_budget_buckets": (
                (length_profile.get("summary") or {}).get("context_budget_buckets")
                if isinstance(length_profile.get("summary"), dict)
                else None
            ),
        },
        "content_dedupe": {
            "task_input": _dedupe_bucket("task_input"),
            "prompt": _dedupe_bucket("prompt"),
        },
    }


def _diff_int_delta(left: Any, right: Any) -> Any:
    if isinstance(left, int) and isinstance(right, int):
        return right - left
    if isinstance(left, dict) and isinstance(right, dict):
        return {
            key: _diff_int_delta(left.get(key), right.get(key))
            for key in sorted(set(left) | set(right))
        }
    return None


def _training_row_split_changes(
    left_rows: list[dict[str, Any]], right_rows: list[dict[str, Any]]
) -> dict[str, Any]:
    left_map = {str(row.get("sample_key")): row for row in left_rows if row.get("sample_key")}
    right_map = {str(row.get("sample_key")): row for row in right_rows if row.get("sample_key")}
    split_changes: list[dict[str, Any]] = []
    group_changes = 0
    component_changes = 0
    for sample_key in sorted(set(left_map) & set(right_map)):
        left = left_map[sample_key]
        right = right_map[sample_key]
        split_changed = left.get("split") != right.get("split")
        group_changed = left.get("group_key") != right.get("group_key")
        component_changed = left.get("split_group_key") != right.get("split_group_key")
        if not (split_changed or group_changed or component_changed):
            continue
        if group_changed:
            group_changes += 1
        if component_changed:
            component_changes += 1
        ability = right.get("ability") if isinstance(right.get("ability"), dict) else {}
        split_changes.append(
            {
                "sample_key": sample_key,
                "ability": (
                    f"{ability.get('ability_id')}@{ability.get('version')}"
                    if ability.get("ability_id") and ability.get("version")
                    else None
                ),
                "split_changed": split_changed,
                "left_split": left.get("split"),
                "right_split": right.get("split"),
                "group_key_changed": group_changed,
                "left_group_key": left.get("group_key"),
                "right_group_key": right.get("group_key"),
                "component_changed": component_changed,
                "left_split_group_key": left.get("split_group_key"),
                "right_split_group_key": right.get("split_group_key"),
            }
        )
    return {
        "split_changed_count": sum(1 for item in split_changes if item["split_changed"]),
        "group_key_changed_count": group_changes,
        "component_changed_count": component_changes,
        "samples": split_changes[:DIFF_SAMPLE_LIMIT],
        "samples_truncated": len(split_changes) > DIFF_SAMPLE_LIMIT,
    }


def _diff_regressions(
    left_summary: dict[str, Any],
    right_summary: dict[str, Any],
    right_validation: dict[str, Any],
) -> list[str]:
    regressions: list[str] = []
    left_ready = left_summary.get("training_ready", {})
    right_ready = right_summary.get("training_ready", {})
    if (
        isinstance(left_ready.get("eligible_count"), int)
        and isinstance(right_ready.get("eligible_count"), int)
        and right_ready["eligible_count"] < left_ready["eligible_count"]
    ):
        regressions.append(
            f"eligible_rows_decreased: {left_ready['eligible_count']} -> {right_ready['eligible_count']}"
        )
    left_leak = left_summary.get("training_leakage", {})
    right_leak = right_summary.get("training_leakage", {})
    for kind in ("task_input", "prompt"):
        left_block = left_leak.get(kind) if isinstance(left_leak.get(kind), dict) else {}
        right_block = right_leak.get(kind) if isinstance(right_leak.get(kind), dict) else {}
        left_count = left_block.get("cross_split_cluster_count")
        right_count = right_block.get("cross_split_cluster_count")
        if isinstance(left_count, int) and isinstance(right_count, int) and right_count > left_count:
            regressions.append(
                f"leakage_cross_split_increased:{kind}: {left_count} -> {right_count}"
            )
    left_norm = left_summary.get("normalized_leakage", {})
    right_norm = right_summary.get("normalized_leakage", {})
    for kind in ("task_input", "prompt"):
        left_block = left_norm.get(kind) if isinstance(left_norm.get(kind), dict) else {}
        right_block = right_norm.get(kind) if isinstance(right_norm.get(kind), dict) else {}
        left_count = left_block.get("cross_split_cluster_count")
        right_count = right_block.get("cross_split_cluster_count")
        if isinstance(left_count, int) and isinstance(right_count, int) and right_count > left_count:
            regressions.append(
                f"normalized_leakage_cross_split_increased:{kind}: {left_count} -> {right_count}"
            )
    left_cov = left_summary.get("split_coverage", {})
    right_cov = right_summary.get("split_coverage", {})
    if left_cov.get("present") and right_cov.get("present"):
        left_empty = set(left_cov.get("empty_splits") or [])
        right_empty = set(right_cov.get("empty_splits") or [])
        new_empty = sorted(right_empty - left_empty)
        if new_empty:
            regressions.append(f"new_empty_splits: {','.join(new_empty)}")
        left_below = set(left_cov.get("below_minimum_splits") or [])
        right_below = set(right_cov.get("below_minimum_splits") or [])
        new_below = sorted(right_below - left_below)
        if new_below:
            regressions.append(f"new_below_minimum_splits: {','.join(new_below)}")
    if not right_validation.get("valid"):
        failures = ",".join(str(item) for item in right_validation.get("failed_checks") or [])
        regressions.append(f"right_export_invalid: {failures}")
    return regressions


def diff_training_exports(left_dir: str | Path, right_dir: str | Path) -> dict[str, Any]:
    """Compare two training export directories without re-querying source facts."""
    left_validation = validate_training_export(left_dir)
    right_validation = validate_training_export(right_dir)
    left_path = Path(left_dir)
    right_path = Path(right_dir)
    left_manifest = json.loads((left_path / "manifest.json").read_text(encoding="utf-8"))
    right_manifest = json.loads((right_path / "manifest.json").read_text(encoding="utf-8"))
    left_summary = _manifest_diff_summary(left_manifest)
    right_summary = _manifest_diff_summary(right_manifest)

    files_diff: dict[str, Any] = {}
    loaded_rows: dict[str, dict[str, list[dict[str, Any]]]] = {"left": {}, "right": {}}

    def _diff_file_path(root: Path, manifest: dict[str, Any], file_key: str) -> Path:
        files = manifest.get("files") if isinstance(manifest.get("files"), dict) else {}
        filename = files.get(file_key) if isinstance(files.get(file_key), str) else f"{file_key}.jsonl"
        return root / filename

    for file_key, manifest_file_key, key_fields in DIFF_FILE_SPECS:
        for side, directory, manifest in (
            ("left", left_path, left_manifest),
            ("right", right_path, right_manifest),
        ):
            path = _diff_file_path(directory, manifest, manifest_file_key)
            loaded_rows[side][file_key] = (
                _read_jsonl_records(path) if Path(path).exists() else []
            )
        summary, _ = _diff_jsonl_rows(
            loaded_rows["left"][file_key],
            loaded_rows["right"][file_key],
            key_fields=key_fields,
        )
        files_diff[file_key] = summary

    split_changes = _training_row_split_changes(
        loaded_rows["left"]["training_rows"], loaded_rows["right"]["training_rows"]
    )
    left_ready = left_summary.get("training_ready", {})
    right_ready = right_summary.get("training_ready", {})
    left_versions = left_ready.get("rows_by_ability_version") or {}
    right_versions = right_ready.get("rows_by_ability_version") or {}
    version_counts_delta = {
        key: {
            "left": left_versions.get(key, 0),
            "right": right_versions.get(key, 0),
            "delta": right_versions.get(key, 0) - left_versions.get(key, 0),
        }
        for key in sorted(set(left_versions) | set(right_versions))
    }
    counts_delta = _diff_int_delta(left_summary.get("counts"), right_summary.get("counts")) or {}
    rows_by_split_delta = _diff_int_delta(
        left_ready.get("rows_by_split"), right_ready.get("rows_by_split")
    ) or {}
    leakage_delta = {
        kind: {
            "left": (left_summary.get("training_leakage", {}).get(kind) or {}).get(
                "cross_split_cluster_count"
            ),
            "right": (right_summary.get("training_leakage", {}).get(kind) or {}).get(
                "cross_split_cluster_count"
            ),
        }
        for kind in ("task_input", "prompt")
    }
    normalized_leakage_delta = {
        kind: {
            "left": (left_summary.get("normalized_leakage", {}).get(kind) or {}).get(
                "cross_split_cluster_count"
            ),
            "right": (right_summary.get("normalized_leakage", {}).get(kind) or {}).get(
                "cross_split_cluster_count"
            ),
        }
        for kind in ("task_input", "prompt")
    }
    regressions = _diff_regressions(left_summary, right_summary, right_validation)
    return {
        "schema": TRAINING_DIFF_SCHEMA,
        "policy": TRAINING_DIFF_POLICY,
        "left": {"dir": str(left_path), "manifest": left_summary},
        "right": {"dir": str(right_path), "manifest": right_summary},
        "changes": {
            "dataset_changed": left_manifest.get("dataset_id") != right_manifest.get("dataset_id"),
            "counts_delta": counts_delta,
            "eligible_rows_delta": (
                right_ready.get("eligible_count", 0) - left_ready.get("eligible_count", 0)
                if isinstance(left_ready.get("eligible_count"), int)
                and isinstance(right_ready.get("eligible_count"), int)
                else None
            ),
            "rows_by_split_delta": rows_by_split_delta,
            "rows_by_ability_version": version_counts_delta,
            "leakage_cross_split_clusters": leakage_delta,
            "normalized_leakage_cross_split_clusters": normalized_leakage_delta,
            "split_config": {
                "basis": [
                    left_summary.get("split", {}).get("basis"),
                    right_summary.get("split", {}).get("basis"),
                ],
                "seed": [
                    left_summary.get("split", {}).get("seed"),
                    right_summary.get("split", {}).get("seed"),
                ],
                "min_rows_per_split": [
                    left_summary.get("split_coverage", {}).get("minimum_rows_per_split"),
                    right_summary.get("split_coverage", {}).get("minimum_rows_per_split"),
                ],
            },
            "split_coverage": {
                "left_empty_splits": left_summary.get("split_coverage", {}).get("empty_splits"),
                "right_empty_splits": right_summary.get("split_coverage", {}).get("empty_splits"),
                "left_below_minimum_splits": left_summary.get("split_coverage", {}).get(
                    "below_minimum_splits"
                ),
                "right_below_minimum_splits": right_summary.get("split_coverage", {}).get(
                    "below_minimum_splits"
                ),
            },
            "files": files_diff,
            "training_row_split_changes": split_changes,
        },
        "validation": {
            "left": {
                "valid": left_validation.get("valid"),
                "failed_checks": left_validation.get("failed_checks"),
                "warnings": left_validation.get("warnings"),
            },
            "right": {
                "valid": right_validation.get("valid"),
                "failed_checks": right_validation.get("failed_checks"),
                "warnings": right_validation.get("warnings"),
            },
        },
        "regressions": regressions,
    }


TRAINING_PACKAGE_SCHEMA = "bench-observation-training-package.v1"
TRAINING_PACKAGE_VALIDATION_SCHEMA = "bench-observation-training-package-validation.v1"
TRAINING_PACKAGE_SPLITS = ("train", "validation", "test")
TRAINING_READINESS_SCHEMA = "bench-observation-training-readiness.v1"
TRAINING_READINESS_LABELED_OUTCOME_STATUSES = frozenset({"passed", "failed"})
TRAINING_READINESS_UNATTRIBUTED_ABILITY_KEY = "<unattributed>"
TRAINING_READINESS_SPLIT_NAMES = ("train", "validation", "test")
TRAINING_READINESS_REASON_PRIORITY = (
    "split_manifest_missing",
    "unsupported_split_basis",
    "missing_group_key",
    "mismatch",
)
TRAINING_READINESS_PRESETS = {
    "sft-ready": {
        "min_eligible_rows": 1,
        "min_rows_per_split": None,
        "max_cross_split_leakage_clusters": 0,
        "max_normalized_cross_split_leakage_clusters": None,
        "require_messages": True,
        "require_fidelity_complete": True,
        "require_ability_metadata": True,
    },
    "strict": {
        "min_eligible_rows": 10,
        "min_rows_per_split": 2,
        "max_cross_split_leakage_clusters": 0,
        "max_normalized_cross_split_leakage_clusters": 0,
        "require_messages": True,
        "require_fidelity_complete": True,
        "require_ability_metadata": True,
    },
    "production": {
        "min_eligible_rows": 100,
        "min_rows_per_split": 10,
        "max_cross_split_leakage_clusters": 0,
        "max_normalized_cross_split_leakage_clusters": 0,
        "require_messages": True,
        "require_fidelity_complete": True,
        "require_ability_metadata": True,
        "min_samples_per_ability": 20,
        "min_labeled_outcomes_per_ability": 10,
        "min_outcome_coverage_ratio": 0.8,
    },
}
TRAINING_READINESS_POLICY = {
    "schema_version": "training-readiness.v1",
    "scope": "read-only gate over a validated export directory (manifest + training_rows); does not query source facts, modify rows, rewrite splits, or fabricate data",
    "presets": {
        "sft-ready": "min_eligible_rows=1, per-split minimum from manifest (fallback 1), exact and normalized leakage 0, require messages/fidelity/ability metadata",
        "strict": "min_eligible_rows=10, per-split minimum 2, exact and normalized leakage 0, require messages/fidelity/ability metadata; explicit CLI/function arguments override preset defaults",
        "production": "min_eligible_rows=100, per-split minimum 10, exact and normalized leakage 0, require messages/fidelity/ability metadata, min_samples_per_ability=20, min_labeled_outcomes_per_ability=10, min_outcome_coverage_ratio=0.8; explicit CLI/function arguments override preset defaults",
    },
    "blockers": "export valid; eligible rows >= min_eligible_rows; every split has >= min_rows_per_split eligible rows; exact cross-split leakage clusters <= max_cross_split_leakage_clusters; normalized cross-split leakage clusters <= max_normalized_cross_split_leakage_clusters (defaults to exact threshold); optional policy can require well-formed messages, complete fidelity and ability metadata; split_assignment_recomputes (production), samples_per_ability_minimum, labeled_outcomes_per_ability_minimum and outcome_coverage_below_min when their thresholds are configured",
    "non_blockers": "validation warnings remain visible; optional signal absence (tokens/cost/latency) is informational only and never blocks training readiness",
    "status": "blocked if any blocker fails; ready_with_warnings if no blocker fails but validation warnings remain; ready otherwise",
    "exit_codes": "CLI assess-export: 0 ready|ready_with_warnings, 1 blocked, 2 usage/argument error",
}
TRAINING_ARTIFACT_INDEX_SCHEMA = "bench-observation-training-artifact-index.v1"
TRAINING_ARTIFACT_INDEX_POLICY = {
    "schema_version": "training-artifact-index.v1",
    "scope": "deterministic read-only scan of direct child directories under --root containing manifest.json (exports) or package_manifest.json (packages); no timestamps stored",
    "readiness": "every export is assessed with the default sft-ready readiness gate; every package is validated with validate-package",
    "lineage": "records incremental parent_dataset_id, merged_from, and package source_dataset_id links; orphan_packages lists packages whose source_dataset_id is absent from scanned exports",
    "latest": "latest_ready_export/latest_ready_package are chosen by generated_at (package uses source.generated_at) then id/dir among entries whose readiness/validation says ready; null when none",
}
TRAINING_PACKAGE_POLICY = {
    "layout": "splits/<split>.jsonl = lossless training_rows per split (full metadata); sft/<split>.jsonl = messages-only SFT rows; agentic/<split>.jsonl = provider-agnostic tool/agentic projection; dataset_card.md; package_manifest.json",
    "determinism": "package_id hashes package schema, source dataset_id, source manifest digest block and packaged file digests (including agentic when present); no build timestamp is stored; row order is preserved from the source export",
    "requirements": "source export must pass validate-export; every training row must carry split in {train,validation,test} and non-empty messages with string role/content; rows are never dropped, duplicated or rebalanced",
    "validation": "validate-package reconciles manifest schema/package_id, file presence/size/sha256/row counts, unique sample_key and split membership, sft and agentic projection equivalence, leakage/normalized-leakage/coverage/fidelity/length-profile summaries",
    "leakage_policy": "leakage, normalized leakage and empty/below-minimum split diagnostics are carried into package_manifest.json and dataset_card.md as warnings; packaging never silently removes leaking rows",
    "readiness_policy": "package-export records a compact readiness assessment for the selected --readiness-preset (default sft-ready) in package_manifest.readiness; --require-ready refuses to build unless the source export passes that gate",
}


def _training_row_messages(row: dict[str, Any]) -> Optional[list[dict[str, Any]]]:
    messages = row.get("messages")
    if not isinstance(messages, list) or not messages:
        return None
    for message in messages:
        if (
            not isinstance(message, dict)
            or not isinstance(message.get("role"), str)
            or not message.get("role").strip()
            or not isinstance(message.get("content"), str)
        ):
            return None
    return messages


def _training_row_fidelity_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    summary: dict[str, Any] = {
        "rows": len(rows),
        "rows_with_fidelity": 0,
        "turns_observed": 0,
        "turns_returned": 0,
        "turns_omitted": 0,
        "evidence_items_observed": 0,
        "evidence_items_returned": 0,
        "evidence_items_omitted": 0,
        "transcript_truncated_rows": 0,
        "evidence_truncated_rows": 0,
        "rows_with_any_truncation": 0,
    }
    for row in rows:
        fidelity = row.get("fidelity")
        if not isinstance(fidelity, dict):
            continue
        summary["rows_with_fidelity"] += 1
        transcript_truncated = fidelity.get("transcript_truncated") is True
        evidence_truncated = fidelity.get("evidence_truncated") is True
        if transcript_truncated:
            summary["transcript_truncated_rows"] += 1
        if evidence_truncated:
            summary["evidence_truncated_rows"] += 1
        for key in (
            "turns_observed",
            "turns_returned",
            "turns_omitted",
            "evidence_items_observed",
            "evidence_items_returned",
            "evidence_items_omitted",
        ):
            value = fidelity.get(key)
            if isinstance(value, int) and not isinstance(value, bool):
                summary[key] += value
        if (
            transcript_truncated
            or evidence_truncated
            or isinstance(fidelity.get("turns_omitted"), int)
            and fidelity.get("turns_omitted", 0) > 0
            or isinstance(fidelity.get("evidence_items_omitted"), int)
            and fidelity.get("evidence_items_omitted", 0) > 0
        ):
            summary["rows_with_any_truncation"] += 1
    return summary


def _length_stats(values: list[int]) -> dict[str, Any]:
    if not values:
        return {
            "count": 0,
            "min": None,
            "max": None,
            "mean": None,
            "p50": None,
            "p90": None,
            "p95": None,
        }
    ordered = sorted(values)
    count = len(ordered)

    def percentile(p: int) -> int:
        rank = max(1, (p * count + 99) // 100)
        return ordered[min(count - 1, rank - 1)]

    return {
        "count": count,
        "min": ordered[0],
        "max": ordered[-1],
        "mean": round(sum(ordered) / count, 2),
        "p50": percentile(50),
        "p90": percentile(90),
        "p95": percentile(95),
    }


def _length_bucket_key(context_chars: int) -> str:
    for bucket in TRAINING_LENGTH_BUCKETS:
        max_chars = bucket["max_chars"]
        if max_chars is None or context_chars <= max_chars:
            return str(bucket["key"])
    return str(TRAINING_LENGTH_BUCKETS[-1]["key"])


def _empty_length_buckets() -> dict[str, int]:
    return {str(bucket["key"]): 0 for bucket in TRAINING_LENGTH_BUCKETS}


def _training_row_length(row: dict[str, Any]) -> dict[str, Any]:
    messages = row.get("messages") if isinstance(row.get("messages"), list) else []
    role_chars = {"system": 0, "user": 0, "assistant": 0, "other": 0}
    total_message_chars = 0
    for message in messages:
        if not isinstance(message, dict):
            continue
        content = message.get("content")
        length = len(content) if isinstance(content, str) else 0
        total_message_chars += length
        role = message.get("role")
        role_key = role if role in ("system", "user", "assistant") else "other"
        role_chars[str(role_key)] += length
    turns = row.get("turns") if isinstance(row.get("turns"), list) else []
    turn_prompt_chars = 0
    turn_response_chars = 0
    tool_event_count = 0
    harnesses: set[str] = set()
    for turn in turns:
        if not isinstance(turn, dict):
            continue
        prompt = turn.get("prompt")
        if isinstance(prompt, str):
            turn_prompt_chars += len(prompt)
        response = turn.get("response")
        if isinstance(response, str):
            turn_response_chars += len(response)
        events = turn.get("tool_events") if isinstance(turn.get("tool_events"), list) else []
        tool_event_count += len(events)
        harness = turn.get("harness")
        if isinstance(harness, str) and harness.strip():
            harnesses.add(harness.strip())
    turn_total_chars = turn_prompt_chars + turn_response_chars
    if messages:
        context_chars = total_message_chars
        budget_basis = "messages"
    else:
        context_chars = turn_total_chars
        budget_basis = "turns_fallback"
    signals = row.get("signals") if isinstance(row.get("signals"), dict) else {}
    return {
        "message_count": len(messages),
        "system_chars": role_chars["system"],
        "user_chars": role_chars["user"],
        "assistant_chars": role_chars["assistant"],
        "other_message_chars": role_chars["other"],
        "total_message_chars": total_message_chars,
        "turn_count": len(turns),
        "turn_prompt_chars": turn_prompt_chars,
        "turn_response_chars": turn_response_chars,
        "turn_total_chars": turn_total_chars,
        "tool_event_count": tool_event_count,
        "context_chars": context_chars,
        "budget_basis": budget_basis,
        "context_budget_bucket": _length_bucket_key(context_chars),
        "harnesses": sorted(harnesses) if harnesses else ["unknown"],
        "has_observed_tokens": signals.get("tokens") is not None,
        "has_observed_cost": signals.get("cost") is not None,
        "has_observed_latency_ms": signals.get("latency_ms") is not None,
        "has_tool_events": tool_event_count > 0,
        "has_messages": bool(messages),
    }


def _length_group_stats(entries: list[dict[str, Any]]) -> dict[str, Any]:
    buckets = _empty_length_buckets()
    for entry in entries:
        key = entry["context_budget_bucket"]
        buckets[key] = buckets.get(key, 0) + 1
    return {
        "rows": len(entries),
        "context_chars": _length_stats([int(e["context_chars"]) for e in entries]),
        "context_budget_buckets": buckets,
        "rows_with_tool_events": sum(1 for e in entries if e["has_tool_events"]),
    }


def _training_length_profile(rows: list[dict[str, Any]]) -> dict[str, Any]:
    entries: list[dict[str, Any]] = []
    by_split_entries: dict[str, list[dict[str, Any]]] = {
        split: [] for split in TRAINING_PACKAGE_SPLITS
    }
    by_version_entries: dict[str, list[dict[str, Any]]] = {}
    by_harness_entries: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        measured = _training_row_length(row)
        entry = {
            "split": row.get("split") if row.get("split") in by_split_entries else "unknown",
            "context_chars": measured["context_chars"],
            "context_budget_bucket": measured["context_budget_bucket"],
            "harnesses": measured["harnesses"],
            "has_tool_events": measured["has_tool_events"],
            "ability": row.get("ability") if isinstance(row.get("ability"), dict) else {},
            "row": measured,
        }
        entries.append(entry)
        by_split_entries.setdefault(str(entry["split"]), []).append(entry)
        ability = entry["ability"]
        if ability.get("ability_id") and ability.get("version"):
            version_key = f"{ability['ability_id']}@{ability['version']}"
        else:
            version_key = "unknown"
        by_version_entries.setdefault(version_key, []).append(entry)
        for harness in measured["harnesses"]:
            by_harness_entries.setdefault(str(harness), []).append(entry)
    buckets = _empty_length_buckets()
    for entry in entries:
        key = entry["context_budget_bucket"]
        buckets[key] = buckets.get(key, 0) + 1
    rows_measured = [entry["row"] for entry in entries]
    return {
        "schema": TRAINING_LENGTH_PROFILE_SCHEMA,
        "policy": TRAINING_LENGTH_PROFILE_POLICY,
        "rows_total": len(rows),
        "summary": {
            "context_chars": _length_stats([e["context_chars"] for e in entries]),
            "message_count": _length_stats(
                [int(m["message_count"]) for m in rows_measured]
            ),
            "turn_count": _length_stats([int(m["turn_count"]) for m in rows_measured]),
            "tool_event_count": _length_stats(
                [int(m["tool_event_count"]) for m in rows_measured]
            ),
            "system_chars": _length_stats(
                [int(m["system_chars"]) for m in rows_measured]
            ),
            "user_chars": _length_stats([int(m["user_chars"]) for m in rows_measured]),
            "assistant_chars": _length_stats(
                [int(m["assistant_chars"]) for m in rows_measured]
            ),
            "other_message_chars": _length_stats(
                [int(m["other_message_chars"]) for m in rows_measured]
            ),
            "turn_prompt_chars": _length_stats(
                [int(m["turn_prompt_chars"]) for m in rows_measured]
            ),
            "turn_response_chars": _length_stats(
                [int(m["turn_response_chars"]) for m in rows_measured]
            ),
            "context_budget_buckets": buckets,
            "rows_with_tool_events": sum(1 for m in rows_measured if m["has_tool_events"]),
            "rows_missing_messages": sum(1 for m in rows_measured if not m["has_messages"]),
            "rows_with_turns_harness_unknown": sum(
                1 for m in rows_measured if m["harnesses"] == ["unknown"]
            ),
            "rows_with_observed_tokens": sum(
                1 for m in rows_measured if m["has_observed_tokens"]
            ),
            "rows_with_observed_cost": sum(
                1 for m in rows_measured if m["has_observed_cost"]
            ),
            "rows_with_observed_latency_ms": sum(
                1 for m in rows_measured if m["has_observed_latency_ms"]
            ),
        },
        "by_split": {
            split: _length_group_stats(by_split_entries.get(split, []))
            for split in (*TRAINING_PACKAGE_SPLITS, "unknown")
            if split != "unknown" or by_split_entries.get("unknown")
        },
        "by_ability_version": {
            key: _length_group_stats(by_version_entries[key])
            for key in sorted(by_version_entries)
        },
        "by_harness": {
            key: _length_group_stats(by_harness_entries[key])
            for key in sorted(by_harness_entries)
        },
    }


def _agentic_tool_call(event: dict[str, Any]) -> dict[str, Any]:
    args = event.get("args")
    return {
        "id": event.get("call_id"),
        "type": "function",
        "function": {
            "name": event.get("tool_name"),
            "arguments": copy.deepcopy(args) if args is not None else None,
        },
    }


def _agentic_tool_message(
    event: dict[str, Any], fallback_event: dict[str, Any] | None = None
) -> dict[str, Any]:
    call_id = event.get("call_id")
    tool_name = event.get("tool_name")
    result_text = event.get("result_text")
    is_error = event.get("is_error")
    if fallback_event is not None:
        if call_id is None:
            call_id = fallback_event.get("call_id")
        if tool_name is None:
            tool_name = fallback_event.get("tool_name")
        if not isinstance(result_text, str) and isinstance(
            fallback_event.get("result_text"), str
        ):
            result_text = fallback_event.get("result_text")
        if is_error is None:
            is_error = fallback_event.get("is_error")
    tool_message: dict[str, Any] = {
        "role": "tool",
        "tool_call_id": call_id,
        "name": tool_name,
        "content": result_text if isinstance(result_text, str) else None,
    }
    if is_error is not None:
        tool_message["is_error"] = bool(is_error)
    return tool_message


def _training_agentic_messages(row: dict[str, Any]) -> list[dict[str, Any]]:
    turns = row.get("turns") if isinstance(row.get("turns"), list) else []
    if not turns:
        fallback = _training_row_messages(row)
        return copy.deepcopy(fallback) if fallback is not None else []
    messages: list[dict[str, Any]] = []
    system_prompt = row.get("system_prompt")
    if isinstance(system_prompt, str) and system_prompt:
        messages.append({"role": "system", "content": system_prompt})
    for turn in turns:
        if not isinstance(turn, dict):
            continue
        prompt = turn.get("prompt")
        if isinstance(prompt, str) and prompt != "":
            messages.append({"role": "user", "content": prompt})
        events = (
            turn.get("tool_events")
            if isinstance(turn.get("tool_events"), list)
            else []
        )
        event_dicts = [event for event in events if isinstance(event, dict)]
        calls: list[dict[str, Any]] = []
        tool_messages: list[dict[str, Any]] = []
        has_explicit_result_events = any(
            event.get("type") == "tool_result" for event in event_dicts
        )
        if not has_explicit_result_events:
            # Legacy / flat observations carry call and result fields on one event.
            for event in event_dicts:
                calls.append(_agentic_tool_call(event))
                tool_messages.append(_agentic_tool_message(event))
        else:
            # Separated observations emit tool_call and tool_result events with
            # a shared call_id; pair them into one call and one tool message.
            result_events = [
                event for event in event_dicts if event.get("type") == "tool_result"
            ]
            results_by_call_id: dict[Any, dict[str, Any]] = {}
            for event in result_events:
                call_id = event.get("call_id")
                if call_id is not None and call_id not in results_by_call_id:
                    results_by_call_id[call_id] = event
            used_result_ids: set[int] = set()
            for event in event_dicts:
                if event.get("type") == "tool_result":
                    continue
                calls.append(_agentic_tool_call(event))
                call_id = event.get("call_id")
                matched_result = results_by_call_id.get(call_id)
                if matched_result is not None:
                    used_result_ids.add(id(matched_result))
                    tool_messages.append(
                        _agentic_tool_message(matched_result, fallback_event=event)
                    )
                else:
                    tool_messages.append(
                        _agentic_tool_message(event, fallback_event=event)
                    )
            for event in result_events:
                if id(event) not in used_result_ids:
                    tool_messages.append(_agentic_tool_message(event))
        if calls:
            messages.append(
                {"role": "assistant", "content": None, "tool_calls": calls}
            )
            messages.extend(tool_messages)
        response = turn.get("response")
        if isinstance(response, str) and response != "":
            messages.append({"role": "assistant", "content": response})
    return messages


def _agentic_projection_row(row: dict[str, Any]) -> dict[str, Any]:
    turns = row.get("turns") if isinstance(row.get("turns"), list) else []
    event_types: dict[str, int] = {}
    tool_names: set[str] = set()
    tool_call_count = 0
    for turn in turns:
        if not isinstance(turn, dict):
            continue
        events = (
            turn.get("tool_events")
            if isinstance(turn.get("tool_events"), list)
            else []
        )
        event_dicts = [event for event in events if isinstance(event, dict)]
        has_explicit_result_events = any(
            event.get("type") == "tool_result" for event in event_dicts
        )
        for event in events:
            if not isinstance(event, dict):
                tool_call_count += 1
                event_types["unknown"] = event_types.get("unknown", 0) + 1
                continue
            event_type = event.get("type")
            event_key = str(event_type) if event_type not in (None, "") else "unknown"
            event_types[event_key] = event_types.get(event_key, 0) + 1
            if not (has_explicit_result_events and event_type == "tool_result"):
                tool_call_count += 1
            tool_name = event.get("tool_name")
            if isinstance(tool_name, str) and tool_name:
                tool_names.add(tool_name)
    return {
        "schema": TRAINING_AGENTIC_ROW_SCHEMA,
        "sample_key": row.get("sample_key"),
        "split": row.get("split"),
        "ability": copy.deepcopy(row.get("ability"))
        if isinstance(row.get("ability"), dict)
        else None,
        "messages": _training_agentic_messages(row),
        "turn_count": len(turns),
        "tool_call_count": tool_call_count,
        "tool_names": sorted(tool_names),
        "observed_event_types": dict(sorted(event_types.items())),
        "fidelity": copy.deepcopy(row.get("fidelity"))
        if isinstance(row.get("fidelity"), dict)
        else None,
    }


def _agentic_projection_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    by_split = {split: 0 for split in TRAINING_PACKAGE_SPLITS}
    rows_with_tool_events = 0
    tool_call_count = 0
    tool_names: set[str] = set()
    for row in rows:
        projected = _agentic_projection_row(row)
        split = str(projected.get("split") or "unknown")
        by_split[split] = by_split.get(split, 0) + 1
        if int(projected.get("tool_call_count") or 0) > 0:
            rows_with_tool_events += 1
        tool_call_count += int(projected.get("tool_call_count") or 0)
        tool_names.update(str(name) for name in projected.get("tool_names") or [])
    return {
        "schema": TRAINING_AGENTIC_ROW_SCHEMA,
        "policy": TRAINING_AGENTIC_PROJECTION_POLICY,
        "rows_total": len(rows),
        "by_split": by_split,
        "rows_with_tool_events": rows_with_tool_events,
        "tool_call_count": tool_call_count,
        "distinct_tool_names": sorted(tool_names),
    }


def _package_dataset_card(
    *,
    package_id: str,
    source: dict[str, Any],
    counts: dict[str, Any],
    split_coverage: dict[str, Any],
    training_leakage: dict[str, Any],
    normalized_leakage: dict[str, Any],
    length_profile: dict[str, Any],
    agentic_projection: dict[str, Any],
    readiness: dict[str, Any],
    fidelity: dict[str, Any],
    file_entries: dict[str, dict[str, Any]],
    warnings: list[str],
) -> str:
    lines = [
        f"# Ability 训练数据包 `{package_id}`",
        "",
        "## 来源与 split 配置",
        "",
        f"- 源训练导出：`{source.get('dataset_id')}`（export_contract `{source.get('export_contract')}`，export_mode `{source.get('export_mode')}`）",
        f"- 源导出 generated_at：`{source.get('generated_at')}`",
        f"- 源 manifest sha256：`{source.get('manifest_sha256')}`",
        f"- split basis / seed / minimum_rows_per_split：`{source.get('split_basis')}` / `{source.get('split_seed')}` / `{source.get('minimum_rows_per_split')}`",
        f"- 源导出校验：valid=`{source.get('validation', {}).get('valid')}`",
        f"- 打包时训练就绪评估（preset `{readiness.get('policy', {}).get('preset')}`）：status=`{readiness.get('status')}`，ready=`{readiness.get('ready')}`，failed_blockers=`{json.dumps(readiness.get('failed_blockers') or [], ensure_ascii=False)}`",
        "",
        "## 文件与 split 行数",
        "",
        "| 文件 | 格式 | split | 行数 | SHA-256 |",
        "| --- | --- | --- | ---: | --- |",
    ]
    for path in sorted(file_entries):
        entry = file_entries[path]
        if entry.get("format") not in ("training_rows", "messages_sft", "agentic_sft"):
            continue
        lines.append(
            f"| `{path}` | `{entry.get('format')}` | `{entry.get('split')}` | {entry.get('rows')} | `{entry.get('sha256')}` |"
        )
    lines += [
        "",
        "## Split 覆盖",
        "",
        "| split | eligible rows | unique groups | status | shortfall |",
        "| --- | ---: | ---: | --- | ---: |",
    ]
    for split in TRAINING_PACKAGE_SPLITS:
        block = (split_coverage.get("splits") or {}).get(split) or {}
        lines.append(
            f"| `{split}` | {block.get('eligible_rows')} | {block.get('unique_groups')} | `{block.get('status')}` | {block.get('shortfall')} |"
        )
    lines += [
        "",
        "## Ability 版本分布",
        "",
    ]
    by_version = counts.get("by_ability_version") or {}
    if by_version:
        lines += ["| ability version | rows |", "| --- | ---: |"]
        for key, value in sorted(by_version.items()):
            lines.append(f"| `{key}` | {value} |")
    else:
        lines.append("- 无（源导出没有携带 ability 版本信息的 eligible training rows）")
    lines += [
        "",
        "## 保真、泄漏与告警",
        "",
        f"- 总行数：{counts.get('total_rows')}；按 split：`{json.dumps(counts.get('by_split'), ensure_ascii=False, sort_keys=True)}`",
        f"- 保真：rows_with_fidelity={fidelity.get('rows_with_fidelity')}，transcript_truncated_rows={fidelity.get('transcript_truncated_rows')}，evidence_truncated_rows={fidelity.get('evidence_truncated_rows')}，rows_with_any_truncation={fidelity.get('rows_with_any_truncation')}，turns_omitted={fidelity.get('turns_omitted')}，evidence_items_omitted={fidelity.get('evidence_items_omitted')}",
        f"- 跨 split 内容泄漏（exact，主诊断）：task_input clusters={((training_leakage.get('task_input') or {}).get('cross_split_cluster_count'))}/rows={((training_leakage.get('task_input') or {}).get('cross_split_row_count'))}；prompt clusters={((training_leakage.get('prompt') or {}).get('cross_split_cluster_count'))}/rows={((training_leakage.get('prompt') or {}).get('cross_split_row_count'))}",
        f"- 跨 split 归一化泄漏（NFKC+casefold+whitespace 辅助诊断，不自动改 split）：task_input clusters={((normalized_leakage.get('task_input') or {}).get('cross_split_cluster_count'))}/rows={((normalized_leakage.get('task_input') or {}).get('cross_split_row_count'))}；prompt clusters={((normalized_leakage.get('prompt') or {}).get('cross_split_cluster_count'))}/rows={((normalized_leakage.get('prompt') or {}).get('cross_split_row_count'))}",
        f"- 长度画像（字符数，不估算 token）：rows={length_profile.get('rows_total')}；context_chars p50/p90/p95=`{((length_profile.get('summary') or {}).get('context_chars') or {}).get('p50')}` / `{((length_profile.get('summary') or {}).get('context_chars') or {}).get('p90')}` / `{((length_profile.get('summary') or {}).get('context_chars') or {}).get('p95')}`；桶=`{json.dumps((length_profile.get('summary') or {}).get('context_budget_buckets') or {}, ensure_ascii=False, sort_keys=True)}`；rows_with_observed_tokens={((length_profile.get('summary') or {}).get('rows_with_observed_tokens'))}",
        f"- Agentic/tool 投影：rows={agentic_projection.get('rows_total')}；rows_with_tool_events={agentic_projection.get('rows_with_tool_events')}；tool_call_count={agentic_projection.get('tool_call_count')}；distinct_tool_names={json.dumps(agentic_projection.get('distinct_tool_names') or [], ensure_ascii=False)}",
    ]
    if warnings:
        lines.append("- 告警（不阻断打包，也不会被静默修复）：")
        for warning in warnings:
            lines.append(f"  - {warning}")
    else:
        lines.append("- 告警：无")
    lines += [
        "",
        "## 使用说明",
        "",
        "- `splits/<split>.jsonl`：无损保留源导出的完整 training row（ability、provenance、outcome、signals、fidelity 等元数据都在），用于审计或自定义训练管线。",
        "- `sft/<split>.jsonl`：仅保留 `{messages: [...]}`，可直接交给标准 SFT 训练器；角色/内容与 `splits/` 逐行一一对应。",
        "- `agentic/<split>.jsonl`：provider-agnostic 的 agentic/tool 投影，将 `turns[].tool_events` 映射为标准 `assistant.tool_calls` + `role=tool` 消息；缺失参数/结果保持 null，不伪造 provider 格式或 assistant 文本，原始事件仍在 `splits/`。",
        "- 空 split 会生成显式空 JSONL 文件，不会被删除或重新平衡；训练前请结合告警决定是否重切 split、剔除泄漏行或继续扩样。",
        "- 使用 `bench_obs.py validate-package --dir <PACKAGE_DIR>` 可重新校验本数据包的文件摘要、行数与 split 一致性。",
        "",
    ]
    return "\n".join(lines)


def _compact_readiness_report(report: dict[str, Any]) -> dict[str, Any]:
    policy = report.get("policy") or {}
    return {
        "schema": report.get("schema"),
        "policy": copy.deepcopy(policy),
        "status": report.get("status"),
        "ready": bool(report.get("ready")),
        "blocked": bool(report.get("blocked")),
        "failed_blockers": list(report.get("failed_blockers") or []),
        "warnings_count": len(report.get("warnings") or []),
        "thresholds": copy.deepcopy(policy.get("thresholds") or {}),
    }


def build_training_package(
    export_dir: str | Path,
    out_dir: str | Path,
    *,
    require_ready: bool = False,
    readiness_preset: str = "sft-ready",
) -> dict[str, Any]:
    """Materialize a consumer-ready package (split JSONL + SFT messages + card) from a validated export."""
    source_path = Path(export_dir)
    out_path = Path(out_dir)
    if source_path.resolve() == out_path.resolve():
        raise ValueError("package output directory must differ from source export directory")
    validation = validate_training_export(source_path)
    if not validation.get("valid"):
        raise ValueError(f"source export invalid: {validation.get('failed_checks')}")
    readiness_full = assess_training_readiness(source_path, preset=readiness_preset)
    if require_ready and not readiness_full.get("ready"):
        raise ValueError(
            "source export not training-ready: "
            f"{readiness_full.get('failed_blockers') or readiness_full.get('status')}"
        )
    readiness = _compact_readiness_report(readiness_full)
    manifest_path = source_path / "manifest.json"
    manifest_bytes = manifest_path.read_bytes()
    source_manifest_sha = hashlib.sha256(manifest_bytes).hexdigest()
    manifest = json.loads(manifest_bytes.decode("utf-8"))
    files = manifest.get("files") if isinstance(manifest.get("files"), dict) else {}
    rows_file = files.get("training_rows") or "training_rows.jsonl"
    rows_path = source_path / str(rows_file)
    if not rows_path.exists():
        raise ValueError("source export has no training_rows file")
    rows = _read_jsonl_records(rows_path)
    if not rows:
        warnings = list(validation.get("warnings") or [])
        warnings.append("source export has zero eligible training_rows")
    else:
        warnings = list(validation.get("warnings") or [])

    seen_keys: set[str] = set()
    duplicate_keys: list[str] = []
    bad_split: list[str] = []
    missing_messages: list[str] = []
    splits: dict[str, list[dict[str, Any]]] = {split: [] for split in TRAINING_PACKAGE_SPLITS}
    for row in rows:
        key = str(row.get("sample_key") or "")
        if not key:
            raise ValueError("training row missing sample_key")
        if key in seen_keys:
            duplicate_keys.append(key)
        seen_keys.add(key)
        split = row.get("split")
        if split not in splits:
            bad_split.append(key)
            continue
        if _training_row_messages(row) is None:
            missing_messages.append(key)
        splits[str(split)].append(row)
    if duplicate_keys:
        raise ValueError(f"duplicate training_rows sample_key: {sorted(set(duplicate_keys))[:10]}")
    if bad_split:
        raise ValueError(f"training_rows with invalid split: {bad_split[:10]}")
    if missing_messages:
        raise ValueError(
            "training_rows missing non-empty messages (role/content): "
            f"{len(missing_messages)} row(s), sample_keys={missing_messages[:10]}"
        )

    file_entries: dict[str, dict[str, Any]] = {}
    split_texts: dict[str, str] = {}
    split_digests: dict[str, str] = {}
    sft_digests: dict[str, str] = {}
    agentic_rows_by_split: dict[str, list[dict[str, Any]]] = {}
    agentic_texts: dict[str, str] = {}
    agentic_digests: dict[str, str] = {}
    for split in TRAINING_PACKAGE_SPLITS:
        split_rows = splits[split]
        text, sha = _jsonl_digest(split_rows)
        split_texts[split] = text
        split_digests[split] = sha
        file_entries[f"splits/{split}.jsonl"] = {
            "format": "training_rows",
            "split": split,
            "rows": len(split_rows),
            "bytes": len(text.encode("utf-8")),
            "sha256": sha,
        }
        sft_rows = [{"messages": row["messages"]} for row in split_rows]
        sft_text, sft_sha = _jsonl_digest(sft_rows)
        sft_digests[split] = sft_sha
        file_entries[f"sft/{split}.jsonl"] = {
            "format": "messages_sft",
            "split": split,
            "rows": len(sft_rows),
            "bytes": len(sft_text.encode("utf-8")),
            "sha256": sft_sha,
        }
        agentic_rows = [_agentic_projection_row(row) for row in split_rows]
        agentic_rows_by_split[split] = agentic_rows
        agentic_text, agentic_sha = _jsonl_digest(agentic_rows)
        agentic_texts[split] = agentic_text
        agentic_digests[split] = agentic_sha
        file_entries[f"agentic/{split}.jsonl"] = {
            "format": "agentic_sft",
            "split": split,
            "rows": len(agentic_rows),
            "bytes": len(agentic_text.encode("utf-8")),
            "sha256": agentic_sha,
        }

    coverage_block = manifest.get("split_coverage") if isinstance(manifest.get("split_coverage"), dict) else {}
    min_rows = coverage_block.get("minimum_rows_per_split")
    if not isinstance(min_rows, int) or min_rows < 0:
        min_rows = 1
    split_coverage = _split_coverage_summary(rows, min_rows)
    training_leakage = _training_leakage_summary(rows)
    normalized_leakage = _normalized_leakage_summary(rows)
    length_profile = _training_length_profile(rows)
    agentic_projection = _agentic_projection_summary(rows)
    fidelity = _training_row_fidelity_summary(rows)

    by_split = {split: len(splits[split]) for split in TRAINING_PACKAGE_SPLITS}
    by_ability_version: dict[str, int] = {}
    by_ability_version_by_split: dict[str, dict[str, int]] = {}
    rows_missing_ability = 0
    for split in TRAINING_PACKAGE_SPLITS:
        version_counts: dict[str, int] = {}
        for row in splits[split]:
            ability = row.get("ability") if isinstance(row.get("ability"), dict) else {}
            if ability.get("ability_id") and ability.get("version"):
                key = f"{ability['ability_id']}@{ability['version']}"
                version_counts[key] = version_counts.get(key, 0) + 1
                by_ability_version[key] = by_ability_version.get(key, 0) + 1
            else:
                rows_missing_ability += 1
        by_ability_version_by_split[split] = dict(sorted(version_counts.items()))
    counts = {
        "total_rows": len(rows),
        "by_split": by_split,
        "by_ability_version": dict(sorted(by_ability_version.items())),
        "by_ability_version_by_split": by_ability_version_by_split,
        "rows_missing_ability": rows_missing_ability,
    }

    split_manifest = manifest.get("split_manifest") if isinstance(manifest.get("split_manifest"), dict) else {}
    contract = manifest.get("contract_version") if isinstance(manifest.get("contract_version"), dict) else {}
    versioning = manifest.get("dataset_versioning") if isinstance(manifest.get("dataset_versioning"), dict) else {}
    source = {
        "dataset_id": manifest.get("dataset_id"),
        "generated_at": manifest.get("generated_at"),
        "manifest_sha256": source_manifest_sha,
        "manifest_digest": manifest.get("digest"),
        "export_contract": contract.get("export_contract"),
        "export_mode": versioning.get("export_mode"),
        "merged_from": versioning.get("merged_from"),
        "split_basis": split_manifest.get("basis") or "group_key",
        "split_seed": split_manifest.get("seed"),
        "minimum_rows_per_split": min_rows,
        "validation": {
            "schema": validation.get("schema"),
            "valid": validation.get("valid"),
            "failed_checks": validation.get("failed_checks") or [],
            "warnings": list(validation.get("warnings") or []),
        },
    }
    package_seed = {
        "schema": TRAINING_PACKAGE_SCHEMA,
        "source_dataset_id": source["dataset_id"],
        "source_manifest_digest": source["manifest_digest"],
        "split_files_sha256": split_digests,
        "sft_files_sha256": sft_digests,
        "agentic_files_sha256": agentic_digests,
    }
    package_id = "obs-pkg-" + hashlib.sha256(
        json.dumps(package_seed, ensure_ascii=False, sort_keys=True).encode("utf-8")
    ).hexdigest()[:16]

    card_text = _package_dataset_card(
        package_id=package_id,
        source=source,
        counts=counts,
        split_coverage=split_coverage,
        training_leakage=training_leakage,
        normalized_leakage=normalized_leakage,
        length_profile=length_profile,
        agentic_projection=agentic_projection,
        readiness=readiness,
        fidelity=fidelity,
        file_entries=file_entries,
        warnings=warnings,
    )
    file_entries["dataset_card.md"] = {
        "format": "markdown",
        "rows": None,
        "bytes": len(card_text.encode("utf-8")),
        "sha256": hashlib.sha256(card_text.encode("utf-8")).hexdigest(),
    }
    package_manifest = {
        "schema": TRAINING_PACKAGE_SCHEMA,
        "policy": TRAINING_PACKAGE_POLICY,
        "package_id": package_id,
        "source": source,
        "counts": counts,
        "split_coverage": split_coverage,
        "training_leakage": training_leakage,
        "normalized_leakage": normalized_leakage,
        "length_profile": length_profile,
        "agentic_projection": agentic_projection,
        "readiness": readiness,
        "fidelity": fidelity,
        "files": {key: file_entries[key] for key in sorted(file_entries)},
        "warnings": warnings,
        "usage": {
            "lossless_rows": "splits/<split>.jsonl",
            "sft_messages": "sft/<split>.jsonl",
            "agentic_tool_projection": "agentic/<split>.jsonl",
            "card": "dataset_card.md",
            "validate": "bench_obs.py validate-package --dir <PACKAGE_DIR>",
        },
    }

    (out_path / "splits").mkdir(parents=True, exist_ok=True)
    (out_path / "sft").mkdir(parents=True, exist_ok=True)
    (out_path / "agentic").mkdir(parents=True, exist_ok=True)
    for split in TRAINING_PACKAGE_SPLITS:
        (out_path / "splits" / f"{split}.jsonl").write_text(split_texts[split], encoding="utf-8")
        sft_rows = [{"messages": row["messages"]} for row in splits[split]]
        sft_text, _ = _jsonl_digest(sft_rows)
        (out_path / "sft" / f"{split}.jsonl").write_text(sft_text, encoding="utf-8")
        (out_path / "agentic" / f"{split}.jsonl").write_text(
            agentic_texts[split], encoding="utf-8"
        )
    (out_path / "dataset_card.md").write_text(card_text, encoding="utf-8")
    package_manifest_path = out_path / "package_manifest.json"
    package_manifest_path.write_text(
        json.dumps(package_manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    package_validation = validate_training_package(out_path)
    return {
        "out_dir": str(out_path),
        "package_id": package_id,
        "package_manifest_path": str(package_manifest_path),
        "manifest": package_manifest,
        "readiness": readiness,
        "validation": package_validation,
    }


def validate_training_package(package_dir: str | Path) -> dict[str, Any]:
    """Validate a packed training package against package_manifest.json."""
    directory = Path(package_dir)
    checks: list[dict[str, Any]] = []
    warnings: list[str] = []

    def add(name: str, ok: bool, detail: Any = None) -> None:
        entry: dict[str, Any] = {"name": name, "ok": bool(ok)}
        if detail is not None:
            entry["detail"] = detail
        checks.append(entry)

    manifest_path = directory / "package_manifest.json"
    if not manifest_path.exists():
        add("package_manifest_exists", False, "package_manifest.json missing")
        return {
            "schema": TRAINING_PACKAGE_VALIDATION_SCHEMA,
            "valid": False,
            "package_dir": str(directory),
            "package_id": None,
            "checks": checks,
            "failed_checks": [c["name"] for c in checks if not c["ok"]],
            "warnings": warnings,
        }
    add("package_manifest_exists", True)
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        add("package_manifest_json_parse", True)
    except Exception as exc:
        add("package_manifest_json_parse", False, str(exc))
        return {
            "schema": TRAINING_PACKAGE_VALIDATION_SCHEMA,
            "valid": False,
            "package_dir": str(directory),
            "package_id": None,
            "checks": checks,
            "failed_checks": [c["name"] for c in checks if not c["ok"]],
            "warnings": warnings,
        }
    add("package_schema", manifest.get("schema") == TRAINING_PACKAGE_SCHEMA, manifest.get("schema"))
    package_id = manifest.get("package_id")
    add("package_id_present", isinstance(package_id, str) and package_id.startswith("obs-pkg-"), package_id)
    source = manifest.get("source") if isinstance(manifest.get("source"), dict) else {}
    add(
        "source_validation_valid",
        isinstance(source.get("validation"), dict) and source["validation"].get("valid") is True,
        source.get("validation"),
    )

    expected_splits = list(TRAINING_PACKAGE_SPLITS)
    files = manifest.get("files") if isinstance(manifest.get("files"), dict) else {}
    has_agentic_files = any(
        isinstance(path, str) and path.startswith("agentic/") for path in files
    )
    expected_paths = [
        *(f"splits/{split}.jsonl" for split in expected_splits),
        *(f"sft/{split}.jsonl" for split in expected_splits),
        *(
            (f"agentic/{split}.jsonl" for split in expected_splits)
            if has_agentic_files
            else []
        ),
        "dataset_card.md",
    ]
    if not has_agentic_files:
        warnings.append("package manifest has no agentic projection files (legacy package)")
    loaded: dict[str, list[dict[str, Any]]] = {}
    for relative_path in expected_paths:
        entry = files.get(relative_path)
        path = directory / relative_path
        if not isinstance(entry, dict):
            add(f"file_manifest:{relative_path}", False, "missing manifest entry")
            continue
        add(f"file_manifest:{relative_path}", True)
        if not path.exists():
            add(f"file_present:{relative_path}", False, str(path))
            continue
        add(f"file_present:{relative_path}", True)
        raw = path.read_bytes()
        actual_sha = hashlib.sha256(raw).hexdigest()
        add(
            f"file_sha256:{relative_path}",
            actual_sha == entry.get("sha256"),
            {"expected": entry.get("sha256"), "actual": actual_sha},
        )
        add(
            f"file_bytes:{relative_path}",
            len(raw) == entry.get("bytes"),
            {"expected": entry.get("bytes"), "actual": len(raw)},
        )
        if relative_path.endswith(".jsonl"):
            try:
                rows = _read_jsonl_records(path)
                add(f"file_jsonl_parse:{relative_path}", True)
            except ValueError as exc:
                add(f"file_jsonl_parse:{relative_path}", False, str(exc))
                continue
            loaded[relative_path] = rows
            add(
                f"file_rows:{relative_path}",
                len(rows) == entry.get("rows"),
                {"expected": entry.get("rows"), "actual": len(rows)},
            )
            if entry.get("split") != relative_path.split("/", 1)[1].split(".", 1)[0]:
                add(f"file_split:{relative_path}", False, {"manifest": entry.get("split")})
            else:
                add(f"file_split:{relative_path}", True)
        elif relative_path == "dataset_card.md":
            try:
                card_text = raw.decode("utf-8")
                add("dataset_card_present", bool(card_text.strip()))
                add(
                    "dataset_card_package_id",
                    isinstance(package_id, str) and package_id in card_text,
                )
            except UnicodeDecodeError as exc:
                add("dataset_card_present", False, str(exc))

    split_digests = {
        split: (files.get(f"splits/{split}.jsonl") or {}).get("sha256")
        if isinstance(files.get(f"splits/{split}.jsonl"), dict)
        else None
        for split in expected_splits
    }
    sft_digests = {
        split: (files.get(f"sft/{split}.jsonl") or {}).get("sha256")
        if isinstance(files.get(f"sft/{split}.jsonl"), dict)
        else None
        for split in expected_splits
    }
    agentic_digests = {
        split: (files.get(f"agentic/{split}.jsonl") or {}).get("sha256")
        if isinstance(files.get(f"agentic/{split}.jsonl"), dict)
        else None
        for split in expected_splits
    }
    expected_seed = {
        "schema": TRAINING_PACKAGE_SCHEMA,
        "source_dataset_id": source.get("dataset_id"),
        "source_manifest_digest": source.get("manifest_digest"),
        "split_files_sha256": split_digests,
        "sft_files_sha256": sft_digests,
    }
    if has_agentic_files:
        expected_seed["agentic_files_sha256"] = agentic_digests
    seed_values_present = (
        isinstance(source.get("dataset_id"), str)
        and source.get("manifest_digest") is not None
        and all(isinstance(value, str) for value in split_digests.values())
        and all(isinstance(value, str) for value in sft_digests.values())
        and (
            not has_agentic_files
            or all(isinstance(value, str) for value in agentic_digests.values())
        )
    )
    expected_package_id = (
        "obs-pkg-"
        + hashlib.sha256(
            json.dumps(expected_seed, ensure_ascii=False, sort_keys=True).encode("utf-8")
        ).hexdigest()[:16]
        if seed_values_present
        else None
    )
    add(
        "package_id_recomputes",
        expected_package_id is not None and package_id == expected_package_id,
        {"expected": expected_package_id, "manifest": package_id},
    )

    full_rows: dict[str, list[dict[str, Any]]] = {}
    all_full_rows: list[dict[str, Any]] = []
    for split in expected_splits:
        relative_path = f"splits/{split}.jsonl"
        if relative_path not in loaded:
            full_rows[split] = []
            continue
        rows = loaded[relative_path]
        full_rows[split] = rows
        all_full_rows.extend(rows)

    sample_keys = [str(row.get("sample_key") or "") for row in all_full_rows]
    add(
        "split_unique_sample_keys",
        all(bool(key) for key in sample_keys) and len(set(sample_keys)) == len(sample_keys),
        {
            "rows": len(sample_keys),
            "unique": len(set(sample_keys)),
            "missing": sum(1 for key in sample_keys if not key),
        },
    )
    split_mismatch = []
    for split in expected_splits:
        for row in full_rows[split]:
            if row.get("split") != split:
                split_mismatch.append(str(row.get("sample_key")))
            if _training_row_messages(row) is None:
                split_mismatch.append(str(row.get("sample_key")))
    add("split_membership_consistent", not split_mismatch, split_mismatch[:10])

    sft_mismatch = []
    for split in expected_splits:
        full = full_rows[split]
        sft = loaded.get(f"sft/{split}.jsonl") or []
        if len(full) != len(sft):
            sft_mismatch.append({"split": split, "reason": "row_count", "full": len(full), "sft": len(sft)})
            continue
        for index, (row, sft_row) in enumerate(zip(full, sft)):
            expected_sft = {"messages": row.get("messages")}
            if sft_row != expected_sft:
                sft_mismatch.append({"split": split, "index": index})
                break
    add("sft_matches_splits", not sft_mismatch, sft_mismatch[:10])

    agentic_mismatch: list[dict[str, Any]] = []
    if has_agentic_files:
        for split in expected_splits:
            full = full_rows[split]
            agentic = loaded.get(f"agentic/{split}.jsonl") or []
            expected_agentic = [_agentic_projection_row(row) for row in full]
            if agentic != expected_agentic:
                agentic_mismatch.append({"split": split, "rows": len(agentic)})
    add(
        "agentic_matches_splits",
        not agentic_mismatch,
        {"legacy": not has_agentic_files, "mismatches": agentic_mismatch[:10]},
    )

    coverage = manifest.get("split_coverage") if isinstance(manifest.get("split_coverage"), dict) else {}
    min_rows = coverage.get("minimum_rows_per_split")
    if isinstance(min_rows, int) and min_rows >= 0:
        expected_coverage = _split_coverage_summary(all_full_rows, min_rows)
        add("split_coverage_reconciles", coverage == expected_coverage)
        for warning in expected_coverage.get("warnings") or []:
            warnings.append(str(warning))
    else:
        add("split_coverage_reconciles", False, "invalid minimum_rows_per_split")
    leakage = manifest.get("training_leakage")
    add(
        "training_leakage_reconciles",
        isinstance(leakage, dict) and leakage == _training_leakage_summary(all_full_rows),
    )
    fidelity = manifest.get("fidelity")
    add(
        "fidelity_reconciles",
        isinstance(fidelity, dict) and fidelity == _training_row_fidelity_summary(all_full_rows),
    )
    normalized_leakage = manifest.get("normalized_leakage")
    if isinstance(normalized_leakage, dict):
        expected_normalized = _normalized_leakage_summary(all_full_rows)
        add("normalized_leakage_reconciles", normalized_leakage == expected_normalized)
        for fp_key in ("task_input", "prompt"):
            block = (
                normalized_leakage.get(fp_key)
                if isinstance(normalized_leakage.get(fp_key), dict)
                else {}
            )
            count = block.get("cross_split_cluster_count") or 0
            if count:
                warnings.append(
                    f"normalized training content leakage: {count} cross-split {fp_key} cluster(s), "
                    f"{block.get('cross_split_row_count', 0)} eligible training row(s)"
                )
    else:
        if has_agentic_files:
            add(
                "normalized_leakage_present",
                False,
                "new-format package (agentic files present) is missing normalized_leakage block",
            )
        else:
            warnings.append("package manifest has no normalized_leakage block (legacy package)")
    length_profile = manifest.get("length_profile")
    if isinstance(length_profile, dict):
        add(
            "length_profile_reconciles",
            length_profile == _training_length_profile(all_full_rows),
        )
    else:
        if has_agentic_files:
            add(
                "length_profile_present",
                False,
                "new-format package (agentic files present) is missing length_profile block",
            )
        else:
            warnings.append("package manifest has no length_profile block (legacy package)")
    agentic_projection = manifest.get("agentic_projection")
    if isinstance(agentic_projection, dict):
        add(
            "agentic_projection_reconciles",
            agentic_projection == _agentic_projection_summary(all_full_rows),
        )
    elif has_agentic_files:
        add("agentic_projection_reconciles", False, "missing agentic_projection block")
    else:
        warnings.append("package manifest has no agentic_projection block (legacy package)")
    readiness = manifest.get("readiness")
    if isinstance(readiness, dict):
        add(
            "readiness_block_valid",
            readiness.get("schema") == TRAINING_READINESS_SCHEMA
            and readiness.get("status") in ("blocked", "ready", "ready_with_warnings")
            and isinstance(readiness.get("ready"), bool)
            and isinstance(readiness.get("failed_blockers"), list),
        )
    else:
        if has_agentic_files:
            add(
                "readiness_block_present",
                False,
                "new-format package (agentic files present) is missing readiness block",
            )
        else:
            warnings.append("package manifest has no readiness block (legacy package)")
    counts = manifest.get("counts") if isinstance(manifest.get("counts"), dict) else {}
    expected_by_split = {split: len(full_rows[split]) for split in expected_splits}
    add(
        "counts_by_split_reconciles",
        counts.get("total_rows") == len(all_full_rows)
        and counts.get("by_split") == expected_by_split,
        {"expected": expected_by_split, "manifest": counts.get("by_split")},
    )

    failed = [c["name"] for c in checks if not c["ok"]]
    return {
        "schema": TRAINING_PACKAGE_VALIDATION_SCHEMA,
        "valid": not failed,
        "package_dir": str(directory),
        "package_id": package_id,
        "checks": checks,
        "failed_checks": failed,
        "warnings": warnings,
    }


def _readiness_ability_identity(ability: Any) -> tuple[str, Optional[str], Optional[str]]:
    """Resolve a deterministic ability key for label-coverage diagnostics."""
    ability_id: Optional[str] = None
    version: Optional[str] = None
    if isinstance(ability, dict):
        raw_id = ability.get("ability_id")
        raw_version = ability.get("version")
        if isinstance(raw_id, str) and raw_id.strip():
            ability_id = raw_id
        if isinstance(raw_version, str) and raw_version.strip():
            version = raw_version
    if ability_id is not None and version is not None:
        key = f"{ability_id}@{version}"
    elif ability_id is not None:
        key = ability_id
    else:
        key = TRAINING_READINESS_UNATTRIBUTED_ABILITY_KEY
    return key, ability_id, version


def _readiness_outcome_raw_status(row: dict[str, Any]) -> Optional[str]:
    """Return row.outcome.status verbatim when it is a non-empty string; never infer."""
    outcome = row.get("outcome")
    if not isinstance(outcome, dict):
        return None
    status = outcome.get("status")
    if isinstance(status, str) and status.strip():
        return status
    return None


def _build_label_coverage(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Exact label-coverage diagnostics over raw training_rows outcome.status values."""
    rows_total = len(rows)
    rows_with_labeled_outcome = 0
    rows_unavailable_outcome = 0
    rows_missing_outcome = 0
    outcome_status_counts: dict[str, int] = {}
    by_ability: dict[str, dict[str, Any]] = {}
    for row in rows:
        key, ability_id, version = _readiness_ability_identity(row.get("ability"))
        raw_status = _readiness_outcome_raw_status(row)
        status_key = raw_status if raw_status is not None else "missing"
        outcome_status_counts[status_key] = outcome_status_counts.get(status_key, 0) + 1
        bucket = by_ability.get(key)
        if bucket is None:
            bucket = {
                "ability_id": ability_id,
                "version": version,
                "sample_count": 0,
                "labeled_outcomes": 0,
                "unavailable_outcomes": 0,
                "missing_outcomes": 0,
            }
            by_ability[key] = bucket
        bucket["sample_count"] += 1
        if raw_status in TRAINING_READINESS_LABELED_OUTCOME_STATUSES:
            rows_with_labeled_outcome += 1
            bucket["labeled_outcomes"] += 1
        elif raw_status is None:
            rows_missing_outcome += 1
            bucket["missing_outcomes"] += 1
        else:
            rows_unavailable_outcome += 1
            bucket["unavailable_outcomes"] += 1
    sorted_by_ability: dict[str, Any] = {}
    for key in sorted(by_ability):
        entry = by_ability[key]
        sample_count = entry["sample_count"]
        sorted_by_ability[key] = {
            "ability_id": entry["ability_id"],
            "version": entry["version"],
            "sample_count": sample_count,
            "labeled_outcomes": entry["labeled_outcomes"],
            "unavailable_outcomes": entry["unavailable_outcomes"],
            "missing_outcomes": entry["missing_outcomes"],
            "outcome_coverage_ratio": (
                entry["labeled_outcomes"] / sample_count if sample_count else None
            ),
        }
    return {
        "rows_total": rows_total,
        "rows_with_labeled_outcome": rows_with_labeled_outcome,
        "rows_unavailable_outcome": rows_unavailable_outcome,
        "rows_missing_outcome": rows_missing_outcome,
        "outcome_coverage_ratio": (
            rows_with_labeled_outcome / rows_total if rows_total else None
        ),
        "outcome_status_counts": dict(sorted(outcome_status_counts.items())),
        "by_ability": sorted_by_ability,
    }


def _readiness_leakage_summary(
    leakage: dict[str, Any], normalized_leakage: dict[str, Any]
) -> dict[str, Any]:
    """Flatten exact and normalized leakage summaries into the 8-key readiness view."""
    task_leakage = leakage.get("task_input") if isinstance(leakage.get("task_input"), dict) else {}
    prompt_leakage = leakage.get("prompt") if isinstance(leakage.get("prompt"), dict) else {}
    normalized_task_leakage = (
        normalized_leakage.get("task_input")
        if isinstance(normalized_leakage.get("task_input"), dict)
        else {}
    )
    normalized_prompt_leakage = (
        normalized_leakage.get("prompt")
        if isinstance(normalized_leakage.get("prompt"), dict)
        else {}
    )
    return {
        "task_input_cross_split_clusters": int(task_leakage.get("cross_split_cluster_count") or 0),
        "task_input_cross_split_rows": int(task_leakage.get("cross_split_row_count") or 0),
        "prompt_cross_split_clusters": int(prompt_leakage.get("cross_split_cluster_count") or 0),
        "prompt_cross_split_rows": int(prompt_leakage.get("cross_split_row_count") or 0),
        "normalized_task_input_cross_split_clusters": int(
            normalized_task_leakage.get("cross_split_cluster_count") or 0
        ),
        "normalized_task_input_cross_split_rows": int(
            normalized_task_leakage.get("cross_split_row_count") or 0
        ),
        "normalized_prompt_cross_split_clusters": int(
            normalized_prompt_leakage.get("cross_split_cluster_count") or 0
        ),
        "normalized_prompt_cross_split_rows": int(
            normalized_prompt_leakage.get("cross_split_row_count") or 0
        ),
    }


def _valid_split_ratios(raw: Any) -> Optional[dict[str, float]]:
    if not isinstance(raw, dict):
        return None
    ratios: dict[str, float] = {}
    for name in TRAINING_READINESS_SPLIT_NAMES:
        value = raw.get(name)
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            return None
        if value != value or value < 0 or value > 1:
            return None
        ratios[name] = float(value)
    if abs(sum(ratios.values()) - 1.0) > 1e-6:
        return None
    return ratios


def _resolve_split_config(manifest: dict[str, Any]) -> dict[str, Any]:
    split_manifest = (
        manifest.get("split_manifest") if isinstance(manifest.get("split_manifest"), dict) else {}
    )
    filters = manifest.get("filters") if isinstance(manifest.get("filters"), dict) else {}

    def pick_text(primary_key: str, fallback_key: str) -> tuple[Optional[str], Optional[str]]:
        primary = split_manifest.get(primary_key)
        if isinstance(primary, str) and primary.strip():
            return primary, "manifest.split_manifest"
        fallback = filters.get(fallback_key)
        if isinstance(fallback, str) and fallback.strip():
            return fallback, "manifest.filters"
        return None, None

    seed, seed_source = pick_text("seed", "split_seed")
    basis, basis_source = pick_text("basis", "split_basis")
    ratios = _valid_split_ratios(split_manifest.get("ratios"))
    ratios_source: Optional[str] = "manifest.split_manifest" if ratios is not None else None
    if ratios is None and filters:
        ratios = _valid_split_ratios(
            {
                "train": filters.get("train_ratio"),
                "validation": filters.get("validation_ratio"),
                "test": filters.get("test_ratio"),
            }
        )
        if ratios is not None:
            ratios_source = "manifest.filters"
    sources = (seed_source, basis_source, ratios_source)
    if seed_source is not None and all(item == "manifest.split_manifest" for item in sources):
        source = "manifest.split_manifest"
    elif seed_source is not None and all(item == "manifest.filters" for item in sources):
        source = "manifest.filters"
    elif any(item is not None for item in sources):
        source = "mixed"
    else:
        source = "missing"
    return {"seed": seed, "basis": basis, "ratios": ratios, "source": source}


def _recompute_split_for_component(
    component_key: str,
    seed: str,
    ratios: dict[str, float],
    basis: str,
) -> str:
    split_info = _training_split(
        {"training_group": {"group_key": component_key}},
        seed,
        ratios["train"],
        ratios["validation"],
        ratios["test"],
        split_basis=basis,
        split_group_key=component_key,
    )
    return str(split_info["split"])


def _build_split_audit(
    manifest: dict[str, Any],
    rows: list[dict[str, Any]],
    spawns: list[dict[str, Any]],
    leakage_block: dict[str, Any],
) -> dict[str, Any]:
    """Deterministically recompute split components/assignments from full spawns; read-only."""
    config = _resolve_split_config(manifest)
    seed = config["seed"]
    basis = config["basis"]
    ratios = config["ratios"]

    declared_spawn_by_split = {name: 0 for name in TRAINING_READINESS_SPLIT_NAMES}
    declared_row_by_split = {name: 0 for name in TRAINING_READINESS_SPLIT_NAMES}
    recomputed_spawn_by_split = {name: 0 for name in TRAINING_READINESS_SPLIT_NAMES}
    recomputed_row_by_split = {name: 0 for name in TRAINING_READINESS_SPLIT_NAMES}

    def spawn_parts(spawn: dict[str, Any]) -> tuple[Optional[str], Any, Any, Any]:
        group = spawn.get("training_group") if isinstance(spawn.get("training_group"), dict) else {}
        raw_group_key = group.get("group_key")
        group_key = (
            raw_group_key
            if isinstance(raw_group_key, str) and raw_group_key.strip()
            else None
        )
        split_info = (
            spawn.get("training_split") if isinstance(spawn.get("training_split"), dict) else {}
        )
        return group_key, split_info.get("split"), split_info.get("split_group_key"), spawn.get("spawn_execution_id")

    def row_parts(row: dict[str, Any]) -> tuple[Optional[str], Any, Any, Any]:
        raw_group_key = row.get("group_key")
        group_key = (
            raw_group_key
            if isinstance(raw_group_key, str) and raw_group_key.strip()
            else None
        )
        return group_key, row.get("split"), row.get("split_group_key"), row.get("sample_key")

    for spawn in spawns:
        _group_key, declared_split, _declared_component, _sid = spawn_parts(spawn)
        if declared_split in declared_spawn_by_split:
            declared_spawn_by_split[declared_split] += 1
    for row in rows:
        _group_key, declared_split, _declared_component, _sid = row_parts(row)
        if declared_split in declared_row_by_split:
            declared_row_by_split[declared_split] += 1

    mismatches: list[dict[str, Any]] = []
    spawn_mismatch_count = 0
    row_mismatch_count = 0
    missing_group_key_flag = False
    reason: Optional[str] = None

    if seed is None or basis is None or ratios is None:
        reason = "split_manifest_missing"
    elif basis not in SPLIT_BASIS_VALUES:
        reason = "unsupported_split_basis"
    else:
        component_map, _meta = _split_group_components(spawns, basis)

        def check_object(
            kind: str,
            group_key: Optional[str],
            declared_split: Any,
            declared_component: Any,
            raw_sample_key: Any,
        ) -> bool:
            nonlocal missing_group_key_flag
            sample_key = (
                str(raw_sample_key) if raw_sample_key not in (None, "") else None
            )
            component = component_map.get(str(group_key)) if group_key is not None else None
            recomputed_split = (
                _recompute_split_for_component(component, seed, ratios, basis)
                if component is not None
                else None
            )
            if recomputed_split in recomputed_spawn_by_split and kind == "spawn":
                recomputed_spawn_by_split[recomputed_split] += 1
            if recomputed_split in recomputed_row_by_split and kind == "row":
                recomputed_row_by_split[recomputed_split] += 1
            if group_key is None or component is None:
                missing_group_key_flag = True
            is_mismatch = (
                declared_split != recomputed_split
                or declared_component != component
            )
            if is_mismatch:
                mismatches.append(
                    {
                        "kind": kind,
                        "sample_key": sample_key,
                        "group_key": group_key,
                        "declared_split": declared_split,
                        "recomputed_split": recomputed_split,
                        "declared_split_group_key": declared_component,
                        "recomputed_split_group_key": component,
                    }
                )
            return is_mismatch

        for spawn in spawns:
            group_key, declared_split, declared_component, sid = spawn_parts(spawn)
            if check_object("spawn", group_key, declared_split, declared_component, sid):
                spawn_mismatch_count += 1
        for row in rows:
            group_key, declared_split, declared_component, sid = row_parts(row)
            if check_object("row", group_key, declared_split, declared_component, sid):
                row_mismatch_count += 1
        if missing_group_key_flag:
            reason = "missing_group_key"
        elif spawn_mismatch_count + row_mismatch_count > 0:
            reason = "mismatch"

    mismatch_count = spawn_mismatch_count + row_mismatch_count
    mismatches.sort(
        key=lambda item: (
            str(item.get("sample_key") or ""),
            str(item.get("kind") or ""),
            str(item.get("group_key") or ""),
        )
    )
    return {
        "split_seed": seed,
        "split_basis": basis,
        "ratios": ratios,
        "source": config["source"],
        "spawns_checked": len(spawns),
        "rows_checked": len(rows),
        "declared_spawn_by_split": declared_spawn_by_split,
        "recomputed_spawn_by_split": recomputed_spawn_by_split,
        "declared_row_by_split": declared_row_by_split,
        "recomputed_row_by_split": recomputed_row_by_split,
        "spawn_mismatch_count": spawn_mismatch_count,
        "row_mismatch_count": row_mismatch_count,
        "mismatch_count": mismatch_count,
        "mismatches": mismatches[:20],
        "recomputes": reason is None,
        "reason": reason,
        "leakage": copy.deepcopy(leakage_block),
    }


def _ability_threshold_detail(
    label_coverage: dict[str, Any],
    minimum: Optional[int],
    source: Optional[str],
    *,
    field: str,
) -> dict[str, Any]:
    by_ability = label_coverage.get("by_ability") if isinstance(label_coverage.get("by_ability"), dict) else {}
    abilities: list[dict[str, Any]] = []
    failing_abilities: list[dict[str, Any]] = []
    for key in sorted(by_ability):
        entry = by_ability[key]
        value = int(entry.get(field) or 0)
        if minimum is None:
            shortfall = 0
            passed = True
        else:
            shortfall = max(0, minimum - value)
            passed = value >= minimum
        item: dict[str, Any] = {
            "ability": key,
            "ability_id": entry.get("ability_id"),
            "version": entry.get("version"),
            "sample_count": entry.get("sample_count"),
        }
        if field != "sample_count":
            item["labeled_outcomes"] = entry.get("labeled_outcomes")
        item["minimum"] = minimum
        item["shortfall"] = shortfall
        item["passed"] = passed
        abilities.append(item)
        if not passed:
            failing: dict[str, Any] = {
                "ability": key,
                "ability_id": entry.get("ability_id"),
                "version": entry.get("version"),
                "sample_count": entry.get("sample_count"),
            }
            if field != "sample_count":
                failing["labeled_outcomes"] = entry.get("labeled_outcomes")
            failing["minimum"] = minimum
            failing["shortfall"] = shortfall
            failing_abilities.append(failing)
    return {
        "minimum": minimum,
        "source": source,
        "ability_count": len(abilities),
        "abilities": abilities,
        "failing_abilities": failing_abilities,
    }


def assess_training_readiness(
    export_dir: str | Path,
    *,
    preset: str = "sft-ready",
    min_eligible_rows: Optional[int] = None,
    min_rows_per_split: Optional[int] = None,
    max_cross_split_leakage_clusters: Optional[int] = None,
    max_normalized_cross_split_leakage_clusters: Optional[int] = None,
    require_messages: Optional[bool] = None,
    require_fidelity_complete: Optional[bool] = None,
    require_ability_metadata: Optional[bool] = None,
    min_samples_per_ability: Optional[int] = None,
    min_labeled_outcomes_per_ability: Optional[int] = None,
    min_outcome_coverage_ratio: Optional[float] = None,
) -> dict[str, Any]:
    """Assess whether a training export meets configurable training readiness gates.

    Read-only over an export directory: never queries source facts, never rewrites
    rows/splits, and never treats optional token/cost/latency absence as a blocker.
    Preset defaults are resolved first; explicit keyword arguments override them.
    """
    if not isinstance(preset, str) or preset not in TRAINING_READINESS_PRESETS:
        raise ValueError(
            f"preset must be one of {sorted(TRAINING_READINESS_PRESETS)}; got {preset!r}"
        )
    preset_defaults = TRAINING_READINESS_PRESETS[preset]
    explicit_min_eligible_rows = min_eligible_rows is not None
    explicit_min_rows_per_split = min_rows_per_split
    explicit_min_samples_per_ability = min_samples_per_ability is not None
    explicit_min_labeled_outcomes_per_ability = min_labeled_outcomes_per_ability is not None
    explicit_min_outcome_coverage_ratio = min_outcome_coverage_ratio is not None
    if min_eligible_rows is None:
        min_eligible_rows = preset_defaults["min_eligible_rows"]
    if min_rows_per_split is None:
        min_rows_per_split = preset_defaults["min_rows_per_split"]
    if max_cross_split_leakage_clusters is None:
        max_cross_split_leakage_clusters = preset_defaults[
            "max_cross_split_leakage_clusters"
        ]
    if max_normalized_cross_split_leakage_clusters is None:
        max_normalized_cross_split_leakage_clusters = max_cross_split_leakage_clusters
    if require_messages is None:
        require_messages = preset_defaults["require_messages"]
    if require_fidelity_complete is None:
        require_fidelity_complete = preset_defaults["require_fidelity_complete"]
    if require_ability_metadata is None:
        require_ability_metadata = preset_defaults["require_ability_metadata"]
    if min_samples_per_ability is None:
        min_samples_per_ability = preset_defaults.get("min_samples_per_ability")
    if min_labeled_outcomes_per_ability is None:
        min_labeled_outcomes_per_ability = preset_defaults.get(
            "min_labeled_outcomes_per_ability"
        )
    if min_outcome_coverage_ratio is None:
        min_outcome_coverage_ratio = preset_defaults.get("min_outcome_coverage_ratio")
    for name, value in (
        ("min_eligible_rows", min_eligible_rows),
        ("max_cross_split_leakage_clusters", max_cross_split_leakage_clusters),
        (
            "max_normalized_cross_split_leakage_clusters",
            max_normalized_cross_split_leakage_clusters,
        ),
    ):
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise ValueError(f"{name} must be a non-negative integer")
    if min_rows_per_split is not None and (
        not isinstance(min_rows_per_split, int)
        or isinstance(min_rows_per_split, bool)
        or min_rows_per_split < 0
    ):
        raise ValueError("min_rows_per_split must be None or a non-negative integer")
    for name, value in (
        ("min_samples_per_ability", min_samples_per_ability),
        ("min_labeled_outcomes_per_ability", min_labeled_outcomes_per_ability),
    ):
        if value is not None and (
            not isinstance(value, int) or isinstance(value, bool) or value < 0
        ):
            raise ValueError(f"{name} must be None or a non-negative integer")
    if min_outcome_coverage_ratio is not None and (
        not isinstance(min_outcome_coverage_ratio, (int, float))
        or isinstance(min_outcome_coverage_ratio, bool)
        or not (0 <= min_outcome_coverage_ratio <= 1)
    ):
        raise ValueError(
            "min_outcome_coverage_ratio must be None or a number between 0 and 1"
        )

    directory = Path(export_dir)
    validation = validate_training_export(directory)
    manifest: dict[str, Any] = {}
    manifest_error: Optional[str] = None
    try:
        loaded_manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
        if isinstance(loaded_manifest, dict):
            manifest = loaded_manifest
        else:
            manifest_error = "manifest.json root is not an object"
    except Exception as exc:
        manifest_error = str(exc)

    rows: list[dict[str, Any]] = []
    rows_error: Optional[str] = None
    if manifest:
        files = manifest.get("files") if isinstance(manifest.get("files"), dict) else {}
        rows_name = files.get("training_rows") or "training_rows.jsonl"
        rows_path = directory / str(rows_name)
        if rows_path.exists():
            try:
                rows = _read_jsonl_records(rows_path)
            except ValueError as exc:
                rows_error = str(exc)
        else:
            rows_error = f"training rows file missing: {rows_name}"
    else:
        rows_error = manifest_error or "manifest.json missing"

    spawns: list[dict[str, Any]] = []
    if manifest:
        spawn_files = manifest.get("files") if isinstance(manifest.get("files"), dict) else {}
        spawns_name = spawn_files.get("spawn_executions") or "spawn_executions.jsonl"
        spawns_path = directory / str(spawns_name)
        if spawns_path.exists():
            try:
                spawns = _read_jsonl_records(spawns_path)
            except ValueError:
                spawns = []

    split_names = ("train", "validation", "test")
    split_counts: dict[str, int] = {split: 0 for split in split_names}
    unknown_split_rows = 0
    for row in rows:
        split = row.get("split")
        if split in split_counts:
            split_counts[str(split)] += 1
        else:
            unknown_split_rows += 1

    coverage = manifest.get("split_coverage") if isinstance(manifest.get("split_coverage"), dict) else {}
    manifest_min_rows = coverage.get("minimum_rows_per_split")
    if explicit_min_rows_per_split is not None:
        effective_min_rows_per_split = min_rows_per_split
        min_rows_source = "policy_override"
    elif preset_defaults["min_rows_per_split"] is not None:
        effective_min_rows_per_split = min_rows_per_split
        min_rows_source = f"preset:{preset}"
    elif (
        isinstance(manifest_min_rows, int)
        and not isinstance(manifest_min_rows, bool)
        and manifest_min_rows >= 0
    ):
        effective_min_rows_per_split = manifest_min_rows
        min_rows_source = "manifest.split_coverage.minimum_rows_per_split"
    else:
        effective_min_rows_per_split = 1
        min_rows_source = "default"

    threshold_sources = {
        "eligible_rows_minimum": (
            "policy_override" if explicit_min_eligible_rows else f"preset:{preset}"
        ),
        "split_minimum_rows": min_rows_source,
        "samples_per_ability_minimum": (
            "policy_override"
            if explicit_min_samples_per_ability
            else (
                f"preset:{preset}"
                if preset_defaults.get("min_samples_per_ability") is not None
                else None
            )
        ),
        "labeled_outcomes_per_ability_minimum": (
            "policy_override"
            if explicit_min_labeled_outcomes_per_ability
            else (
                f"preset:{preset}"
                if preset_defaults.get("min_labeled_outcomes_per_ability") is not None
                else None
            )
        ),
        "outcome_coverage_ratio_minimum": (
            "policy_override"
            if explicit_min_outcome_coverage_ratio
            else (
                f"preset:{preset}"
                if preset_defaults.get("min_outcome_coverage_ratio") is not None
                else None
            )
        ),
    }
    thresholds = {
        "eligible_rows_minimum": min_eligible_rows,
        "split_minimum_rows": effective_min_rows_per_split,
        "samples_per_ability_minimum": min_samples_per_ability,
        "labeled_outcomes_per_ability_minimum": min_labeled_outcomes_per_ability,
        "outcome_coverage_ratio_minimum": min_outcome_coverage_ratio,
        "sources": threshold_sources,
    }

    leakage = _training_leakage_summary(rows)
    task_leakage = leakage.get("task_input") if isinstance(leakage.get("task_input"), dict) else {}
    prompt_leakage = leakage.get("prompt") if isinstance(leakage.get("prompt"), dict) else {}
    task_clusters = int(task_leakage.get("cross_split_cluster_count") or 0)
    prompt_clusters = int(prompt_leakage.get("cross_split_cluster_count") or 0)
    normalized_leakage = _normalized_leakage_summary(rows)
    normalized_task_leakage = (
        normalized_leakage.get("task_input")
        if isinstance(normalized_leakage.get("task_input"), dict)
        else {}
    )
    normalized_prompt_leakage = (
        normalized_leakage.get("prompt")
        if isinstance(normalized_leakage.get("prompt"), dict)
        else {}
    )
    normalized_task_clusters = int(
        normalized_task_leakage.get("cross_split_cluster_count") or 0
    )
    normalized_prompt_clusters = int(
        normalized_prompt_leakage.get("cross_split_cluster_count") or 0
    )
    leakage_block = _readiness_leakage_summary(leakage, normalized_leakage)
    label_coverage = _build_label_coverage(rows)
    split_audit = _build_split_audit(manifest, rows, spawns, leakage_block)
    fidelity_summary = _training_row_fidelity_summary(rows)
    fidelity_complete = (
        fidelity_summary["rows_with_fidelity"] == len(rows)
        and fidelity_summary["rows_with_any_truncation"] == 0
        and fidelity_summary["turns_omitted"] == 0
        and fidelity_summary["evidence_items_omitted"] == 0
    )

    missing_message_keys = [
        str(row.get("sample_key") or "")
        for row in rows
        if _training_row_messages(row) is None
    ]
    missing_ability_keys: list[str] = []
    ability_version_counts: dict[str, int] = {}
    distinct_abilities: set[str] = set()
    for row in rows:
        ability = row.get("ability") if isinstance(row.get("ability"), dict) else {}
        ability_id = ability.get("ability_id")
        version = ability.get("version")
        if isinstance(ability_id, str) and ability_id and isinstance(version, str) and version:
            key = f"{ability_id}@{version}"
            ability_version_counts[key] = ability_version_counts.get(key, 0) + 1
            distinct_abilities.add(ability_id)
        else:
            missing_ability_keys.append(str(row.get("sample_key") or ""))

    outcome_status_counts: dict[str, int] = {}
    rows_with_tokens = 0
    rows_with_cost = 0
    rows_with_latency = 0
    for row in rows:
        sample = row.get("training_sample") if isinstance(row.get("training_sample"), dict) else {}
        outcome_status = sample.get("outcome_status")
        outcome_key = str(outcome_status) if outcome_status is not None else "unknown"
        outcome_status_counts[outcome_key] = outcome_status_counts.get(outcome_key, 0) + 1
        signals = row.get("signals") if isinstance(row.get("signals"), dict) else {}
        if signals.get("tokens") is not None:
            rows_with_tokens += 1
        if signals.get("cost") is not None:
            rows_with_cost += 1
        if signals.get("latency_ms") is not None:
            rows_with_latency += 1

    checks: list[dict[str, Any]] = []

    def add_check(
        name: str,
        category: str,
        passed: bool,
        detail: Any,
        *,
        blocker: bool = True,
    ) -> None:
        checks.append(
            {
                "name": name,
                "category": category,
                "severity": "blocker" if blocker else "informational",
                "passed": bool(passed),
                "detail": detail,
            }
        )

    add_check(
        "export_valid",
        "contract",
        bool(validation.get("valid")),
        {
            "valid": bool(validation.get("valid")),
            "failed_checks": validation.get("failed_checks") or [],
            "warnings": validation.get("warnings") or [],
        },
    )
    add_check(
        "eligible_rows_minimum",
        "volume",
        len(rows) >= min_eligible_rows,
        {
            "eligible_rows": len(rows),
            "minimum": min_eligible_rows,
            "shortfall": max(0, min_eligible_rows - len(rows)),
        },
    )
    split_details = {
        split: {
            "eligible_rows": split_counts.get(split, 0),
            "minimum": effective_min_rows_per_split,
            "shortfall": max(0, effective_min_rows_per_split - split_counts.get(split, 0)),
            "status": (
                "ok"
                if split_counts.get(split, 0) >= effective_min_rows_per_split
                else ("empty" if split_counts.get(split, 0) == 0 else "below_minimum")
            ),
        }
        for split in split_names
    }
    add_check(
        "split_minimum_rows",
        "split",
        all(
            split_counts.get(split, 0) >= effective_min_rows_per_split
            for split in split_names
        ),
        {
            "minimum_rows_per_split": effective_min_rows_per_split,
            "source": min_rows_source,
            "splits": split_details,
            "unknown_split_rows": unknown_split_rows,
        },
    )
    add_check(
        "cross_split_leakage",
        "leakage",
        task_clusters <= max_cross_split_leakage_clusters
        and prompt_clusters <= max_cross_split_leakage_clusters,
        {
            "max_allowed_clusters": max_cross_split_leakage_clusters,
            "task_input": {
                "cross_split_clusters": task_clusters,
                "cross_split_rows": int(task_leakage.get("cross_split_row_count") or 0),
            },
            "prompt": {
                "cross_split_clusters": prompt_clusters,
                "cross_split_rows": int(prompt_leakage.get("cross_split_row_count") or 0),
            },
        },
    )
    add_check(
        "cross_split_normalized_leakage",
        "leakage",
        normalized_task_clusters <= max_normalized_cross_split_leakage_clusters
        and normalized_prompt_clusters <= max_normalized_cross_split_leakage_clusters,
        {
            "max_allowed_clusters": max_normalized_cross_split_leakage_clusters,
            "normalization": CONTENT_NORMALIZATION_POLICY,
            "task_input": {
                "cross_split_clusters": normalized_task_clusters,
                "cross_split_rows": int(
                    normalized_task_leakage.get("cross_split_row_count") or 0
                ),
            },
            "prompt": {
                "cross_split_clusters": normalized_prompt_clusters,
                "cross_split_rows": int(
                    normalized_prompt_leakage.get("cross_split_row_count") or 0
                ),
            },
            "note": "auxiliary diagnostic alongside exact cross_split_leakage; never rewrites splits",
        },
    )
    add_check(
        "split_assignment_recomputes",
        "split",
        bool(split_audit.get("recomputes")),
        {
            "recomputes": split_audit.get("recomputes"),
            "reason": split_audit.get("reason"),
            "split_seed": split_audit.get("split_seed"),
            "split_basis": split_audit.get("split_basis"),
            "ratios": copy.deepcopy(split_audit.get("ratios")),
            "spawns_checked": split_audit.get("spawns_checked"),
            "rows_checked": split_audit.get("rows_checked"),
            "spawn_mismatch_count": split_audit.get("spawn_mismatch_count"),
            "row_mismatch_count": split_audit.get("row_mismatch_count"),
            "mismatch_count": split_audit.get("mismatch_count"),
            "mismatches": copy.deepcopy(split_audit.get("mismatches") or []),
        },
        blocker=(preset == "production"),
    )
    add_check(
        "messages_well_formed",
        "messages",
        not missing_message_keys,
        {
            "required": bool(require_messages),
            "rows": len(rows),
            "missing_messages": len(missing_message_keys),
            "sample_keys": missing_message_keys[:20],
        },
        blocker=bool(require_messages),
    )
    add_check(
        "fidelity_complete",
        "fidelity",
        fidelity_complete,
        {
            "required": bool(require_fidelity_complete),
            **fidelity_summary,
        },
        blocker=bool(require_fidelity_complete),
    )
    add_check(
        "ability_metadata_complete",
        "ability",
        not missing_ability_keys,
        {
            "required": bool(require_ability_metadata),
            "rows": len(rows),
            "missing_ability_metadata": len(missing_ability_keys),
            "sample_keys": missing_ability_keys[:20],
            "distinct_abilities": len(distinct_abilities),
            "distinct_ability_versions": len(ability_version_counts),
            "by_ability_version": dict(sorted(ability_version_counts.items())),
        },
        blocker=bool(require_ability_metadata),
    )
    samples_per_ability_detail = _ability_threshold_detail(
        label_coverage,
        min_samples_per_ability,
        threshold_sources["samples_per_ability_minimum"],
        field="sample_count",
    )
    add_check(
        "samples_per_ability_minimum",
        "ability",
        (
            True
            if min_samples_per_ability is None
            else all(item["passed"] for item in samples_per_ability_detail["abilities"])
        ),
        samples_per_ability_detail,
        blocker=(min_samples_per_ability is not None),
    )
    labeled_outcomes_per_ability_detail = _ability_threshold_detail(
        label_coverage,
        min_labeled_outcomes_per_ability,
        threshold_sources["labeled_outcomes_per_ability_minimum"],
        field="labeled_outcomes",
    )
    add_check(
        "labeled_outcomes_per_ability_minimum",
        "ability",
        (
            True
            if min_labeled_outcomes_per_ability is None
            else all(
                item["passed"]
                for item in labeled_outcomes_per_ability_detail["abilities"]
            )
        ),
        labeled_outcomes_per_ability_detail,
        blocker=(min_labeled_outcomes_per_ability is not None),
    )
    coverage_ratio = label_coverage.get("outcome_coverage_ratio")
    if min_outcome_coverage_ratio is None:
        coverage_passed = True
    else:
        coverage_passed = bool(
            label_coverage["rows_total"] > 0
            and coverage_ratio is not None
            and coverage_ratio >= min_outcome_coverage_ratio
        )
    add_check(
        "outcome_coverage_below_min",
        "outcome",
        coverage_passed,
        {
            "minimum": min_outcome_coverage_ratio,
            "source": threshold_sources["outcome_coverage_ratio_minimum"],
            "ratio": coverage_ratio,
            "rows_total": label_coverage["rows_total"],
            "rows_with_labeled_outcome": label_coverage["rows_with_labeled_outcome"],
            "rows_unavailable_outcome": label_coverage["rows_unavailable_outcome"],
            "rows_missing_outcome": label_coverage["rows_missing_outcome"],
        },
        blocker=(min_outcome_coverage_ratio is not None),
    )
    add_check(
        "optional_signals_observation",
        "signals",
        True,
        {
            "rows": len(rows),
            "rows_with_tokens": rows_with_tokens,
            "rows_with_cost": rows_with_cost,
            "rows_with_latency_ms": rows_with_latency,
            "note": "tokens/cost/latency are optional harness observations; absence is informational and never blocks readiness",
        },
        blocker=False,
    )

    failed_blockers = [
        check["name"]
        for check in checks
        if check["severity"] == "blocker" and not check["passed"]
    ]
    warnings = [str(item) for item in (validation.get("warnings") or [])]
    if failed_blockers:
        status = "blocked"
    elif warnings:
        status = "ready_with_warnings"
    else:
        status = "ready"

    recommendations: list[str] = []
    recommendation_map = {
        "export_valid": "fix export validation failures first (validate-export) before attempting training consumption",
        "eligible_rows_minimum": "collect more eligible single-ability complete rows; do not fabricate or relax eligibility silently",
        "split_minimum_rows": "expand sample volume or review split ratios/seed; splits are never auto-rewritten or padded",
        "cross_split_leakage": "re-export with split_basis=prompt or split_basis=task_input (or review conflicting groups) so duplicate content does not cross splits; leakage is never auto-repaired",
        "cross_split_normalized_leakage": "normalized (NFKC/casefold/whitespace) variants leak across splits; review split_basis/seed or clean inputs; splits are never auto-rewritten by normalized diagnostics",
        "messages_well_formed": "re-export with a contract that emits well-formed training_rows[].messages; legacy rows cannot be SFT-packed without them",
        "fidelity_complete": "re-export with sufficient transcript/evidence limits or keep truncated observations excluded; omitted counts are never hidden",
        "ability_metadata_complete": "ensure training rows carry complete ability_id/version metadata (snapshot + lineage) before training",
        "split_assignment_recomputes": "re-export with the recorded split seed/basis so every spawn/row split recomputes; readiness never rewrites splits",
        "samples_per_ability_minimum": "collect more eligible rows per ability key; do not pad or duplicate samples",
        "labeled_outcomes_per_ability_minimum": "collect more rows with observed passed/failed outcomes per ability; unavailable/missing outcomes are never estimated or converted",
        "outcome_coverage_below_min": "increase outcome coverage with observed passed/failed outcomes; unavailable/missing outcomes are never backfilled",
    }
    for blocker in failed_blockers:
        text = recommendation_map.get(blocker)
        if text and text not in recommendations:
            recommendations.append(text)

    return {
        "schema": TRAINING_READINESS_SCHEMA,
        "policy": {
            "schema_version": "training-readiness.v1",
            "preset": preset,
            "preset_defaults": copy.deepcopy(preset_defaults),
            "min_eligible_rows": min_eligible_rows,
            "min_rows_per_split": effective_min_rows_per_split,
            "min_rows_per_split_source": min_rows_source,
            "max_cross_split_leakage_clusters": max_cross_split_leakage_clusters,
            "max_normalized_cross_split_leakage_clusters": max_normalized_cross_split_leakage_clusters,
            "require_messages": bool(require_messages),
            "require_fidelity_complete": bool(require_fidelity_complete),
            "require_ability_metadata": bool(require_ability_metadata),
            "tokens_cost_latency": "optional informational signals; never blockers",
            "min_samples_per_ability": min_samples_per_ability,
            "min_labeled_outcomes_per_ability": min_labeled_outcomes_per_ability,
            "min_outcome_coverage_ratio": min_outcome_coverage_ratio,
            "split_seed": split_audit.get("split_seed"),
            "split_basis": split_audit.get("split_basis"),
            "thresholds": copy.deepcopy(thresholds),
        },
        "export_dir": str(directory),
        "dataset_id": manifest.get("dataset_id"),
        "generated_at": manifest.get("generated_at"),
        "status": status,
        "ready": status != "blocked",
        "blocked": status == "blocked",
        "failed_blockers": failed_blockers,
        "warnings": warnings,
        "validation": {
            "valid": bool(validation.get("valid")),
            "failed_checks": validation.get("failed_checks") or [],
            "warnings": warnings,
        },
        "checks": checks,
        "summary": {
            "eligible_rows": len(rows),
            "by_split": dict(split_counts),
            "distinct_abilities": len(distinct_abilities),
            "distinct_ability_versions": len(ability_version_counts),
            "by_ability_version": dict(sorted(ability_version_counts.items())),
            "outcome_status_counts": dict(sorted(outcome_status_counts.items())),
            "leakage": copy.deepcopy(leakage_block),
            "fidelity": fidelity_summary,
            "signals": {
                "rows_with_tokens": rows_with_tokens,
                "rows_with_cost": rows_with_cost,
                "rows_with_latency_ms": rows_with_latency,
            },
        },
        "label_coverage": label_coverage,
        "split_audit": split_audit,
        "errors": [error for error in (manifest_error, rows_error) if error],
        "recommendations": recommendations,
    }


def build_training_artifact_index(root_dir: str | Path) -> dict[str, Any]:
    """Scan a directory of export/package artifacts and build a deterministic lineage/readiness index."""
    root = Path(root_dir)
    if not root.exists() or not root.is_dir():
        raise ValueError(f"artifact root is not a directory: {root}")
    exports: list[dict[str, Any]] = []
    packages: list[dict[str, Any]] = []
    for child in sorted(root.iterdir(), key=lambda p: p.name):
        if not child.is_dir():
            continue
        manifest_path = child / "manifest.json"
        package_manifest_path = child / "package_manifest.json"
        if manifest_path.exists():
            try:
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            except Exception:
                continue
            if not isinstance(manifest, dict) or manifest.get("schema") != TRAINING_MANIFEST_SCHEMA:
                continue
            report = assess_training_readiness(child)
            counts = manifest.get("counts") if isinstance(manifest.get("counts"), dict) else {}
            versioning = (
                manifest.get("dataset_versioning")
                if isinstance(manifest.get("dataset_versioning"), dict)
                else {}
            )
            split_manifest = (
                manifest.get("split_manifest")
                if isinstance(manifest.get("split_manifest"), dict)
                else {}
            )
            contract = (
                manifest.get("contract_version")
                if isinstance(manifest.get("contract_version"), dict)
                else {}
            )
            exports.append(
                {
                    "dir": child.name,
                    "dataset_id": manifest.get("dataset_id"),
                    "export_contract": contract.get("export_contract"),
                    "export_mode": versioning.get("export_mode"),
                    "parent_dataset_id": versioning.get("parent_dataset_id"),
                    "merged_from": copy.deepcopy(versioning.get("merged_from"))
                    if versioning.get("merged_from") is not None
                    else None,
                    "generated_at": manifest.get("generated_at"),
                    "split_basis": split_manifest.get("basis")
                    or ("group_key" if split_manifest else None),
                    "split_seed": split_manifest.get("seed"),
                    "counts": {
                        "training_rows": counts.get("training_rows"),
                        "spawn_executions": counts.get("spawn_executions"),
                        "records": counts.get("records"),
                    },
                    "manifest_sha256": hashlib.sha256(manifest_path.read_bytes()).hexdigest(),
                    "readiness": {
                        "status": report.get("status"),
                        "ready": bool(report.get("ready")),
                        "blocked": bool(report.get("blocked")),
                        "preset": (report.get("policy") or {}).get("preset"),
                        "failed_blockers": list(report.get("failed_blockers") or []),
                        "warnings_count": len(report.get("warnings") or []),
                    },
                }
            )
        elif package_manifest_path.exists():
            try:
                manifest = json.loads(package_manifest_path.read_text(encoding="utf-8"))
            except Exception:
                continue
            if not isinstance(manifest, dict) or manifest.get("schema") != TRAINING_PACKAGE_SCHEMA:
                continue
            validation = validate_training_package(child)
            source = (
                manifest.get("source")
                if isinstance(manifest.get("source"), dict)
                else {}
            )
            counts = manifest.get("counts") if isinstance(manifest.get("counts"), dict) else {}
            files = manifest.get("files") if isinstance(manifest.get("files"), dict) else {}
            readiness_block = (
                manifest.get("readiness")
                if isinstance(manifest.get("readiness"), dict)
                else None
            )
            packages.append(
                {
                    "dir": child.name,
                    "package_id": manifest.get("package_id"),
                    "source_dataset_id": source.get("dataset_id"),
                    "source_manifest_digest": source.get("manifest_digest"),
                    "source_generated_at": source.get("generated_at"),
                    "counts": {
                        "total_rows": counts.get("total_rows"),
                        "by_split": copy.deepcopy(counts.get("by_split") or {}),
                    },
                    "files_count": len(files),
                    "has_agentic_projection": any(
                        isinstance(path, str) and path.startswith("agentic/")
                        for path in files
                    ),
                    "readiness": {
                        "status": readiness_block.get("status"),
                        "ready": bool(readiness_block.get("ready")),
                        "failed_blockers": list(
                            readiness_block.get("failed_blockers") or []
                        ),
                        "source": "package_manifest.readiness",
                    }
                    if readiness_block is not None
                    else None,
                    "package_manifest_sha256": hashlib.sha256(
                        package_manifest_path.read_bytes()
                    ).hexdigest(),
                    "validation": {
                        "valid": bool(validation.get("valid")),
                        "failed_checks": list(validation.get("failed_checks") or []),
                        "warnings_count": len(validation.get("warnings") or []),
                    },
                }
            )

    def _export_sort_key(entry: dict[str, Any]) -> tuple[str, str, str]:
        return (
            str(entry.get("generated_at") or ""),
            str(entry.get("dataset_id") or ""),
            str(entry.get("dir") or ""),
        )

    exports.sort(key=_export_sort_key)
    package_sort_key = lambda entry: (
        str(entry.get("source_generated_at") or ""),
        str(entry.get("package_id") or ""),
        str(entry.get("dir") or ""),
    )
    packages.sort(key=package_sort_key)
    export_by_id = {
        str(entry["dataset_id"]): entry
        for entry in exports
        if entry.get("dataset_id")
    }
    lineage: list[dict[str, Any]] = []
    for entry in exports:
        dataset_id = entry.get("dataset_id")
        parent_id = entry.get("parent_dataset_id")
        if parent_id:
            lineage.append(
                {
                    "type": "incremental_parent",
                    "from_dataset_id": parent_id,
                    "from_dir": (export_by_id.get(str(parent_id)) or {}).get("dir"),
                    "to_dataset_id": dataset_id,
                    "to_dir": entry.get("dir"),
                }
            )
        merged_from = entry.get("merged_from")
        if isinstance(merged_from, list):
            for source_id in merged_from:
                lineage.append(
                    {
                        "type": "merged_from",
                        "from_dataset_id": source_id,
                        "from_dir": (export_by_id.get(str(source_id)) or {}).get("dir"),
                        "to_dataset_id": dataset_id,
                        "to_dir": entry.get("dir"),
                    }
                )
    for entry in packages:
        source_id = entry.get("source_dataset_id")
        lineage.append(
            {
                "type": "packaged_from",
                "from_dataset_id": source_id,
                "from_dir": (export_by_id.get(str(source_id)) or {}).get("dir"),
                "to_package_id": entry.get("package_id"),
                "to_dir": entry.get("dir"),
            }
        )
        source_entry = export_by_id.get(str(source_id)) if source_id else None
        if source_entry is not None:
            entry["source_readiness"] = copy.deepcopy(source_entry.get("readiness"))
        else:
            entry["source_readiness"] = copy.deepcopy(entry.get("readiness"))
    status_counts: dict[str, int] = {}
    for entry in exports:
        status = str((entry.get("readiness") or {}).get("status") or "unknown")
        status_counts[status] = status_counts.get(status, 0) + 1
    ready_exports = [
        entry
        for entry in exports
        if (entry.get("readiness") or {}).get("ready") is True
    ]
    latest_ready_export = (
        {
            "dataset_id": ready_exports[-1].get("dataset_id"),
            "dir": ready_exports[-1].get("dir"),
            "status": (ready_exports[-1].get("readiness") or {}).get("status"),
            "generated_at": ready_exports[-1].get("generated_at"),
        }
        if ready_exports
        else None
    )
    ready_packages = [
        entry
        for entry in packages
        if (entry.get("validation") or {}).get("valid") is True
        and (entry.get("source_readiness") or {}).get("ready") is True
    ]
    latest_ready_package = (
        {
            "package_id": ready_packages[-1].get("package_id"),
            "dir": ready_packages[-1].get("dir"),
            "source_dataset_id": ready_packages[-1].get("source_dataset_id"),
            "source_status": (ready_packages[-1].get("source_readiness") or {}).get(
                "status"
            ),
            "source_generated_at": ready_packages[-1].get("source_generated_at"),
        }
        if ready_packages
        else None
    )
    orphan_packages = [
        entry.get("package_id")
        for entry in packages
        if entry.get("source_dataset_id")
        and str(entry.get("source_dataset_id")) not in export_by_id
    ]
    return {
        "schema": TRAINING_ARTIFACT_INDEX_SCHEMA,
        "policy": TRAINING_ARTIFACT_INDEX_POLICY,
        "root": str(root),
        "exports": exports,
        "packages": packages,
        "lineage": lineage,
        "summary": {
            "export_count": len(exports),
            "package_count": len(packages),
            "by_readiness_status": dict(sorted(status_counts.items())),
            "latest_export": (
                {
                    "dataset_id": exports[-1].get("dataset_id"),
                    "dir": exports[-1].get("dir"),
                    "status": (exports[-1].get("readiness") or {}).get("status"),
                    "generated_at": exports[-1].get("generated_at"),
                }
                if exports
                else None
            ),
            "latest_ready_export": latest_ready_export,
            "latest_ready_package": latest_ready_package,
            "orphan_packages": orphan_packages,
        },
    }


__all__ = [
    "DEFAULT_QUALITY_STATUSES",
    "DOMAIN_ABILITIES",
    "DECISION_RECORD_SCHEMA",
    "DECISION_SUMMARY_SCHEMA",
    "ABILITY_SNAPSHOT_RECORD_SCHEMA",
    "ABILITY_LINEAGE_RECORD_SCHEMA",
    "SPAWN_EXECUTION_RECORD_SCHEMA",
    "TRAINING_MANIFEST_SCHEMA",
    "TRAINING_RECORD_SCHEMA",
    "TRAINING_ROW_SCHEMA",
    "TRAINING_VALIDATION_SCHEMA",
    "SPLIT_COVERAGE_SCHEMA",
    "TRAINING_PACKAGE_SCHEMA",
    "TRAINING_PACKAGE_VALIDATION_SCHEMA",
    "TRAINING_READINESS_SCHEMA",
    "TRAINING_READINESS_PRESETS",
    "TRAINING_LENGTH_PROFILE_SCHEMA",
    "TRAINING_NORMALIZED_LEAKAGE_SCHEMA",
    "TRAINING_AGENTIC_ROW_SCHEMA",
    "TRAINING_ARTIFACT_INDEX_SCHEMA",
    "build_training_dataset",
    "write_training_dataset",
    "validate_training_export",
    "merge_training_exports",
    "diff_training_exports",
    "build_training_package",
    "validate_training_package",
    "assess_training_readiness",
    "build_training_artifact_index",
]
