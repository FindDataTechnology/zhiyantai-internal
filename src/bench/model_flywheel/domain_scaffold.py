"""Catalog-driven domain pack scaffolding and coverage audit for the model flywheel.

The long-term shape is:

* ``domains/flywheel-catalog.yaml`` maps the canonical domain portfolio (same
  17 domains as the domain-pattern map) to a pattern, solution line, solution
  pack and primary spawn-outcome decision point;
* ``scaffold_catalog`` turns real ability snapshots + pattern-specific decision
  point templates into a valid ``domain_pack.v1`` YAML + README for a new
  domain (no invented abilities: every ability/digest comes from a snapshot);
* ``audit_coverage`` joins the catalog, packs and real export directories into
  an explicit coverage matrix: what is scaffolded, what has real labeled
  observations, and what is still blocked by the data gate.

Both operations are pure/local: no database, no network, no fabricated rows.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Sequence

import yaml

from .contracts import (
    DOMAIN_PACK_SCHEMA,
    ModelFlywheelContractError,
    validate_domain_pack,
)
from .legal_exporter import (
    DEFAULT_SPLIT_SEED,
    ModelFlywheelExportError,
    assign_splits,
    build_dataset_manifest,
    file_sha256,
    load_domain_pack,
    read_jsonl,
)
from .spawn_exporter import build_spawn_traces
from .verifiers import is_verifier_implemented

CATALOG_SCHEMA = "domain_flywheel_catalog.v1"
COVERAGE_SCHEMA = "domain_flywheel_coverage.v1"
SCAFFOLD_SUMMARY_SCHEMA = "model_flywheel_scaffold_summary.v1"
PACK_SYNC_SCHEMA = "model_flywheel_pack_sync.v1"
PATTERN_NAMES = (
    "analysis-workbench",
    "retrieval-catalog",
    "transaction-fulfillment",
    "execution-tooling",
    "surface-entry",
)
PRIORITIES = {"high", "normal"}

# ---------------------------------------------------------------------------
# Pattern-level decision point / verifier / policy templates.
# These are the "how a domain of this solution pattern should be evaluated"
# defaults; domain packs only supply their real abilities and labels.
# ---------------------------------------------------------------------------

PATTERN_SPECS: dict[str, dict[str, Any]] = {
    "analysis-workbench": {
        "label": "分析决策型",
        "sensitivity": "high",
        "license_policy": (
            "仅使用仓内授权数据、可复核来源数据与客户租户内授权数据；禁止把客户私有分析结论或数据"
            "跨租户混入公共训练集；引用第三方数据需遵守许可证并保留口径与期数。"
        ),
        "extra_ground_truth_rule": "数值、指标与比较结论必须能由确定性工具或可复现脚本复核；不得用回测收益、模型自述或未复核弱标签替代真值。",
        "verifiers": [
            {
                "id": "analysis-evidence-completeness",
                "kind": "schema",
                "description": "分析结论必须附口径、证据引用、计算或推断依据与风险/边界说明；缺失关键证据不得判 pass。",
            },
            {
                "id": "analysis-reproducible-calculation",
                "kind": "rule",
                "description": "数值、指标与比较结论必须能由确定性工具或可复现脚本复核，缺数据或权限时须显式中止。",
            },
            {
                "id": "leakage-precheck-context",
                "kind": "leakage_check",
                "description": "检查标签、评审结论与 reasoning 未进入决策前 context 或训练特征。",
            },
        ],
        "secondary": {
            "suffix": "analysis_claim_verdict",
            "title": "分析结论可复核性判定",
            "question": "给定{title}领域的分析对象、口径、证据与结论，该分析结论是否满足证据充分、计算可复现与边界披露要求（pass/fail）？",
            "feature_groups": [
                "analysis_object",
                "metrics_and_definitions",
                "evidence_refs",
                "calculation_refs",
                "conclusion",
                "risk_disclosure",
            ],
            "model_family": "llm_lora",
            "slices": ["analysis_object_type", "data_vintage"],
            "point_in_time": False,
        },
    },
    "retrieval-catalog": {
        "label": "检索目录型",
        "sensitivity": "high",
        "license_policy": (
            "仅使用仓内授权或已过许可闸门的目录/语料与客户租户内授权数据；逐条保留来源、许可层与"
            "采集时间；禁商用、仅卡片或未授权正文不得当作可商用全文；禁止绕权获取或使用影子图书馆"
            "内容，禁止跨租户混入公共训练集。"
        ),
        "extra_ground_truth_rule": "检索/推荐结论必须能回溯到真实目录条目或来源记录，并保留许可层、来源与采集时间；无结果、源不可用或部分覆盖必须显式降级。",
        "verifiers": [
            {
                "id": "retrieval-grounding-check",
                "kind": "evidence",
                "description": "每条答案或结论必须引用真实可回访的目录条目或来源记录，无依据不得判 pass。",
            },
            {
                "id": "catalog-license-policy",
                "kind": "rule",
                "description": "条目使用方式必须符合其许可层与限制；禁商用、仅卡片或未授权正文不得当作可商用全文。",
            },
            {
                "id": "source-freshness-check",
                "kind": "rule",
                "description": "结果必须带来源与采集/更新时间口径；源不可用、部分覆盖或无结果须显式降级，不得伪造覆盖。",
            },
        ],
        "secondary": {
            "suffix": "retrieval_grounding_verdict",
            "title": "检索结果与来源许可合规判定",
            "question": "给定{title}场景的查询、返回条目、许可层与来源时间，检索结果是否相关、可追溯且使用方式符合许可（pass/fail）？",
            "feature_groups": ["query", "returned_items", "provenance", "license_tier", "freshness", "coverage"],
            "model_family": "hybrid",
            "slices": ["license_tier", "source_channel", "query_language"],
            "point_in_time": False,
        },
    },
    "transaction-fulfillment": {
        "label": "交易履约型",
        "sensitivity": "high",
        "license_policy": (
            "仅使用仓内授权数据、沙箱/回执证据与客户租户内授权数据；客户账本、交易与对账数据必须"
            "租户隔离，禁止跨租户混入公共训练集；真实资金或权益数据仅在授权范围内用于评估。"
        ),
        "extra_ground_truth_rule": "状态迁移、金额/数量与对账结果必须与外部回执及账本记录一致；必须按账期/实体分组切分并检查 point-in-time，不允许跳过不可逆点或重复入账。",
        "verifiers": [
            {
                "id": "transaction-state-transition-check",
                "kind": "rule",
                "description": "状态迁移必须符合声明的状态机与审批条件，不允许跳过不可逆点或重复入账。",
            },
            {
                "id": "ledger-reconciliation-check",
                "kind": "rule",
                "description": "金额、数量、分录与外部回执必须可对账，差异与未达账项显式记录。",
            },
            {
                "id": "transaction-idempotency-evidence",
                "kind": "evidence",
                "description": "留存幂等键、外部回执、账本记录与对账证据，缺失证据不得判 pass。",
            },
        ],
        "secondary": {
            "suffix": "transaction_reconciliation_verdict",
            "title": "交易/账本与对账处置判定",
            "question": "给定{title}场景的实体状态、外部回执与账本/对账差异，该次处置是否满足状态机、幂等与对账要求（pass/fail）？",
            "feature_groups": [
                "entity_state",
                "event",
                "idempotency_key",
                "external_receipts",
                "ledger_entries",
                "reconciliation_diff",
            ],
            "model_family": "rules",
            "slices": ["transaction_type", "ledger_entity", "period"],
            "point_in_time": True,
        },
    },
    "execution-tooling": {
        "label": "执行工具型",
        "sensitivity": "medium",
        "license_policy": (
            "仅使用仓内授权素材、平台产出的许可清晰产物与客户租户内授权数据；第三方素材、字体、"
            "音乐与模型输出需遵守许可证；客户私有素材不得跨租户混入公共训练集。"
        ),
        "extra_ground_truth_rule": "产物验收必须基于真实执行回执与可检查产物，空产物、缺件或越权执行不得判 pass；失败/重试/接管路径须有回执证据。",
        "verifiers": [
            {
                "id": "artifact-acceptance-check",
                "kind": "schema",
                "description": "产物必须存在且满足声明的格式、完整性与验收标准；空产物或缺件不得判 pass。",
            },
            {
                "id": "execution-receipt-evidence",
                "kind": "evidence",
                "description": "留存执行回执（状态、耗时、错误码、产物引用）与权限/配额记录。",
            },
            {
                "id": "permission-quota-check",
                "kind": "rule",
                "description": "执行必须符合权限边界、沙箱约束与配额限制，越权或超配额不得判 pass。",
            },
        ],
        "secondary": {
            "suffix": "artifact_acceptance_verdict",
            "title": "执行产物验收判定",
            "question": "给定{title}场景的任务要求、执行回执与产物，该次执行产物是否达到验收标准（pass/fail）？",
            "feature_groups": ["task_spec", "artifact_manifest", "execution_receipt", "verifier_results"],
            "model_family": "hybrid",
            "slices": ["artifact_type", "harness", "execution_environment"],
            "point_in_time": False,
        },
    },
    "surface-entry": {
        "label": "展示入口型",
        "sensitivity": "medium",
        "license_policy": (
            "仅使用仓内公开文案、可达入口元数据与客户授权数据；不得把未上线计划或内部链接当作已"
            "交付事实；客户私有数据不得混入公共训练集。"
        ),
        "extra_ground_truth_rule": "入口/外链与能力清单必须真实可达且口径一致，带 as-of 与证据；不得把计划、未验证能力或占位链接写成已实现。",
        "verifiers": [
            {
                "id": "entry-link-reachability",
                "kind": "rule",
                "description": "入口页、外链与能力入口必须真实可达，不可达须显式标注，不得以占位链接冒充已交付。",
            },
            {
                "id": "copy-consistency-check",
                "kind": "rule",
                "description": "对外文案、能力清单与状态口径一致，不把计划或未验证能力写成已实现；发现不一致不得判 pass。",
            },
            {
                "id": "public-claims-evidence",
                "kind": "evidence",
                "description": "对外口径中的数字、链接与状态必须有仓内或线上证据，并带 as-of 时间。",
            },
        ],
        "secondary": {
            "suffix": "entry_consistency_verdict",
            "title": "入口展示与对外口径一致性判定",
            "question": "给定{title}场景的入口页、能力清单、链接状态与对外口径，该展示入口是否真实、可达且口径一致（pass/fail）？",
            "feature_groups": ["entry_url", "capability_list", "link_status", "copy_claims", "as_of"],
            "model_family": "rules",
            "slices": ["locale", "capability_state"],
            "point_in_time": False,
        },
    },
}

_SHARED_VERIFIERS = [
    {
        "id": "spawn-execution-outcome",
        "kind": "runtime",
        "description": "读取 FACET spawn execution 的真实 outcome.status 与 work_verdict，排除 unavailable/pending。",
    },
    {
        "id": "facet-spawn-outcome-evidence",
        "kind": "evidence",
        "description": "通过 spawn_execution/task 证据引用回溯真实验收记录。",
    },
]

_CATALOG_ENTRY_REQUIRED = [
    "domain_id",
    "title",
    "line",
    "pattern",
    "priority",
    "solution_pack",
    "snapshot_domains",
    "primary_decision_point",
]


def _now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _pattern_name(pattern_ref: str) -> str:
    return str(pattern_ref).split("@", 1)[0]


def _require_str(obj: dict[str, Any], field: str, code: str = "INVALID_CATALOG") -> str:
    value = obj.get(field)
    if not isinstance(value, str) or not value.strip():
        raise ModelFlywheelExportError(code, f"{field} must be a non-empty string")
    return value


def _require_str_list(obj: dict[str, Any], field: str, *, nonempty: bool = True) -> list[str]:
    value = obj.get(field)
    if not isinstance(value, list) or (nonempty and not value):
        raise ModelFlywheelExportError("INVALID_CATALOG", f"{field} must be a non-empty array")
    for idx, item in enumerate(value):
        if not isinstance(item, str) or not item.strip():
            raise ModelFlywheelExportError("INVALID_CATALOG", f"{field}[{idx}] must be a non-empty string")
    return value


def validate_flywheel_catalog(catalog: Any) -> dict[str, Any]:
    if not isinstance(catalog, dict):
        raise ModelFlywheelExportError("INVALID_CATALOG", "catalog must be a YAML object")
    if catalog.get("schema") != CATALOG_SCHEMA:
        raise ModelFlywheelExportError("INVALID_CATALOG", f"schema must be {CATALOG_SCHEMA!r}")
    _require_str(catalog, "version")
    _require_str(catalog, "updated_at")
    domains = catalog.get("domains")
    if not isinstance(domains, list) or not domains:
        raise ModelFlywheelExportError("INVALID_CATALOG", "domains must be a non-empty array")
    seen: set[str] = set()
    for idx, raw in enumerate(domains):
        if not isinstance(raw, dict):
            raise ModelFlywheelExportError("INVALID_CATALOG", f"domains[{idx}] must be an object")
        missing = [field for field in _CATALOG_ENTRY_REQUIRED if field not in raw]
        if missing:
            raise ModelFlywheelExportError("INVALID_CATALOG", f"domains[{idx}] missing keys: {missing}")
        domain_id = _require_str(raw, "domain_id")
        if domain_id in seen:
            raise ModelFlywheelExportError("INVALID_CATALOG", f"duplicate domain_id {domain_id!r}")
        seen.add(domain_id)
        _require_str(raw, "title")
        _require_str(raw, "line")
        pattern = _require_str(raw, "pattern")
        if _pattern_name(pattern) not in PATTERN_NAMES:
            raise ModelFlywheelExportError("INVALID_CATALOG", f"domains[{idx}].pattern unknown pattern {pattern!r}")
        if raw.get("priority") not in PRIORITIES:
            raise ModelFlywheelExportError("INVALID_CATALOG", f"domains[{idx}].priority must be one of {sorted(PRIORITIES)}")
        _require_str(raw, "solution_pack")
        _require_str(raw, "primary_decision_point")
        _require_str_list(raw, "snapshot_domains")
        extra = raw.get("extra_abilities", [])
        if not isinstance(extra, list) or any(not isinstance(a, str) or not a.strip() for a in extra):
            raise ModelFlywheelExportError("INVALID_CATALOG", f"domains[{idx}].extra_abilities must be an array of strings")
        related = raw.get("related_packs", [])
        if not isinstance(related, list) or any(not isinstance(a, str) or not a.strip() for a in related):
            raise ModelFlywheelExportError("INVALID_CATALOG", f"domains[{idx}].related_packs must be an array of strings")
    return catalog


def load_flywheel_catalog(path: Path | str) -> dict[str, Any]:
    path = Path(path)
    if not path.exists():
        raise ModelFlywheelExportError("CATALOG_MISSING", f"missing catalog {path}")
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise ModelFlywheelExportError("INVALID_CATALOG", f"catalog YAML parse failed: {exc}") from exc
    return validate_flywheel_catalog(raw)


def _snapshot_stamp(snapshot: dict[str, Any]) -> str:
    return str(snapshot.get("published_at") or snapshot.get("published_at_ms") or "")


def latest_ability_snapshots(rows: Iterable[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Latest snapshot per ability_id (published_at latest, later row wins ties)."""
    latest: dict[str, dict[str, Any]] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        ability_id = str(row.get("ability_id") or "").strip()
        if not ability_id:
            continue
        previous = latest.get(ability_id)
        if previous is None or _snapshot_stamp(row) >= _snapshot_stamp(previous):
            latest[ability_id] = row
    return latest


def _validated_ability(snapshot: dict[str, Any]) -> dict[str, str]:
    ability_id = str(snapshot.get("ability_id") or "").strip()
    version = str(snapshot.get("version") or "").strip()
    digest = str(snapshot.get("digest") or "").strip()
    name = str(snapshot.get("name") or "").strip()
    if not ability_id or not version or not digest or not name:
        raise ModelFlywheelExportError(
            "INVALID_SNAPSHOT",
            f"snapshot for {ability_id or '<unknown>'} requires ability_id/version/digest/name",
        )
    description = str(snapshot.get("description") or "").strip() or f"使用 {name} 执行领域任务并产出可验收结果。"
    return {
        "ability_id": ability_id,
        "version": version,
        "digest": digest,
        "name": name,
        "description": description,
    }


def select_domain_abilities(latest: dict[str, dict[str, Any]], entry: dict[str, Any]) -> list[dict[str, str]]:
    """Select real snapshot abilities for a catalog entry (own domain + explicit extra)."""
    domains = set(entry["snapshot_domains"])
    selected: dict[str, dict[str, Any]] = {
        ability_id: snapshot
        for ability_id, snapshot in latest.items()
        if snapshot.get("domain") in domains
    }
    for ability_id in entry.get("extra_abilities", []):
        snapshot = latest.get(ability_id)
        if snapshot is None:
            raise ModelFlywheelExportError(
                "ABILITY_SNAPSHOT_MISSING",
                f"catalog extra ability {ability_id!r} for {entry['domain_id']!r} not found in snapshots",
            )
        selected[ability_id] = snapshot
    if not selected:
        raise ModelFlywheelExportError(
            "NO_ABILITIES_FOR_DOMAIN",
            f"no ability snapshots found for domain {entry['domain_id']!r} (snapshot domains={sorted(domains)})",
        )
    abilities = [_validated_ability(selected[ability_id]) for ability_id in sorted(selected)]
    return abilities


def build_domain_pack(
    entry: dict[str, Any],
    abilities: list[dict[str, str]],
    *,
    catalog: dict[str, Any],
    snapshot_label: str,
    updated_at: str | None = None,
) -> dict[str, Any]:
    """Build a valid domain_pack.v1 from real abilities + pattern template."""
    domain_id = entry["domain_id"]
    title = entry["title"]
    pattern_ref = entry["pattern"]
    pattern_name = _pattern_name(pattern_ref)
    spec = PATTERN_SPECS[pattern_name]
    secondary = spec["secondary"]
    primary_id = entry["primary_decision_point"]
    secondary_id = f"{domain_id}.{secondary['suffix']}"
    if primary_id == secondary_id:
        raise ModelFlywheelExportError("INVALID_CATALOG", "primary and secondary decision point ids collide")

    shared_verifiers = [dict(v) for v in _SHARED_VERIFIERS]
    pattern_verifiers = [dict(v) for v in spec["verifiers"]]
    pattern_verifier_ids = [v["id"] for v in pattern_verifiers]

    secondary_instrumentation = (
        "active" if all(is_verifier_implemented(vid) for vid in pattern_verifier_ids) else "planned"
    )

    point_in_time = bool(secondary.get("point_in_time"))
    secondary_release_gate: dict[str, bool] = {
        "require_frozen_held_out": True,
        "require_calibration": True,
        "require_abstain_policy": True,
    }
    primary_release_gate: dict[str, bool] = {
        "require_frozen_held_out": True,
        "require_candidate_sets": True,
        "require_calibration": True,
    }
    if point_in_time:
        secondary_release_gate["require_point_in_time_split"] = True
        primary_release_gate["require_point_in_time_split"] = True

    label_sources = ["human", "ai_reviewer", "machine_self_eval", "facet.work_record.work_verdict"]
    team = secondary["model_family"]  # planned semantic decision point model family
    if team == "llm_lora":
        secondary_training_ref = "planned:scripts/finetune/train_sft.py"
        secondary_recipe_desc = "规划中的领域 LoRA 配方；待真实标注数据达到门禁并冻结 held-out 后再接入训练与评测。"
    elif team == "hybrid":
        secondary_training_ref = "planned:hybrid-verifiers-and-model"
        secondary_recipe_desc = "规划中的规则校验 + 模型混合配方；先用确定性验证器兜底，待真实标注数据达到门禁后再训练模型。"
    else:
        secondary_training_ref = "planned:rule-verifiers"
        secondary_recipe_desc = "规划中的确定性规则/验证器配方；规则未覆盖的复杂样本再评估是否需要学习模型。"

    task_taxonomy = [
        {
            "id": f"ability:{ability['ability_id']}",
            "title": ability["name"],
            "description": ability["description"],
        }
        for ability in abilities
    ]

    pack = {
        "schema": DOMAIN_PACK_SCHEMA,
        "domain_id": domain_id,
        "version": "0.1.0",
        "title": f"{title}领域模型包",
        "description": (
            f"{title}的 {domain_id} 领域模型包（{pattern_ref} / {spec['label']}），"
            "由领域覆盖台账与真实 Ability 快照生成；统一 spawn 执行结果决策点与 pattern 级语义决策点模板。"
        ),
        "status": "pilot" if entry["priority"] == "high" else "draft",
        "ontology_ref": {"layer": "domain", "path": f"domains/{domain_id}/README.md"},
        "data_policy": {
            "sensitivity": spec["sensitivity"],
            "tenant_isolation": True,
            "license_policy": spec["license_policy"],
            "label_sources": label_sources,
            "label_ground_truth_rules": [
                "只有带验收证据或明确标注来源的样本才可进入训练；机器自评、未复核弱标签和运行自述不得伪装成人工真值。",
                "训练前必须检查输入上下文不包含 outcome、verdict、label、result、reasoning 等标签泄漏字段。",
                "按任务/实体/时间窗口分组切分 train/calibration/validation/test，保留冻结 held-out 评测集，禁止同一任务跨 split 泄漏。",
                spec["extra_ground_truth_rule"],
            ],
        },
        "abilities": [
            {
                "ability_id": ability["ability_id"],
                "version": ability["version"],
                "digest": ability["digest"],
                "role": ability["name"],
            }
            for ability in abilities
        ],
        "task_taxonomy": task_taxonomy,
        "decision_points": [
            {
                "id": primary_id,
                "title": f"{title}任务 spawn 执行结果",
                "question": f"给定{title}领域的 Ability 配置与任务上下文，该次 spawn 执行是否通过验收？",
                "source_kind": "spawn_execution",
                "min_ability_count": 1,
                "action_space": ["passed", "failed"],
                "labels": ["passed", "failed"],
                "positive_label": "passed",
                "label_policy": {
                    "sources": ["facet.work_record.work_verdict"],
                    "requires_evidence": True,
                    "adjudication": "以 FACET work record 的 work_verdict / gate verdict 为验收标签；不以 done、模型自述或运行日志替代 passed，unavailable/pending 不进入训练集。",
                },
                "feature_groups": ["task", "abilities", "ability_set_digest", "harness", "runtime", "model"],
                "verifier_refs": ["spawn-execution-outcome", "facet-spawn-outcome-evidence"],
                "instrumentation_status": "active",
                "min_labeled_samples": 200,
                "min_per_class": 20,
                "evaluation": {
                    "primary_metric": "failure_recall_at_safe_coverage",
                    "release_gate": primary_release_gate,
                },
            },
            {
                "id": secondary_id,
                "title": secondary["title"],
                "question": secondary["question"].format(title=title),
                "source_kind": "labeled_examples",
                "action_space": ["pass", "fail"],
                "labels": ["pass", "fail"],
                "positive_label": "pass",
                "label_policy": {
                    "sources": ["human", "ai_reviewer", "machine_self_eval"],
                    "requires_evidence": True,
                    "adjudication": "优先级为人工复核 > 带依据的 ai_reviewer > 机器自评仅作失败分析；未复核机器输出不得充当人工真值，标注来源与 tier 必须随样本保留。",
                },
                "feature_groups": secondary["feature_groups"],
                "verifier_refs": pattern_verifier_ids,
                "instrumentation_status": secondary_instrumentation,
                "min_labeled_samples": 200,
                "min_per_class": 20,
                "evaluation": {
                    "primary_metric": "cost_sensitive_recall_at_precision",
                    "release_gate": secondary_release_gate,
                },
            },
        ],
        "verifiers": shared_verifiers + pattern_verifiers,
        "model_recipes": [
            {
                "id": f"{domain_id}-spawn-outcome-logreg",
                "target_decision_points": [primary_id],
                "model_family": "linear",
                "training_ref": "src/bench/model_flywheel/trainer.py",
                "evaluation_ref": "docs/model-flywheel.md",
                "description": f"decision_trace.v1 纯 Python 线性基线，用于{title} spawn 执行结果预测；未达数据门禁仅产出 experimental_only 工件，不代表生产模型。",
            },
            {
                "id": f"{domain_id}-{secondary['suffix']}-{team}",
                "target_decision_points": [secondary_id],
                "model_family": team,
                "training_ref": secondary_training_ref,
                "evaluation_ref": "docs/model-flywheel.md",
                "description": f"{secondary['title']}的规划配方。{secondary_recipe_desc}",
            },
        ],
        "evaluation": {
            "frozen_eval_required": True,
            "slices": ["task_type", "label_source", "ability_lineage", *secondary["slices"]],
            "release_gates": [
                "必须存在冻结 held-out 测试集，禁止用训练样本回评。",
                "必须报告按类召回、校准误差、abstain 覆盖率与按切片表现，不能只看总体准确率。",
                "失败/风险类样本不足、instrumentation_status 非 active 或数据门禁未通过时，模型只能 experimental/shadow，不得自动放行。",
                "不得把模型自述、未复核弱标签、计划文案或占位链接当作真实真值或已交付证据。",
            ],
        },
        "provenance": {
            "source": (
                f"domains/flywheel-catalog.yaml (pattern_map {catalog.get('pattern_map_version', 'unknown')}); "
                f"ability_snapshots {snapshot_label}"
            ),
            "updated_at": updated_at or catalog["updated_at"],
        },
    }
    validate_domain_pack(pack)
    return pack


def render_pack_yaml(pack: dict[str, Any]) -> str:
    return yaml.safe_dump(pack, allow_unicode=True, sort_keys=False, default_flow_style=False, width=110)


def render_pack_readme(pack: dict[str, Any], entry: dict[str, Any]) -> str:
    semantic_dp = next((dp for dp in pack["decision_points"] if dp.get("source_kind") == "labeled_examples"), None)
    secondary_instrumentation = semantic_dp["instrumentation_status"] if semantic_dp else "planned"
    lines = [
        f"# {pack['title']}",
        "",
        f"> 初版由 `scripts/model_flywheel.py scaffold-catalog` 从 `domains/flywheel-catalog.yaml` 与真实 Ability 快照生成；手工修订后请保留真实 provenance。",
        "",
        f"- domain_id: `{pack['domain_id']}`",
        f"- pattern: `{entry['pattern']}`（{PATTERN_SPECS[_pattern_name(entry['pattern'])]['label']}）",
        f"- solution line: `{entry['line']}`",
        f"- priority: `{entry['priority']}`",
        f"- status: `{pack['status']}`",
        f"- snapshot domains: `{', '.join(entry['snapshot_domains'])}`",
    ]
    if entry.get("related_packs"):
        lines.append(f"- related packs: `{', '.join(entry['related_packs'])}`")
    lines += [
        "",
        "## Abilities（来自真实快照，不编造）",
        "",
        "| ability_id | version | role | digest |",
        "| --- | --- | --- | --- |",
    ]
    for ability in pack["abilities"]:
        lines.append(
            f"| `{ability['ability_id']}` | `{ability['version']}` | {ability['role']} | `{ability['digest']}` |"
        )
    lines += [
        "",
        "## Decision points",
        "",
        "| id | instrumentation_status | source_kind | title |",
        "| --- | --- | --- | --- |",
    ]
    for dp in pack["decision_points"]:
        lines.append(
            f"| `{dp['id']}` | `{dp['instrumentation_status']}` | `{dp.get('source_kind', 'labeled_examples')}` | {dp['title']} |"
        )
    lines += [
        "",
        "## 常用命令",
        "",
        "```bash",
        f"python scripts/model_flywheel.py validate-pack --pack {entry['solution_pack']}",
        "python scripts/model_flywheel.py collect-spawn \\",
        f"  --pack {entry['solution_pack']} \\",
        "  --export-dir /path/to/ability-obs-export \\",
        "  --out /path/to/domain-pack-export",
        "python scripts/model_flywheel.py generate-synthetic \\",
        f"  --pack {entry['solution_pack']} \\",
        "  --out /path/to/synthetic-fixture --records 600",
        "python scripts/model_flywheel.py collect-labeled \\",
        f"  --pack {entry['solution_pack']} \\",
        f"  --decision-point {pack['domain_id']}.{PATTERN_SPECS[_pattern_name(entry['pattern'])]['secondary']['suffix']} \\",
        "  --input /path/to/labeled-examples.jsonl \\",
        "  --out /path/to/labeled-export",
        "```",
        "",
        "## 边界",
        "",
        "- 真实数据未达门禁（min_labeled_samples=200、min_per_class=20）时，训练产物只能是 `experimental_only`，`production_eligible=false`。",
        "- 合成的 `dataset_tier=synthetic` 数据只用于验证链路与校准，不能作为真实模型效果或上线依据。",
        (
            f"- 语义决策点 `instrumentation_status={secondary_instrumentation}`；"
            + (
                "确定性验证器已实现，可按特征组校验并配合 collect-labeled 采集，达到 200/20 门禁前只能 experimental/shadow。"
                if secondary_instrumentation == "active"
                else "需要真实标注数据与对应验证器后再接入训练/评测。"
            )
        ),
        "",
    ]
    return "\n".join(lines)


def scaffold_catalog(
    catalog_path: Path | str,
    snapshot_path: Path | str,
    out_root: Path | str,
    *,
    domains: Sequence[str] | None = None,
    write: bool = False,
    updated_at: str | None = None,
) -> dict[str, Any]:
    """Scaffold missing domain packs from the catalog + real ability snapshots.

    Existing pack files are never overwritten. README is only written when
    missing. With ``write=False`` nothing is written (preview only).
    """
    catalog_path = Path(catalog_path)
    snapshot_path = Path(snapshot_path)
    out_root = Path(out_root)
    catalog = load_flywheel_catalog(catalog_path)
    if not snapshot_path.exists():
        raise ModelFlywheelExportError("SOURCE_MISSING", f"missing snapshot file {snapshot_path}")
    latest = latest_ability_snapshots(read_jsonl(snapshot_path))
    snapshot_label = f"{snapshot_path.parent.name}/{snapshot_path.name}" if snapshot_path.parent.name else snapshot_path.name

    entries = catalog["domains"]
    known = {entry["domain_id"] for entry in entries}
    requested = set(domains) if domains else None
    if requested:
        unknown = sorted(requested - known)
        if unknown:
            raise ModelFlywheelExportError(
                "UNKNOWN_DOMAIN",
                f"catalog does not declare domains: {unknown}",
                {"available": sorted(known)},
            )

    results: list[dict[str, Any]] = []
    for entry in entries:
        domain_id = entry["domain_id"]
        if requested and domain_id not in requested:
            continue
        pack_path = out_root / entry["solution_pack"]
        readme_path = pack_path.parent / "README.md"
        if pack_path.exists():
            results.append(
                {
                    "domain_id": domain_id,
                    "solution_pack": entry["solution_pack"],
                    "action": "exists",
                    "visited": False,
                }
            )
            continue
        abilities = select_domain_abilities(latest, entry)
        pack = build_domain_pack(
            entry,
            abilities,
            catalog=catalog,
            snapshot_label=snapshot_label,
            updated_at=updated_at,
        )
        result = {
            "domain_id": domain_id,
            "solution_pack": entry["solution_pack"],
            "action": "written" if write else "preview",
            "ability_count": len(abilities),
            "abilities": [ability["ability_id"] for ability in abilities],
            "decision_points": [dp["id"] for dp in pack["decision_points"]],
            "readme_written": False,
        }
        if write:
            pack_path.parent.mkdir(parents=True, exist_ok=True)
            pack_path.write_text(render_pack_yaml(pack), encoding="utf-8")
            if not readme_path.exists():
                readme_path.write_text(render_pack_readme(pack, entry), encoding="utf-8")
                result["readme_written"] = True
        results.append(result)

    return {
        "schema": SCAFFOLD_SUMMARY_SCHEMA,
        "ok": True,
        "catalog": str(catalog_path),
        "snapshot": str(snapshot_path),
        "out_root": str(out_root),
        "write": bool(write),
        "domains": results,
        "written": sum(1 for r in results if r["action"] == "written"),
        "previewed": sum(1 for r in results if r["action"] == "preview"),
        "existing": sum(1 for r in results if r["action"] == "exists"),
    }


def _sync_abilities_yaml(
    text: str,
    updates: dict[str, dict[str, str]],
    additions: Sequence[dict[str, str]],
) -> str:
    """Update version/digest and append missing abilities while keeping YAML style."""
    lines = text.splitlines(keepends=True)
    start = next(
        (i for i, line in enumerate(lines) if line.rstrip("\r\n") == "abilities:"),
        None,
    )
    if start is None:
        raise ModelFlywheelContractError("domain pack has no top-level abilities: block")
    end = len(lines)
    for i in range(start + 1, len(lines)):
        line = lines[i]
        if re.match(r"^[A-Za-z_][A-Za-z0-9_-]*\s*:", line):
            end = i
            break
    block = lines[start + 1 : end]
    tail_start = len(block)
    while tail_start > 0 and not block[tail_start - 1].strip():
        tail_start -= 1
    body = block[:tail_start]
    tail = block[tail_start:]

    current_id: str | None = None
    item_indent = "  "
    for idx, line in enumerate(body):
        header = re.match(r"^(\s*)-\s+ability_id:\s*(\S+)\s*$", line.rstrip("\r\n"))
        if header:
            current_id = header.group(2)
            item_indent = header.group(1)
            continue
        if not current_id or current_id not in updates:
            continue
        field = re.match(r"^(\s*)(version|digest):\s*\S+\s*$", line.rstrip("\r\n"))
        if not field:
            continue
        key = field.group(2)
        if key not in updates[current_id]:
            continue
        newline = line[len(line.rstrip("\r\n")):] or "\n"
        body[idx] = f"{field.group(1)}{key}: {updates[current_id][key]}{newline}"

    if additions:
        if body and not body[-1].endswith(("\n", "\r")):
            body[-1] += "\n"
        field_indent = item_indent + "  "
        for ability in additions:
            body.append(f"{item_indent}- ability_id: {ability['ability_id']}\n")
            body.append(f"{field_indent}version: {ability['version']}\n")
            body.append(f"{field_indent}digest: {ability['digest']}\n")
            body.append(f"{field_indent}role: {ability['role']}\n")
    return "".join(lines[: start + 1] + body + tail + lines[end:])


def sync_pack_abilities(
    catalog_path: Path | str,
    snapshot_path: Path | str,
    out_root: Path | str,
    *,
    domains: Sequence[str] | None = None,
    write: bool = False,
) -> dict[str, Any]:
    """Synchronize existing domain pack ability pins from the latest snapshot.

    Only metadata is touched: existing ``version``/``digest`` values are updated
    from the latest real snapshot, and abilities present in the snapshot for a
    domain but absent from its pack are appended with the snapshot's name as
    role. Existing roles/order and abilities without a snapshot are preserved.
    """
    catalog_path = Path(catalog_path)
    snapshot_path = Path(snapshot_path)
    out_root = Path(out_root)
    catalog = load_flywheel_catalog(catalog_path)
    if not snapshot_path.exists():
        raise ModelFlywheelExportError("SOURCE_MISSING", f"missing snapshot file {snapshot_path}")
    latest = latest_ability_snapshots(read_jsonl(snapshot_path))
    by_domain: dict[str, dict[str, dict[str, Any]]] = {}
    for ability_id, snapshot in latest.items():
        domain = str(snapshot.get("domain") or "").strip()
        if domain:
            by_domain.setdefault(domain, {})[ability_id] = snapshot

    entries = catalog["domains"]
    known = {entry["domain_id"] for entry in entries}
    requested = set(domains) if domains else None
    if requested:
        unknown = sorted(requested - known)
        if unknown:
            raise ModelFlywheelExportError(
                "UNKNOWN_DOMAIN",
                f"catalog does not declare domains: {unknown}",
                {"available": sorted(known)},
            )

    results: list[dict[str, Any]] = []
    for entry in entries:
        domain_id = entry["domain_id"]
        if requested and domain_id not in requested:
            continue
        pack_path = out_root / entry["solution_pack"]
        if not pack_path.exists():
            results.append(
                {
                    "domain_id": domain_id,
                    "solution_pack": entry["solution_pack"],
                    "action": "missing",
                    "updated": [],
                    "added": [],
                    "no_snapshot": [],
                }
            )
            continue
        text = pack_path.read_text(encoding="utf-8")
        pack = yaml.safe_load(text)
        existing = pack.get("abilities") if isinstance(pack, dict) else None
        if not isinstance(existing, list):
            raise ModelFlywheelContractError(f"{entry['solution_pack']}: missing abilities list")
        domain_snapshots = by_domain.get(domain_id, {})
        existing_ids = [str(a.get("ability_id") or "") for a in existing if isinstance(a, dict)]
        updates: dict[str, dict[str, str]] = {}
        updated: list[dict[str, Any]] = []
        for ability in existing:
            if not isinstance(ability, dict):
                continue
            ability_id = str(ability.get("ability_id") or "")
            snapshot = domain_snapshots.get(ability_id)
            if not snapshot:
                continue
            version = str(snapshot.get("version") or "").strip()
            digest = str(snapshot.get("digest") or "").strip()
            if not version or not digest:
                continue
            if str(ability.get("version") or "") != version or str(ability.get("digest") or "") != digest:
                updates[ability_id] = {"version": version, "digest": digest}
                updated.append(
                    {
                        "ability_id": ability_id,
                        "from_version": str(ability.get("version") or ""),
                        "to_version": version,
                        "from_digest": str(ability.get("digest") or ""),
                        "to_digest": digest,
                    }
                )
        additions: list[dict[str, str]] = []
        for ability_id in sorted(set(domain_snapshots) - set(existing_ids)):
            validated = _validated_ability(domain_snapshots[ability_id])
            additions.append(
                {
                    "ability_id": ability_id,
                    "version": validated["version"],
                    "digest": validated["digest"],
                    "role": validated["name"],
                }
            )
        no_snapshot = sorted(set(existing_ids) - set(domain_snapshots))
        changed = bool(updates or additions)
        action = "unchanged"
        if changed:
            new_text = _sync_abilities_yaml(text, updates, additions)
            validate_domain_pack(yaml.safe_load(new_text))
            if write:
                pack_path.write_text(new_text, encoding="utf-8")
                action = "updated"
            else:
                action = "would_update"
        results.append(
            {
                "domain_id": domain_id,
                "solution_pack": entry["solution_pack"],
                "action": action,
                "updated": updated,
                "added": [
                    {"ability_id": a["ability_id"], "version": a["version"]} for a in additions
                ],
                "no_snapshot": no_snapshot,
            }
        )

    return {
        "schema": PACK_SYNC_SCHEMA,
        "ok": True,
        "catalog": str(catalog_path),
        "snapshot": str(snapshot_path),
        "out_root": str(out_root),
        "write": bool(write),
        "domains": results,
        "changed": sum(1 for r in results if r["action"] in ("would_update", "updated")),
        "updated": sum(1 for r in results if r["action"] == "updated"),
    }


def _load_export_inputs(export_dirs: Sequence[Path | str]) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    dirs = [Path(d) for d in export_dirs]
    if not dirs:
        raise ModelFlywheelExportError("SOURCE_MISSING", "at least one export-dir is required for coverage audit")
    snapshots: list[dict[str, Any]] = []
    spawn_rows: list[dict[str, Any]] = []
    seen_exec: set[str] = set()
    inputs: list[dict[str, Any]] = []
    source_files: list[dict[str, Any]] = []
    for directory in dirs:
        snapshots_path = directory / "ability_snapshots.jsonl"
        spawn_path = directory / "spawn_executions.jsonl"
        if not snapshots_path.exists():
            raise ModelFlywheelExportError("SOURCE_MISSING", f"missing {snapshots_path}")
        if not spawn_path.exists():
            raise ModelFlywheelExportError("SOURCE_MISSING", f"missing {spawn_path}")
        snap_batch = read_jsonl(snapshots_path)
        spawn_batch = read_jsonl(spawn_path)
        snapshots.extend(snap_batch)
        kept = 0
        for row in spawn_batch:
            if not isinstance(row, dict):
                continue
            outcome = row.get("outcome") if isinstance(row.get("outcome"), dict) else {}
            execution_id = str(row.get("spawn_execution_id") or outcome.get("execution_id") or "")
            if execution_id and execution_id in seen_exec:
                continue
            if execution_id:
                seen_exec.add(execution_id)
            spawn_rows.append(row)
            kept += 1
        inputs.append(
            {
                "export_dir": str(directory),
                "ability_snapshots": len(snap_batch),
                "spawn_executions": kept,
                "spawn_executions_raw": len(spawn_batch),
            }
        )
        source_files.append({"path": str(spawn_path), "sha256": file_sha256(spawn_path), "rows": len(spawn_batch)})
        source_files.append({"path": str(snapshots_path), "sha256": file_sha256(snapshots_path), "rows": len(snap_batch)})
    return snapshots, spawn_rows, inputs, source_files


def _md_escape(value: Any) -> str:
    return str(value).replace("|", "\\|").replace("\n", " ")


def _render_coverage_markdown(report: dict[str, Any]) -> str:
    summary = report["summary"]
    lines = [
        "# FACET 领域模型飞轮覆盖报告",
        "",
        f"> as-of: `{report['created_at']}`；catalog `{report['catalog_version']}`；pattern map `{report.get('pattern_map_version', 'unknown')}`。由 `scripts/model_flywheel.py audit-coverage` 从真实导出目录生成，不是人工估算。",
        "",
        "## 总览",
        "",
        "| 指标 | 值 |",
        "| --- | --- |",
        f"| 领域总数 | {summary['domains_total']} |",
        f"| pack 有效的领域 | {summary['pack_valid_domains']} |",
        f"| 已有真实 labeled 观测的领域 | {summary['observed_domains']} |",
        f"| 真实数据门禁已过（仍不等于生产上线） | {summary['ready_domains']} |",
        f"| 仅 scaffold/待观测 | {summary['by_state'].get('scaffolded', 0)} |",
        "",
        "### 按领域模式",
        "",
        "| pattern | 领域数 | observed_ready | observed_unready | scaffolded | 领域 |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for pattern in PATTERN_NAMES:
        info = summary["by_pattern"].get(pattern, {})
        lines.append(
            f"| `{pattern}` | {info.get('domains', 0)} | {info.get('observed_ready', 0)} | "
            f"{info.get('observed_unready', 0)} | {info.get('scaffolded', 0)} | "
            f"{', '.join(info.get('domain_ids', []))} |"
        )
    lines += [
        "",
        "## 按领域明细",
        "",
        "| 领域 | pattern | 线 | 优先级 | 能力（卡片/本域） | 主决策点 | 真实样本 | 数据门禁 | 状态 | 缺口 |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for row in report["domains"]:
        ab = row.get("abilities", {})
        obs = row.get("observed", {})
        labels = ", ".join(f"{k}={v}" for k, v in sorted((obs.get("label_counts") or {}).items())) or "-"
        able_text = f"{ab.get('pack_snapshot_covered', 0)}/{ab.get('pack', 0)} · 本域 {ab.get('snapshot_covered', 0)}/{ab.get('snapshot_domain', 0)}"
        blockers = obs.get("blocking_reasons") or []
        gate_text = "ready" if obs.get("ready") else ("blocked" if obs.get("record_count", 0) > 0 else "无观测")
        if blockers:
            gate_text += f"（{_md_escape(blockers[0])}）"
        gap_text = "; ".join(row.get("gaps") or []) or "-"
        if row.get("error"):
            gap_text = f"error: {_md_escape(row['error'])}"
        lines.append(
            f"| `{row['domain_id']}` | `{_pattern_name(row['pattern'])}` | `{row['line']}` | `{row['priority']}` | "
            f"{able_text} | `{row['primary_decision_point']}` | {obs.get('record_count', 0)} ({labels}) | {gate_text} | "
            f"`{row['state']}` | {_md_escape(gap_text)} |"
        )
    lines += [
        "",
        "## 解读",
        "",
        "- `scaffolded`：pack 通过契约校验且有真实 Ability 快照支撑，但当前导出中还没有该领域的带标签 spawn 观测；下一步是按真实业务采集观测，不得用合成数据充当真实覆盖。",
        "- `observed_unready`：已有真实观测但仍未过样本/每类样本门禁；只能产出 `experimental_only` 工件。",
        "- `observed_ready`：只是数据门禁通过，真实上线仍需冻结评估、校准、abstain 与人工发布门；`production_eligible` 不由数据门禁单独决定。",
        "- 能力列中“卡片”是 pack 声明的 Ability 在合并快照中的覆盖数；“本域”是该领域快照中被 pack 收录的数量；缺口会显式列出而不是隐藏。",
        "",
    ]
    return "\n".join(lines)


def audit_coverage(
    catalog_path: Path | str,
    export_dirs: Sequence[Path | str],
    *,
    seed: str = DEFAULT_SPLIT_SEED,
    out: Path | str | None = None,
    md_out: Path | str | None = None,
) -> dict[str, Any]:
    """Audit all catalog domains against real snapshots/spawn exports + packs."""
    catalog_path = Path(catalog_path)
    catalog = load_flywheel_catalog(catalog_path)
    repo_root = catalog_path.resolve().parent.parent
    snapshots, spawn_rows, inputs, source_files = _load_export_inputs(export_dirs)
    latest = latest_ability_snapshots(snapshots)
    snapshot_ids = set(latest)
    created_at = _now_iso()
    results: list[dict[str, Any]] = []

    for entry in catalog["domains"]:
        pack_path = repo_root / entry["solution_pack"]
        own_snapshot_ids = {
            ability_id
            for ability_id, snapshot in latest.items()
            if snapshot.get("domain") in set(entry["snapshot_domains"])
        }
        row: dict[str, Any] = {
            "domain_id": entry["domain_id"],
            "title": entry["title"],
            "line": entry["line"],
            "pattern": entry["pattern"],
            "priority": entry["priority"],
            "solution_pack": entry["solution_pack"],
            "related_packs": entry.get("related_packs", []),
            "primary_decision_point": entry["primary_decision_point"],
            "pack_valid": False,
            "pack_status": None,
            "abilities": {
                "pack": 0,
                "snapshot_domain": len(own_snapshot_ids),
                "snapshot_covered": 0,
                "snapshot_missing": sorted(own_snapshot_ids),
                "pack_snapshot_covered": 0,
                "pack_missing_from_snapshots": [],
            },
            "observed": {
                "decision_point": entry["primary_decision_point"],
                "record_count": 0,
                "label_counts": {},
                "split_counts": {},
                "ready": False,
                "blocking_reasons": [],
                "stats": {},
            },
            "gaps": [],
            "state": "missing_pack",
            "error": None,
        }
        if not pack_path.exists():
            row["gaps"] = ["pack_file_missing"]
            results.append(row)
            continue
        try:
            pack = load_domain_pack(pack_path)
        except (ModelFlywheelContractError, ModelFlywheelExportError, yaml.YAMLError, OSError) as exc:
            row["state"] = "invalid_pack"
            row["error"] = str(exc)
            results.append(row)
            continue

        pack_ids = {ability["ability_id"] for ability in pack["abilities"]}
        snapshot_covered = own_snapshot_ids & pack_ids
        row["pack_valid"] = True
        row["pack_status"] = pack.get("status")
        row["abilities"] = {
            "pack": len(pack_ids),
            "snapshot_domain": len(own_snapshot_ids),
            "snapshot_covered": len(snapshot_covered),
            "snapshot_missing": sorted(own_snapshot_ids - pack_ids),
            "pack_snapshot_covered": len(pack_ids & snapshot_ids),
            "pack_missing_from_snapshots": sorted(pack_ids - snapshot_ids),
        }
        gaps: list[str] = []
        missing_in_pack = sorted(own_snapshot_ids - pack_ids)
        missing_cards = sorted(pack_ids - snapshot_ids)
        if missing_in_pack:
            gaps.append(f"snapshot_abilities_missing_from_pack:{len(missing_in_pack)}")
        if missing_cards:
            gaps.append(f"pack_abilities_missing_from_snapshots:{len(missing_cards)}")

        primary = entry["primary_decision_point"]
        if primary not in {dp["id"] for dp in pack["decision_points"]}:
            row["gaps"] = gaps + [f"primary_decision_point_missing:{primary}"]
            row["state"] = "invalid_pack"
            row["error"] = f"pack does not declare primary decision point {primary!r}"
            results.append(row)
            continue
        try:
            traces, stats = build_spawn_traces(pack, spawn_rows, decision_point=primary)
            assign_splits(traces, seed)
            manifest = build_dataset_manifest(
                pack,
                primary,
                traces,
                source_files,
                dataset_id=f"coverage.{entry['domain_id']}.{primary}",
                version="0.1.0",
                created_at=created_at,
                seed=seed,
            )
        except (ModelFlywheelExportError, ModelFlywheelContractError, ValueError) as exc:
            row["gaps"] = gaps + ["spawn_audit_failed"]
            row["state"] = "error"
            row["error"] = str(exc)
            results.append(row)
            continue

        record_count = manifest["record_count"]
        if record_count == 0:
            gaps.append("no_labeled_observations")
        row["observed"] = {
            "decision_point": primary,
            "record_count": record_count,
            "label_counts": manifest["label_counts"],
            "split_counts": manifest["split_counts"],
            "ready": bool(manifest["ready"]),
            "blocking_reasons": manifest["blocking_reasons"],
            "stats": stats,
        }
        if record_count == 0:
            state = "scaffolded"
        elif manifest["ready"]:
            state = "observed_ready"
        else:
            state = "observed_unready"
        row["state"] = state
        row["gaps"] = gaps
        results.append(row)

    by_state: dict[str, int] = {}
    by_pattern: dict[str, dict[str, Any]] = {}
    for pattern in PATTERN_NAMES:
        by_pattern[pattern] = {"domains": 0, "observed_ready": 0, "observed_unready": 0, "scaffolded": 0, "domain_ids": []}
    for row in results:
        state = row["state"]
        by_state[state] = by_state.get(state, 0) + 1
        info = by_pattern.setdefault(
            _pattern_name(row["pattern"]),
            {"domains": 0, "observed_ready": 0, "observed_unready": 0, "scaffolded": 0, "domain_ids": []},
        )
        info["domains"] += 1
        info["domain_ids"].append(row["domain_id"])
        if state in ("observed_ready", "observed_unready", "scaffolded"):
            info[state] += 1

    report = {
        "schema": COVERAGE_SCHEMA,
        "created_at": created_at,
        "catalog": str(catalog_path),
        "catalog_version": catalog["version"],
        "pattern_map_version": catalog.get("pattern_map_version"),
        "inputs": inputs,
        "summary": {
            "domains_total": len(results),
            "pack_valid_domains": sum(1 for r in results if r["pack_valid"]),
            "observed_domains": sum(1 for r in results if r["observed"]["record_count"] > 0),
            "ready_domains": sum(1 for r in results if r["observed"]["ready"]),
            "by_state": dict(sorted(by_state.items())),
            "by_pattern": by_pattern,
            "priority_high": [r["domain_id"] for r in results if r["priority"] == "high"],
        },
        "domains": results,
    }
    if out is not None:
        out_path = Path(out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    if md_out is not None:
        md_path = Path(md_out)
        md_path.parent.mkdir(parents=True, exist_ok=True)
        md_path.write_text(_render_coverage_markdown(report), encoding="utf-8")
    return report
