"""Contracts for the FACET domain model flywheel.

Four versioned contracts link abilities, domain work, real decisions and
training datasets:

* ``ability_card.v1``      — machine-readable capability contract for planners;
* ``decision_trace.v1``   — one observed decision or one labeled domain example;
* ``domain_pack.v1``      — a domain's model/training/evaluation package;
* ``dataset_manifest.v1`` — provenance, split and readiness report for a dataset.

These validators are intentionally pure: no database, no network, no implicit
defaults that could turn missing evidence into a fabricated fact. Exporters may
normalize an explicitly missing field to ``None``/``[]``/``unknown``, but must
preserve provenance so callers can tell observed facts from unavailable ones.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

ABILITY_CARD_SCHEMA = "ability_card.v1"
DECISION_TRACE_SCHEMA = "decision_trace.v1"
DOMAIN_PACK_SCHEMA = "domain_pack.v1"
DATASET_MANIFEST_SCHEMA = "dataset_manifest.v1"

RISK_LEVELS = {"low", "medium", "high", "unknown"}
OUTCOME_STATUSES = {"passed", "failed", "pending", "unknown"}
TRACE_TYPES = {"decision", "labeled_example"}
SPLITS = {"train", "calibration", "validation", "test", "unassigned"}
DATASET_TIERS = {"gold", "silver", "bronze", "raw", "observed", "synthetic"}
PACK_STATUSES = {"draft", "pilot", "active", "deprecated"}
INSTRUMENTATION_STATUSES = {"active", "planned"}
SENSITIVITY_LEVELS = {"low", "medium", "high", "critical"}
MODEL_FAMILIES = {"rules", "linear", "gbdt", "embedding", "llm_lora", "hybrid"}

_FORBIDDEN_CONTEXT_KEYS = {"outcome", "verdict", "label", "result"}


class ModelFlywheelContractError(ValueError):
    """Structured validation error for model-flywheel contracts."""

    def __init__(self, code: str, message: str, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details or {}

    def as_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, "details": self.details}


def canonical_sha256(value: Any) -> str:
    """Stable sha256 over canonical JSON (UTF-8, sorted keys, no whitespace)."""
    raw = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _fail(schema: str, field: str, message: str, **details: Any) -> None:
    raise ModelFlywheelContractError(
        "INVALID_CONTRACT",
        f"{schema}: {field}: {message}",
        {"schema": schema, "field": field, **details},
    )


def _require_mapping(obj: Any, schema: str, field: str) -> dict[str, Any]:
    if not isinstance(obj, dict):
        _fail(schema, field, "must be an object")
    return obj


def _require_keys(obj: dict[str, Any], schema: str, fields: list[str]) -> None:
    missing = [f for f in fields if f not in obj]
    if missing:
        _fail(schema, "required", f"missing keys: {missing}", missing=missing)


def _require_str(value: Any, schema: str, field: str, *, allow_empty: bool = False) -> str:
    if not isinstance(value, str):
        _fail(schema, field, "must be a string")
    if not allow_empty and not value.strip():
        _fail(schema, field, "must be a non-empty string")
    return value


def _require_optional_str(value: Any, schema: str, field: str) -> None:
    if value is not None and not isinstance(value, str):
        _fail(schema, field, "must be a string or null")


def _require_str_list(value: Any, schema: str, field: str, *, nonempty: bool = False) -> list[str]:
    if not isinstance(value, list):
        _fail(schema, field, "must be an array")
    if nonempty and not value:
        _fail(schema, field, "must not be empty")
    for idx, item in enumerate(value):
        if not isinstance(item, str) or not item.strip():
            _fail(schema, f"{field}[{idx}]", "must be a non-empty string")
    return value


def _require_number_or_null(value: Any, schema: str, field: str, *, min_value: float | None = None, max_value: float | None = None) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        _fail(schema, field, "must be a number or null")
    if min_value is not None and value < min_value:
        _fail(schema, field, f"must be >= {min_value}")
    if max_value is not None and value > max_value:
        _fail(schema, field, f"must be <= {max_value}")


def _require_hex_digest(value: Any, schema: str, field: str, *, allow_empty: bool = False) -> None:
    if value in (None, "") and allow_empty:
        return
    if not isinstance(value, str) or len(value) != 64 or any(c not in "0123456789abcdef" for c in value.lower()):
        _fail(schema, field, "must be a 64-character hex sha256 digest")


# ---------------------------------------------------------------- ability card


_ABILITY_CARD_FIELDS = [
    "schema",
    "ability_id",
    "version",
    "digest",
    "domain",
    "name",
    "description",
    "capabilities",
    "when_to_use",
    "not_for",
    "input_schema",
    "output_schema",
    "artifacts",
    "preconditions",
    "dependencies",
    "side_effects",
    "risk_level",
    "approval_required",
    "cost_model",
    "verifiers",
    "runtime_stats",
    "provenance",
]


def validate_ability_card(card: Any) -> dict[str, Any]:
    obj = _require_mapping(card, ABILITY_CARD_SCHEMA, "$")
    _require_keys(obj, ABILITY_CARD_SCHEMA, _ABILITY_CARD_FIELDS)
    if obj["schema"] != ABILITY_CARD_SCHEMA:
        _fail(ABILITY_CARD_SCHEMA, "schema", f"must equal {ABILITY_CARD_SCHEMA!r}")
    for field in ("ability_id", "version", "domain", "name", "description"):
        _require_str(obj[field], ABILITY_CARD_SCHEMA, field)
    _require_str(obj["digest"], ABILITY_CARD_SCHEMA, "digest")
    for field in ("capabilities", "when_to_use", "not_for", "artifacts", "preconditions", "dependencies", "side_effects"):
        _require_str_list(obj[field], ABILITY_CARD_SCHEMA, field)
    if not isinstance(obj["input_schema"], dict):
        _fail(ABILITY_CARD_SCHEMA, "input_schema", "must be an object")
    if not isinstance(obj["output_schema"], dict):
        _fail(ABILITY_CARD_SCHEMA, "output_schema", "must be an object")
    if obj["risk_level"] not in RISK_LEVELS:
        _fail(ABILITY_CARD_SCHEMA, "risk_level", f"must be one of {sorted(RISK_LEVELS)}")
    if obj["approval_required"] is not None and not isinstance(obj["approval_required"], bool):
        _fail(ABILITY_CARD_SCHEMA, "approval_required", "must be a boolean or null")
    cost = _require_mapping(obj["cost_model"], ABILITY_CARD_SCHEMA, "cost_model")
    _require_keys(cost, ABILITY_CARD_SCHEMA, ["latency_ms", "cost_usd", "unit"])
    _require_number_or_null(cost["latency_ms"], ABILITY_CARD_SCHEMA, "cost_model.latency_ms", min_value=0)
    _require_number_or_null(cost["cost_usd"], ABILITY_CARD_SCHEMA, "cost_model.cost_usd", min_value=0)
    _require_str(cost["unit"], ABILITY_CARD_SCHEMA, "cost_model.unit")
    if not isinstance(obj["verifiers"], list):
        _fail(ABILITY_CARD_SCHEMA, "verifiers", "must be an array")
    for idx, verifier in enumerate(obj["verifiers"]):
        if isinstance(verifier, str):
            if not verifier.strip():
                _fail(ABILITY_CARD_SCHEMA, f"verifiers[{idx}]", "must be a non-empty string")
        elif isinstance(verifier, dict):
            if not isinstance(verifier.get("id"), str) or not verifier["id"].strip():
                _fail(ABILITY_CARD_SCHEMA, f"verifiers[{idx}].id", "must be a non-empty string")
        else:
            _fail(ABILITY_CARD_SCHEMA, f"verifiers[{idx}]", "must be a string or object")
    stats = _require_mapping(obj["runtime_stats"], ABILITY_CARD_SCHEMA, "runtime_stats")
    _require_keys(
        stats,
        ABILITY_CARD_SCHEMA,
        ["n", "success_rate", "p50_latency_ms", "p95_latency_ms", "avg_cost_usd", "failure_modes", "updated_at"],
    )
    if isinstance(stats["n"], bool) or not isinstance(stats["n"], int) or stats["n"] < 0:
        _fail(ABILITY_CARD_SCHEMA, "runtime_stats.n", "must be a non-negative integer")
    _require_number_or_null(stats["success_rate"], ABILITY_CARD_SCHEMA, "runtime_stats.success_rate", min_value=0, max_value=1)
    _require_number_or_null(stats["p50_latency_ms"], ABILITY_CARD_SCHEMA, "runtime_stats.p50_latency_ms", min_value=0)
    _require_number_or_null(stats["p95_latency_ms"], ABILITY_CARD_SCHEMA, "runtime_stats.p95_latency_ms", min_value=0)
    _require_number_or_null(stats["avg_cost_usd"], ABILITY_CARD_SCHEMA, "runtime_stats.avg_cost_usd", min_value=0)
    _require_str_list(stats["failure_modes"], ABILITY_CARD_SCHEMA, "runtime_stats.failure_modes")
    _require_optional_str(stats["updated_at"], ABILITY_CARD_SCHEMA, "runtime_stats.updated_at")
    prov = _require_mapping(obj["provenance"], ABILITY_CARD_SCHEMA, "provenance")
    _require_keys(prov, ABILITY_CARD_SCHEMA, ["source", "source_ref", "snapshot_at"])
    _require_str(prov["source"], ABILITY_CARD_SCHEMA, "provenance.source")
    _require_optional_str(prov["source_ref"], ABILITY_CARD_SCHEMA, "provenance.source_ref")
    _require_str(prov["snapshot_at"], ABILITY_CARD_SCHEMA, "provenance.snapshot_at")
    return obj


# --------------------------------------------------------------- decision trace


_DECISION_TRACE_FIELDS = [
    "schema",
    "decision_id",
    "trace_type",
    "decision_point",
    "domain",
    "task_id",
    "tenant_id",
    "occurred_at",
    "policy_version",
    "model_version",
    "context",
    "candidates",
    "candidate_set_complete",
    "chosen",
    "outcome",
    "provenance",
    "split",
]


def _validate_chosen(chosen: Any, candidates: list[dict[str, Any]], trace_type: str) -> None:
    if chosen is None:
        if trace_type == "decision":
            _fail(DECISION_TRACE_SCHEMA, "chosen", "is required when trace_type='decision'")
        return
    obj = _require_mapping(chosen, DECISION_TRACE_SCHEMA, "chosen")
    _require_keys(obj, DECISION_TRACE_SCHEMA, ["candidate_id", "action", "score", "confidence", "abstain", "reason_codes"])
    _require_str(obj["candidate_id"], DECISION_TRACE_SCHEMA, "chosen.candidate_id")
    candidate_ids = {c["candidate_id"] for c in candidates}
    if obj["candidate_id"] not in candidate_ids:
        _fail(DECISION_TRACE_SCHEMA, "chosen.candidate_id", "must reference one candidate in candidates")
    _require_str(obj["action"], DECISION_TRACE_SCHEMA, "chosen.action")
    _require_number_or_null(obj["score"], DECISION_TRACE_SCHEMA, "chosen.score", min_value=0, max_value=1)
    _require_number_or_null(obj["confidence"], DECISION_TRACE_SCHEMA, "chosen.confidence", min_value=0, max_value=1)
    if not isinstance(obj["abstain"], bool):
        _fail(DECISION_TRACE_SCHEMA, "chosen.abstain", "must be a boolean")
    _require_str_list(obj["reason_codes"], DECISION_TRACE_SCHEMA, "chosen.reason_codes")


def validate_decision_trace(trace: Any) -> dict[str, Any]:
    obj = _require_mapping(trace, DECISION_TRACE_SCHEMA, "$")
    _require_keys(obj, DECISION_TRACE_SCHEMA, _DECISION_TRACE_FIELDS)
    if obj["schema"] != DECISION_TRACE_SCHEMA:
        _fail(DECISION_TRACE_SCHEMA, "schema", f"must equal {DECISION_TRACE_SCHEMA!r}")
    for field in ("decision_id", "decision_point", "domain", "task_id", "tenant_id", "occurred_at"):
        _require_str(obj[field], DECISION_TRACE_SCHEMA, field)
    _require_optional_str(obj["policy_version"], DECISION_TRACE_SCHEMA, "policy_version")
    _require_optional_str(obj["model_version"], DECISION_TRACE_SCHEMA, "model_version")
    if obj["trace_type"] not in TRACE_TYPES:
        _fail(DECISION_TRACE_SCHEMA, "trace_type", f"must be one of {sorted(TRACE_TYPES)}")
    context = _require_mapping(obj["context"], DECISION_TRACE_SCHEMA, "context")
    leaked = sorted(k for k in context if k in _FORBIDDEN_CONTEXT_KEYS)
    if leaked:
        _fail(DECISION_TRACE_SCHEMA, "context", f"contains outcome-like keys {leaked}", leaked=leaked)
    candidates = obj["candidates"]
    if not isinstance(candidates, list) or not candidates:
        _fail(DECISION_TRACE_SCHEMA, "candidates", "must be a non-empty array")
    seen_candidates: set[str] = set()
    normalized_candidates: list[dict[str, Any]] = []
    for idx, candidate in enumerate(candidates):
        c = _require_mapping(candidate, DECISION_TRACE_SCHEMA, f"candidates[{idx}]")
        _require_str(c.get("candidate_id"), DECISION_TRACE_SCHEMA, f"candidates[{idx}].candidate_id")
        if c["candidate_id"] in seen_candidates:
            _fail(DECISION_TRACE_SCHEMA, f"candidates[{idx}].candidate_id", "duplicate candidate_id")
        seen_candidates.add(c["candidate_id"])
        normalized_candidates.append(c)
    if not isinstance(obj["candidate_set_complete"], bool):
        _fail(DECISION_TRACE_SCHEMA, "candidate_set_complete", "must be a boolean")
    _validate_chosen(obj["chosen"], normalized_candidates, obj["trace_type"])
    outcome = _require_mapping(obj["outcome"], DECISION_TRACE_SCHEMA, "outcome")
    _require_keys(
        outcome,
        DECISION_TRACE_SCHEMA,
        ["status", "label", "label_source", "evidence_refs", "failure_class", "cost_usd", "latency_ms", "human_override", "observed_at"],
    )
    if outcome["status"] not in OUTCOME_STATUSES:
        _fail(DECISION_TRACE_SCHEMA, "outcome.status", f"must be one of {sorted(OUTCOME_STATUSES)}")
    _require_optional_str(outcome["label"], DECISION_TRACE_SCHEMA, "outcome.label")
    _require_optional_str(outcome["label_source"], DECISION_TRACE_SCHEMA, "outcome.label_source")
    _require_str_list(outcome["evidence_refs"], DECISION_TRACE_SCHEMA, "outcome.evidence_refs")
    _require_optional_str(outcome["failure_class"], DECISION_TRACE_SCHEMA, "outcome.failure_class")
    _require_number_or_null(outcome["cost_usd"], DECISION_TRACE_SCHEMA, "outcome.cost_usd", min_value=0)
    _require_number_or_null(outcome["latency_ms"], DECISION_TRACE_SCHEMA, "outcome.latency_ms", min_value=0)
    if outcome["human_override"] is not None and not isinstance(outcome["human_override"], bool):
        _fail(DECISION_TRACE_SCHEMA, "outcome.human_override", "must be a boolean or null")
    _require_optional_str(outcome["observed_at"], DECISION_TRACE_SCHEMA, "outcome.observed_at")
    prov = _require_mapping(obj["provenance"], DECISION_TRACE_SCHEMA, "provenance")
    _require_keys(prov, DECISION_TRACE_SCHEMA, ["source_system", "source_ref", "dataset_tier", "training_eligibility", "split_group"])
    _require_str(prov["source_system"], DECISION_TRACE_SCHEMA, "provenance.source_system")
    _require_str(prov["source_ref"], DECISION_TRACE_SCHEMA, "provenance.source_ref")
    if prov["dataset_tier"] not in DATASET_TIERS:
        _fail(DECISION_TRACE_SCHEMA, "provenance.dataset_tier", f"must be one of {sorted(DATASET_TIERS)}")
    if not isinstance(prov["training_eligibility"], bool):
        _fail(DECISION_TRACE_SCHEMA, "provenance.training_eligibility", "must be a boolean")
    _require_str(prov["split_group"], DECISION_TRACE_SCHEMA, "provenance.split_group")
    if obj["split"] not in SPLITS:
        _fail(DECISION_TRACE_SCHEMA, "split", f"must be one of {sorted(SPLITS)}")
    return obj


# ------------------------------------------------------------------ domain pack


_DOMAIN_PACK_FIELDS = [
    "schema",
    "domain_id",
    "version",
    "title",
    "description",
    "status",
    "ontology_ref",
    "data_policy",
    "abilities",
    "task_taxonomy",
    "decision_points",
    "verifiers",
    "model_recipes",
    "evaluation",
    "provenance",
]


def _validate_pack_decision_point(dp: Any, verifier_ids: set[str], label_policy_sources: set[str]) -> None:
    obj = _require_mapping(dp, DOMAIN_PACK_SCHEMA, "decision_point")
    _require_keys(
        obj,
        DOMAIN_PACK_SCHEMA,
        [
            "id",
            "title",
            "question",
            "action_space",
            "labels",
            "positive_label",
            "label_policy",
            "feature_groups",
            "verifier_refs",
            "instrumentation_status",
            "min_labeled_samples",
            "min_per_class",
            "evaluation",
        ],
    )
    for field in ("id", "title", "question"):
        _require_str(obj[field], DOMAIN_PACK_SCHEMA, f"decision_point.{field}")
    actions = _require_str_list(obj["action_space"], DOMAIN_PACK_SCHEMA, "decision_point.action_space", nonempty=True)
    labels = _require_str_list(obj["labels"], DOMAIN_PACK_SCHEMA, "decision_point.labels", nonempty=True)
    if len(set(actions)) != len(actions):
        _fail(DOMAIN_PACK_SCHEMA, "decision_point.action_space", "contains duplicates")
    if len(set(labels)) != len(labels):
        _fail(DOMAIN_PACK_SCHEMA, "decision_point.labels", "contains duplicates")
    if not set(labels).issubset(set(actions)):
        _fail(DOMAIN_PACK_SCHEMA, "decision_point.labels", "must be a subset of action_space")
    if obj["positive_label"] is not None and obj["positive_label"] not in labels:
        _fail(DOMAIN_PACK_SCHEMA, "decision_point.positive_label", "must be null or one of labels")
    policy = _require_mapping(obj["label_policy"], DOMAIN_PACK_SCHEMA, "decision_point.label_policy")
    _require_keys(policy, DOMAIN_PACK_SCHEMA, ["sources", "requires_evidence", "adjudication"])
    sources = _require_str_list(policy["sources"], DOMAIN_PACK_SCHEMA, "decision_point.label_policy.sources", nonempty=True)
    unknown_sources = sorted(set(sources) - label_policy_sources)
    if unknown_sources:
        _fail(DOMAIN_PACK_SCHEMA, "decision_point.label_policy.sources", f"unknown label sources {unknown_sources}")
    if not isinstance(policy["requires_evidence"], bool):
        _fail(DOMAIN_PACK_SCHEMA, "decision_point.label_policy.requires_evidence", "must be a boolean")
    _require_str(policy["adjudication"], DOMAIN_PACK_SCHEMA, "decision_point.label_policy.adjudication")
    _require_str_list(obj["feature_groups"], DOMAIN_PACK_SCHEMA, "decision_point.feature_groups", nonempty=True)
    refs = _require_str_list(obj["verifier_refs"], DOMAIN_PACK_SCHEMA, "decision_point.verifier_refs", nonempty=True)
    missing_verifiers = sorted(set(refs) - verifier_ids)
    if missing_verifiers:
        _fail(DOMAIN_PACK_SCHEMA, "decision_point.verifier_refs", f"unknown verifiers {missing_verifiers}")
    if obj["instrumentation_status"] not in INSTRUMENTATION_STATUSES:
        _fail(DOMAIN_PACK_SCHEMA, "decision_point.instrumentation_status", f"must be one of {sorted(INSTRUMENTATION_STATUSES)}")
    for field in ("min_labeled_samples", "min_per_class"):
        val = obj[field]
        if isinstance(val, bool) or not isinstance(val, int) or val < 1:
            _fail(DOMAIN_PACK_SCHEMA, f"decision_point.{field}", "must be a positive integer")
    ev = _require_mapping(obj["evaluation"], DOMAIN_PACK_SCHEMA, "decision_point.evaluation")
    _require_keys(ev, DOMAIN_PACK_SCHEMA, ["primary_metric", "release_gate"])
    _require_str(ev["primary_metric"], DOMAIN_PACK_SCHEMA, "decision_point.evaluation.primary_metric")
    _require_mapping(ev["release_gate"], DOMAIN_PACK_SCHEMA, "decision_point.evaluation.release_gate")


def validate_domain_pack(pack: Any) -> dict[str, Any]:
    obj = _require_mapping(pack, DOMAIN_PACK_SCHEMA, "$")
    _require_keys(obj, DOMAIN_PACK_SCHEMA, _DOMAIN_PACK_FIELDS)
    if obj["schema"] != DOMAIN_PACK_SCHEMA:
        _fail(DOMAIN_PACK_SCHEMA, "schema", f"must equal {DOMAIN_PACK_SCHEMA!r}")
    for field in ("domain_id", "version", "title", "description"):
        _require_str(obj[field], DOMAIN_PACK_SCHEMA, field)
    if obj["status"] not in PACK_STATUSES:
        _fail(DOMAIN_PACK_SCHEMA, "status", f"must be one of {sorted(PACK_STATUSES)}")
    ontology = _require_mapping(obj["ontology_ref"], DOMAIN_PACK_SCHEMA, "ontology_ref")
    _require_keys(ontology, DOMAIN_PACK_SCHEMA, ["layer", "path"])
    _require_str(ontology["layer"], DOMAIN_PACK_SCHEMA, "ontology_ref.layer")
    _require_str(ontology["path"], DOMAIN_PACK_SCHEMA, "ontology_ref.path")
    policy = _require_mapping(obj["data_policy"], DOMAIN_PACK_SCHEMA, "data_policy")
    _require_keys(
        policy,
        DOMAIN_PACK_SCHEMA,
        ["sensitivity", "tenant_isolation", "license_policy", "label_sources", "label_ground_truth_rules"],
    )
    if policy["sensitivity"] not in SENSITIVITY_LEVELS:
        _fail(DOMAIN_PACK_SCHEMA, "data_policy.sensitivity", f"must be one of {sorted(SENSITIVITY_LEVELS)}")
    if not isinstance(policy["tenant_isolation"], bool):
        _fail(DOMAIN_PACK_SCHEMA, "data_policy.tenant_isolation", "must be a boolean")
    _require_str(policy["license_policy"], DOMAIN_PACK_SCHEMA, "data_policy.license_policy")
    label_sources = set(_require_str_list(policy["label_sources"], DOMAIN_PACK_SCHEMA, "data_policy.label_sources", nonempty=True))
    _require_str_list(policy["label_ground_truth_rules"], DOMAIN_PACK_SCHEMA, "data_policy.label_ground_truth_rules", nonempty=True)

    abilities = obj["abilities"]
    if not isinstance(abilities, list) or not abilities:
        _fail(DOMAIN_PACK_SCHEMA, "abilities", "must be a non-empty array")
    seen_abilities: set[tuple[str, str]] = set()
    for idx, ability in enumerate(abilities):
        a = _require_mapping(ability, DOMAIN_PACK_SCHEMA, f"abilities[{idx}]")
        _require_keys(a, DOMAIN_PACK_SCHEMA, ["ability_id", "version", "digest", "role"])
        _require_str(a["ability_id"], DOMAIN_PACK_SCHEMA, f"abilities[{idx}].ability_id")
        _require_str(a["version"], DOMAIN_PACK_SCHEMA, f"abilities[{idx}].version")
        _require_optional_str(a["digest"], DOMAIN_PACK_SCHEMA, f"abilities[{idx}].digest")
        _require_str(a["role"], DOMAIN_PACK_SCHEMA, f"abilities[{idx}].role")
        key = (a["ability_id"], a["version"])
        if key in seen_abilities:
            _fail(DOMAIN_PACK_SCHEMA, f"abilities[{idx}]", f"duplicate ability {key}")
        seen_abilities.add(key)

    taxonomy = obj["task_taxonomy"]
    if not isinstance(taxonomy, list) or not taxonomy:
        _fail(DOMAIN_PACK_SCHEMA, "task_taxonomy", "must be a non-empty array")
    seen_tasks: set[str] = set()
    for idx, task in enumerate(taxonomy):
        t = _require_mapping(task, DOMAIN_PACK_SCHEMA, f"task_taxonomy[{idx}]")
        _require_keys(t, DOMAIN_PACK_SCHEMA, ["id", "title", "description"])
        for field in ("id", "title", "description"):
            _require_str(t[field], DOMAIN_PACK_SCHEMA, f"task_taxonomy[{idx}].{field}")
        if t["id"] in seen_tasks:
            _fail(DOMAIN_PACK_SCHEMA, f"task_taxonomy[{idx}].id", "duplicate id")
        seen_tasks.add(t["id"])

    verifiers = obj["verifiers"]
    if not isinstance(verifiers, list) or not verifiers:
        _fail(DOMAIN_PACK_SCHEMA, "verifiers", "must be a non-empty array")
    verifier_ids: set[str] = set()
    for idx, verifier in enumerate(verifiers):
        v = _require_mapping(verifier, DOMAIN_PACK_SCHEMA, f"verifiers[{idx}]")
        _require_keys(v, DOMAIN_PACK_SCHEMA, ["id", "kind", "description"])
        for field in ("id", "kind", "description"):
            _require_str(v[field], DOMAIN_PACK_SCHEMA, f"verifiers[{idx}].{field}")
        if v["id"] in verifier_ids:
            _fail(DOMAIN_PACK_SCHEMA, f"verifiers[{idx}].id", "duplicate id")
        verifier_ids.add(v["id"])

    decision_points = obj["decision_points"]
    if not isinstance(decision_points, list) or not decision_points:
        _fail(DOMAIN_PACK_SCHEMA, "decision_points", "must be a non-empty array")
    seen_dps: set[str] = set()
    for idx, dp in enumerate(decision_points):
        _validate_pack_decision_point(dp, verifier_ids, label_sources)
        dp_id = dp["id"]
        if dp_id in seen_dps:
            _fail(DOMAIN_PACK_SCHEMA, f"decision_points[{idx}].id", "duplicate id")
        seen_dps.add(dp_id)

    recipes = obj["model_recipes"]
    if not isinstance(recipes, list) or not recipes:
        _fail(DOMAIN_PACK_SCHEMA, "model_recipes", "must be a non-empty array")
    seen_recipes: set[str] = set()
    for idx, recipe in enumerate(recipes):
        r = _require_mapping(recipe, DOMAIN_PACK_SCHEMA, f"model_recipes[{idx}]")
        _require_keys(r, DOMAIN_PACK_SCHEMA, ["id", "target_decision_points", "model_family", "training_ref", "evaluation_ref", "description"])
        _require_str(r["id"], DOMAIN_PACK_SCHEMA, f"model_recipes[{idx}].id")
        if r["id"] in seen_recipes:
            _fail(DOMAIN_PACK_SCHEMA, f"model_recipes[{idx}].id", "duplicate id")
        seen_recipes.add(r["id"])
        targets = _require_str_list(r["target_decision_points"], DOMAIN_PACK_SCHEMA, f"model_recipes[{idx}].target_decision_points", nonempty=True)
        missing = sorted(set(targets) - seen_dps)
        if missing:
            _fail(DOMAIN_PACK_SCHEMA, f"model_recipes[{idx}].target_decision_points", f"unknown decision points {missing}")
        if r["model_family"] not in MODEL_FAMILIES:
            _fail(DOMAIN_PACK_SCHEMA, f"model_recipes[{idx}].model_family", f"must be one of {sorted(MODEL_FAMILIES)}")
        _require_optional_str(r["training_ref"], DOMAIN_PACK_SCHEMA, f"model_recipes[{idx}].training_ref")
        _require_optional_str(r["evaluation_ref"], DOMAIN_PACK_SCHEMA, f"model_recipes[{idx}].evaluation_ref")
        _require_str(r["description"], DOMAIN_PACK_SCHEMA, f"model_recipes[{idx}].description")

    evaluation = _require_mapping(obj["evaluation"], DOMAIN_PACK_SCHEMA, "evaluation")
    _require_keys(evaluation, DOMAIN_PACK_SCHEMA, ["frozen_eval_required", "slices", "release_gates"])
    if not isinstance(evaluation["frozen_eval_required"], bool):
        _fail(DOMAIN_PACK_SCHEMA, "evaluation.frozen_eval_required", "must be a boolean")
    _require_str_list(evaluation["slices"], DOMAIN_PACK_SCHEMA, "evaluation.slices")
    _require_str_list(evaluation["release_gates"], DOMAIN_PACK_SCHEMA, "evaluation.release_gates", nonempty=True)

    prov = _require_mapping(obj["provenance"], DOMAIN_PACK_SCHEMA, "provenance")
    _require_keys(prov, DOMAIN_PACK_SCHEMA, ["source", "updated_at"])
    _require_str(prov["source"], DOMAIN_PACK_SCHEMA, "provenance.source")
    _require_str(prov["updated_at"], DOMAIN_PACK_SCHEMA, "provenance.updated_at")
    return obj


# -------------------------------------------------------------- dataset manifest


_DATASET_MANIFEST_FIELDS = [
    "schema",
    "dataset_id",
    "version",
    "created_at",
    "domain_id",
    "decision_point",
    "source_files",
    "record_count",
    "label_counts",
    "tier_counts",
    "split_counts",
    "label_sources",
    "split_policy",
    "ready",
    "blocking_reasons",
    "provenance",
    "digest",
]


def dataset_manifest_digest(manifest: dict[str, Any]) -> str:
    """Digest covers every manifest field except the digest itself."""
    body = {k: v for k, v in manifest.items() if k != "digest"}
    return canonical_sha256(body)


def validate_dataset_manifest(manifest: Any) -> dict[str, Any]:
    obj = _require_mapping(manifest, DATASET_MANIFEST_SCHEMA, "$")
    _require_keys(obj, DATASET_MANIFEST_SCHEMA, _DATASET_MANIFEST_FIELDS)
    if obj["schema"] != DATASET_MANIFEST_SCHEMA:
        _fail(DATASET_MANIFEST_SCHEMA, "schema", f"must equal {DATASET_MANIFEST_SCHEMA!r}")
    for field in ("dataset_id", "version", "created_at", "domain_id", "decision_point"):
        _require_str(obj[field], DATASET_MANIFEST_SCHEMA, field)
    source_files = obj["source_files"]
    if not isinstance(source_files, list) or not source_files:
        _fail(DATASET_MANIFEST_SCHEMA, "source_files", "must be a non-empty array")
    for idx, src in enumerate(source_files):
        s = _require_mapping(src, DATASET_MANIFEST_SCHEMA, f"source_files[{idx}]")
        _require_keys(s, DATASET_MANIFEST_SCHEMA, ["path", "sha256", "rows"])
        _require_str(s["path"], DATASET_MANIFEST_SCHEMA, f"source_files[{idx}].path")
        _require_hex_digest(s["sha256"], DATASET_MANIFEST_SCHEMA, f"source_files[{idx}].sha256")
        if isinstance(s["rows"], bool) or not isinstance(s["rows"], int) or s["rows"] < 0:
            _fail(DATASET_MANIFEST_SCHEMA, f"source_files[{idx}].rows", "must be a non-negative integer")
    record_count = obj["record_count"]
    if isinstance(record_count, bool) or not isinstance(record_count, int) or record_count < 0:
        _fail(DATASET_MANIFEST_SCHEMA, "record_count", "must be a non-negative integer")
    for field in ("label_counts", "tier_counts", "split_counts", "label_sources"):
        mapping = _require_mapping(obj[field], DATASET_MANIFEST_SCHEMA, field)
        for k, v in mapping.items():
            if not isinstance(k, str) or not k:
                _fail(DATASET_MANIFEST_SCHEMA, field, "keys must be non-empty strings")
            if isinstance(v, bool) or not isinstance(v, int) or v < 0:
                _fail(DATASET_MANIFEST_SCHEMA, f"{field}.{k}", "must be a non-negative integer")
    if sum(obj["label_counts"].values()) != record_count:
        _fail(DATASET_MANIFEST_SCHEMA, "label_counts", "must sum to record_count")
    if sum(obj["tier_counts"].values()) != record_count:
        _fail(DATASET_MANIFEST_SCHEMA, "tier_counts", "must sum to record_count")
    if sum(obj["split_counts"].values()) != record_count:
        _fail(DATASET_MANIFEST_SCHEMA, "split_counts", "must sum to record_count")
    split_policy = _require_mapping(obj["split_policy"], DATASET_MANIFEST_SCHEMA, "split_policy")
    _require_keys(split_policy, DATASET_MANIFEST_SCHEMA, ["seed", "ratios"])
    _require_str(split_policy["seed"], DATASET_MANIFEST_SCHEMA, "split_policy.seed")
    ratios = _require_mapping(split_policy["ratios"], DATASET_MANIFEST_SCHEMA, "split_policy.ratios")
    for split in ("train", "calibration", "validation", "test"):
        if split not in ratios:
            _fail(DATASET_MANIFEST_SCHEMA, f"split_policy.ratios.{split}", "is required")
        _require_number_or_null(ratios[split], DATASET_MANIFEST_SCHEMA, f"split_policy.ratios.{split}", min_value=0, max_value=1)
    if not isinstance(obj["ready"], bool):
        _fail(DATASET_MANIFEST_SCHEMA, "ready", "must be a boolean")
    _require_str_list(obj["blocking_reasons"], DATASET_MANIFEST_SCHEMA, "blocking_reasons")
    if obj["ready"] and obj["blocking_reasons"]:
        _fail(DATASET_MANIFEST_SCHEMA, "blocking_reasons", "must be empty when ready=true")
    if not obj["ready"] and not obj["blocking_reasons"]:
        _fail(DATASET_MANIFEST_SCHEMA, "blocking_reasons", "must explain why ready=false")
    prov = _require_mapping(obj["provenance"], DATASET_MANIFEST_SCHEMA, "provenance")
    _require_keys(prov, DATASET_MANIFEST_SCHEMA, ["generator", "generated_at"])
    _require_str(prov["generator"], DATASET_MANIFEST_SCHEMA, "provenance.generator")
    _require_str(prov["generated_at"], DATASET_MANIFEST_SCHEMA, "provenance.generated_at")
    _require_hex_digest(obj["digest"], DATASET_MANIFEST_SCHEMA, "digest")
    expected = dataset_manifest_digest(obj)
    if obj["digest"] != expected:
        _fail(
            DATASET_MANIFEST_SCHEMA,
            "digest",
            "does not match canonical manifest content",
            expected=expected,
            actual=obj["digest"],
        )
    return obj


def validate_contract(kind: str, obj: Any) -> dict[str, Any]:
    """Dispatch by contract name or schema id (fail-closed on unknown)."""
    validators = {
        ABILITY_CARD_SCHEMA: validate_ability_card,
        DECISION_TRACE_SCHEMA: validate_decision_trace,
        DOMAIN_PACK_SCHEMA: validate_domain_pack,
        DATASET_MANIFEST_SCHEMA: validate_dataset_manifest,
    }
    if kind not in validators:
        raise ModelFlywheelContractError(
            "UNKNOWN_CONTRACT",
            f"unknown contract: {kind}",
            {"available": sorted(validators)},
        )
    return validators[kind](obj)
