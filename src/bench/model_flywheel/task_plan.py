"""Contract validation for ``task_plan_event/1`` task–plan decision records.

The module is a pure, stdlib-only validator for the model flywheel's core
training-data unit defined in ``docs/model-training-task-plan-decision.md``.
It does not write events, touch a database, or mutate its inputs.
"""

from __future__ import annotations

import copy
import re
from datetime import datetime
from typing import Any

TASK_PLAN_EVENT_SCHEMA = "task_plan_event/1"
TASK_PLAN_OUTCOME_SCHEMA = "task_plan_outcome/1"
OUTCOME_FIELDS = ("execution", "verification", "measurements", "attribution")

SOURCE_VALUES = {"facet.work", "facet.chat", "tide.sprint", "api"}
RISK_VALUES = {"low", "medium", "high"}
GENERATION_SOURCE_VALUES = {"rule", "embedding", "template", "graph_search", "llm"}
SELECTOR_SOURCE_VALUES = {"rule", "embedding", "cpu_model", "qwen_lora", "orchestrator", "human"}
EXECUTION_STATUS_VALUES = {"passed", "failed", "done", "unavailable", "forced_closed"}
VERIFICATION_VERDICT_VALUES = {"pass", "fail", "unknown"}
LABEL_SOURCE_VALUES = {"deterministic", "human", "ai_reviewer", "none"}
FAILURE_CLASS_VALUES = {
    "coverage_gap",
    "selection_error",
    "candidate_recall_error",
    "execution_error",
    "environment_error",
    "verification_unknown",
    "none",
}

_SHA256_RE = re.compile(r"^sha256:[0-9a-f]{64}$")


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_nonneg_number(value: Any) -> bool:
    return _is_number(value) and value >= 0


def _is_int_nonneg(value: Any) -> bool:
    return _is_int(value) and value >= 0


def _is_nonempty_str(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _is_iso_datetime_with_tz(value: Any) -> bool:
    if not _is_nonempty_str(value):
        return False
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return False
    return parsed.tzinfo is not None


def _validate_candidate(candidate: Any, index: int, errors: list[str]) -> None:
    prefix = f"candidates[{index}]"
    if not isinstance(candidate, dict):
        errors.append(f"{prefix}: must be an object")
        return
    if not _is_nonempty_str(candidate.get("plan_id")):
        errors.append(f"{prefix}.plan_id: required non-empty string")
    plan_hash = candidate.get("plan_hash")
    if not (_is_nonempty_str(plan_hash) and _SHA256_RE.match(plan_hash.strip())):
        errors.append(f"{prefix}.plan_hash: must be sha256:<64 hex>")
    abilities = candidate.get("abilities")
    if not isinstance(abilities, list) or not abilities:
        errors.append(f"{prefix}.abilities: required non-empty list")
    else:
        for ability_index, ability in enumerate(abilities):
            if isinstance(ability, str):
                ok = _is_nonempty_str(ability)
            elif isinstance(ability, dict):
                ok = _is_nonempty_str(ability.get("id"))
            else:
                ok = False
            if not ok:
                errors.append(f"{prefix}.abilities[{ability_index}]: must be non-empty string or object with id")
    edges = candidate.get("edges")
    if edges is not None:
        if not isinstance(edges, list):
            errors.append(f"{prefix}.edges: must be a list")
        else:
            for edge_index, edge in enumerate(edges):
                if not isinstance(edge, dict) or not _is_nonempty_str(edge.get("from")) or not _is_nonempty_str(edge.get("to")):
                    errors.append(f"{prefix}.edges[{edge_index}]: must have non-empty from/to")
    if candidate.get("generation_source") not in GENERATION_SOURCE_VALUES:
        errors.append(
            f"{prefix}.generation_source: must be one of {sorted(GENERATION_SOURCE_VALUES)}"
        )
    eligible = candidate.get("eligible")
    if not isinstance(eligible, bool):
        errors.append(f"{prefix}.eligible: must be boolean")
    elif eligible is False and not _is_nonempty_str(candidate.get("ineligible_reason")):
        errors.append(f"{prefix}.ineligible_reason: required when eligible=false")


def _validate_decision_parts(event: dict[str, Any], errors: list[str]) -> None:
    if event.get("schema") != TASK_PLAN_EVENT_SCHEMA:
        errors.append(f"schema: must be {TASK_PLAN_EVENT_SCHEMA!r}")
    for field in ("event_id", "task_id", "tenant_id", "domain"):
        if not _is_nonempty_str(event.get(field)):
            errors.append(f"{field}: required non-empty string")
    if not _is_iso_datetime_with_tz(event.get("occurred_at")):
        errors.append("occurred_at: required ISO-8601 datetime with timezone")
    if event.get("source") not in SOURCE_VALUES:
        errors.append(f"source: must be one of {sorted(SOURCE_VALUES)}")

    snapshot = event.get("catalog_snapshot")
    if not isinstance(snapshot, dict):
        errors.append("catalog_snapshot: required object")
    else:
        if not _is_nonempty_str(snapshot.get("digest")):
            errors.append("catalog_snapshot.digest: required non-empty string")
        if not _is_int_nonneg(snapshot.get("ability_count")):
            errors.append("catalog_snapshot.ability_count: required non-negative integer")

    task = event.get("task")
    if not isinstance(task, dict):
        errors.append("task: required object")
    else:
        if not _is_nonempty_str(task.get("goal")):
            errors.append("task.goal: required non-empty string")
        acceptance_ids = task.get("acceptance_ids")
        if not isinstance(acceptance_ids, list) or not all(_is_nonempty_str(x) for x in acceptance_ids):
            errors.append("task.acceptance_ids: required list of non-empty strings")
        if not _is_nonempty_str(task.get("split_group")):
            errors.append("task.split_group: required non-empty string")
        constraints = task.get("constraints")
        if constraints is not None:
            if not isinstance(constraints, dict):
                errors.append("task.constraints: must be an object")
            else:
                for numeric_field in ("deadline_ms", "cost_limit"):
                    if numeric_field in constraints and not _is_nonneg_number(constraints.get(numeric_field)):
                        errors.append(f"task.constraints.{numeric_field}: must be a non-negative number")
                if "risk" in constraints and constraints.get("risk") not in RISK_VALUES:
                    errors.append(f"task.constraints.risk: must be one of {sorted(RISK_VALUES)}")

    candidates = event.get("candidates")
    if not isinstance(candidates, list):
        errors.append("candidates: required list")
        candidates = []
    else:
        seen_plan_ids: set[str] = set()
        for index, candidate in enumerate(candidates):
            _validate_candidate(candidate, index, errors)
            plan_id = candidate.get("plan_id") if isinstance(candidate, dict) else None
            if _is_nonempty_str(plan_id):
                if plan_id in seen_plan_ids:
                    errors.append(f"candidates[{index}].plan_id: duplicate plan_id {plan_id!r}")
                seen_plan_ids.add(plan_id)

    decision = event.get("decision")
    if not isinstance(decision, dict):
        errors.append("decision: required object")
        return
    plan_id = decision.get("plan_id")
    fallback_required = decision.get("fallback_required")
    if not isinstance(fallback_required, bool):
        errors.append("decision.fallback_required: required boolean")
    if plan_id is not None and not _is_nonempty_str(plan_id):
        errors.append("decision.plan_id: must be non-empty string or null")
    if decision.get("selector_source") not in SELECTOR_SOURCE_VALUES:
        errors.append(
            f"decision.selector_source: must be one of {sorted(SELECTOR_SOURCE_VALUES)}"
        )
    if "model_id" in decision and decision.get("model_id") is not None and not _is_nonempty_str(decision.get("model_id")):
        errors.append("decision.model_id: must be non-empty string or null")
    confidence = decision.get("confidence")
    if not _is_number(confidence) or not (0 <= confidence <= 1):
        errors.append("decision.confidence: must be a number in [0, 1]")

    by_id = {
        c.get("plan_id"): c
        for c in candidates
        if isinstance(c, dict) and _is_nonempty_str(c.get("plan_id"))
    }
    if fallback_required is True:
        if not candidates and plan_id is not None:
            errors.append("decision.plan_id: must be null when there are no candidates")
        if plan_id is not None and plan_id not in by_id:
            errors.append("decision.plan_id: selected plan is not present in candidates")
    elif fallback_required is False:
        if not candidates:
            errors.append("candidates: must not be empty when fallback_required=false")
        if not _is_nonempty_str(plan_id):
            errors.append("decision.plan_id: required when fallback_required=false")
        elif plan_id not in by_id:
            errors.append("decision.plan_id: selected plan is not present in candidates")
        elif by_id[plan_id].get("eligible") is not True:
            errors.append("decision.plan_id: selected candidate must have eligible=true")


def validate_decision_snapshot(event: Any) -> list[str]:
    """Validate a decision-time snapshot; outcome fields are forbidden."""
    if not isinstance(event, dict):
        return ["event: must be an object"]
    errors: list[str] = []
    for field in OUTCOME_FIELDS:
        if field in event:
            errors.append(f"{field}: outcome field not allowed in decision snapshot")
    _validate_decision_parts(event, errors)
    return errors


def _validate_execution(value: Any, errors: list[str]) -> None:
    if not isinstance(value, dict):
        errors.append("execution: must be an object")
        return
    if value.get("status") not in EXECUTION_STATUS_VALUES:
        errors.append(f"execution.status: must be one of {sorted(EXECUTION_STATUS_VALUES)}")
    if not _is_nonempty_str(value.get("harness")):
        errors.append("execution.harness: required non-empty string")
    if not _is_int_nonneg(value.get("retries")):
        errors.append("execution.retries: required non-negative integer")
    steps = value.get("steps")
    if not isinstance(steps, list):
        errors.append("execution.steps: required list")
        return
    for index, step in enumerate(steps):
        prefix = f"execution.steps[{index}]"
        if not isinstance(step, dict):
            errors.append(f"{prefix}: must be an object")
            continue
        if not _is_nonempty_str(step.get("ability_id")):
            errors.append(f"{prefix}.ability_id: required non-empty string")
        if not _is_nonempty_str(step.get("status")):
            errors.append(f"{prefix}.status: required non-empty string")
        for numeric_field in ("latency_ms", "cost"):
            if numeric_field in step and not _is_nonneg_number(step.get(numeric_field)):
                errors.append(f"{prefix}.{numeric_field}: must be a non-negative number")


def _validate_verification(value: Any, errors: list[str]) -> None:
    if not isinstance(value, dict):
        errors.append("verification: must be an object")
        return
    if value.get("verdict") not in VERIFICATION_VERDICT_VALUES:
        errors.append(f"verification.verdict: must be one of {sorted(VERIFICATION_VERDICT_VALUES)}")
    for field in ("verifier_refs", "failure_reasons"):
        field_value = value.get(field)
        if not isinstance(field_value, list) or not all(_is_nonempty_str(x) for x in field_value):
            errors.append(f"verification.{field}: required list of non-empty strings")
    if value.get("label_source") not in LABEL_SOURCE_VALUES:
        errors.append(
            f"verification.label_source: must be one of {sorted(LABEL_SOURCE_VALUES)} "
            "(machine_self_eval is not accepted)"
        )


def _validate_measurements(value: Any, errors: list[str]) -> None:
    if not isinstance(value, dict):
        errors.append("measurements: must be an object")
        return
    for field in ("latency_ms", "cost", "tokens", "tool_calls"):
        if not _is_nonneg_number(value.get(field)):
            errors.append(f"measurements.{field}: required non-negative number")


def _validate_attribution(value: Any, errors: list[str]) -> None:
    if not isinstance(value, dict):
        errors.append("attribution: must be an object")
        return
    if value.get("failure_class") not in FAILURE_CLASS_VALUES:
        errors.append(
            f"attribution.failure_class: must be one of {sorted(FAILURE_CLASS_VALUES)}"
        )


def validate_outcome_segment(outcome: Any) -> list[str]:
    """Validate the outcome segment (execution/verification/measurements/attribution)."""
    if not isinstance(outcome, dict):
        return ["outcome: must be an object"]
    errors: list[str] = []
    for field in OUTCOME_FIELDS:
        if field not in outcome:
            errors.append(f"{field}: required in outcome segment")
    if "execution" in outcome:
        _validate_execution(outcome.get("execution"), errors)
    if "verification" in outcome:
        _validate_verification(outcome.get("verification"), errors)
    if "measurements" in outcome:
        _validate_measurements(outcome.get("measurements"), errors)
    if "attribution" in outcome:
        _validate_attribution(outcome.get("attribution"), errors)
    return errors


def validate_task_plan_event(event: Any) -> list[str]:
    """Validate a complete event; outcome fields are optional but atomic when present."""
    if not isinstance(event, dict):
        return ["event: must be an object"]
    decision_part = {key: value for key, value in event.items() if key not in OUTCOME_FIELDS}
    errors = validate_decision_snapshot(decision_part)
    present_outcome = [field for field in OUTCOME_FIELDS if field in event]
    if present_outcome:
        outcome = {field: event.get(field) for field in OUTCOME_FIELDS if field in event}
        errors.extend(validate_outcome_segment(outcome))
    return errors


def validate_task_plan_outcome_envelope(event: Any) -> list[str]:
    """Validate an append-only outcome record linked to a decision event."""
    if not isinstance(event, dict):
        return ["event: must be an object"]
    errors: list[str] = []
    if event.get("schema") != TASK_PLAN_OUTCOME_SCHEMA:
        errors.append(f"schema: must be {TASK_PLAN_OUTCOME_SCHEMA!r}")
    for field in ("event_id", "task_id"):
        if not _is_nonempty_str(event.get(field)):
            errors.append(f"{field}: required non-empty string")
    occurred_at = event.get("occurred_at")
    if occurred_at is not None and not _is_iso_datetime_with_tz(occurred_at):
        errors.append("occurred_at: must be an ISO-8601 datetime with timezone when present")
    outcome = {field: event.get(field) for field in OUTCOME_FIELDS if field in event}
    missing = [field for field in OUTCOME_FIELDS if field not in event]
    if missing:
        errors.append(f"outcome: missing required fields: {', '.join(missing)}")
    else:
        errors.extend(validate_outcome_segment(outcome))
    return errors


def split_decision_and_outcome(event: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """Split an event into a decision snapshot and an outcome segment.

    The decision snapshot never contains outcome fields. The outcome segment is
    returned empty when the event carries no outcome; when present it is tagged
    with ``event_id`` and ``task_id`` for append-only ledger linkage.
    """
    decision = {
        key: copy.deepcopy(value)
        for key, value in event.items()
        if key not in OUTCOME_FIELDS
    }
    outcome: dict[str, Any] = {}
    if any(field in event for field in OUTCOME_FIELDS):
        for field in OUTCOME_FIELDS:
            if field in event:
                outcome[field] = copy.deepcopy(event[field])
        if event.get("event_id") is not None:
            outcome["event_id"] = event.get("event_id")
        if event.get("task_id") is not None:
            outcome["task_id"] = event.get("task_id")
    return decision, outcome


def split_outcome_envelope(event: dict[str, Any]) -> dict[str, Any]:
    """Extract the outcome segment from a standalone outcome envelope."""
    outcome = {
        field: copy.deepcopy(event[field])
        for field in OUTCOME_FIELDS
        if field in event
    }
    for field in ("event_id", "task_id", "tenant_id", "domain", "occurred_at", "run_id", "source"):
        if event.get(field) is not None:
            outcome[field] = copy.deepcopy(event[field])
    return outcome
