"""Contract validators for bench-observation (obs.fact/v1, catalog, snapshot).

Frozen semantics from ``docs/bench-observation-contract.md``:
- facts are append-only, idempotent by (tenant_id, event_id);
- definitions are immutable per (metric id, version);
- snapshots are append-only and denominator zero is reported as unavailable /
  no_denominator with null value, never coerced to 0.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import json

import yaml

from src.bench.distribution import canonical_digest

OBS_SCHEMA_VERSION = "obs.fact/v1"
CATALOG_SCHEMA = "bench-observation-catalog/v1"
SNAPSHOT_SCHEMA = "obs.snapshot/v1"
API_SCHEMA = "bench-observation-api/v1"

VALID_KINDS = {"metric", "check"}
VALID_STATUSES = {"draft", "active", "deprecated"}
QUALITY_STATUSES = {"ok", "partial", "unavailable", "no_denominator", "stale"}

REQUIRED_FACT_KEYS = {
    "event_id",
    "schema_name",
    "schema_version",
    "occurred_at",
    "recorded_at",
    "owner",
    "source",
    "subject",
    "dimensions",
    "payload",
    "evidence_refs",
}

# Built-in fact schemas for the first domain (Tide). Extending the registry is
# an additive code change; unknown schema names are rejected fail-closed.
FACT_SCHEMAS: dict[str, dict[str, Any]] = {
    "tide.task_event": {
        "version": 1,
        "required_payload": ["event_type", "task_id", "at_ms"],
        "event_types": [
            "task.done",
            "task.gate_settled",
            "task.skip_ci_pending",
            "task.wave_forced_closed",
        ],
    },
    "tide.sprint_packet": {
        "version": 1,
        "required_payload": [
            "sprint_id",
            "packet_id",
            "task_id",
            "status",
            "outcome_status",
            "bucket",
        ],
    },
    "tide.session_opened": {
        "version": 1,
        "required_payload": ["session_id", "task_id", "opened_at_ms"],
    },
    "tide.session_closed": {
        "version": 1,
        "required_payload": ["session_id", "task_id", "closed_at_ms"],
    },
    "facet.metric_snapshot": {
        "version": 1,
        "required_payload": ["metric_id", "bucket", "collector_id", "taken_at_ms"],
    },
    "tide.task_claim": {
        "version": 1,
        "required_payload": ["task_id", "started_at_ms", "closed_at_ms"],
    },
    "tide.task_created": {
        "version": 1,
        "required_payload": ["task_id", "created_at_ms"],
    },
    "tide.session_refusal": {
        "version": 1,
        "required_payload": ["at_ms", "reason"],
    },
    "tide.batch_snapshot": {
        "version": 1,
        "required_payload": ["metric_id", "bucket", "taken_at_ms", "window_days"],
    },
    "collab.metric_snapshot": {
        "version": 1,
        "required_payload": [
            "metric_id",
            "cohort_key",
            "window_start_ms",
            "window_end_ms",
            "computed_at_ms",
            "catalog_version",
        ],
    },
    "solution_ops.ops_snapshot": {
        "version": 1,
        "required_payload": ["domain", "generated_at_ms", "status", "metrics"],
    },
    "pack.metric_snapshot": {
        "version": 1,
        "required_payload": ["metric_id", "bucket", "taken_at_ms", "collector_id"],
    },
    "decision.event": {
        "version": 1,
        "required_payload": [
            "decision_id",
            "domain",
            "decision_type",
            "subject_type",
            "subject_id",
            "decided_at_ms",
            "bucket",
            "decision",
            "outcome",
        ],
    },
    "ability.snapshot": {
        "version": 1,
        "required_payload": [
            "ability_id",
            "version",
            "digest",
            "published_at_ms",
            "bucket",
            "manifest",
        ],
    },
    "ability.relation": {
        "version": 1,
        "required_payload": [
            "relation_id",
            "relation",
            "from",
            "created_at_ms",
            "bucket",
        ],
    },
    "ability.spawn_execution": {
        "version": 1,
        "required_payload": [
            "execution_id",
            "mount_id",
            "ability_count",
            "ability_set_digest",
            "abilities",
            "created_at_ms",
            "bucket",
        ],
    },
    "facet.work_record": {
        "version": 1,
        "required_payload": ["record_seq", "kind", "task_id", "at_ms", "record"],
    },
    "facet.work_task": {
        "version": 1,
        "required_payload": ["task_id", "space", "state", "updated_at_ms", "task"],
    },
}

_REQUIRED_DEFINITION_FIELDS = [
    "id",
    "version",
    "title",
    "description",
    "owner",
    "status",
    "kind",
    "unit",
    "population",
    "numerator",
    "exclusions",
    "null_policy",
    "dimensions",
    "freshness",
    "evaluator",
    "decision_use",
]

_REQUIRED_SNAPSHOT_FIELDS = [
    "snapshot_id",
    "revision",
    "definition_id",
    "definition_version",
    "catalog_digest",
    "tenant_id",
    "window_start",
    "window_end",
    "bucket",
    "cohort_key",
    "value",
    "numerator",
    "denominator",
    "sample_count",
    "quality",
    "source_reconciliation",
    "dimensions",
    "computed_at",
    "payload",
]


class ObsContractError(ValueError):
    """Raised when an observation payload violates the frozen contract."""

    def __init__(self, message: str, *, field: str | None = None, errors: list[str] | None = None):
        super().__init__(message)
        self.field = field
        self.errors = errors or []


def canonical_json(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def digest_of(payload: Any) -> str:
    return canonical_digest(payload)


def _parse_ts(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if not isinstance(value, str) or not value.strip():
        raise ObsContractError("timestamp must be ISO8601 string or datetime")
    text = value.replace("Z", "+00:00")
    dt = datetime.fromisoformat(text)
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _is_nonempty_str(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _validate_owner(owner: Any, errors: list[str]) -> None:
    if not isinstance(owner, dict):
        errors.append("owner must be an object")
        return
    for key in ("domain_id", "workspace_id", "owner"):
        if not _is_nonempty_str(owner.get(key)):
            errors.append(f"owner.{key} must be a non-empty string")


def _validate_source(source: Any, errors: list[str]) -> None:
    if not isinstance(source, dict):
        errors.append("source must be an object")
        return
    for key in ("system", "table_or_endpoint", "collector_id"):
        if not _is_nonempty_str(source.get(key)):
            errors.append(f"source.{key} must be a non-empty string")


def validate_fact(fact: Any) -> dict[str, Any]:
    """Validate one obs.fact/v1 envelope; raises ObsContractError on failure."""
    errors: list[str] = []
    if not isinstance(fact, dict):
        raise ObsContractError("fact must be an object", errors=["fact must be an object"])
    missing = sorted(REQUIRED_FACT_KEYS - set(fact))
    if missing:
        errors.append(f"missing required keys: {', '.join(missing)}")
    for key in ("event_id", "schema_name", "tenant_id"):
        if key in fact and not _is_nonempty_str(fact.get(key)):
            errors.append(f"{key} must be a non-empty string")
    if "schema_version" in fact and (not isinstance(fact["schema_version"], int) or fact["schema_version"] < 1):
        errors.append("schema_version must be a positive integer")
    if "schema_name" in fact:
        schema = FACT_SCHEMAS.get(fact["schema_name"])
        if schema is None:
            errors.append(f"unknown schema_name: {fact['schema_name']}")
        elif schema.get("version") != fact.get("schema_version"):
            errors.append(
                f"schema_version mismatch for {fact['schema_name']}: expected {schema.get('version')}"
            )
    for key in ("occurred_at", "recorded_at"):
        if key in fact:
            try:
                _parse_ts(fact[key])
            except ObsContractError:
                errors.append(f"{key} must be an ISO8601 timestamp")
    _validate_owner(fact.get("owner"), errors)
    _validate_source(fact.get("source"), errors)
    if not isinstance(fact.get("subject"), dict) or not _is_nonempty_str(fact["subject"].get("kind")) or not _is_nonempty_str(fact["subject"].get("key")):
        errors.append("subject must have non-empty kind and key")
    if not isinstance(fact.get("dimensions"), dict):
        errors.append("dimensions must be an object")
    if not isinstance(fact.get("payload"), dict):
        errors.append("payload must be an object")
    if not isinstance(fact.get("evidence_refs"), list):
        errors.append("evidence_refs must be a list")
    schema = FACT_SCHEMAS.get(fact.get("schema_name"))
    payload = fact.get("payload")
    if schema and isinstance(payload, dict):
        for key in schema.get("required_payload", []):
            if key not in payload or payload[key] is None:
                errors.append(f"payload.{key} is required for {fact['schema_name']}")
        allowed_events = schema.get("event_types")
        if allowed_events and payload.get("event_type") not in allowed_events:
            errors.append(f"payload.event_type must be one of {allowed_events}")
    if errors:
        raise ObsContractError("; ".join(errors), field="fact", errors=errors)
    return fact


def validate_definition(defn: Any) -> dict[str, Any]:
    """Validate one MetricDefinition entry; raises ObsContractError."""
    errors: list[str] = []
    if not isinstance(defn, dict):
        raise ObsContractError("definition must be an object", errors=["definition must be an object"])
    for key in _REQUIRED_DEFINITION_FIELDS:
        if key not in defn or defn.get(key) is None:
            errors.append(f"missing required field: {key}")
    for key in ("id", "title", "description", "unit", "population", "numerator"):
        if key in defn and not _is_nonempty_str(defn.get(key)):
            errors.append(f"{key} must be a non-empty string")
    if "id" in defn and isinstance(defn["id"], str) and not defn["id"].startswith((
        "tide.", "retro.", "collab.", "solution_ops.", "eval.", "pack.",
        "host.", "facet.", "commitment.", "blueprint.", "capability.",
    )):
        errors.append("definition id must be namespaced by domain/owner (e.g. tide., host., facet.)")
    if "version" in defn and (not isinstance(defn["version"], int) or defn["version"] < 1):
        errors.append("version must be a positive integer")
    if defn.get("kind") not in VALID_KINDS:
        errors.append(f"kind must be one of {sorted(VALID_KINDS)}")
    if defn.get("status") not in VALID_STATUSES:
        errors.append(f"status must be one of {sorted(VALID_STATUSES)}")
    if defn.get("status") == "deprecated" and not _is_nonempty_str(defn.get("superseded_by")):
        errors.append("deprecated definition must carry superseded_by")
    if defn.get("kind") == "metric":
        denom = defn.get("denominator")
        if not isinstance(denom, dict) or not _is_nonempty_str(denom.get("description")):
            errors.append("ratio metric must define denominator.description (or use kind=check for counts)")
    exclusions = defn.get("exclusions")
    if not isinstance(exclusions, list) or not exclusions:
        errors.append("exclusions must be a non-empty list")
    else:
        for item in exclusions:
            if not isinstance(item, dict) or not all(_is_nonempty_str(item.get(k)) for k in ("code", "reason")):
                errors.append("each exclusion needs code and reason")
    null_policy = defn.get("null_policy")
    if not isinstance(null_policy, dict) or not all(_is_nonempty_str(null_policy.get(k)) for k in ("when", "result")):
        errors.append("null_policy must have when and result")
    if not isinstance(defn.get("dimensions"), list) or not defn["dimensions"]:
        errors.append("dimensions must be a non-empty list")
    freshness = defn.get("freshness")
    if not isinstance(freshness, dict) or not _is_nonempty_str(freshness.get("cadence")):
        errors.append("freshness.cadence is required")
    if not _is_nonempty_str(defn.get("evaluator")):
        errors.append("evaluator must be a non-empty string")
    decision_use = defn.get("decision_use")
    if isinstance(decision_use, str):
        decision_use = {"supports": [decision_use]}
    if not isinstance(decision_use, dict) or not isinstance(decision_use.get("supports"), list) or not decision_use["supports"]:
        errors.append("decision_use.supports must be a non-empty list")
    if "aliases" in defn and not isinstance(defn["aliases"], list):
        errors.append("aliases must be a list")
    if errors:
        raise ObsContractError("; ".join(errors), field="definition", errors=errors)
    return defn


def validate_catalog(payload: Any) -> list[dict[str, Any]]:
    """Validate a catalog release payload and return its definitions."""
    errors: list[str] = []
    if not isinstance(payload, dict):
        raise ObsContractError("catalog must be an object", errors=["catalog must be an object"])
    if payload.get("schema") != CATALOG_SCHEMA:
        errors.append(f"catalog.schema must be {CATALOG_SCHEMA}")
    if not _is_nonempty_str(payload.get("catalog_id")):
        errors.append("catalog_id is required")
    if not _is_nonempty_str(payload.get("catalog_release_id")):
        errors.append("catalog_release_id is required")
    if not _is_nonempty_str(payload.get("version")):
        errors.append("version is required")
    definitions = payload.get("definitions")
    if not isinstance(definitions, list) or not definitions:
        errors.append("definitions must be a non-empty list")
        definitions = []
    seen: set[str] = set()
    for defn in definitions:
        try:
            validate_definition(defn)
        except ObsContractError as exc:
            errors.extend(exc.errors or [str(exc)])
            continue
        metric_id = f"{defn['id']}@{defn['version']}"
        if metric_id in seen:
            errors.append(f"duplicate definition: {metric_id}")
        seen.add(metric_id)
    if errors:
        raise ObsContractError("; ".join(errors), field="catalog", errors=errors)
    return definitions


def load_catalog_file(path: str) -> dict[str, Any]:
    with open(path, "r", encoding="utf-8") as fh:
        payload = yaml.safe_load(fh)
    validate_catalog(payload)
    return payload


def validate_snapshot(snapshot: Any) -> dict[str, Any]:
    errors: list[str] = []
    if not isinstance(snapshot, dict):
        raise ObsContractError("snapshot must be an object", errors=["snapshot must be an object"])
    missing = sorted(set(_REQUIRED_SNAPSHOT_FIELDS) - set(snapshot))
    if missing:
        errors.append(f"missing required snapshot keys: {', '.join(missing)}")
    if "revision" in snapshot and (not isinstance(snapshot["revision"], int) or snapshot["revision"] < 1):
        errors.append("revision must be a positive integer")
    for key in ("snapshot_id", "definition_id", "catalog_digest", "tenant_id", "bucket", "cohort_key"):
        if key in snapshot and not _is_nonempty_str(snapshot.get(key)):
            errors.append(f"{key} must be a non-empty string")
    for key in ("window_start", "window_end", "computed_at"):
        if key in snapshot:
            try:
                _parse_ts(snapshot[key])
            except ObsContractError:
                errors.append(f"{key} must be an ISO8601 timestamp")
    if "value" in snapshot and snapshot["value"] is not None and not isinstance(snapshot["value"], (int, float)):
        errors.append("value must be a number or null")
    for key in ("numerator", "denominator"):
        if snapshot.get(key) is not None and not isinstance(snapshot[key], (int, float)):
            errors.append(f"{key} must be a number or null")
    if not isinstance(snapshot.get("sample_count"), int) or snapshot.get("sample_count", -1) < 0:
        errors.append("sample_count must be a non-negative integer")
    quality = snapshot.get("quality")
    if not isinstance(quality, dict) or quality.get("status") not in QUALITY_STATUSES or not isinstance(quality.get("gaps"), list):
        errors.append(f"quality must have status in {sorted(QUALITY_STATUSES)} and gaps list")
    if quality and quality.get("status") == "no_denominator":
        if snapshot.get("value") is not None:
            errors.append("no_denominator snapshot must have null value")
        if not quality.get("gaps"):
            errors.append("no_denominator snapshot must carry a gap explanation")
    if quality and quality.get("status") == "stale":
        if not quality.get("gaps"):
            errors.append("stale snapshot must carry a gap explanation")
    if quality and quality.get("status") == "unavailable":
        if not quality.get("gaps"):
            errors.append("unavailable snapshot must carry a gap explanation")
    if not isinstance(snapshot.get("source_reconciliation"), dict):
        errors.append("source_reconciliation must be an object")
    if not isinstance(snapshot.get("dimensions"), dict):
        errors.append("dimensions must be an object")
    if not isinstance(snapshot.get("payload"), dict):
        errors.append("payload must be an object")
    if errors:
        raise ObsContractError("; ".join(errors), field="snapshot", errors=errors)
    return snapshot


def iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def parse_ts(value: Any) -> datetime:
    return _parse_ts(value)