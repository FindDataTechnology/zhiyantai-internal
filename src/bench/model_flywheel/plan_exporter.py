"""Export ``task_plan_event/1`` ledgers and build plan-level datasets.

This is the phase-0/1 local pipeline described in
``docs/model-training-task-plan-decision.md``:

* ``export_plan_events`` validates an input JSONL ledger, splits each valid
  event into a decision snapshot and an outcome segment (label-leak safe), and
  writes an auditable export manifest.
* ``build_plan_dataset`` joins snapshots + outcomes by ``event_id`` and emits
  one ``task_plan_example/1`` row per labeled selected-plan decision, grouped
  splits, and an explicit per-domain readiness gate.

No database, network, or fabricated rows: invalid events are rejected and
counted, never silently repaired.
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from .task_plan import (
    OUTCOME_FIELDS,
    TASK_PLAN_OUTCOME_SCHEMA,
    split_decision_and_outcome,
    split_outcome_envelope,
    validate_task_plan_event,
    validate_task_plan_outcome_envelope,
)

PLAN_EXPORT_SCHEMA = "task_plan_event_export/1"
PLAN_DATASET_SCHEMA = "task_plan_dataset/1"
PLAN_EXAMPLE_SCHEMA = "task_plan_example/1"

DEFAULT_MIN_LABELED_PER_DOMAIN = 200
DEFAULT_MIN_FAILURES_PER_DOMAIN = 20
DEFAULT_MIN_HARNESSES_PER_DOMAIN = 2


class PlanExportError(RuntimeError):
    def __init__(self, code: str, message: str, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details or {}

    def as_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, "details": self.details}


def _now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _read_jsonl(path: Path) -> list[tuple[int, Any]]:
    rows: list[tuple[int, Any]] = []
    with open(path, encoding="utf-8") as fh:
        for line_no, line in enumerate(fh, start=1):
            if not line.strip():
                continue
            try:
                rows.append((line_no, json.loads(line)))
            except json.JSONDecodeError as exc:
                rows.append((line_no, {"__parse_error__": str(exc)}))
    return rows


def _input_files(path: str | Path) -> list[Path]:
    target = Path(path)
    if target.is_dir():
        files = sorted(p for p in target.rglob("*.jsonl") if p.is_file())
    elif target.is_file():
        files = [target]
    else:
        raise PlanExportError("EVENTS_NOT_FOUND", f"plan event input not found: {target}")
    if not files:
        raise PlanExportError("EVENTS_EMPTY", f"no .jsonl plan event files under {target}")
    return files


def _parse_time(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None


def _write_json(path: Path, obj: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _write_jsonl(path: Path, rows: Iterable[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")


def export_plan_events(
    events_path: str | Path,
    out_dir: str | Path,
    *,
    since: str | None = None,
    until: str | None = None,
    domain: str | None = None,
) -> dict[str, Any]:
    """Validate + split a JSONL ledger into decision snapshots and outcomes."""
    since_dt = _parse_time(since) if since else None
    until_dt = _parse_time(until) if until else None
    if since and since_dt is None:
        raise PlanExportError("INVALID_SINCE", f"since is not an ISO-8601 time with timezone: {since!r}")
    if until and until_dt is None:
        raise PlanExportError("INVALID_UNTIL", f"until is not an ISO-8601 time with timezone: {until!r}")

    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)

    decision_rows: list[dict[str, Any]] = []
    outcome_rows: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    valid_events: list[dict[str, Any]] = []
    embedded_outcome_count = 0
    total_rows = 0

    for path in _input_files(events_path):
        source_name = path.name
        for line_no, event in _read_jsonl(path):
            total_rows += 1
            if isinstance(event, dict) and "__parse_error__" in event:
                rejected.append({"source": source_name, "line": line_no, "errors": [event["__parse_error__"]]})
                continue
            is_outcome_envelope = isinstance(event, dict) and event.get("schema") == TASK_PLAN_OUTCOME_SCHEMA
            errors = (
                validate_task_plan_outcome_envelope(event)
                if is_outcome_envelope
                else validate_task_plan_event(event)
            )
            if errors:
                rejected.append(
                    {
                        "source": source_name,
                        "line": line_no,
                        "event_id": event.get("event_id") if isinstance(event, dict) else None,
                        "errors": errors,
                    }
                )
                continue
            occurred = _parse_time(event.get("occurred_at"))
            if since_dt is not None and occurred is not None and occurred < since_dt:
                continue
            if until_dt is not None and occurred is not None and occurred > until_dt:
                continue
            if domain and event.get("domain") != domain:
                continue
            valid_events.append(event)
            if is_outcome_envelope:
                outcome_rows.append(split_outcome_envelope(event))
                continue
            decision, outcome = split_decision_and_outcome(event)
            decision_rows.append(decision)
            if outcome:
                embedded_outcome_count += 1
                outcome_rows.append(outcome)

    _write_jsonl(out / "decision_snapshots.jsonl", decision_rows)
    _write_jsonl(out / "outcome_segments.jsonl", outcome_rows)
    if rejected:
        _write_jsonl(out / "rejected.jsonl", rejected)
    else:
        rejected_path = out / "rejected.jsonl"
        if rejected_path.exists():
            rejected_path.write_text("", encoding="utf-8")

    events_digest = "sha256:" + _sha256_text(
        _canonical_json(sorted(valid_events, key=lambda e: (e.get("occurred_at", ""), e.get("event_id", ""))))
    )
    labels = Counter(
        (r.get("verification") or {}).get("verdict") or "unknown" for r in outcome_rows
    )
    failure_classes = Counter(
        (r.get("attribution") or {}).get("failure_class") or "unknown" for r in outcome_rows
    )
    domains = Counter(r.get("domain") or "(missing)" for r in decision_rows)
    candidate_counts = Counter(len(r.get("candidates") or []) for r in decision_rows)
    catalog_digests = Counter(
        (r.get("catalog_snapshot") or {}).get("digest") or "(missing)" for r in decision_rows
    )

    manifest = {
        "schema": PLAN_EXPORT_SCHEMA,
        "created_at": _now_iso(),
        "source": {
            "path": str(events_path),
            "files": [str(_input_files(events_path)[0])] if len(_input_files(events_path)) == 1 else None,
            "since": since,
            "until": until,
            "domain": domain,
        },
        "total_rows": total_rows,
        "valid_events": len(decision_rows),
        "valid_decisions": len(decision_rows),
        "valid_outcomes": len(outcome_rows),
        "with_outcome": len(outcome_rows),
        "decision_with_embedded_outcome": embedded_outcome_count,
        "decision_only": len(decision_rows) - embedded_outcome_count,
        "rejected_events": len(rejected),
        "events_digest": events_digest,
        "label_counts": dict(sorted(labels.items())),
        "failure_class_counts": dict(sorted(failure_classes.items())),
        "domain_counts": dict(sorted(domains.items())),
        "candidate_count_distribution": {str(k): v for k, v in sorted(candidate_counts.items())},
        "catalog_digest_counts": dict(sorted(catalog_digests.items())),
        "files": {
            "decision_snapshots": {"path": "decision_snapshots.jsonl", "count": len(decision_rows)},
            "outcome_segments": {"path": "outcome_segments.jsonl", "count": len(outcome_rows)},
            "rejected": {"path": "rejected.jsonl", "count": len(rejected)},
        },
    }
    _write_json(out / "manifest.json", manifest)
    return manifest


def _split_for_group(split_group: str) -> str:
    """Deterministic 80/10/10 group split (same split_group never leaks across splits)."""
    digest = hashlib.sha256(split_group.encode("utf-8")).digest()
    bucket = int.from_bytes(digest[:8], "big") % 100
    if bucket < 80:
        return "train"
    if bucket < 90:
        return "validation"
    return "test"


def _example_from_joined(decision: dict[str, Any], outcome: dict[str, Any]) -> tuple[dict[str, Any] | None, str | None]:
    decision_field = decision.get("decision") or {}
    selected_id = decision_field.get("plan_id")
    if not selected_id:
        return None, "fallback_without_plan"
    candidates = decision.get("candidates") or []
    selected = next(
        (c for c in candidates if isinstance(c, dict) and c.get("plan_id") == selected_id),
        None,
    )
    if selected is None:
        return None, "selected_plan_missing"
    task = decision.get("task") or {}
    verification = outcome.get("verification") or {}
    attribution = outcome.get("attribution") or {}
    execution = outcome.get("execution") or {}
    measurements = outcome.get("measurements") or {}
    label = verification.get("verdict") if verification.get("verdict") in ("pass", "fail") else "unknown"
    return (
        {
            "schema": PLAN_EXAMPLE_SCHEMA,
            "event_id": decision.get("event_id"),
            "task_id": decision.get("task_id"),
            "tenant_id": decision.get("tenant_id"),
            "domain": decision.get("domain"),
            "occurred_at": decision.get("occurred_at"),
            "split_group": task.get("split_group"),
            "split": _split_for_group(str(task.get("split_group") or decision.get("task_id") or "")),
            "catalog_digest": (decision.get("catalog_snapshot") or {}).get("digest"),
            "goal": task.get("goal"),
            "acceptance_count": len(task.get("acceptance_ids") or []),
            "constraints": task.get("constraints") or {},
            "candidates": [
                {
                    "plan_id": c.get("plan_id"),
                    "plan_hash": c.get("plan_hash"),
                    "abilities": c.get("abilities") or [],
                    "generation_source": c.get("generation_source"),
                    "edges_count": len(c.get("edges") or []),
                    "eligible": c.get("eligible"),
                }
                for c in candidates
                if isinstance(c, dict)
            ],
            "plan": {
                "plan_id": selected.get("plan_id"),
                "plan_hash": selected.get("plan_hash"),
                "abilities": selected.get("abilities") or [],
                "generation_source": selected.get("generation_source"),
                "edges_count": len(selected.get("edges") or []),
            },
            "decision": {
                "selector_source": decision_field.get("selector_source"),
                "model_id": decision_field.get("model_id"),
                "confidence": decision_field.get("confidence"),
                "fallback_required": decision_field.get("fallback_required"),
                "candidate_pool_size": len(candidates),
            },
            "label": label,
            "label_source": verification.get("label_source"),
            "failure_class": attribution.get("failure_class"),
            "execution_status": execution.get("status"),
            "execution_harness": execution.get("harness"),
            "measurements": measurements,
        },
        None,
    )


def build_plan_dataset(
    export_dir: str | Path,
    out_dir: str | Path,
    *,
    min_labeled_per_domain: int = DEFAULT_MIN_LABELED_PER_DOMAIN,
    min_failures_per_domain: int = DEFAULT_MIN_FAILURES_PER_DOMAIN,
    min_harnesses_per_domain: int = DEFAULT_MIN_HARNESSES_PER_DOMAIN,
) -> dict[str, Any]:
    """Join exported snapshots/outcomes into plan examples + readiness manifest."""
    export_root = Path(export_dir)
    decision_path = export_root / "decision_snapshots.jsonl"
    outcome_path = export_root / "outcome_segments.jsonl"
    if not decision_path.exists() or not outcome_path.exists():
        raise PlanExportError(
            "EXPORT_FILES_MISSING",
            "export_dir must contain decision_snapshots.jsonl and outcome_segments.jsonl",
            {"export_dir": str(export_root)},
        )
    decisions = [row for _, row in _read_jsonl(decision_path)]
    outcomes = [row for _, row in _read_jsonl(outcome_path)]
    outcome_by_event = {
        row.get("event_id"): row for row in outcomes if isinstance(row, dict) and row.get("event_id")
    }

    examples: list[dict[str, Any]] = []
    skipped: Counter[str] = Counter()
    for decision in decisions:
        if not isinstance(decision, dict):
            skipped["invalid_decision_row"] += 1
            continue
        outcome = outcome_by_event.get(decision.get("event_id"))
        if outcome is None:
            skipped["pending_outcome"] += 1
            continue
        example, reason = _example_from_joined(decision, outcome)
        if reason:
            skipped[reason] += 1
            continue
        examples.append(example)

    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    _write_jsonl(out / "plan_examples.jsonl", examples)

    per_domain: dict[str, dict[str, Any]] = {}
    for example in examples:
        domain = example["domain"] or "(missing)"
        row = per_domain.setdefault(
            domain,
            {
                "examples": 0,
                "labeled": 0,
                "label_counts": Counter(),
                "failure_class_counts": Counter(),
                "harnesses": set(),
                "split_counts": Counter(),
            },
        )
        row["examples"] += 1
        row["label_counts"][example["label"]] += 1
        if example["label"] in ("pass", "fail"):
            row["labeled"] += 1
        row["failure_class_counts"][example["failure_class"] or "none"] += 1
        if example.get("execution_harness"):
            row["harnesses"].add(example["execution_harness"])
        row["split_counts"][example["split"]] += 1

    gate_domains: dict[str, dict[str, Any]] = {}
    ready_domains: list[str] = []
    for domain in sorted(per_domain):
        row = per_domain[domain]
        failures = row["label_counts"].get("fail", 0)
        blockers = []
        if row["labeled"] < min_labeled_per_domain:
            blockers.append(f"labeled_below_minimum: {row['labeled']} < {min_labeled_per_domain}")
        if failures < min_failures_per_domain:
            blockers.append(f"failures_below_minimum: {failures} < {min_failures_per_domain}")
        if len(row["harnesses"]) < min_harnesses_per_domain:
            blockers.append(f"harnesses_below_minimum: {len(row['harnesses'])} < {min_harnesses_per_domain}")
        ready = not blockers
        if ready:
            ready_domains.append(domain)
        gate_domains[domain] = {
            "examples": row["examples"],
            "labeled": row["labeled"],
            "label_counts": dict(sorted(row["label_counts"].items())),
            "failure_class_counts": dict(sorted(row["failure_class_counts"].items())),
            "harnesses": sorted(row["harnesses"]),
            "split_counts": dict(sorted(row["split_counts"].items())),
            "ready": ready,
            "blockers": blockers,
        }

    dataset_digest = "sha256:" + _sha256_text(_canonical_json(examples))
    source_manifest_path = export_root / "manifest.json"
    source_export_digest = None
    if source_manifest_path.exists():
        try:
            source_export_digest = json.loads(source_manifest_path.read_text(encoding="utf-8")).get("events_digest")
        except Exception:  # noqa: BLE001
            source_export_digest = None

    manifest = {
        "schema": PLAN_DATASET_SCHEMA,
        "created_at": _now_iso(),
        "source_export": {
            "path": str(export_root),
            "events_digest": source_export_digest,
            "decision_count": len(decisions),
            "outcome_count": len(outcomes),
        },
        "example_count": len(examples),
        "labeled_count": sum(1 for e in examples if e["label"] in ("pass", "fail")),
        "label_counts": dict(sorted(Counter(e["label"] for e in examples).items())),
        "skipped": dict(sorted(skipped.items())),
        "dataset_digest": dataset_digest,
        "gate": {
            "thresholds": {
                "min_labeled_per_domain": min_labeled_per_domain,
                "min_failures_per_domain": min_failures_per_domain,
                "min_harnesses_per_domain": min_harnesses_per_domain,
            },
            "ready": bool(ready_domains),
            "ready_domains": ready_domains,
            "domains": gate_domains,
        },
        "files": {"plan_examples": {"path": "plan_examples.jsonl", "count": len(examples)}},
    }
    _write_json(out / "manifest.json", manifest)
    return manifest


def plan_export_summary(manifest: dict[str, Any]) -> str:
    return (
        f"valid_events={manifest.get('valid_events', 0)} "
        f"with_outcome={manifest.get('with_outcome', 0)} "
        f"rejected={manifest.get('rejected_events', 0)}"
    )
