"""Pure contract tests for bench-observation P1."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from src.bench.obs.contracts import (
    OBS_SCHEMA_VERSION,
    ObsContractError,
    validate_catalog,
    validate_definition,
    validate_fact,
    validate_snapshot,
)
from src.bench.obs.catalog import load_seed_catalog
from src.bench.obs.evaluators.tide import round1, round2


def _valid_fact():
    now = datetime(2026, 12, 20, 0, 0, tzinfo=timezone.utc)
    return {
        "fact_id": "tide.task_event:1",
        "tenant_id": "finddata",
        "event_id": "task_events:1",
        "schema_name": "tide.task_event",
        "schema_version": 1,
        "occurred_at": now,
        "recorded_at": now,
        "owner": {"domain_id": "tide", "workspace_id": "tide-exec", "owner": "tide-team"},
        "source": {"system": "tide", "table_or_endpoint": "public.task_events", "collector_id": "tide.collector"},
        "subject": {"kind": "task", "key": "task:t1"},
        "dimensions": {},
        "payload": {"event_type": "task.done", "task_id": "t1", "at_ms": 1797724800000},
        "evidence_refs": [],
    }


def test_validate_fact_accepts_obs_fact_v1():
    fact = validate_fact(_valid_fact())
    assert fact["schema_name"] == "tide.task_event"


def test_validate_fact_rejects_missing_required_and_unknown_schema():
    bad = _valid_fact()
    del bad["owner"]
    with pytest.raises(ObsContractError) as exc:
        validate_fact(bad)
    assert "owner" in str(exc.value)

    bad2 = _valid_fact()
    bad2["schema_name"] = "tide.unknown"
    with pytest.raises(ObsContractError):
        validate_fact(bad2)

    bad3 = _valid_fact()
    bad3["payload"]["event_type"] = "task.exploded"
    with pytest.raises(ObsContractError):
        validate_fact(bad3)


def test_seed_catalog_validates_and_has_ratio_fields():
    payload = load_seed_catalog()
    defs = {d["id"]: d for d in payload["definitions"]}
    assert len(defs) == 64
    assert sum(1 for d in defs.values() if not d["id"].startswith("tide.batch.")) == 41
    assert sum(1 for d in defs.values() if d["id"].startswith("tide.batch.")) == 23
    assert "tide.eval.slot_hours_per_card_attributed_effective" in defs
    assert "tide.cycle_p50" in defs and "tide.batch.landing_wait_share_p50" in defs
    assert defs["retro.gate_pass_code"]["decision_use"]["supports"]
    assert defs["tide.sessions_per_done_card"]["null_policy"]["result"].startswith("value=null")


def test_validate_definition_rejects_missing_decision_or_deprecated_superseded_by():
    base = load_seed_catalog()["definitions"][0]
    bad = dict(base)
    bad.pop("decision_use")
    with pytest.raises(ObsContractError):
        validate_definition(bad)
    dep = dict(base)
    dep["status"] = "deprecated"
    with pytest.raises(ObsContractError) as exc:
        validate_definition(dep)
    assert "superseded_by" in str(exc.value)


def test_validate_catalog_rejects_duplicate_definition_version():
    payload = load_seed_catalog()
    payload["definitions"] = [payload["definitions"][0], dict(payload["definitions"][0])]
    with pytest.raises(ObsContractError) as exc:
        validate_catalog(payload)
    assert "duplicate definition" in str(exc.value)


def test_snapshot_no_denominator_must_be_null():
    snap = {
        "snapshot_id": "s1",
        "revision": 1,
        "definition_id": "tide.sessions_per_done_card",
        "definition_version": 1,
        "catalog_digest": "abc",
        "tenant_id": "finddata",
        "window_start": "2026-12-19T16:00:00Z",
        "window_end": "2026-12-20T16:00:00Z",
        "bucket": "2026-12-20",
        "cohort_key": "c1",
        "value": None,
        "numerator": 10,
        "denominator": 0,
        "sample_count": 0,
        "quality": {"status": "no_denominator", "gaps": [{"code": "zero_done_cards", "detail": "x"}]},
        "source_reconciliation": {},
        "dimensions": {"window_date": "2026-12-20", "timezone": "Asia/Shanghai"},
        "computed_at": "2026-12-21T00:00:00Z",
        "payload": {},
    }
    validate_snapshot(snap)
    bad = dict(snap)
    bad["value"] = 0
    with pytest.raises(ObsContractError):
        validate_snapshot(bad)


def test_js_rounding_matches_v2_rounding():
    assert round1(2.25) == 2.3
    assert round2(1.125) == 1.13
    assert OBS_SCHEMA_VERSION == "obs.fact/v1"