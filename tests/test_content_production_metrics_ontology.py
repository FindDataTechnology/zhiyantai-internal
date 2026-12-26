"""Content-production metrics ontology registration in Zhiyantai.

Covers the real ``metric`` domain for the content-production fleet: data-ontology
template gains the ``metric`` closed vocabulary, the ``content-production-metrics``
domain is created and re-anchored, 22 metric units + 3 layer concepts + reference
edges are written through authoring, and publishing yields an idempotent snapshot.
"""

from __future__ import annotations

import json

import pytest

from src.bench import (
    authoring,
    coverage_view,
    templates,
    content_production_metrics,
    workspaces,
)
from src.bench.promotion import SENSITIVITY_LEVELS
from src.bench.tiers import TIERS
from src.eval.store import ensure_schema


@pytest.fixture()
def db_conn(empty_db):  # noqa: F811 - provided by tests/conftest.py
    ensure_schema(db_path=empty_db)
    yield empty_db


def _seed_data_ontology_template(conn):
    return templates.create_template(
        conn,
        name="data-ontology",
        schema={
            "entity_types": ["dataset", "entity", "field", "concept"],
            "concept_structures": {
                "field": ["dataset", "name", "type", "nullable", "unique"],
                "entity": ["key", "name", "primary_key", "source_dataset"],
                "concept": ["definition", "source_refs"],
                "dataset": ["key", "name", "source_kind", "row_count", "columns"],
            },
            "relationship_kinds": ["n:1", "1:n", "m:n", "has_field", "references"],
            "tier_vocabulary": list(TIERS),
            "sensitivity_vocabulary": list(SENSITIVITY_LEVELS),
            "corpus_declaration": {"source_types": []},
            "layer": "industry",
            "authority": {"kind": "platform"},
        },
        created_by="system:test",
    )


def test_seed_shape_is_complete():
    seed = content_production_metrics.load_seed()
    assert seed["domain"]["key"] == "content-production-metrics"
    assert len(seed["metrics"]) == 22
    assert len(seed["layer_concepts"]) == 3
    er = next(m for m in seed["metrics"] if m["key"] == "engagement_rate")
    attrs = er["attrs"]
    assert er["metric_id"] == "fleet-packs.content-production.engagement_rate"
    assert "曝光或播放量" in attrs["formula"]
    assert "2 位小数" in attrs["rounding"]
    assert "未取得" in attrs["null_semantics"]
    assert "estimated:*" in attrs["excluded_sources"]
    assert attrs["data_source_verified_at"] is None
    for metric in seed["metrics"]:
        assert metric["attrs"]["metric_id"] == metric["metric_id"]
        for required in ("key", "name", "layer", "definition", "formula",
                         "unit", "grain", "sources", "owner", "status"):
            assert metric["attrs"].get(required) not in (None, "", [])


def test_register_publishes_content_production_metrics_idempotently(db_conn, tmp_path):
    _seed_data_ontology_template(db_conn)
    snapshot_path = tmp_path / "content-production-metrics-ontology.json"

    first = content_production_metrics.register(
        db_conn, actor="operator:test", export_snapshot=snapshot_path,
    )
    assert first["template"] == {"name": "data-ontology", "version": 2, "changed": True}
    assert first["domain"]["key"] == "content-production-metrics"
    assert first["domain"]["template_version"] == 2
    assert first["written"] == {"concepts": 3, "metrics": 22, "relationships": 27}
    assert first["publication"]["version"] == 1
    digest = first["publication"]["digest"]
    assert len(digest) == 64 and all(c in "0123456789abcdef" for c in digest)

    latest = templates.get_template(db_conn, name="data-ontology")
    assert latest["version"] == 2
    assert "metric" in latest["schema"]["entity_types"]
    assert latest["schema"]["concept_structures"]["metric"] == (
        content_production_metrics.METRIC_STRUCTURE
    )

    domain = workspaces.get_domain(db_conn, domain_key="content-production-metrics")
    assert domain["template_name"] == "data-ontology"
    assert domain["template_version"] == 2
    # Must live under data-ontology so the template's rulers resolve.
    assert domain["path"] == "data-ontology/content-production-metrics"

    counts = {
        r["kind"]: r["n"]
        for r in db_conn.execute(
            "SELECT kind, COUNT(*) AS n FROM knowledge_units "
            "WHERE namespace = 'content-production-metrics' AND (tags->>'deleted') IS NULL "
            "GROUP BY kind"
        ).fetchall()
    }
    assert counts == {"metric": 22, "concept": 3, "references": 27}

    # Derived metric -> input metric edge exists and is readable.
    edge_key = authoring.relationship_external_key(
        from_key="fleet-packs.content-production.engagement_rate",
        kind="references",
        to_key="fleet-packs.content-production.material_views",
    )
    edge = authoring.authoring_get_unit(
        db_conn, domain_key="content-production-metrics", kind="references", external_key=edge_key,
    )
    assert edge is not None
    assert edge["attrs"]["from_key"] == "fleet-packs.content-production.engagement_rate"
    assert edge["attrs"]["to_key"] == "fleet-packs.content-production.material_views"

    # Published pull payload has the exact shape content-production-fleet consumes.
    payload = json.loads(snapshot_path.read_text(encoding="utf-8"))
    assert payload["domain"] == "content-production-metrics"
    assert payload["template_name"] == "data-ontology"
    assert payload["template_version"] == 2
    assert payload["publication_version"] == 1
    assert payload["digest"] == digest
    assert len(payload["entities"]) == 25
    metric_entities = [e for e in payload["entities"] if e["kind"] == "metric"]
    assert len(metric_entities) == 22
    assert len(payload["relationships"]) == 27
    er = next(e for e in metric_entities
              if e["external_key"] == "fleet-packs.content-production.engagement_rate")
    assert "曝光或播放量" in er["attrs"]["formula"]
    assert er["tier"] == "silver"

    # Coverage policy declares content-production-metrics metric/concept as deliberate.
    coverage = coverage_view.domain_coverage(db_conn, domain=domain)
    assert coverage["deliberate"]["count"] == 25
    assert coverage["denominator"] == 0
    assert coverage["ratio"] is None

    # Second run: nothing rewritten, same publication version/digest.
    second = content_production_metrics.register(
        db_conn, actor="operator:test", export_snapshot=snapshot_path,
    )
    assert second["template"]["changed"] is False
    assert second["domain"]["changed"] is False
    assert second["written"] == {"concepts": 0, "metrics": 0, "relationships": 0}
    assert second["publication"]["version"] == 1
    assert second["publication"]["digest"] == digest


def test_dry_run_writes_nothing(db_conn):
    _seed_data_ontology_template(db_conn)
    out = content_production_metrics.register(
        db_conn, actor="operator:test", dry_run=True,
    )
    assert out["dry_run"] is True
    assert out["template"]["version"] == 2
    assert workspaces.get_domain(db_conn, domain_key="content-production-metrics") is None
    assert templates.get_template(db_conn, name="data-ontology")["version"] == 1