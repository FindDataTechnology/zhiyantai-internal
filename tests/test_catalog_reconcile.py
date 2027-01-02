from __future__ import annotations

from src.bench.model_flywheel.catalog_reconcile import (
    classify_catalog_only,
    reconcile_catalog_only,
    render_reconciliation_markdown,
)


def _inventory():
    return {
        "catalog_only_entries": [
            {"id": "live-one", "label": "Live", "pack_id": None, "skills_count": 0},
            {"id": "pack-ref", "label": "Pack", "pack_id": "p1", "skills_count": 13},
            {"id": "pack-only", "label": "PackOnly", "pack_id": "p2", "skills_count": 2},
            {"id": "stale-one", "label": "Stale", "pack_id": None, "skills_count": 0},
        ],
        "consumer_refs": {"refs": [{"id": "pack-ref", "count": 1, "resolved": True}]},
    }


def test_classify_priorities():
    assert classify_catalog_only({"pack_id": "p1", "skills_count": 13}, consumer_referenced=True, live={"registered": True})[0] == "live_published_missing_manifest"
    assert classify_catalog_only({"pack_id": "p1", "skills_count": 13}, consumer_referenced=True, live={"registered": False})[0] == "consumer_referenced_missing_manifest"
    assert classify_catalog_only({"pack_id": "p2", "skills_count": 2}, consumer_referenced=False, live={"registered": False})[0] == "catalog_only_with_pack_no_manifest"
    assert classify_catalog_only({"pack_id": None, "skills_count": 0}, consumer_referenced=False, live={"registered": False})[0] == "stale_or_candidate_entry"


def test_reconcile_uses_live_and_consumer_refs():
    live = {
        "live-one": {"http_status": 200, "registered": True},
        "pack-ref": {"http_status": 404, "registered": False},
        "pack-only": {"http_status": 404, "registered": False},
        "stale-one": {"http_status": 404, "registered": False},
    }
    report = reconcile_catalog_only(_inventory(), live=live, api_base="https://facet.example")
    assert report["summary"]["catalog_only_total"] == 4
    assert report["summary"]["live_registered_count"] == 1
    assert report["summary"]["consumer_referenced_count"] == 1
    by_id = {row["id"]: row for row in report["entries"]}
    assert by_id["live-one"]["classification"] == "live_published_missing_manifest"
    assert by_id["pack-ref"]["classification"] == "consumer_referenced_missing_manifest"
    assert by_id["pack-only"]["classification"] == "catalog_only_with_pack_no_manifest"
    assert by_id["stale-one"]["classification"] == "stale_or_candidate_entry"
    md = render_reconciliation_markdown(report)
    assert "consumer_referenced_missing_manifest" in md
    assert "stale_or_candidate_entry" in md
