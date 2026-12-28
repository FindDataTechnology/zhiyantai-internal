#!/usr/bin/env python3
"""Generate the bench_obs Collab observation catalog from paas-tide's v7 metric catalog."""

from __future__ import annotations

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
SRC = Path("/Users/chengsishi/finddata/paas-tide/docs/long-term-collaboration-metrics.yaml")
OUT = ROOT / "src/bench/obs/catalogs/collab-observation-v7.yaml"

DIMENSIONS = [
    "bucket",
    "window_size",
    "tenant",
    "harness",
    "role",
    "profile_id",
    "profile_version",
    "generation",
    "git_sha",
    "blueprint_version",
    "window_start",
    "window_end",
]


def main():
    raw = yaml.safe_load(SRC.read_text(encoding="utf-8"))
    version = int(raw["version"])
    metrics = raw["metrics"]
    defs = []
    for m in metrics:
        metric_id = str(m["id"])
        title = str(m.get("title") or metric_id)
        definition = str(m.get("definition") or "").strip()
        numerator = str(m.get("numerator") or "见 definition").strip()
        denominator = str(m.get("denominator") or "无分母 / 非比率指标")
        kind = "metric"
        defs.append(
            {
                "id": f"collab.{metric_id}",
                "version": 1,
                "title": title,
                "description": definition or title,
                "owner": {"domain_id": "collab", "workspace_id": "collaboration-metrics", "owner": "collab-team"},
                "status": "active",
                "kind": kind,
                "unit": str(m.get("unit") or "count"),
                "population": f"Collab long-term collaboration metric catalog v{version}: {m.get('family') or 'general'} / {m.get('window') or 'window'}",
                "numerator": numerator,
                "denominator": {"description": denominator},
                "exclusions": [
                    {
                        "code": "source_missing_or_partial",
                        "reason": "Source data_quality status is surfaces as snapshot quality partial/unavailable; values are never fabricated.",
                    }
                ],
                "null_policy": {
                    "when": "Source snapshot value is null or data_quality status is missing/error",
                    "result": "value=null，quality.status=unavailable，并记录 gap",
                },
                "dimensions": DIMENSIONS,
                "freshness": {"cadence": "1d", "max_lag_minutes": 1440},
                "evaluator": "src.bench.obs.evaluators.collab:compute_collab_snapshots",
                "decision_use": {
                    "supports": [
                        f"判断长期协作指标 {metric_id}（{m.get('family') or 'general'}）的走势与退化",
                        "与 Tide 交付/运维观测在同一天然日与 cohort 维度上对齐",
                    ]
                },
                "aliases": [metric_id],
                "source_family": m.get("family"),
                "source_kind": m.get("kind"),
                "source_direction": m.get("direction"),
                "source_threshold": m.get("threshold"),
                "source_status": m.get("status"),
                "source_guardrail": m.get("guardrail"),
            }
        )
    payload = {
        "schema": "bench-observation-catalog/v1",
        "catalog_id": "collab-observation",
        "catalog_release_id": f"collab-observation-v{version}",
        "version": str(version),
        "published_by": "zhiyantai-observation",
        "description": f"Collab long-term collaboration observation catalog v{version}: {len(defs)} metrics adapted from paas-tide docs/long-term-collaboration-metrics.yaml (facet.collab_metric_snapshots).",
        "definitions": defs,
    }
    OUT.write_text(yaml.safe_dump(payload, allow_unicode=True, sort_keys=False, width=120), encoding="utf-8")
    print(f"wrote {OUT} with {len(defs)} definitions (catalog v{version})")


if __name__ == "__main__":
    main()