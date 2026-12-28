#!/usr/bin/env python3
"""Export FACET's existing host.*/facet.* metrics into a bench_obs catalog.

Input is the JSON emitted by:
  node facet/cli/facet.js metrics ontology --json > /tmp/facet_ontology.json

Only the 8 host.* + 12 facet.* operational metrics are exported. The Tide/retro
definitions in the same ontology are intentionally excluded: Tide eval/v2 is
the authoritative source for those domains.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUTPUT = REPO_ROOT / "src/bench/obs/catalogs/platform-observation-v1.yaml"

OWNER = {"domain_id": "platform", "workspace_id": "facet-ops", "owner": "facet-team"}

DENOMINATORS = {
    "host.disk_free_pct": "根卷总容量（blocks*bsize）",
    "host.disk_used_pct": "根卷总容量（100 为满）；由 host.disk_free_pct 导出",
    "host.mem_free_pct": "系统总内存 totalmem",
    "facet.broker_error_rate_5m": "近 5 分钟全部 /api 响应数 requests5m；无样本时比率无定义",
    "facet.broker_qps_1m": "固定 60 秒窗口（requests_1m / 60）",
}

DECISION_USE = {
    "host": [
        "判断宿主机磁盘/内存/负载是否足以支撑本地 FACET、Tide 18 槽位与构建",
        "识别资源饱和或磁盘写满风险，触发运维处置",
    ],
    "facet-platform": [
        "判断 FACET broker 是否存活、错误率/延迟是否异常",
        "观察用户与 Agent 请求面健康度、错误日志增长",
    ],
}


def build_catalog(ontology: dict) -> dict:
    metrics = [
        m for m in ontology.get("metrics", [])
        if str(m.get("id", "")).startswith(("host.", "facet."))
    ]
    if len(metrics) != 20:
        raise SystemExit(f"expected 20 host/facet metrics, got {len(metrics)}")

    definitions = []
    for m in metrics:
        metric_id = m["id"]
        collector = m["collector"]
        scope = "host" if collector == "host" else "facet-platform"
        label = m["label"]
        description = m["definition"]
        formula = m["formula"]
        unit = m["unit"]
        dimensions = ["window_date", "timezone"]
        exclusions = [
            {
                "code": "source_unavailable",
                "reason": (
                    "FACET metrics collector 不可达、collector 状态非 ok 或字段缺失/非数值时，"
                    "写 value=null + quality.status=unavailable + gap，不补 0；"
                    "快照为当日最后一次采集值，不是日均值。"
                ),
            }
        ]
        if metric_id == "facet.broker_error_rate_5m":
            exclusions.append(
                {
                    "code": "no_samples",
                    "reason": "近 5 分钟无 /api 样本时源层返回 null；按 null_policy 记录，不写 0。",
                }
            )
        definitions.append(
            {
                "id": metric_id,
                "version": 1,
                "title": label,
                "description": description,
                "owner": OWNER,
                "status": "active",
                "kind": "metric",
                "unit": unit,
                "population": (
                    "FACET facet-metric-ontology/v1 "
                    f"{collector} collector；每个 Asia/Shanghai 自然日取 "
                    "~/.facet/metrics/snapshots.json 中该日桶快照的最后一次采集值"
                    "（运维读数/近窗读数，不是日均值；精确测量时刻保存在 payload.taken_at_ms）。"
                ),
                "numerator": f"{formula}（源层 facet-metric-ontology/v1 计算）",
                "denominator": {
                    "description": DENOMINATORS.get(metric_id, "无分母（读数/计数型指标）")
                },
                "exclusions": exclusions,
                "null_policy": {
                    "when": "FACET 快照缺失、collector 状态非 ok 或字段值为 null/非数值",
                    "result": "value=null，quality.status=unavailable，gaps 记录原因；不补 0",
                },
                "dimensions": dimensions,
                "freshness": {
                    "cadence": "1d",
                    "max_lag_minutes": 1440,
                    "source_snapshot": "~/.facet/metrics/snapshots.json",
                },
                "evaluator": "src.bench.obs.collectors.facet_metrics:collect_facet_metrics",
                "decision_use": {"supports": DECISION_USE[scope]},
                "aliases": [],
            }
        )

    return {
        "schema": "bench-observation-catalog/v1",
        "catalog_id": "platform-observation",
        "catalog_release_id": "platform-observation-v1",
        "version": "1",
        "published_by": "zhiyantai-observation",
        "description": (
            "Platform/ops observation catalog reused from paas-tide "
            "lib/facet-metric-ontology.js (host.* 8 + facet.* 12). bench_obs does "
            "not recompute these collectors; it adapts FACET's existing daily "
            "metric snapshot store into facts + versioned snapshots."
        ),
        "definitions": definitions,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True, help="path to metrics ontology JSON")
    ap.add_argument("--output", default=str(DEFAULT_OUTPUT))
    args = ap.parse_args()
    ontology = json.loads(Path(args.input).read_text(encoding="utf-8"))
    payload = build_catalog(ontology)
    Path(args.output).write_text(
        yaml.safe_dump(payload, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    print(f"wrote {args.output}: {len(payload['definitions'])} definitions")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())