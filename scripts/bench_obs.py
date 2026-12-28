#!/usr/bin/env python3
"""bench_obs CLI — P1 observation runtime for the first domain (Tide).

Examples:
  python scripts/bench_obs.py bootstrap-schema
  python scripts/bench_obs.py publish-catalog
  python scripts/bench_obs.py collect --tide-dsn postgresql://chengsishi@127.0.0.1:5432/tide --days 30 --to 2026-12-27
  python scripts/bench_obs.py rebuild --from 2026-12-16 --to 2026-12-27 --reason manual_check
  python scripts/bench_obs.py query --definition tide.done_cards --from 2026-12-16 --to 2026-12-27
  python scripts/bench_obs.py health
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.bench.obs import catalog as obs_catalog  # noqa: E402
from src.bench.obs import export as obs_export  # noqa: E402
from src.bench.obs import query as obs_query  # noqa: E402
from src.bench.obs import store  # noqa: E402
from src.bench.obs.collectors.facet_metrics import (  # noqa: E402
    DEFAULT_SNAPSHOT_PATH,
    collect_facet_metrics,
)
from src.bench.obs.collectors.collab import collect_collab  # noqa: E402
from src.bench.obs.collectors.solution_ops import collect_solution_ops  # noqa: E402
from src.bench.obs.collectors.pack_agent import collect_pack_agent  # noqa: E402
from src.bench.obs.collectors.tide import collect_tide, rebuild_snapshots  # noqa: E402
from src.bench.obs.contracts import validate_catalog  # noqa: E402

DEFAULT_TIDE_DSN = "postgresql://chengsishi@127.0.0.1:5432/tide"
DEFAULT_FACET_DSN = "postgresql://chengsishi@127.0.0.1:5432/facet"


def _print(payload) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))


def cmd_bootstrap(args) -> int:
    result = store.bootstrap_role_and_database(
        admin_url=args.admin_dsn or None,
        obs_url=args.dsn or None,
    )
    result["dsn"] = args.dsn or store.obs_dsn()
    _print(result)
    return 0


def cmd_publish(args) -> int:
    with store.connect(args.dsn or None) as conn:
        result = obs_catalog.publish_seed_catalog(conn, path=args.file, source=args.source)
    _print(result)
    return 0


def cmd_collect(args) -> int:
    tide_dsn = args.tide_dsn or os.environ.get("TIDE_DATABASE_URL") or DEFAULT_TIDE_DSN
    with store.connect(args.dsn or None) as obs_conn:
        with psycopg.connect(tide_dsn, row_factory=dict_row) as source_conn:
            result = collect_tide(
                obs_conn,
                source_conn,
                tenant_id=args.tenant,
                days=args.days,
                end_date=args.to,
                metric_ids=args.metric or None,
            )
    _print(result)
    return 0


def cmd_collect_facet_metrics(args) -> int:
    with store.connect(args.dsn or None) as conn:
        result = collect_facet_metrics(
            conn,
            snapshot_path=args.snapshot or None,
            tenant_id=args.tenant,
            include_partial=args.include_partial,
        )
    _print(result)
    return 0


def cmd_collect_collab(args) -> int:
    facet_dsn = (
        args.facet_dsn
        or os.environ.get("FACET_DSN")
        or os.environ.get("FACET_DATABASE_URL")
        or DEFAULT_FACET_DSN
    )
    with store.connect(args.dsn or None) as obs_conn:
        with psycopg.connect(facet_dsn, row_factory=dict_row) as source_conn:
            result = collect_collab(
                obs_conn,
                source_conn,
                tenant_id=args.tenant,
                days=args.days,
                end_date=args.to,
                metric_ids=args.metric or None,
            )
    _print(result)
    return 0


def cmd_collect_solution_ops(args) -> int:
    with store.connect(args.dsn or None) as obs_conn:
        result = collect_solution_ops(
            obs_conn,
            tenant_id=args.tenant,
            base_url=args.base_url,
            days=args.days,
            end_date=args.to,
            metric_ids=args.metric or None,
        )
    _print(result)
    return 0


def cmd_collect_pack_agent(args) -> int:
    with store.connect(args.dsn or None) as obs_conn:
        result = collect_pack_agent(
            obs_conn,
            tenant_id=args.tenant,
            base_url=args.base_url,
            days=args.days,
            end_date=args.to,
            metric_ids=args.metric or None,
        )
    _print(result)
    return 0


def cmd_rebuild(args) -> int:
    with store.connect(args.dsn or None) as conn:
        result = rebuild_snapshots(
            conn,
            tenant_id=args.tenant,
            from_date=args.from_date,
            to_date=args.to_date,
            metric_ids=args.metric or None,
            reason=args.reason,
        )
    _print(result)
    return 0


def cmd_query(args) -> int:
    with store.connect(args.dsn or None) as conn:
        result = obs_query.timeline(
            conn,
            definition_id=args.definition,
            from_date=args.from_date,
            to_date=args.to_date,
            tenant_id=args.tenant,
        )
    _print(result)
    return 0


def cmd_definitions(args) -> int:
    with store.connect(args.dsn or None) as conn:
        result = obs_query.list_definitions(conn, domain=args.domain, release_id=args.release_id)
    _print(result)
    return 0


def cmd_export_training(args) -> int:
    with store.connect(args.dsn or None) as conn:
        dataset = obs_export.build_training_dataset(
            conn,
            tenant_id=args.tenant,
            from_date=args.from_date,
            to_date=args.to_date,
            domains=args.domain or None,
            include_quality_statuses=args.quality or obs_export.DEFAULT_QUALITY_STATUSES,
            include_stale=args.include_stale,
            since_computed_at=args.since_computed_at,
            max_records=args.max_records,
        )
    written = obs_export.write_training_dataset(dataset, args.out)
    _print(
        {
            "schema": obs_export.TRAINING_MANIFEST_SCHEMA,
            "dataset_id": written["dataset_id"],
            "records": written["records"],
            "out_dir": written["out_dir"],
            "records_path": written["records_path"],
            "manifest_path": written["manifest_path"],
            "counts": dataset["manifest"]["counts"],
            "watermark": dataset["manifest"]["watermark"],
            "digest": dataset["manifest"]["digest"],
        }
    )
    return 0


def cmd_health(args) -> int:
    with store.connect(args.dsn or None) as conn:
        result = obs_query.health(conn, tenant_id=args.tenant)
    _print(result)
    return 0


def cmd_validate_catalog(args) -> int:
    payload = obs_catalog.load_seed_catalog(args.file)
    _print({"valid": True, "catalog_id": payload["catalog_id"], "definitions": len(payload["definitions"])})
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="bench_obs", description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("bootstrap-schema", help="create bench_obs role/database and apply idempotent DDL")
    p.add_argument("--admin-dsn", default=None)
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_bootstrap)

    p = sub.add_parser("publish-catalog", help="publish the Tide observation catalog release")
    p.add_argument("--file", default=None)
    p.add_argument("--source", default="seed")
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_publish)

    p = sub.add_parser("collect", help="collect Tide facts from source DB and refresh snapshots")
    p.add_argument("--tide-dsn", default=None)
    p.add_argument("--dsn", default=None)
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--to", dest="to", default=None, help="inclusive complete-day end date YYYY-MM-DD (default yesterday)")
    p.add_argument("--metric", action="append", default=None)
    p.set_defaults(func=cmd_collect)

    p = sub.add_parser(
        "collect-facet-metrics",
        help="adapt existing FACET metrics snapshot store into bench_obs (platform domain)",
    )
    p.add_argument("--snapshot", default=str(DEFAULT_SNAPSHOT_PATH))
    p.add_argument("--dsn", default=None)
    p.add_argument("--tenant", default="finddata")
    p.add_argument(
        "--include-partial",
        action="store_true",
        help="also ingest today's (still overwritten) Asia/Shanghai bucket",
    )
    p.set_defaults(func=cmd_collect_facet_metrics)

    p = sub.add_parser("collect-collab", help="collect Collab metric snapshots into bench_obs")
    p.add_argument("--facet-dsn", default=None)
    p.add_argument("--dsn", default=None)
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--to", dest="to", default=None, help="inclusive end date YYYY-MM-DD (default today SH)")
    p.add_argument("--metric", action="append", default=None)
    p.set_defaults(func=cmd_collect_collab)

    p = sub.add_parser("collect-solution-ops", help="collect existing solution-ops/v1 domain reports")
    p.add_argument("--base-url", default=None, help="FACET HTTP base (default http://127.0.0.1:3155)")
    p.add_argument("--dsn", default=None)
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--to", dest="to", default=None, help="inclusive end date YYYY-MM-DD (default today SH)")
    p.add_argument("--metric", action="append", default=None)
    p.set_defaults(func=cmd_collect_solution_ops)

    p = sub.add_parser("collect-pack-agent", help="collect FACET pack/agent monitoring report")
    p.add_argument("--base-url", default=None, help="FACET HTTP base (default http://127.0.0.1:3155)")
    p.add_argument("--dsn", default=None)
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--to", dest="to", default=None, help="inclusive end date YYYY-MM-DD (default today SH)")
    p.add_argument("--metric", action="append", default=None)
    p.set_defaults(func=cmd_collect_pack_agent)

    p = sub.add_parser("rebuild", help="recompute snapshots from facts for a date range")
    p.add_argument("--from", dest="from_date", required=True)
    p.add_argument("--to", dest="to_date", required=True)
    p.add_argument("--reason", default=None)
    p.add_argument("--metric", action="append", default=None)
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_rebuild)

    p = sub.add_parser("query", help="query snapshot timeline for one definition")
    p.add_argument("--definition", required=True)
    p.add_argument("--from", dest="from_date", default=None)
    p.add_argument("--to", dest="to_date", default=None)
    p.add_argument("--tenant", default=None)
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_query)

    p = sub.add_parser("definitions", help="list catalog definitions")
    p.add_argument("--domain", default=None)
    p.add_argument("--release-id", default=None)
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_definitions)

    p = sub.add_parser("health", help="show latest collector health")
    p.add_argument("--tenant", default=None)
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_health)

    p = sub.add_parser(
        "export-training",
        help="export deterministic JSONL training samples + manifest/digest from active snapshots",
    )
    p.add_argument("--from", dest="from_date", required=True)
    p.add_argument("--to", dest="to_date", required=True)
    p.add_argument("--out", required=True, help="output directory for records.jsonl + manifest.json")
    p.add_argument("--tenant", default="finddata")
    p.add_argument("--domain", action="append", default=None)
    p.add_argument("--quality", action="append", default=None, help="quality status to include (repeatable)")
    p.add_argument("--include-stale", action="store_true", help="also include quality.status=stale")
    p.add_argument(
        "--since-computed-at",
        default=None,
        help="incremental export: only snapshots with computed_at >= this ISO timestamp",
    )
    p.add_argument("--max-records", type=int, default=None)
    p.add_argument("--dsn", default=None)
    p.set_defaults(func=cmd_export_training)

    p = sub.add_parser("validate-catalog", help="validate a catalog YAML locally")
    p.add_argument("--file", default=None)
    p.set_defaults(func=cmd_validate_catalog)

    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())