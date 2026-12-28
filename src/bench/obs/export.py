"""Deterministic training-data export over bench_obs metric snapshots.

The export is the boundary between observation (bench_obs) and downstream
decision-model training.  It does not invent labels: every record carries the
observed metric value (or null), the quality status/gaps, the frozen catalog
definition metadata, and full provenance.  Decision/outcome joins are a later
layer and are listed in the manifest limitations until that table exists.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Optional

from psycopg.rows import dict_row

from src.bench.obs import store
from src.bench.obs.contracts import iso_utc

TRAINING_RECORD_SCHEMA = "bench-observation-training-record.v1"
TRAINING_MANIFEST_SCHEMA = "bench-observation-training-manifest.v1"

DEFAULT_QUALITY_STATUSES = ("ok", "partial")

CATALOG_DOMAINS = {
    "tide-observation": "tide",
    "platform-observation": "platform",
    "collab-observation": "collab",
    "solution-ops-observation": "solution_ops",
    "pack-observation": "pack_agent",
}

DOMAIN_ABILITIES = {
    "tide": "tide_delivery",
    "platform": "platform_ops",
    "collab": "collab_coordination",
    "solution_ops": "solution_ops",
    "pack_agent": "agent_runtime",
}

EXPORT_LIMITATIONS = [
    "无 decision/outcome 标签关联：当前记录是观测样例（label.value 是观测值/代理标签），决策结果表尚未建立。",
    "数据集按当前 active 快照导出，不含历史 revision 或已失效快照。",
    "不复制任何原始租户会话正文或用户身份；仅包含 bench_obs 已存指标快照的 value/quality/dimensions/payload。",
]


def _parse_iso(value: str) -> datetime:
    text = value.strip().replace("Z", "+00:00")
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _definition_index(conn) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    """Return definition_id -> metadata and the catalog digest summary list."""
    catalogs = store.latest_catalogs(conn)
    definitions: dict[str, dict[str, Any]] = {}
    catalog_summary: list[dict[str, Any]] = []
    for row in catalogs:
        payload = row.get("payload") or {}
        catalog_summary.append(
            {
                "catalog_id": row["catalog_id"],
                "version": row["version"],
                "digest": row["digest"],
                "published_at": row["published_at"],
            }
        )
        domain_default = CATALOG_DOMAINS.get(row["catalog_id"])
        for defn in payload.get("definitions", []):
            owner = defn.get("owner") if isinstance(defn.get("owner"), dict) else {}
            domain = owner.get("domain_id") or domain_default
            definitions[defn["id"]] = {
                "id": defn["id"],
                "version": defn.get("version", 1),
                "title": defn.get("title"),
                "description": defn.get("description"),
                "kind": defn.get("kind"),
                "unit": defn.get("unit"),
                "owner": owner or None,
                "domain": domain,
                "decision_use": defn.get("decision_use"),
                "null_policy": defn.get("null_policy"),
                "exclusions": defn.get("exclusions"),
            }
    catalog_summary.sort(key=lambda c: c["catalog_id"])
    return definitions, catalog_summary


def _snapshot_rows(
    conn,
    *,
    tenant_id: str,
    from_date: str,
    to_date: str,
    since_computed_at: Optional[str],
) -> list[dict[str, Any]]:
    where = ["tenant_id = %s", "bucket >= %s", "bucket <= %s"]
    params: list[Any] = [tenant_id, from_date, to_date]
    if since_computed_at:
        where.append("computed_at >= %s")
        params.append(_parse_iso(since_computed_at))
    sql = f"""
        SELECT snapshot_id, revision, definition_id, definition_version,
               catalog_digest, tenant_id, window_start, window_end, bucket,
               cohort_key, value, numerator, denominator, sample_count,
               quality, source_reconciliation, dimensions, computed_at,
               payload
        FROM obs_metric_snapshots_latest
        WHERE {' AND '.join(where)}
        ORDER BY definition_id, bucket, cohort_key, snapshot_id
    """
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(sql, params)
        return [dict(r) for r in cur.fetchall()]


def build_training_dataset(
    conn,
    *,
    tenant_id: str = "finddata",
    from_date: str,
    to_date: str,
    domains: Optional[Iterable[str]] = None,
    include_quality_statuses: Iterable[str] = DEFAULT_QUALITY_STATUSES,
    include_stale: bool = False,
    since_computed_at: Optional[str] = None,
    max_records: Optional[int] = None,
    generated_at: Optional[str] = None,
) -> dict[str, Any]:
    """Build a deterministic training export from active bench_obs snapshots.

    Returns ``{"manifest": {...}, "records": [...]}`` without writing files.
    Empty datasets are valid (manifest counts.records == 0, digest of empty
    payload) and never padded with synthetic rows.
    """
    if not from_date or not to_date or from_date > to_date:
        raise ValueError("from_date and to_date are required and from_date <= to_date")
    statuses = set(include_quality_statuses)
    if include_stale:
        statuses.add("stale")
    domain_filter = set(domains) if domains else None
    allowed_domains = set(DOMAIN_ABILITIES)
    if domain_filter and not domain_filter <= allowed_domains:
        unknown = sorted(domain_filter - allowed_domains)
        raise ValueError(f"unknown domains: {unknown}; allowed={sorted(allowed_domains)}")

    definitions, catalog_summary = _definition_index(conn)
    rows = _snapshot_rows(
        conn,
        tenant_id=tenant_id,
        from_date=from_date,
        to_date=to_date,
        since_computed_at=since_computed_at,
    )

    records: list[dict[str, Any]] = []
    skipped_quality = 0
    skipped_domain = 0
    for row in rows:
        meta = definitions.get(row["definition_id"], {})
        domain = meta.get("domain") or "unknown"
        if domain_filter and domain not in domain_filter:
            skipped_domain += 1
            continue
        quality = row.get("quality") or {}
        quality_status = quality.get("status") or "unknown"
        if quality_status not in statuses:
            skipped_quality += 1
            continue
        row["computed_at"] = iso_utc(row["computed_at"])
        row["window_start"] = iso_utc(row["window_start"])
        row["window_end"] = iso_utc(row["window_end"])
        dimensions = row.get("dimensions") or {}
        record = {
            "schema": TRAINING_RECORD_SCHEMA,
            "record_id": (
                f"{row['tenant_id']}:{row['definition_id']}:{row['bucket']}:"
                f"{row['cohort_key']}:{row['snapshot_id']}:r{row['revision']}"
            ),
            "tenant_id": row["tenant_id"],
            "domain": domain,
            "ability": DOMAIN_ABILITIES.get(domain, "unknown"),
            "metric": {
                "definition_id": row["definition_id"],
                "definition_version": row["definition_version"],
                "kind": meta.get("kind"),
                "unit": meta.get("unit"),
                "title": meta.get("title"),
                "description": meta.get("description"),
                "owner": meta.get("owner"),
                "decision_use": meta.get("decision_use"),
            },
            "time": {
                "bucket": row["bucket"],
                "window_start": row["window_start"],
                "window_end": row["window_end"],
                "computed_at": row["computed_at"],
                "cohort_key": row["cohort_key"],
            },
            "label": {
                "value": row["value"],
                "numerator": row["numerator"],
                "denominator": row["denominator"],
                "denominator_known": row["denominator"] is not None,
                "sample_count": row["sample_count"],
                "quality_status": quality_status,
                "quality_gaps": quality.get("gaps") or [],
            },
            "features": {
                "dimensions": dimensions,
                "source_reconciliation": row.get("source_reconciliation") or {},
                "observation_payload": row.get("payload") or {},
            },
            "provenance": {
                "snapshot_id": row["snapshot_id"],
                "revision": row["revision"],
                "catalog_digest": row["catalog_digest"],
                "catalog_id": row["definition_id"].split(".", 1)[0],
            },
        }
        records.append(record)
        if max_records is not None and len(records) >= max_records:
            break

    records.sort(key=lambda r: (r["domain"], r["time"]["bucket"], r["metric"]["definition_id"], r["record_id"]))
    lines = [
        json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        for record in records
    ]
    jsonl = ("\n".join(lines) + "\n") if lines else ""
    digest = hashlib.sha256(jsonl.encode("utf-8")).hexdigest()

    by_domain: dict[str, int] = {}
    by_ability: dict[str, int] = {}
    by_quality: dict[str, int] = {}
    by_metric: dict[str, int] = {}
    gap_counts: dict[str, int] = {}
    for rec in records:
        by_domain[rec["domain"]] = by_domain.get(rec["domain"], 0) + 1
        by_ability[rec["ability"]] = by_ability.get(rec["ability"], 0) + 1
        qs = rec["label"]["quality_status"]
        by_quality[qs] = by_quality.get(qs, 0) + 1
        mid = rec["metric"]["definition_id"]
        by_metric[mid] = by_metric.get(mid, 0) + 1
        for gap in rec["label"]["quality_gaps"]:
            code = gap.get("code") if isinstance(gap, dict) else str(gap)
            gap_counts[code] = gap_counts.get(code, 0) + 1

    computed = [r["time"]["computed_at"] for r in records if r.get("time", {}).get("computed_at")]
    buckets = sorted({r["time"]["bucket"] for r in records})
    dataset_seed = json.dumps(
        {
            "tenant_id": tenant_id,
            "from_date": from_date,
            "to_date": to_date,
            "domains": sorted(domain_filter) if domain_filter else None,
            "include_quality_statuses": sorted(statuses),
            "since_computed_at": since_computed_at,
            "digest": digest,
        },
        ensure_ascii=False,
        sort_keys=True,
    )
    dataset_id = "obs-train-" + hashlib.sha256(dataset_seed.encode("utf-8")).hexdigest()[:16]
    manifest = {
        "schema": TRAINING_MANIFEST_SCHEMA,
        "dataset_id": dataset_id,
        "generated_at": generated_at or iso_utc(datetime.now(timezone.utc)),
        "tenant_id": tenant_id,
        "filters": {
            "from_date": from_date,
            "to_date": to_date,
            "domains": sorted(domain_filter) if domain_filter else None,
            "include_quality_statuses": sorted(statuses),
            "since_computed_at": since_computed_at,
            "max_records": max_records,
        },
        "catalogs": catalog_summary,
        "counts": {
            "records": len(records),
            "by_domain": dict(sorted(by_domain.items())),
            "by_ability": dict(sorted(by_ability.items())),
            "by_quality_status": dict(sorted(by_quality.items())),
            "by_metric": dict(sorted(by_metric.items())),
            "skipped_by_quality": skipped_quality,
            "skipped_by_domain": skipped_domain,
            "quality_gaps": dict(sorted(gap_counts.items())),
        },
        "watermark": {
            "min_bucket": buckets[0] if buckets else None,
            "max_bucket": buckets[-1] if buckets else None,
            "max_computed_at": max(computed) if computed else None,
            "min_computed_at": min(computed) if computed else None,
        },
        "files": {"records": "records.jsonl", "manifest": "manifest.json"},
        "digest": {"algorithm": "sha256", "records_jsonl": digest},
        "limitations": EXPORT_LIMITATIONS,
    }
    return {"manifest": manifest, "records": records, "jsonl": jsonl}


def write_training_dataset(
    dataset: dict[str, Any],
    out_dir: str | Path,
    *,
    manifest_name: str = "manifest.json",
    records_name: str = "records.jsonl",
) -> dict[str, str]:
    """Write a built dataset to ``out_dir`` and return the file paths."""
    directory = Path(out_dir)
    directory.mkdir(parents=True, exist_ok=True)
    records_path = directory / records_name
    manifest_path = directory / manifest_name
    records_path.write_text(dataset["jsonl"], encoding="utf-8")
    manifest = dict(dataset["manifest"])
    manifest["files"] = {"records": records_name, "manifest": manifest_name}
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return {
        "out_dir": str(directory),
        "records_path": str(records_path),
        "manifest_path": str(manifest_path),
        "dataset_id": manifest["dataset_id"],
        "records": manifest["counts"]["records"],
    }


__all__ = [
    "DEFAULT_QUALITY_STATUSES",
    "DOMAIN_ABILITIES",
    "TRAINING_MANIFEST_SCHEMA",
    "TRAINING_RECORD_SCHEMA",
    "build_training_dataset",
    "write_training_dataset",
]