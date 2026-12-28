"""Deterministic training-data export over bench_obs metric snapshots.

The export is the boundary between observation (bench_obs) and downstream
decision-model training.  It does not invent labels: every record carries the
observed metric value (or null), the quality status/gaps, the frozen catalog
definition metadata, and full provenance.  Real decision/outcome facts
(``decision.event``) are exported alongside as ``decisions.jsonl`` with a
deterministic ``(tenant_id, domain, bucket)`` aggregate view in
``decision_summaries.jsonl`` and join metadata in ``manifest.decision_join``;
metric record labels still stay observed values/proxies and do not auto-rewrite
from decisions.
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Optional
from zoneinfo import ZoneInfo

from psycopg.rows import dict_row

from src.bench.obs import store
from src.bench.obs.contracts import iso_utc

TRAINING_RECORD_SCHEMA = "bench-observation-training-record.v1"
DECISION_RECORD_SCHEMA = "bench-observation-decision-label.v1"
DECISION_SUMMARY_SCHEMA = "bench-observation-decision-summary.v1"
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
    "指标记录 label 仍不自动写入 decision/outcome：当前记录是观测样例（label.value 是观测值/代理标签）；真实 decision.event facts 已导出为 decisions.jsonl，并按 (tenant_id, domain, bucket) 生成 decision_summaries.jsonl 聚合摘要及 manifest.decision_join 关联元数据，下游可按 join key 关联决策层。",
    "数据集按当前 active 快照导出，不含历史 revision 或已失效快照。",
    "默认仅导出已收口完整日（Asia/Shanghai 桶结束时间 <= generated_at）；当日进行中桶需显式 include_incomplete 才会纳入，且记录 time.bucket_complete=false。",
    "不复制任何原始租户会话正文或用户身份；仅包含 bench_obs 已存指标快照的 value/quality/dimensions/payload。",
]

SH_TZ = ZoneInfo("Asia/Shanghai")


def _parse_iso(value: str) -> datetime:
    text = value.strip().replace("Z", "+00:00")
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def bucket_end_utc(bucket: str) -> Optional[datetime]:
    """Exclusive UTC end of a YYYY-MM-DD Asia/Shanghai bucket (None if unparsable)."""
    try:
        day = date.fromisoformat(str(bucket))
    except (TypeError, ValueError):
        return None
    end_sh = datetime.combine(day + timedelta(days=1), time.min, tzinfo=SH_TZ)
    return end_sh.astimezone(timezone.utc)


def bucket_is_complete(bucket: str, generated_at: datetime) -> bool:
    end = bucket_end_utc(bucket)
    if end is None:
        return False
    if generated_at.tzinfo is None:
        generated_at = generated_at.replace(tzinfo=timezone.utc)
    return end <= generated_at.astimezone(timezone.utc)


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
    store.set_tenant(conn, tenant_id)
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


def _decision_facts(
    conn,
    *,
    tenant_id: str,
    from_date: str,
    to_date: str,
    domains: Optional[set[str]] = None,
) -> list[dict[str, Any]]:
    """Read real decision.event facts in bucket range (tenant-scoped)."""
    store.set_tenant(conn, tenant_id)
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT fact_id, event_id, schema_name, schema_version, occurred_at,
                   recorded_at, subject, dimensions, payload, source, evidence_refs
            FROM obs_fact_events
            WHERE tenant_id = %s
              AND schema_name = 'decision.event'
              AND payload->>'bucket' >= %s
              AND payload->>'bucket' <= %s
            ORDER BY occurred_at, fact_id
            """,
            (tenant_id, from_date, to_date),
        )
        rows = cur.fetchall()
    out: list[dict[str, Any]] = []
    for row in rows:
        payload = row.get("payload") or {}
        domain = str(payload.get("domain") or "")
        if domains is not None and domain not in domains:
            continue
        out.append(
            {
                "fact_id": row["fact_id"],
                "event_id": row["event_id"],
                "occurred_at": row["occurred_at"],
                "subject": row.get("subject") or {},
                "dimensions": row.get("dimensions") or {},
                "payload": payload,
                "source": row.get("source") or {},
                "evidence_refs": row.get("evidence_refs") or [],
            }
        )
    return out


def _build_decision_summaries(
    decisions: list[dict[str, Any]],
    records: list[dict[str, Any]],
    *,
    tenant_id: str,
) -> list[dict[str, Any]]:
    """Deterministic (domain, bucket) aggregation over exported decisions and records."""
    cells: dict[tuple[str, str], dict[str, Any]] = {}

    def cell_for(domain: str, bucket: str) -> dict[str, Any]:
        key = (domain, bucket)
        if key not in cells:
            cells[key] = {
                "metric_records": 0,
                "metric_definitions": set(),
                "decisions": [],
            }
        return cells[key]

    for record in records:
        cell = cell_for(record["domain"], record["time"]["bucket"])
        cell["metric_records"] += 1
        cell["metric_definitions"].add(record["metric"]["definition_id"])
    for decision in decisions:
        cell_for(decision["domain"], decision["bucket"])["decisions"].append(decision)

    summaries: list[dict[str, Any]] = []
    for domain, bucket in sorted(cells):
        cell = cells[(domain, bucket)]
        by_type: dict[str, dict[str, Any]] = {}
        for decision in cell["decisions"]:
            dtype = str(decision.get("decision_type") or "unknown")
            entry = by_type.setdefault(
                dtype,
                {"count": 0, "by_decision": {}, "by_outcome": {}},
            )
            entry["count"] += 1
            decision_value = str(decision.get("decision") or "unknown")
            outcome_value = str(decision.get("outcome") or "unknown")
            entry["by_decision"][decision_value] = entry["by_decision"].get(decision_value, 0) + 1
            entry["by_outcome"][outcome_value] = entry["by_outcome"].get(outcome_value, 0) + 1
        for entry in by_type.values():
            entry["by_decision"] = dict(sorted(entry["by_decision"].items()))
            entry["by_outcome"] = dict(sorted(entry["by_outcome"].items()))
        summaries.append(
            {
                "schema": DECISION_SUMMARY_SCHEMA,
                "tenant_id": tenant_id,
                "domain": domain,
                "ability": DOMAIN_ABILITIES.get(domain, "unknown"),
                "bucket": bucket,
                "decision_count": len(cell["decisions"]),
                "decision_types": dict(sorted(by_type.items())),
                "metric_record_count": cell["metric_records"],
                "metric_definition_count": len(cell["metric_definitions"]),
            }
        )
    return summaries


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
    include_incomplete: bool = False,
) -> dict[str, Any]:
    """Build a deterministic training export from active bench_obs snapshots.

    Returns ``{"manifest": {...}, "records": [...]}`` without writing files.
    Empty datasets are valid (manifest counts.records == 0, digest of empty
    payload) and never padded with synthetic rows.  By default only complete
    natural-day buckets are exported; incomplete (in-progress) buckets are
    skipped and counted unless ``include_incomplete=True``.
    """
    store.set_tenant(conn, tenant_id)
    if not from_date or not to_date or from_date > to_date:
        raise ValueError("from_date and to_date are required and from_date <= to_date")
    generated_dt = _parse_iso(generated_at) if generated_at else datetime.now(timezone.utc)
    if generated_dt.tzinfo is None:
        generated_dt = generated_dt.replace(tzinfo=timezone.utc)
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
    skipped_incomplete = 0
    for row in rows:
        bucket_complete = bucket_is_complete(row["bucket"], generated_dt)
        if not bucket_complete and not include_incomplete:
            skipped_incomplete += 1
            continue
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
                "bucket_complete": bucket_complete,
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

    decision_rows = _decision_facts(
        conn,
        tenant_id=tenant_id,
        from_date=from_date,
        to_date=to_date,
        domains=domain_filter,
    )
    decisions: list[dict[str, Any]] = []
    decisions_skipped_incomplete = 0
    decision_audit_checked = 0
    decision_audit_valid = 0
    decision_audit_invalid = 0
    decision_audit_invalid_by_code: dict[str, int] = {}
    decision_audit_samples: list[dict[str, Any]] = []
    for row in decision_rows:
        decision_audit_checked += 1
        payload = row["payload"]
        bucket = str(payload.get("bucket") or "")
        decided_at_raw = row["occurred_at"]
        codes: list[str] = []
        required_values = (
            payload.get("decision_id"),
            payload.get("domain"),
            payload.get("decision_type"),
            payload.get("subject_type"),
            payload.get("subject_id"),
            payload.get("bucket"),
            payload.get("decision"),
            payload.get("outcome"),
        )
        if decided_at_raw is None or any(v in (None, "") for v in required_values):
            codes.append("decision_required_field_missing")
        if decided_at_raw is not None:
            decided_at = decided_at_raw
            if decided_at.tzinfo is None:
                decided_at = decided_at.replace(tzinfo=timezone.utc)
            expected_bucket = decided_at.astimezone(SH_TZ).date().isoformat()
            if bucket and bucket != expected_bucket:
                codes.append("bucket_time_mismatch")
            if decided_at > generated_dt:
                codes.append("decided_at_in_future")
        else:
            decided_at = None
        domain = str(payload.get("domain") or "unknown")
        if domain not in DOMAIN_ABILITIES:
            codes.append("decision_domain_unknown")
        if codes:
            decision_audit_invalid += 1
            for code in codes:
                decision_audit_invalid_by_code[code] = (
                    decision_audit_invalid_by_code.get(code, 0) + 1
                )
            if len(decision_audit_samples) < 5:
                decision_audit_samples.append(
                    {
                        "fact_id": row["fact_id"],
                        "decision_id": payload.get("decision_id"),
                        "codes": codes,
                    }
                )
            continue
        decision_audit_valid += 1
        bucket_complete = bucket_is_complete(bucket, generated_dt)
        if not bucket_complete and not include_incomplete:
            decisions_skipped_incomplete += 1
            continue
        if max_records is not None and len(decisions) >= max_records:
            break
        assert decided_at is not None
        decisions.append(
            {
                "schema": DECISION_RECORD_SCHEMA,
                "decision_id": payload.get("decision_id"),
                "tenant_id": tenant_id,
                "domain": domain,
                "ability": DOMAIN_ABILITIES.get(domain, "unknown"),
                "bucket": bucket,
                "decided_at": iso_utc(decided_at),
                "decision_type": payload.get("decision_type"),
                "subject": {
                    "type": payload.get("subject_type"),
                    "id": payload.get("subject_id"),
                },
                "decision": payload.get("decision"),
                "outcome": payload.get("outcome"),
                "actor": payload.get("actor") or "",
                "reason": payload.get("reason") or "",
                "context": payload.get("context") or {},
                "provenance": {
                    "fact_id": row["fact_id"],
                    "event_id": row["event_id"],
                    "source": row.get("source") or {},
                    "evidence_refs": row.get("evidence_refs") or [],
                },
            }
        )
    decisions.sort(key=lambda r: (r["domain"], r["bucket"], r["decided_at"], str(r["decision_id"])))
    decision_lines = [
        json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        for record in decisions
    ]
    decisions_jsonl = ("\n".join(decision_lines) + "\n") if decision_lines else ""
    decisions_digest = hashlib.sha256(decisions_jsonl.encode("utf-8")).hexdigest()
    decision_summaries = _build_decision_summaries(decisions, records, tenant_id=tenant_id)
    decision_summary_lines = [
        json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        for record in decision_summaries
    ]
    decision_summaries_jsonl = ("\n".join(decision_summary_lines) + "\n") if decision_summary_lines else ""
    decision_summaries_digest = hashlib.sha256(
        decision_summaries_jsonl.encode("utf-8")
    ).hexdigest()

    by_domain: dict[str, int] = {}
    by_ability: dict[str, int] = {}
    by_quality: dict[str, int] = {}
    by_metric: dict[str, int] = {}
    gap_counts: dict[str, int] = {}
    complete_records = 0
    incomplete_records = 0
    for rec in records:
        if rec["time"]["bucket_complete"]:
            complete_records += 1
        else:
            incomplete_records += 1
        by_domain[rec["domain"]] = by_domain.get(rec["domain"], 0) + 1
        by_ability[rec["ability"]] = by_ability.get(rec["ability"], 0) + 1
        qs = rec["label"]["quality_status"]
        by_quality[qs] = by_quality.get(qs, 0) + 1
        mid = rec["metric"]["definition_id"]
        by_metric[mid] = by_metric.get(mid, 0) + 1
        for gap in rec["label"]["quality_gaps"]:
            code = gap.get("code") if isinstance(gap, dict) else str(gap)
            gap_counts[code] = gap_counts.get(code, 0) + 1

    decisions_by_domain: dict[str, int] = {}
    decisions_by_type: dict[str, int] = {}
    for dec in decisions:
        dec_domain = dec["domain"]
        decisions_by_domain[dec_domain] = decisions_by_domain.get(dec_domain, 0) + 1
        dec_type = str(dec.get("decision_type") or "unknown")
        decisions_by_type[dec_type] = decisions_by_type.get(dec_type, 0) + 1
    computed = [r["time"]["computed_at"] for r in records if r.get("time", {}).get("computed_at")]
    buckets = sorted({r["time"]["bucket"] for r in records})
    decision_buckets = sorted({d["bucket"] for d in decisions})
    joined_cells = [
        {"domain": s["domain"], "bucket": s["bucket"]}
        for s in decision_summaries
        if s["decision_count"] > 0 and s["metric_record_count"] > 0
    ]
    decision_only_cells = [
        {"domain": s["domain"], "bucket": s["bucket"]}
        for s in decision_summaries
        if s["decision_count"] > 0 and s["metric_record_count"] == 0
    ]
    metric_only_cells = [
        {"domain": s["domain"], "bucket": s["bucket"]}
        for s in decision_summaries
        if s["decision_count"] == 0 and s["metric_record_count"] > 0
    ]
    dataset_seed = json.dumps(
        {
            "tenant_id": tenant_id,
            "from_date": from_date,
            "to_date": to_date,
            "domains": sorted(domain_filter) if domain_filter else None,
            "include_quality_statuses": sorted(statuses),
            "since_computed_at": since_computed_at,
            "include_incomplete": bool(include_incomplete),
            "digest": digest,
            "decisions_digest": decisions_digest,
            "decision_summaries_digest": decision_summaries_digest,
            "decision_audit_invalid": decision_audit_invalid,
        },
        ensure_ascii=False,
        sort_keys=True,
    )
    dataset_id = "obs-train-" + hashlib.sha256(dataset_seed.encode("utf-8")).hexdigest()[:16]
    manifest = {
        "schema": TRAINING_MANIFEST_SCHEMA,
        "dataset_id": dataset_id,
        "generated_at": iso_utc(generated_dt),
        "tenant_id": tenant_id,
        "filters": {
            "from_date": from_date,
            "to_date": to_date,
            "domains": sorted(domain_filter) if domain_filter else None,
            "include_quality_statuses": sorted(statuses),
            "since_computed_at": since_computed_at,
            "max_records": max_records,
            "include_incomplete": bool(include_incomplete),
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
            "skipped_incomplete": skipped_incomplete,
            "complete_records": complete_records,
            "incomplete_records": incomplete_records,
            "quality_gaps": dict(sorted(gap_counts.items())),
            "decisions": len(decisions),
            "decisions_by_domain": dict(sorted(decisions_by_domain.items())),
            "decisions_by_type": dict(sorted(decisions_by_type.items())),
            "decisions_skipped_incomplete": decisions_skipped_incomplete,
            "decisions_invalid_skipped": decision_audit_invalid,
            "decision_summaries": len(decision_summaries),
        },
        "decision_audit": {
            "checked": decision_audit_checked,
            "valid": decision_audit_valid,
            "invalid": decision_audit_invalid,
            "invalid_by_code": dict(sorted(decision_audit_invalid_by_code.items())),
            "sample_invalid": decision_audit_samples,
        },
        "decision_join": {
            "keys": ["tenant_id", "domain", "bucket"],
            "scope": "exported_dataset",
            "summary_file": "decision_summaries.jsonl",
            "summary_digest": decision_summaries_digest,
            "cells": len(decision_summaries),
            "joined_cells": len(joined_cells),
            "decision_only_cells": len(decision_only_cells),
            "metric_only_cells": len(metric_only_cells),
            "decision_only_samples": decision_only_cells[:10],
            "metric_only_samples": metric_only_cells[:10],
        },
        "watermark": {
            "min_bucket": buckets[0] if buckets else None,
            "max_bucket": buckets[-1] if buckets else None,
            "max_computed_at": max(computed) if computed else None,
            "min_computed_at": min(computed) if computed else None,
        },
        "decisions_watermark": {
            "min_bucket": decision_buckets[0] if decision_buckets else None,
            "max_bucket": decision_buckets[-1] if decision_buckets else None,
        },
        "files": {
            "records": "records.jsonl",
            "decisions": "decisions.jsonl",
            "decision_summaries": "decision_summaries.jsonl",
            "manifest": "manifest.json",
        },
        "digest": {
            "algorithm": "sha256",
            "records_jsonl": digest,
            "decisions_jsonl": decisions_digest,
            "decision_summaries_jsonl": decision_summaries_digest,
        },
        "limitations": EXPORT_LIMITATIONS,
    }
    return {
        "manifest": manifest,
        "records": records,
        "jsonl": jsonl,
        "decisions": decisions,
        "decisions_jsonl": decisions_jsonl,
        "decision_summaries": decision_summaries,
        "decision_summaries_jsonl": decision_summaries_jsonl,
    }


def write_training_dataset(
    dataset: dict[str, Any],
    out_dir: str | Path,
    *,
    manifest_name: str = "manifest.json",
    records_name: str = "records.jsonl",
    decisions_name: str = "decisions.jsonl",
    decision_summaries_name: str = "decision_summaries.jsonl",
) -> dict[str, str]:
    """Write a built dataset to ``out_dir`` and return the file paths."""
    directory = Path(out_dir)
    directory.mkdir(parents=True, exist_ok=True)
    records_path = directory / records_name
    manifest_path = directory / manifest_name
    decisions_path = directory / decisions_name
    decision_summaries_path = directory / decision_summaries_name
    records_path.write_text(dataset["jsonl"], encoding="utf-8")
    decisions_path.write_text(dataset.get("decisions_jsonl") or "", encoding="utf-8")
    decision_summaries_path.write_text(
        dataset.get("decision_summaries_jsonl") or "", encoding="utf-8"
    )
    manifest = dict(dataset["manifest"])
    manifest["files"] = {
        "records": records_name,
        "decisions": decisions_name,
        "decision_summaries": decision_summaries_name,
        "manifest": manifest_name,
    }
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return {
        "out_dir": str(directory),
        "records_path": str(records_path),
        "decisions_path": str(decisions_path),
        "decision_summaries_path": str(decision_summaries_path),
        "manifest_path": str(manifest_path),
        "dataset_id": manifest["dataset_id"],
        "records": manifest["counts"]["records"],
        "decisions": manifest["counts"].get("decisions", 0),
        "decision_summaries": manifest["counts"].get("decision_summaries", 0),
    }


__all__ = [
    "DEFAULT_QUALITY_STATUSES",
    "DOMAIN_ABILITIES",
    "DECISION_RECORD_SCHEMA",
    "DECISION_SUMMARY_SCHEMA",
    "TRAINING_MANIFEST_SCHEMA",
    "TRAINING_RECORD_SCHEMA",
    "build_training_dataset",
    "write_training_dataset",
]