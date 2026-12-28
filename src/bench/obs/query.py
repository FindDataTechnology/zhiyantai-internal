"""Read-side queries for bench-observation (used by kernel API and CLI)."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Any, Optional
from zoneinfo import ZoneInfo

from . import store
from .catalog import release_summary
from .contracts import API_SCHEMA, ObsContractError, iso_utc, parse_ts, validate_catalog
from .export import CATALOG_DOMAINS

SH_TZ = ZoneInfo("Asia/Shanghai")
COVERAGE_QUALITY_STATUSES = ("ok", "partial", "stale", "unavailable", "no_denominator")
COVERAGE_ALERTS_SCHEMA = "bench-observation-coverage-alerts/v1"
DEFAULT_COVERAGE_MIN_OK_RATIO = 0.5
DEFAULT_COVERAGE_MAX_STALE_DAYS = 2

_SNAPSHOT_COLUMNS = (
    "snapshot_id, revision, definition_id, definition_version, catalog_digest, tenant_id, "
    "window_start, window_end, bucket, cohort_key, value, numerator, denominator, "
    "sample_count, quality, source_reconciliation, dimensions, computed_at, payload, "
    "invalidated_at, invalidation_reason"
)


def _serialize_row(row: dict[str, Any]) -> dict[str, Any]:
    out = dict(row)
    for key in ("window_start", "window_end", "computed_at", "invalidated_at", "published_at"):
        if out.get(key) is not None:
            out[key] = iso_utc(out[key])
    for key in ("value", "numerator", "denominator"):
        if out.get(key) is not None:
            out[key] = float(out[key])
    # Contract read-surface fields: window / source alongside definition_version,
    # sample_count and quality (kept in the row for every snapshot consumer).
    out["window"] = {"start": out.get("window_start"), "end": out.get("window_end")}
    out["source"] = {
        "system": "bench_obs",
        "catalog_digest": out.get("catalog_digest"),
        "reconciliation": out.get("source_reconciliation", {}),
    }
    return out


def _definition_in_domain(definition: dict[str, Any], domain: str) -> bool:
    return (
        definition.get("owner", {}).get("domain_id") == domain
        or str(definition.get("id", "")).startswith(domain + ".")
    )


def list_definitions(
    conn,
    *,
    domain: Optional[str] = None,
    release_id: Optional[str] = None,
) -> dict[str, Any]:
    if release_id:
        row = store.get_catalog_release(conn, release_id)
        rows = [row] if row is not None else []
    else:
        rows = store.latest_catalogs(conn)
    if not rows:
        return {
            "schema": API_SCHEMA,
            "catalog_release_id": None,
            "digest": None,
            "definitions": [],
        }

    summaries = [release_summary(row) for row in rows]
    per_catalog: list[dict[str, Any]] = []
    merged_defs: list[dict[str, Any]] = []
    matched: list[dict[str, Any]] = []
    for summary in summaries:
        defs = summary["definitions"]
        if domain:
            defs = [d for d in defs if _definition_in_domain(d, domain)]
        if domain and not defs:
            continue
        matched.append(summary)
        per_catalog.append(
            {
                "catalog_id": summary["catalog_id"],
                "catalog_release_id": summary["catalog_release_id"],
                "version": summary["version"],
                "digest": summary["digest"],
                "published_at": summary["published_at"],
                "definition_count": len(defs),
            }
        )
        merged_defs.extend(defs)

    if not matched:
        return {
            "schema": API_SCHEMA,
            "catalog_release_id": None,
            "catalog_id": None,
            "digest": None,
            "definition_count": 0,
            "definitions": [],
            "catalogs": [],
        }

    primary = matched[0]
    summary = dict(primary)
    summary["definitions"] = [
        {**d, "definition_version": d.get("version")} for d in merged_defs
    ]
    summary["definition_count"] = len(merged_defs)
    if len(matched) > 1 or domain:
        summary["catalogs"] = per_catalog
    if len(matched) > 1:
        summary["catalog_id"] = "combined"
        summary["catalog_release_id"] = "combined:" + ",".join(
            p["catalog_release_id"] for p in per_catalog
        )
        summary["version"] = "+".join(p["version"] for p in per_catalog)
        summary["digest"] = None
    summary["schema"] = API_SCHEMA
    return summary


def get_catalog_release(conn, release_id: Optional[str] = None) -> Optional[dict[str, Any]]:
    row = store.get_catalog_release(conn, release_id) if release_id else store.latest_catalog(conn)
    if row is None:
        return None
    summary = release_summary(row)
    summary["schema"] = API_SCHEMA
    return summary


def list_snapshots(
    conn,
    *,
    definition_id: Optional[str] = None,
    from_date: Optional[str] = None,
    to_date: Optional[str] = None,
    tenant_id: Optional[str] = None,
    as_of: Optional[str] = None,
) -> list[dict[str, Any]]:
    if tenant_id:
        store.set_tenant(conn, tenant_id)
    conditions = ["invalidated_at IS NULL"]
    params: list[Any] = []
    if tenant_id:
        conditions.append("tenant_id = %s")
        params.append(tenant_id)
    if definition_id:
        conditions.append("definition_id = %s")
        params.append(definition_id)
    if from_date:
        conditions.append("bucket >= %s")
        params.append(from_date)
    if to_date:
        conditions.append("bucket <= %s")
        params.append(to_date)
    if as_of:
        conditions.append("computed_at <= %s")
        params.append(parse_ts(as_of))
    sql = f"""
        SELECT DISTINCT ON (tenant_id, snapshot_id) {_SNAPSHOT_COLUMNS}
        FROM obs_metric_snapshots
        WHERE {' AND '.join(conditions)}
        ORDER BY tenant_id, snapshot_id, revision DESC
    """
    with conn.cursor() as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()
    rows.sort(key=lambda r: (r["bucket"], r["definition_id"], r["definition_version"]))
    return [_serialize_row(r) for r in rows]


def timeline(
    conn,
    *,
    definition_id: str,
    from_date: Optional[str] = None,
    to_date: Optional[str] = None,
    tenant_id: Optional[str] = None,
) -> dict[str, Any]:
    snapshots = list_snapshots(
        conn,
        definition_id=definition_id,
        from_date=from_date,
        to_date=to_date,
        tenant_id=tenant_id,
    )
    points = []
    for s in snapshots:
        points.append(
            {
                "bucket": s["bucket"],
                "window": s.get("window"),
                "snapshot_id": s["snapshot_id"],
                "revision": s["revision"],
                "definition_version": s.get("definition_version"),
                "value": s["value"],
                "numerator": s["numerator"],
                "denominator": s["denominator"],
                "sample_count": s["sample_count"],
                "quality": s["quality"],
                "source": s.get("source"),
                "catalog_digest": s["catalog_digest"],
                "computed_at": s["computed_at"],
            }
        )
    return {
        "schema": API_SCHEMA,
        "definition_id": definition_id,
        "tenant_id": tenant_id or store.current_tenant(conn),
        "from_date": from_date,
        "to_date": to_date,
        "points": points,
        "snapshots": snapshots,
    }


def _collector_dimension_coverage(row: dict[str, Any]) -> dict[str, Any]:
    """Audit declared vs produced collector dimensions against explicit gaps.

    Collector dimension vocabularies are heterogeneous by design (source
    tables/families for Tide/Collab, domains for solution-ops, catalog
    definition ids for pack), but every collector must account for a declared
    dimension either as produced or as an explicit gap.  Missing dimensions
    without a matching gap are reporting/collection drift and must be visible.
    """
    declared = list(dict.fromkeys(str(x) for x in (row.get("declared_dimensions") or [])))
    produced = list(dict.fromkeys(str(x) for x in (row.get("produced_dimensions") or [])))
    gaps = row.get("gaps") if isinstance(row.get("gaps"), list) else []
    explained: set[str] = set()
    for gap in gaps:
        if not isinstance(gap, dict):
            continue
        raw = gap.get("dimension")
        if isinstance(raw, str):
            for part in raw.split(","):
                if part.strip():
                    explained.add(part.strip())
        elif isinstance(raw, list):
            for part in raw:
                if str(part).strip():
                    explained.add(str(part).strip())
    missing = sorted(set(declared) - set(produced))
    unexpected = sorted(set(produced) - set(declared))
    missing_explained = [dim for dim in missing if dim in explained]
    missing_unexplained = [dim for dim in missing if dim not in explained]
    consistent = not missing_unexplained and not unexpected
    return {
        "declared_count": len(declared),
        "produced_count": len(produced),
        "missing_declared": missing,
        "unexpected_produced": unexpected,
        "missing_explained_by_gaps": missing_explained,
        "missing_unexplained": missing_unexplained,
        "consistent": consistent,
    }


def health(
    conn,
    *,
    tenant_id: Optional[str] = None,
    max_age_seconds: int = 7200,
) -> dict[str, Any]:
    if not isinstance(max_age_seconds, int) or isinstance(max_age_seconds, bool) or not (0 <= max_age_seconds <= 2_592_000):
        raise ValueError("max_age_seconds must be an integer between 0 and 2592000")
    rows = store.latest_health(conn, tenant_id)
    now = datetime.now(timezone.utc)
    collectors = []
    stale_collectors: list[str] = []
    freshness_alerts: list[dict[str, Any]] = []
    dimension_alerts: list[dict[str, Any]] = []
    for row in rows:
        finished_at = row["finished_at"]
        age_seconds: Optional[float] = None
        fresh: Optional[bool] = None
        if finished_at:
            try:
                finished_dt = parse_ts(finished_at)
                raw_age = max(0.0, (now - finished_dt).total_seconds())
                age_seconds = round(raw_age, 3)
                fresh = raw_age <= max_age_seconds
            except (TypeError, ValueError):
                fresh = False
        else:
            fresh = False
        if fresh is False:
            stale_collectors.append(row["collector_id"])
            freshness_alerts.append(
                {
                    "code": "collector_stale",
                    "collector_id": row["collector_id"],
                    "severity": "warning",
                    "finished_at": finished_at,
                    "age_seconds": age_seconds,
                    "max_age_seconds": max_age_seconds,
                }
            )
        dimension_coverage = _collector_dimension_coverage(row)
        if not dimension_coverage["consistent"]:
            dimension_alerts.append(
                {
                    "code": "collector_dimension_mismatch",
                    "collector_id": row["collector_id"],
                    "severity": "warning",
                    "missing_unexplained": dimension_coverage["missing_unexplained"],
                    "unexpected_produced": dimension_coverage["unexpected_produced"],
                }
            )
        collectors.append(
            {
                "collector_id": row["collector_id"],
                "tenant_id": row["tenant_id"],
                "status": row["status"],
                "fresh": fresh,
                "age_seconds": age_seconds,
                "facts_written": row["facts_written"],
                "declared_dimensions": row["declared_dimensions"],
                "produced_dimensions": row["produced_dimensions"],
                "dimension_coverage": dimension_coverage,
                "gaps": row["gaps"],
                "source_reconciliation": row["source_reconciliation"],
                "catalog_digest": row.get("catalog_digest"),
                "collector_version": row.get("collector_version"),
                "late_arrival_detected": row.get("late_arrival_detected"),
                "started_at": row["started_at"],
                "finished_at": row["finished_at"],
                "run_id": row["run_id"],
            }
        )
    if not collectors:
        overall = "unavailable"
    elif any(c["fresh"] is False for c in collectors) or dimension_alerts:
        overall = "degraded"
    elif all(c["status"] == "ok" for c in collectors):
        overall = "ok"
    else:
        worst = [c["status"] for c in collectors if c["status"] != "ok"]
        overall = worst[0] if worst else "ok"
    return {
        "schema": API_SCHEMA,
        "tenant_id": tenant_id or store.current_tenant(conn),
        "status": overall,
        "checked_at": iso_utc(now),
        "max_age_seconds": max_age_seconds,
        "stale_collectors": stale_collectors,
        "freshness_alerts": freshness_alerts,
        "dimension_consistent": (not dimension_alerts) if collectors else None,
        "dimension_alerts": dimension_alerts,
        "collectors": collectors,
    }


def compare(
    conn,
    *,
    definition_id: str,
    current_from: str,
    current_to: str,
    baseline_from: str,
    baseline_to: str,
    tenant_id: Optional[str] = None,
) -> dict[str, Any]:
    current = list_snapshots(
        conn,
        definition_id=definition_id,
        from_date=current_from,
        to_date=current_to,
        tenant_id=tenant_id,
    )
    baseline = list_snapshots(
        conn,
        definition_id=definition_id,
        from_date=baseline_from,
        to_date=baseline_to,
        tenant_id=tenant_id,
    )
    return {
        "schema": API_SCHEMA,
        "definition_id": definition_id,
        "tenant_id": tenant_id or store.current_tenant(conn),
        "current": {"from_date": current_from, "to_date": current_to, "snapshots": current},
        "baseline": {"from_date": baseline_from, "to_date": baseline_to, "snapshots": baseline},
    }


def _coverage_range(from_date: Optional[str], to_date: Optional[str]) -> tuple[date, date]:
    today_sh = datetime.now(timezone.utc).astimezone(SH_TZ).date()
    try:
        end = date.fromisoformat(to_date) if to_date else today_sh
        start = date.fromisoformat(from_date) if from_date else end - timedelta(days=29)
    except (TypeError, ValueError) as exc:
        raise ValueError("from/to must be YYYY-MM-DD dates") from exc
    if start > end:
        raise ValueError("from_date must be <= to_date")
    if (end - start).days + 1 > 366:
        raise ValueError("coverage range must be <= 366 days")
    return start, end


def _coverage_catalogs(conn) -> tuple[
    dict[str, str],
    dict[str, set[str]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    dict[str, list[str]],
]:
    def_domains: dict[str, str] = {}
    domain_defs: dict[str, set[str]] = {}
    declared_dimensions: dict[str, list[str]] = {}
    catalogs: list[dict[str, Any]] = []
    validation_errors: list[dict[str, Any]] = []
    for row in store.latest_catalogs(conn):
        payload = row.get("payload") or {}
        valid = True
        try:
            validate_catalog(payload)
        except ObsContractError as exc:
            valid = False
            validation_errors.append(
                {"catalog_id": row["catalog_id"], "errors": exc.errors or [str(exc)]}
            )
        catalog_summary = {
            "catalog_id": row["catalog_id"],
            "catalog_release_id": row["catalog_release_id"],
            "version": row["version"],
            "digest": row["digest"],
            "published_at": row["published_at"],
            "definition_count": len(payload.get("definitions", [])),
            "valid": valid,
        }
        catalogs.append(catalog_summary)
        domain_default = CATALOG_DOMAINS.get(row["catalog_id"])
        for defn in payload.get("definitions", []):
            owner = defn.get("owner") if isinstance(defn.get("owner"), dict) else {}
            definition_id = str(defn.get("id", ""))
            if not definition_id:
                continue
            domain = (
                owner.get("domain_id")
                or domain_default
                or definition_id.split(".", 1)[0]
            )
            def_domains[definition_id] = domain
            domain_defs.setdefault(domain, set()).add(definition_id)
            declared_dimensions[definition_id] = [
                str(dim) for dim in (defn.get("dimensions") or []) if str(dim).strip()
            ]
    catalogs.sort(key=lambda item: item["catalog_id"])
    return def_domains, domain_defs, catalogs, validation_errors, declared_dimensions


def coverage(
    conn,
    *,
    tenant_id: Optional[str] = None,
    from_date: Optional[str] = None,
    to_date: Optional[str] = None,
    domains: Optional[list[str]] = None,
    min_ok_ratio: float = DEFAULT_COVERAGE_MIN_OK_RATIO,
    max_stale_days: int = DEFAULT_COVERAGE_MAX_STALE_DAYS,
) -> dict[str, Any]:
    """Per-domain data coverage and cross-domain consistency for a tenant/date range.

    Coverage describes what is actually present in active snapshots: quality
    mix, gap codes, missing definitions/days and freshness. It never predicts
    or fabricates missing values; null ratios mean "no observations".
    """
    if not isinstance(min_ok_ratio, (int, float)) or isinstance(min_ok_ratio, bool) or not (0 <= min_ok_ratio <= 1):
        raise ValueError("min_ok_ratio must be between 0 and 1")
    if not isinstance(max_stale_days, int) or isinstance(max_stale_days, bool) or not (0 <= max_stale_days <= 30):
        raise ValueError("max_stale_days must be an integer between 0 and 30")
    tenant = tenant_id or store.current_tenant(conn)
    store.set_tenant(conn, tenant)
    start, end = _coverage_range(from_date, to_date)
    start_s, end_s = start.isoformat(), end.isoformat()
    def_domains, domain_defs, catalogs, validation_errors, declared_dimensions = _coverage_catalogs(conn)
    latest_definition_versions: dict[str, tuple[int, str]] = {}
    for catalog_row in store.latest_catalogs(conn):
        digest = str(catalog_row.get("digest") or "")
        for defn in (catalog_row.get("payload") or {}).get("definitions", []):
            latest_definition_versions[str(defn["id"])] = (
                int(defn.get("version", 1)),
                digest,
            )
    now_utc = datetime.now(timezone.utc)
    all_domains = sorted(domain_defs)
    requested_domains = [str(d).strip() for d in (domains or []) if str(d).strip()]
    if requested_domains:
        unknown = sorted(set(requested_domains) - set(all_domains))
        if unknown:
            raise ValueError(f"unknown domains: {unknown}; allowed={all_domains}")
        selected_domains = sorted(set(requested_domains))
    else:
        selected_domains = list(all_domains)

    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT definition_id, bucket,
                   COUNT(*)::int AS total,
                   COUNT(*) FILTER (WHERE quality->>'status' = 'ok')::int AS ok,
                   COUNT(*) FILTER (WHERE quality->>'status' = 'partial')::int AS partial,
                   COUNT(*) FILTER (WHERE quality->>'status' = 'stale')::int AS stale,
                   COUNT(*) FILTER (WHERE quality->>'status' = 'unavailable')::int AS unavailable,
                   COUNT(*) FILTER (WHERE quality->>'status' = 'no_denominator')::int AS no_denominator,
                   MAX(computed_at) AS max_computed_at
            FROM obs_metric_snapshots_latest
            WHERE tenant_id = %s AND invalidated_at IS NULL
              AND bucket >= %s AND bucket <= %s
            GROUP BY definition_id, bucket
            """,
            (tenant, start_s, end_s),
        )
        snapshot_rows = cur.fetchall()
        cur.execute(
            """
            SELECT s.definition_id AS definition_id,
                   gap->>'code' AS code,
                   COUNT(*)::int AS n
            FROM obs_metric_snapshots_latest s
            CROSS JOIN LATERAL jsonb_array_elements(COALESCE(s.quality->'gaps', '[]'::jsonb)) gap
            WHERE s.tenant_id = %s AND s.invalidated_at IS NULL
              AND s.bucket >= %s AND s.bucket <= %s
            GROUP BY s.definition_id, gap->>'code'
            """,
            (tenant, start_s, end_s),
        )
        gap_rows = cur.fetchall()
        cur.execute(
            """
            SELECT definition_id,
                   MIN(bucket) AS first_bucket,
                   MAX(bucket) AS last_bucket
            FROM obs_metric_snapshots_latest
            WHERE tenant_id = %s AND invalidated_at IS NULL
            GROUP BY definition_id
            """,
            (tenant,),
        )
        all_time_rows = cur.fetchall()
        cur.execute(
            """
            SELECT snapshot_id, definition_id, definition_version, catalog_digest,
                   bucket, window_start, window_end, value, quality,
                   dimensions, computed_at
            FROM obs_metric_snapshots_latest
            WHERE tenant_id = %s AND invalidated_at IS NULL
              AND bucket >= %s AND bucket <= %s
            """,
            (tenant, start_s, end_s),
        )
        dimension_rows = cur.fetchall()

    domain_first_ever: dict[str, str] = {}
    domain_last_ever: dict[str, str] = {}
    for row in all_time_rows:
        domain = def_domains.get(row["definition_id"], "unknown")
        first_bucket = str(row["first_bucket"]) if row["first_bucket"] is not None else None
        last_bucket = str(row["last_bucket"]) if row["last_bucket"] is not None else None
        if first_bucket and (domain not in domain_first_ever or first_bucket < domain_first_ever[domain]):
            domain_first_ever[domain] = first_bucket
        if last_bucket and (domain not in domain_last_ever or last_bucket > domain_last_ever[domain]):
            domain_last_ever[domain] = last_bucket

    unknown_domains = sorted(
        {
            def_domains.get(row["definition_id"], "unknown")
            for row in snapshot_rows
        }
        - set(selected_domains)
        - set(all_domains)
    )
    if not requested_domains:
        selected_domains = sorted(set(selected_domains) | set(unknown_domains))

    states: dict[str, dict[str, Any]] = {}
    for domain in selected_domains:
        states[domain] = {
            "definitions_total": len(domain_defs.get(domain, set())),
            "seen_definitions": set(),
            "buckets": set(),
            "ok_buckets": set(),
            "by_quality": {status: 0 for status in COVERAGE_QUALITY_STATUSES},
            "other_quality": 0,
            "total": 0,
            "gap_codes": {},
            "max_computed_at": None,
            "dimension_snapshots": 0,
            "dimension_missing_snapshots": 0,
            "dimension_missing_by_dim": {},
            "dimension_missing_by_def": {},
            "definition_buckets": 0,
            "duplicate_definition_buckets": 0,
            "duplicate_rows": 0,
            "max_snapshots_per_definition_bucket": 0,
            "definition_buckets_by_def": {},
            "contract_checked": 0,
            "contract_violations": 0,
            "contract_by_code": {},
            "contract_samples": [],
        }
    for domain in unknown_domains:
        if domain in states:
            continue
        states[domain] = {
            "definitions_total": 0,
            "seen_definitions": set(),
            "buckets": set(),
            "ok_buckets": set(),
            "by_quality": {status: 0 for status in COVERAGE_QUALITY_STATUSES},
            "other_quality": 0,
            "total": 0,
            "gap_codes": {},
            "max_computed_at": None,
            "dimension_snapshots": 0,
            "dimension_missing_snapshots": 0,
            "dimension_missing_by_dim": {},
            "dimension_missing_by_def": {},
            "definition_buckets": 0,
            "duplicate_definition_buckets": 0,
            "duplicate_rows": 0,
            "max_snapshots_per_definition_bucket": 0,
            "definition_buckets_by_def": {},
            "contract_checked": 0,
            "contract_violations": 0,
            "contract_by_code": {},
            "contract_samples": [],
        }
        selected_domains.append(domain)

    for row in snapshot_rows:
        domain = def_domains.get(row["definition_id"], "unknown")
        state = states.get(domain)
        if state is None:
            continue
        state["seen_definitions"].add(row["definition_id"])
        bucket = str(row["bucket"])
        total = int(row["total"] or 0)
        state["total"] += total
        state["definition_buckets"] += 1
        state["definition_buckets_by_def"].setdefault(row["definition_id"], set()).add(bucket)
        if total > 1:
            state["duplicate_definition_buckets"] += 1
            state["duplicate_rows"] += total - 1
        if total > state["max_snapshots_per_definition_bucket"]:
            state["max_snapshots_per_definition_bucket"] = total
        for status in COVERAGE_QUALITY_STATUSES:
            state["by_quality"][status] += int(row.get(status) or 0)
        counted = sum(int(row.get(status) or 0) for status in COVERAGE_QUALITY_STATUSES)
        state["other_quality"] += max(0, total - counted)
        if total > 0:
            state["buckets"].add(bucket)
        if int(row.get("ok") or 0) + int(row.get("partial") or 0) > 0:
            state["ok_buckets"].add(bucket)
        computed_at = row.get("max_computed_at")
        if computed_at is not None:
            current = state["max_computed_at"]
            if current is None:
                state["max_computed_at"] = computed_at
            else:
                if computed_at.tzinfo is None:
                    computed_at = computed_at.replace(tzinfo=timezone.utc)
                if current.tzinfo is None:
                    current = current.replace(tzinfo=timezone.utc)
                if computed_at > current:
                    state["max_computed_at"] = computed_at

    for row in gap_rows:
        domain = def_domains.get(row["definition_id"], "unknown")
        state = states.get(domain)
        if state is None:
            continue
        code = str(row.get("code") or "unknown")
        state["gap_codes"][code] = state["gap_codes"].get(code, 0) + int(row.get("n") or 0)

    for row in dimension_rows:
        definition_id = row["definition_id"]
        domain = def_domains.get(definition_id, "unknown")
        state = states.get(domain)
        if state is None:
            continue
        state["dimension_snapshots"] += 1
        actual = row.get("dimensions") if isinstance(row.get("dimensions"), dict) else {}
        missing = [dim for dim in declared_dimensions.get(definition_id, []) if dim not in actual]
        if missing:
            state["dimension_missing_snapshots"] += 1
            for dim in missing:
                state["dimension_missing_by_dim"][dim] = (
                    state["dimension_missing_by_dim"].get(dim, 0) + 1
                )
            entry = state["dimension_missing_by_def"].setdefault(
                definition_id, {"missing": missing, "snapshots": 0}
            )
            entry["snapshots"] += 1

        # Snapshot contract invariants (cross-domain): bucket is the Asia/Shanghai
        # natural day containing the last instant of the window; quality status
        # and value/gaps must not contradict; catalog version/digest must be the
        # current published definition.  Violations are surfaced, never repaired
        # or hidden by the read side.
        state["contract_checked"] += 1
        codes: list[str] = []
        window_start = row.get("window_start")
        window_end = row.get("window_end")
        bucket = str(row.get("bucket") or "")
        if window_start is None or window_end is None or window_start >= window_end:
            codes.append("window_bounds_invalid")
        if window_end is not None:
            end_dt = window_end if window_end.tzinfo else window_end.replace(tzinfo=timezone.utc)
            expected_bucket = (end_dt.astimezone(SH_TZ) - timedelta(microseconds=1)).date().isoformat()
            if bucket != expected_bucket:
                codes.append("bucket_time_mismatch")
            if end_dt > now_utc + timedelta(seconds=60):
                codes.append("window_end_in_future")
        quality = row.get("quality") if isinstance(row.get("quality"), dict) else {}
        status = str(quality.get("status") or "unknown")
        gaps = quality.get("gaps") if isinstance(quality.get("gaps"), list) else []
        value = row.get("value")
        if status not in COVERAGE_QUALITY_STATUSES:
            codes.append("quality_status_invalid")
        if status in ("ok", "partial") and value is None:
            codes.append("value_null_for_measured_quality")
        if status in ("unavailable", "no_denominator") and value is not None:
            codes.append("value_present_for_unavailable_quality")
        if status in ("partial", "unavailable", "no_denominator") and not gaps:
            codes.append("quality_gaps_missing")
        expected = latest_definition_versions.get(definition_id)
        if expected is None:
            codes.append("undeclared_definition")
        else:
            expected_version, expected_digest = expected
            if int(row.get("definition_version") or 0) != expected_version or str(
                row.get("catalog_digest") or ""
            ) != expected_digest:
                codes.append("catalog_version_mismatch")
        if codes:
            state["contract_violations"] += 1
            for code in codes:
                state["contract_by_code"][code] = (
                    state["contract_by_code"].get(code, 0) + 1
                )
            if len(state["contract_samples"]) < 5:
                state["contract_samples"].append(
                    {
                        "snapshot_id": row["snapshot_id"],
                        "definition_id": definition_id,
                        "bucket": bucket,
                        "codes": codes,
                    }
                )

    all_days = [
        (start + timedelta(days=offset)).isoformat()
        for offset in range((end - start).days + 1)
    ]
    out_domains: dict[str, Any] = {}
    domain_buckets: dict[str, set[str]] = {}
    domain_ok_buckets: dict[str, set[str]] = {}
    for domain in selected_domains:
        state = states[domain]
        seen = state["seen_definitions"]
        buckets = state["buckets"]
        ok_buckets = state["ok_buckets"]
        domain_buckets[domain] = buckets
        domain_ok_buckets[domain] = ok_buckets
        definitions_total = state["definitions_total"]
        total = state["total"]
        by_quality = dict(state["by_quality"])
        missing_definitions = (
            sorted(domain_defs.get(domain, set()) - seen) if definitions_total > 0 else []
        )
        days_without_ok = [day for day in all_days if day not in ok_buckets]
        definition_internal_gaps: dict[str, list[str]] = {}
        internal_gap_cells = 0
        for definition_id, definition_buckets in sorted(
            state["definition_buckets_by_def"].items()
        ):
            if len(definition_buckets) < 2:
                continue
            first_day = date.fromisoformat(min(definition_buckets))
            last_day = date.fromisoformat(max(definition_buckets))
            span = (last_day - first_day).days + 1
            if span <= len(definition_buckets):
                continue
            missing_days = [
                (first_day + timedelta(days=offset)).isoformat()
                for offset in range(span)
                if (first_day + timedelta(days=offset)).isoformat()
                not in definition_buckets
            ]
            if missing_days:
                definition_internal_gaps[definition_id] = missing_days
                internal_gap_cells += len(missing_days)
        out_domains[domain] = {
            "definitions_total": definitions_total,
            "definitions_with_data": len(seen),
            "definitions_missing_count": len(missing_definitions),
            "definitions_missing": missing_definitions,
            "days_requested": len(all_days),
            "days_with_any_snapshot": len(buckets),
            "days_with_ok_or_partial": len(ok_buckets),
            "missing_days": [day for day in all_days if day not in buckets],
            "days_without_ok_or_partial": days_without_ok,
            "days_without_ok_or_partial_count": len(days_without_ok),
            "snapshots": {
                "total": total,
                "by_quality": {**by_quality, "other": state["other_quality"]},
                "ok_or_partial_ratio": (
                    round((by_quality["ok"] + by_quality["partial"]) / total, 4)
                    if total
                    else None
                ),
                "definition_coverage_ratio": (
                    round(len(seen) / definitions_total, 4) if definitions_total else None
                ),
                "gap_codes": dict(sorted(state["gap_codes"].items())),
            },
            "dimensions": {
                "snapshots_checked": state["dimension_snapshots"],
                "snapshots_missing_declared_dimensions": state["dimension_missing_snapshots"],
                "missing_dimension_ratio": (
                    round(
                        state["dimension_missing_snapshots"] / state["dimension_snapshots"], 4
                    )
                    if state["dimension_snapshots"]
                    else None
                ),
                "missing_by_dimension": dict(sorted(state["dimension_missing_by_dim"].items())),
                "missing_definitions": [
                    {
                        "definition_id": definition_id,
                        "missing": sorted(entry["missing"]),
                        "snapshots": entry["snapshots"],
                    }
                    for definition_id, entry in sorted(
                        state["dimension_missing_by_def"].items()
                    )
                ],
            },
            "grain": {
                "definition_buckets": state["definition_buckets"],
                "active_snapshots": total,
                "duplicate_definition_buckets": state["duplicate_definition_buckets"],
                "duplicate_rows": state["duplicate_rows"],
                "max_snapshots_per_definition_bucket": state[
                    "max_snapshots_per_definition_bucket"
                ],
            },
            "contract": {
                "snapshots_checked": state["contract_checked"],
                "snapshots_with_violations": state["contract_violations"],
                "violation_ratio": (
                    round(state["contract_violations"] / state["contract_checked"], 4)
                    if state["contract_checked"]
                    else None
                ),
                "violations_by_code": dict(sorted(state["contract_by_code"].items())),
                "sample_violations": state["contract_samples"],
            },
            "definition_days": {
                "observed_buckets": len(buckets),
                "definition_buckets_present": state["definition_buckets"],
                "definitions_with_internal_gaps": len(definition_internal_gaps),
                "internal_gap_cells": internal_gap_cells,
                "missing_by_definition": definition_internal_gaps,
            },
            "first_bucket": min(buckets) if buckets else None,
            "last_bucket": max(buckets) if buckets else None,
            "first_ok_bucket": min(ok_buckets) if ok_buckets else None,
            "last_ok_bucket": max(ok_buckets) if ok_buckets else None,
            "observed_since": domain_first_ever.get(domain),
            "latest_observed_bucket": domain_last_ever.get(domain),
            "last_computed_at": (
                iso_utc(state["max_computed_at"]) if state["max_computed_at"] else None
            ),
        }

    intersection_buckets = (
        set.intersection(*(domain_buckets[d] for d in selected_domains))
        if selected_domains
        else set()
    )
    intersection_ok = (
        set.intersection(*(domain_ok_buckets[d] for d in selected_domains))
        if selected_domains
        else set()
    )
    days_with_all = [day for day in all_days if day in intersection_buckets]
    days_with_all_ok = [day for day in all_days if day in intersection_ok]
    days_missing_any = [
        day
        for day in all_days
        if any(day not in domain_buckets[domain] for domain in selected_domains)
    ]
    days_missing_any_ok = [
        day
        for day in all_days
        if any(day not in domain_ok_buckets[domain] for domain in selected_domains)
    ]

    effective_from: Optional[str] = None
    effective_to: Optional[str] = None
    effective_days: list[str] = []
    if selected_domains:
        firsts = [domain_first_ever.get(domain) for domain in selected_domains]
        lasts = [domain_last_ever.get(domain) for domain in selected_domains]
        if all(firsts) and all(lasts):
            try:
                eff_start = max(start, max(date.fromisoformat(value) for value in firsts if value))
                eff_end = min(end, min(date.fromisoformat(value) for value in lasts if value))
            except ValueError:
                eff_start = eff_end = None
            if eff_start is not None and eff_end is not None and eff_start <= eff_end:
                effective_from = eff_start.isoformat()
                effective_to = eff_end.isoformat()
                effective_days = [
                    (eff_start + timedelta(days=offset)).isoformat()
                    for offset in range((eff_end - eff_start).days + 1)
                ]
    effective_all_days = [day for day in effective_days if day in intersection_buckets]
    effective_ok_days = [day for day in effective_days if day in intersection_ok]

    totals_by_quality = {status: 0 for status in COVERAGE_QUALITY_STATUSES}
    totals_other = 0
    totals_snapshots = 0
    for domain in selected_domains:
        snap = out_domains[domain]["snapshots"]
        totals_snapshots += snap["total"]
        for status in COVERAGE_QUALITY_STATUSES:
            totals_by_quality[status] += snap["by_quality"][status]
        totals_other += snap["by_quality"]["other"]

    report: dict[str, Any] = {
        "schema": API_SCHEMA,
        "tenant_id": tenant,
        "from_date": start_s,
        "to_date": end_s,
        "domains": out_domains,
        "totals": {
            "definition_count": len(def_domains),
            "snapshots_total": totals_snapshots,
            "by_quality": {**totals_by_quality, "other": totals_other},
            "ok_or_partial_ratio": (
                round(
                    (totals_by_quality["ok"] + totals_by_quality["partial"]) / totals_snapshots,
                    4,
                )
                if totals_snapshots
                else None
            ),
        },
        "cross_domain": {
            "domains": selected_domains,
            "days_requested": len(all_days),
            "days_with_all_domains": len(days_with_all),
            "days_with_all_domains_list": days_with_all,
            "days_missing_any_domain": days_missing_any,
            "days_with_all_domains_ok_or_partial": len(days_with_all_ok),
            "days_with_all_domains_ok_or_partial_list": days_with_all_ok,
            "days_missing_any_domain_ok_or_partial": days_missing_any_ok,
            "domains_with_zero_data": [
                domain for domain in selected_domains if not domain_buckets[domain]
            ],
            "domains_with_zero_ok_or_partial": [
                domain for domain in selected_domains if not domain_ok_buckets[domain]
            ],
            "observed_since_by_domain": {
                domain: domain_first_ever.get(domain) for domain in selected_domains
            },
            "latest_bucket_by_domain": {
                domain: domain_last_ever.get(domain) for domain in selected_domains
            },
            "effective_window": {
                "from": effective_from,
                "to": effective_to,
                "days": len(effective_days),
                "days_with_all_domains": len(effective_all_days),
                "days_with_all_domains_ok_or_partial": len(effective_ok_days),
                "missing_any_domain": [
                    day for day in effective_days if day not in intersection_buckets
                ],
                "missing_any_domain_ok_or_partial": [
                    day for day in effective_days if day not in intersection_ok
                ],
            },
        },
        "catalogs": catalogs,
        "catalog_validation_errors": validation_errors,
        "contract_ok": not validation_errors,
    }
    report["alerts"] = build_coverage_alerts(
        report, min_ok_ratio=min_ok_ratio, max_stale_days=max_stale_days
    )
    return report


def build_coverage_alerts(
    report: dict[str, Any],
    *,
    min_ok_ratio: float = DEFAULT_COVERAGE_MIN_OK_RATIO,
    max_stale_days: int = DEFAULT_COVERAGE_MAX_STALE_DAYS,
) -> dict[str, Any]:
    """Deterministic, threshold-explicit alerts derived from a coverage report."""
    items: list[dict[str, Any]] = []
    if not report.get("contract_ok", True):
        items.append(
            {
                "code": "catalog_contract_invalid",
                "severity": "critical",
                "message": "one or more latest catalog releases failed validation",
                "details": {
                    "catalog_validation_errors": report.get("catalog_validation_errors", []),
                },
            }
        )
    to_date_s = report.get("to_date")
    try:
        to_date = date.fromisoformat(str(to_date_s))
    except (TypeError, ValueError):
        to_date = None

    for domain, data in sorted((report.get("domains") or {}).items()):
        snapshots = data.get("snapshots") or {}
        total = int(snapshots.get("total") or 0)
        if total == 0:
            items.append(
                {
                    "code": "domain_zero_data",
                    "severity": "critical",
                    "domain": domain,
                    "message": f"domain {domain} has no active snapshots in the requested window",
                    "details": {
                        "from_date": report.get("from_date"),
                        "to_date": to_date_s,
                        "definitions_total": data.get("definitions_total"),
                    },
                }
            )
            continue
        missing_defs = int(data.get("definitions_missing_count") or 0)
        if missing_defs > 0:
            items.append(
                {
                    "code": "domain_missing_definitions",
                    "severity": "warning",
                    "domain": domain,
                    "message": f"domain {domain} has {missing_defs} declared definitions without data",
                    "details": {
                        "definitions_missing_count": missing_defs,
                        "definitions_missing": data.get("definitions_missing", []),
                    },
                }
            )
        ratio = snapshots.get("ok_or_partial_ratio")
        if ratio is not None and ratio < min_ok_ratio:
            items.append(
                {
                    "code": "domain_ok_ratio_low",
                    "severity": "warning",
                    "domain": domain,
                    "message": f"domain {domain} ok/partial ratio {ratio} is below {min_ok_ratio}",
                    "details": {
                        "ok_or_partial_ratio": ratio,
                        "threshold": min_ok_ratio,
                        "snapshots_total": total,
                    },
                }
            )
        dimensions = data.get("dimensions") or {}
        missing_dimension_snapshots = int(
            dimensions.get("snapshots_missing_declared_dimensions") or 0
        )
        if missing_dimension_snapshots > 0:
            items.append(
                {
                    "code": "domain_dimension_missing",
                    "severity": "warning",
                    "domain": domain,
                    "message": f"domain {domain} has {missing_dimension_snapshots} snapshots missing declared dimensions",
                    "details": {
                        "snapshots_checked": dimensions.get("snapshots_checked"),
                        "snapshots_missing_declared_dimensions": missing_dimension_snapshots,
                        "missing_dimension_ratio": dimensions.get("missing_dimension_ratio"),
                        "missing_by_dimension": dimensions.get("missing_by_dimension", {}),
                    },
                }
            )
        contract = data.get("contract") or {}
        contract_violations = int(contract.get("snapshots_with_violations") or 0)
        if contract_violations > 0:
            items.append(
                {
                    "code": "domain_contract_violation",
                    "severity": "critical",
                    "domain": domain,
                    "message": f"domain {domain} has {contract_violations} snapshots violating the observation contract",
                    "details": {
                        "snapshots_checked": contract.get("snapshots_checked"),
                        "snapshots_with_violations": contract_violations,
                        "violation_ratio": contract.get("violation_ratio"),
                        "violations_by_code": contract.get("violations_by_code", {}),
                        "sample_violations": contract.get("sample_violations", []),
                    },
                }
            )
        definition_days = data.get("definition_days") or {}
        internal_gap_cells = int(definition_days.get("internal_gap_cells") or 0)
        if internal_gap_cells > 0:
            items.append(
                {
                    "code": "domain_definition_day_gap",
                    "severity": "warning",
                    "domain": domain,
                    "message": f"domain {domain} has {internal_gap_cells} internal definition-day gaps",
                    "details": {
                        "definitions_with_internal_gaps": definition_days.get(
                            "definitions_with_internal_gaps"
                        ),
                        "internal_gap_cells": internal_gap_cells,
                        "missing_by_definition": definition_days.get(
                            "missing_by_definition", {}
                        ),
                    },
                }
            )
        grain = data.get("grain") or {}
        duplicate_cells = int(grain.get("duplicate_definition_buckets") or 0)
        if duplicate_cells > 0:
            items.append(
                {
                    "code": "domain_duplicate_definition_bucket",
                    "severity": "warning",
                    "domain": domain,
                    "message": f"domain {domain} has {duplicate_cells} definition/day cells with multiple active snapshots",
                    "details": {
                        "definition_buckets": grain.get("definition_buckets"),
                        "duplicate_definition_buckets": duplicate_cells,
                        "duplicate_rows": grain.get("duplicate_rows"),
                        "max_snapshots_per_definition_bucket": grain.get(
                            "max_snapshots_per_definition_bucket"
                        ),
                    },
                }
            )
        last_ok = data.get("last_ok_bucket")
        stale_reason = None
        age_days = None
        if last_ok is None:
            stale_reason = "no_ok_or_partial_snapshot_in_window"
        elif to_date is not None:
            try:
                age_days = (to_date - date.fromisoformat(str(last_ok))).days
            except ValueError:
                age_days = None
            if age_days is not None and age_days > max_stale_days:
                stale_reason = "last_ok_snapshot_too_old"
        if stale_reason:
            items.append(
                {
                    "code": "domain_no_recent_ok",
                    "severity": "warning",
                    "domain": domain,
                    "message": f"domain {domain} has no recent ok/partial snapshot",
                    "details": {
                        "last_ok_bucket": last_ok,
                        "as_of": to_date_s,
                        "age_days": age_days,
                        "max_stale_days": max_stale_days,
                        "reason": stale_reason,
                    },
                }
            )

    effective = (report.get("cross_domain") or {}).get("effective_window") or {}
    eff_days = int(effective.get("days") or 0)
    eff_ok = int(effective.get("days_with_all_domains_ok_or_partial") or 0)
    if eff_days > 0 and eff_ok < eff_days:
        items.append(
            {
                "code": "cross_domain_gap",
                "severity": "warning",
                "message": "not all domains have ok/partial snapshots on every day of the effective window",
                "details": {
                    "effective_window": {"from": effective.get("from"), "to": effective.get("to")},
                    "days": eff_days,
                    "days_with_all_domains_ok_or_partial": eff_ok,
                    "missing_any_domain_ok_or_partial": effective.get(
                        "missing_any_domain_ok_or_partial", []
                    ),
                },
            }
        )
    status = "ok"
    if any(item["severity"] == "critical" for item in items):
        status = "critical"
    elif items:
        status = "warning"
    return {
        "schema": COVERAGE_ALERTS_SCHEMA,
        "status": status,
        "as_of": to_date_s,
        "policy": {
            "min_ok_ratio_warn_below": min_ok_ratio,
            "max_stale_days": max_stale_days,
        },
        "items": items,
    }


__all__ = [
    "list_definitions",
    "get_catalog_release",
    "list_snapshots",
    "timeline",
    "health",
    "compare",
    "coverage",
    "build_coverage_alerts",
]