"""Unified observation read API (`/api/v1/obs/*`).

Kernel-owned read surface over the separate ``bench_obs`` database. No legal or
Tide-specific business imports; catalog definitions are loaded as data from
``obs_catalog_releases``. Authentication uses the normal kernel scope
dependency (``content:read``); deployment behind FACET gateway supplies the
gateway identity headers.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Literal, Optional

import psycopg
from fastapi import APIRouter, Depends, HTTPException, Query

from src.bench.obs import export as obs_export
from src.bench.obs import query as obs_query
from src.bench.obs import store
from src.bench.obs import training_loop as obs_training_loop
from src.bench.obs.contracts import API_SCHEMA
from src.web import obs_tenant
from src.web.auth.deps import User, get_current_user, require_scope

router = APIRouter(
    prefix="/api/v1/obs",
    tags=["observation"],
    dependencies=[Depends(require_scope("content:read"))],
)


def resolve_obs_tenant(
    tenant: Optional[str] = Query(None, description="Tenant id (admin or granted group only)"),
    user: User = Depends(get_current_user),
) -> str:
    """Resolve the explicit/default tenant and enforce cross-tenant access."""
    try:
        return obs_tenant.resolve_tenant_for_user(user, tenant)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc


def get_obs_db():
    """Yield a bench_obs connection; override in tests."""
    try:
        conn = store.connect()
    except psycopg.OperationalError as exc:  # pragma: no cover - deployment failure path
        raise HTTPException(status_code=503, detail=f"bench_obs unavailable: {exc}") from exc
    try:
        yield conn
    finally:
        conn.close()


@router.get("/definitions")
def get_definitions(
    domain: Optional[str] = None,
    release_id: Optional[str] = None,
    db=Depends(get_obs_db),
) -> dict[str, Any]:
    return obs_query.list_definitions(db, domain=domain, release_id=release_id)


@router.get("/catalog-release")
def get_catalog_release(
    release_id: Optional[str] = None,
    db=Depends(get_obs_db),
) -> dict[str, Any]:
    result = obs_query.get_catalog_release(db, release_id=release_id)
    if result is None:
        raise HTTPException(status_code=404, detail="catalog release not found")
    return result


@router.get("/snapshots")
def get_snapshots(
    definition: Optional[str] = None,
    from_date: Optional[str] = Query(None, alias="from"),
    to_date: Optional[str] = Query(None, alias="to"),
    tenant: str = Depends(resolve_obs_tenant),
    as_of: Optional[str] = None,
    db=Depends(get_obs_db),
) -> dict[str, Any]:
    snapshots = obs_query.list_snapshots(
        db,
        definition_id=definition,
        from_date=from_date,
        to_date=to_date,
        tenant_id=tenant,
        as_of=as_of,
    )
    return {
        "schema": API_SCHEMA,
        "tenant_id": tenant,
        "definition_id": definition,
        "from_date": from_date,
        "to_date": to_date,
        "snapshots": snapshots,
    }


@router.get("/timeline")
def get_timeline(
    definition: str,
    from_date: Optional[str] = Query(None, alias="from"),
    to_date: Optional[str] = Query(None, alias="to"),
    tenant: str = Depends(resolve_obs_tenant),
    db=Depends(get_obs_db),
) -> dict[str, Any]:
    result = obs_query.timeline(
        db,
        definition_id=definition,
        from_date=from_date,
        to_date=to_date,
        tenant_id=tenant,
    )
    return result


@router.get("/compare")
def get_compare(
    definition: str,
    current_from: str,
    current_to: str,
    baseline_from: str,
    baseline_to: str,
    tenant: str = Depends(resolve_obs_tenant),
    db=Depends(get_obs_db),
) -> dict[str, Any]:
    return obs_query.compare(
        db,
        definition_id=definition,
        current_from=current_from,
        current_to=current_to,
        baseline_from=baseline_from,
        baseline_to=baseline_to,
        tenant_id=tenant,
    )


@router.get("/health")
def get_health(
    max_age_seconds: int = Query(7200, ge=0, le=2_592_000),
    tenant: str = Depends(resolve_obs_tenant),
    db=Depends(get_obs_db),
) -> dict[str, Any]:
    try:
        return obs_query.health(db, tenant_id=tenant, max_age_seconds=max_age_seconds)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.get("/coverage")
def get_coverage(
    from_date: Optional[str] = Query(None, alias="from"),
    to_date: Optional[str] = Query(None, alias="to"),
    domain: Optional[list[str]] = Query(None),
    min_ok_ratio: float = Query(0.5, ge=0.0, le=1.0),
    max_stale_days: int = Query(2, ge=0, le=30),
    tenant: str = Depends(resolve_obs_tenant),
    db=Depends(get_obs_db),
) -> dict[str, Any]:
    try:
        return obs_query.coverage(
            db,
            tenant_id=tenant,
            from_date=from_date,
            to_date=to_date,
            domains=domain or None,
            min_ok_ratio=min_ok_ratio,
            max_stale_days=max_stale_days,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.get("/export/training")
def get_export_training(
    from_date: str = Query(..., alias="from"),
    to_date: str = Query(..., alias="to"),
    domain: Optional[list[str]] = Query(None),
    quality: Optional[list[str]] = Query(None),
    include_stale: bool = False,
    include_incomplete: bool = False,
    generated_at: Optional[str] = None,
    since_computed_at: Optional[str] = None,
    max_records: Optional[int] = Query(None, ge=0),
    incremental_since: Optional[str] = None,
    parent_dataset_id: Optional[str] = None,
    split_seed: str = "bench-obs-default-v1",
    train_ratio: float = 0.8,
    validation_ratio: float = 0.1,
    test_ratio: float = 0.1,
    split_basis: Literal["group_key", "task_input", "prompt"] = "group_key",
    min_rows_per_split: int = Query(1, ge=0),
    transcript_limit: int = 50,
    evidence_limit: int = 20,
    tenant: str = Depends(resolve_obs_tenant),
    db=Depends(get_obs_db),
) -> dict[str, Any]:
    try:
        dataset = obs_export.build_training_dataset(
            db,
            tenant_id=tenant,
            from_date=from_date,
            to_date=to_date,
            domains=domain or None,
            include_quality_statuses=quality or obs_export.DEFAULT_QUALITY_STATUSES,
            include_stale=include_stale,
            include_incomplete=include_incomplete,
            generated_at=generated_at,
            since_computed_at=since_computed_at,
            max_records=max_records,
            incremental_since=incremental_since,
            parent_dataset_id=parent_dataset_id,
            split_seed=split_seed,
            train_ratio=train_ratio,
            validation_ratio=validation_ratio,
            test_ratio=test_ratio,
            split_basis=split_basis,
            min_rows_per_split=min_rows_per_split,
            transcript_limit=transcript_limit,
            evidence_limit=evidence_limit,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {
        "schema": obs_export.TRAINING_MANIFEST_SCHEMA,
        "manifest": dataset["manifest"],
        "records": dataset["records"],
        "decisions": dataset["decisions"],
        "decision_summaries": dataset["decision_summaries"],
        "ability_snapshots": dataset["ability_snapshots"],
        "spawn_executions": dataset["spawn_executions"],
        "ability_lineage": dataset["ability_lineage"],
        "training_rows": dataset["training_rows"],
    }


# ---------------------------------------------------------------------------
# Training-loop read-only surface (`/api/v1/obs/training-loop*`)
#
# These endpoints never touch the bench_obs database and never write files:
# they read BENCH_OBS_TRAINING_LOOP_ROOT on every request, build the same
# deterministic index the `index-training-loop` CLI produces and derive the
# views from that index document only.
# ---------------------------------------------------------------------------

TRAINING_LOOP_ROOT_ENV = "BENCH_OBS_TRAINING_LOOP_ROOT"


def _training_loop_root() -> Path:
    raw = os.environ.get(TRAINING_LOOP_ROOT_ENV)
    if raw is None or not str(raw).strip():
        raise obs_training_loop.TrainingLoopError(
            "TRAINING_LOOP_ROOT_UNCONFIGURED",
            f"{TRAINING_LOOP_ROOT_ENV} is not configured",
        )
    path = Path(raw).expanduser().resolve()
    if not path.is_dir():
        raise obs_training_loop.TrainingLoopError(
            "TRAINING_LOOP_ROOT_NOT_FOUND",
            f"training loop root is not a directory: {path}",
        )
    return path


def _training_loop_index() -> dict[str, Any]:
    return obs_training_loop.build_training_loop_index(_training_loop_root())


def _raise_training_loop_http(exc: obs_training_loop.TrainingLoopError) -> None:
    if exc.code in ("TRAINING_LOOP_ROOT_UNCONFIGURED", "TRAINING_LOOP_ROOT_NOT_FOUND"):
        status_code = 503
    elif exc.code in ("TRAINING_LOOP_RUN_NOT_FOUND", "TRAINING_LOOP_ACTIVE_ADAPTER_NOT_FOUND"):
        status_code = 404
    else:
        status_code = 500
    raise HTTPException(
        status_code=status_code,
        detail={"code": exc.code, "message": str(exc)},
    ) from exc


@router.get("/training-loop")
def get_training_loop() -> dict[str, Any]:
    try:
        return _training_loop_index()
    except obs_training_loop.TrainingLoopError as exc:
        _raise_training_loop_http(exc)


@router.get("/training-loop/adapters/active")
def get_training_loop_active_adapter() -> dict[str, Any]:
    try:
        index = _training_loop_index()
        return obs_training_loop.training_loop_active_adapter(index)
    except obs_training_loop.TrainingLoopError as exc:
        _raise_training_loop_http(exc)


@router.get("/training-loop/adapters")
def get_training_loop_adapters() -> dict[str, Any]:
    try:
        index = _training_loop_index()
        return obs_training_loop.training_loop_adapters(index)
    except obs_training_loop.TrainingLoopError as exc:
        _raise_training_loop_http(exc)


@router.get("/training-loop/runs/{run_id}")
def get_training_loop_run(run_id: str) -> dict[str, Any]:
    try:
        index = _training_loop_index()
        return obs_training_loop.training_loop_run_detail(index, run_id)
    except obs_training_loop.TrainingLoopError as exc:
        _raise_training_loop_http(exc)
