"""法律领域解决方案 · 管理看板页面 + 只读指标 JSON API + FACET ops 上游读面。

- ``GET /solution``：服务端渲染的管理看板（需 ``content:read``，与工作台同权限）。
- ``GET /api/solution/legal/metrics``：同一份快照的 JSON，供看板自动刷新、
  脚本与客户证据复用。
- ``GET /api/solution/legal/ops``：匿名、脱敏的 ``solution-ops/v1`` 上游读面，
  供 FACET 领域解决方案页的 pack 看板通过
  ``/api/solutions/serious-text/ops`` 消费；不返回内部地址与凭据。

数据组装全部在 ``src.solution.legal``；这里只做薄路由，避免把口径散在 web 层。
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse

from src.solution import bench_ontology as bench_ontology_solution
from src.solution import legal as legal_solution
from src.web.auth.deps import require_scope
from src.web.deps import DbConn, get_db
from src.web.templating import templates as _templates

router = APIRouter(tags=["solution"])


@router.get(
    "/solution",
    include_in_schema=False,
    name="page_legal_solution",
    dependencies=[Depends(require_scope("content:read"))],
)
def page_legal_solution(request: Request, db: DbConn = Depends(get_db)):
    metrics = legal_solution.collect_legal_metrics(db)
    return _templates.TemplateResponse(
        request,
        "solution_legal.html",
        {"m": metrics},
    )


@router.get(
    "/api/solution/legal/metrics",
    include_in_schema=False,
    dependencies=[Depends(require_scope("content:read"))],
)
def api_legal_solution_metrics(db: DbConn = Depends(get_db)):
    return JSONResponse(legal_solution.collect_legal_metrics(db))


@router.get("/api/solution/legal/ops", include_in_schema=False)
def api_legal_solution_ops(db: DbConn = Depends(get_db)):
    """FACET ``serious-text`` 领域 solution-ops 上游（匿名、脱敏、只读）。"""
    metrics = legal_solution.collect_legal_metrics(db)
    return JSONResponse(legal_solution.collect_legal_ops(metrics))


def _ops_or_unavailable(fn, db: DbConn) -> JSONResponse:
    """Run a db-backed anonymous ops projection; never leak exception strings."""
    try:
        return JSONResponse(fn(db))
    except Exception as exc:  # noqa: BLE001 - anonymous boundary: class name only
        return JSONResponse(
            status_code=503,
            content={"error": "solution-ops unavailable", "reason": type(exc).__name__},
        )


@router.get("/api/solution/bench/ops", include_in_schema=False)
def api_bench_solution_ops(db: DbConn = Depends(get_db)):
    """FACET ``bench`` 领域 solution-ops 上游（匿名、脱敏、只读）。"""
    return _ops_or_unavailable(bench_ontology_solution.collect_bench_ops, db)


@router.get("/api/solution/data-ontology/ops", include_in_schema=False)
def api_data_ontology_solution_ops(db: DbConn = Depends(get_db)):
    """FACET ``data-ontology`` 领域 solution-ops 上游（匿名、脱敏、只读）。"""
    return _ops_or_unavailable(bench_ontology_solution.collect_data_ontology_ops, db)