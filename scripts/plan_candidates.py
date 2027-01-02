#!/usr/bin/env python3
"""Generate rule/template/graph candidates for a task in task_plan_event/1 shape.

Example:
  python scripts/plan_candidates.py \
    --abilities-dir /Users/chengsishi/finddata/paas-task-plan-wt/abilities \
    --history-examples /tmp/plan-dataset/plan_examples.jsonl \
    --goal "审查这份采购合同的违约和付款条款" --domain law-workbench --top-k 20
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.bench.model_flywheel.plan_candidates import (  # noqa: E402
    DEFAULT_EMBEDDING_MODEL,
    DEFAULT_MIN_EMBEDDING_SCORE,
    DEFAULT_TOP_K,
    PlanCandidateError,
    generate_candidate_report,
)
from src.bench.model_flywheel.plan_embedding import (  # noqa: E402
    EmbeddingClientError,
    make_http_embedder,
)


def _load_task(args: argparse.Namespace) -> dict:
    if args.task_file:
        raw = json.loads(Path(args.task_file).read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise PlanCandidateError("TASK_INVALID", "task file must contain a JSON object")
        task = raw.get("task") if isinstance(raw.get("task"), dict) else raw
        task = dict(task)
        if args.domain and "domain" not in task:
            task["domain"] = args.domain
        return task
    if not args.goal:
        raise PlanCandidateError("TASK_GOAL_MISSING", "either --goal or --task-file is required")
    task: dict = {"goal": args.goal}
    if args.acceptance_id:
        task["acceptance_ids"] = list(args.acceptance_id)
    if args.domain:
        task["domain"] = args.domain
    return task


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate task-plan candidates from Ability manifests")
    parser.add_argument("--abilities-dir", action="append", default=[], help="Ability manifest directory or file (repeatable)")
    parser.add_argument("--catalog-json", help="catalog JSON export (e.g. facet /api/abilities output) to merge/use")
    parser.add_argument("--goal", help="task goal text")
    parser.add_argument("--task-file", help="JSON file containing a task object or {'task': ..., 'domain': ...}")
    parser.add_argument("--domain", help="domain filter (overrides/injects task domain)")
    parser.add_argument("--model-pack", help="domain model-pack.yaml; scopes candidates by its abilities list")
    parser.add_argument("--acceptance-id", action="append", default=[], help="acceptance criterion id (repeatable)")
    parser.add_argument("--top-k", type=int, default=DEFAULT_TOP_K)
    parser.add_argument("--history-examples", help="plan_examples.jsonl of pass-labelled history rows for template/graph sources")
    parser.add_argument("--sources", help="comma-separated candidate sources (default: all when --history-examples is set, else rule)")
    parser.add_argument("--min-template-score", type=float, default=0.12)
    parser.add_argument("--graph-seeds", type=int, default=5)
    parser.add_argument("--embedding-endpoint", help="HTTP endpoint for the embedding source (OpenAI-compatible /v1/embeddings or in-cluster /embed)")
    parser.add_argument("--embedding-model", help=f"embedding model name (default for openai protocol: {DEFAULT_EMBEDDING_MODEL})")
    parser.add_argument("--embedding-protocol", choices=["openai", "local"], default="openai", help="wire shape of --embedding-endpoint (default: openai)")
    parser.add_argument("--embedding-api-key", help="bearer key for openai protocol (default: LIBRARY_EMBED_GATEWAY_KEY / EMBEDDING_API_KEY)")
    parser.add_argument("--embedding-dimensions", type=int, help="requested vector dimensions (pin 1024 for Qwen3-Embedding-8B MRL)")
    parser.add_argument("--min-embedding-score", type=float, default=DEFAULT_MIN_EMBEDDING_SCORE)
    parser.add_argument("--out", help="optional path to write the JSON report")
    args = parser.parse_args(argv)
    sources = [part.strip() for part in args.sources.split(",") if part.strip()] if args.sources else None

    try:
        if not args.abilities_dir and not args.catalog_json:
            raise PlanCandidateError("CATALOG_SOURCE_MISSING", "provide --abilities-dir and/or --catalog-json")
        task = _load_task(args)
        embedder = None
        embedding_model = args.embedding_model
        if args.embedding_endpoint:
            if args.embedding_protocol == "openai" and not embedding_model:
                embedding_model = DEFAULT_EMBEDDING_MODEL
            api_key = (
                args.embedding_api_key
                or os.environ.get("LIBRARY_EMBED_GATEWAY_KEY")
                or os.environ.get("EMBEDDING_API_KEY")
            )
            embedder = make_http_embedder(
                args.embedding_endpoint,
                model=embedding_model,
                api_key=api_key,
                dimensions=args.embedding_dimensions,
                protocol=args.embedding_protocol,
            )
        elif args.embedding_protocol == "local" and not embedding_model:
            embedding_model = None
        report = generate_candidate_report(
            task,
            args.abilities_dir or None,
            catalog_json=args.catalog_json,
            top_k=args.top_k,
            domain=args.domain or task.get("domain"),
            model_pack=args.model_pack,
            history_examples=args.history_examples,
            sources=sources,
            min_template_score=args.min_template_score,
            graph_seeds=args.graph_seeds,
            embedder=embedder,
            embedding_model=embedding_model,
            min_embedding_score=args.min_embedding_score,
        )
    except (PlanCandidateError, EmbeddingClientError) as exc:
        code = exc.code if isinstance(exc, PlanCandidateError) else "EMBEDDING_CONFIG_INVALID"
        error = exc.as_dict() if isinstance(exc, PlanCandidateError) else {"code": code, "message": str(exc)}
        print(json.dumps({"ok": False, "error": error}, ensure_ascii=False))
        return 2

    report = {"ok": True, **report}
    text = json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    if args.out:
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(text, encoding="utf-8")
    print(json.dumps({
        "ok": True,
        "candidate_count": len(report["candidates"]),
        "empty_reason": report["empty_reason"],
        "domain": report["domain"],
        "eligible_catalog_count": report["catalog"]["eligible_count"],
        "sources": report["catalog"]["sources"],
        "source_counts": report.get("source_counts"),
        "top_ability": report["ranked"][0]["ability_id"] if report["ranked"] else None,
        "top_source": report["ranked"][0]["generation_source"] if report["ranked"] else None,
        "embedding_used": report["catalog"].get("embedding_used", False),
        "embedding_reason": (report["catalog"].get("embedding") or {}).get("reason"),
    }, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
