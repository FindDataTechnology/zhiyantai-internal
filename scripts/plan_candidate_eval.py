#!/usr/bin/env python3
"""Evaluate rule-only and historical-source candidate recall on plan_examples.

The top-level retention metrics are the rule-only baseline.  By default the
report also includes a leave-one-out replay of rule + template + graph_search
(use --no-history-sources to disable).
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
    evaluate_candidate_generator,
    render_candidate_eval_markdown,
)
from src.bench.model_flywheel.plan_embedding import (  # noqa: E402
    EmbeddingClientError,
    make_http_embedder,
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Evaluate rule candidate generator recall on plan_examples")
    parser.add_argument("--dataset-dir", required=True)
    parser.add_argument("--abilities-dir", action="append", default=[])
    parser.add_argument("--catalog-json", help="catalog JSON export to merge/use")
    parser.add_argument("--model-pack", help="optional domain model-pack.yaml scope")
    parser.add_argument("--top-k", type=int, default=DEFAULT_TOP_K)
    parser.add_argument("--ks", default="1,3,5,10")
    parser.add_argument("--no-history-sources", action="store_true", help="disable leave-one-out template/graph replay section")
    parser.add_argument("--history-sources", help="comma-separated history replay sources (default: rule,template,graph_search; add embedding to include it)")
    parser.add_argument("--min-template-score", type=float, default=0.12)
    parser.add_argument("--graph-seeds", type=int, default=5)
    parser.add_argument("--embedding-endpoint", help="HTTP endpoint for the embedding source")
    parser.add_argument("--embedding-model", help=f"embedding model name (default for openai protocol: {DEFAULT_EMBEDDING_MODEL})")
    parser.add_argument("--embedding-protocol", choices=["openai", "local"], default="openai")
    parser.add_argument("--embedding-api-key", help="bearer key (default: LIBRARY_EMBED_GATEWAY_KEY / EMBEDDING_API_KEY)")
    parser.add_argument("--embedding-dimensions", type=int)
    parser.add_argument("--min-embedding-score", type=float, default=DEFAULT_MIN_EMBEDDING_SCORE)
    parser.add_argument("--out", required=True, help="output directory")
    args = parser.parse_args(argv)
    ks = [int(item) for item in args.ks.split(",") if item.strip()]
    history_sources = [part.strip() for part in args.history_sources.split(",") if part.strip()] if args.history_sources else None
    try:
        if not args.abilities_dir and not args.catalog_json:
            raise PlanCandidateError("CATALOG_SOURCE_MISSING", "provide --abilities-dir and/or --catalog-json")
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
        report = evaluate_candidate_generator(
            args.dataset_dir,
            args.abilities_dir or None,
            catalog_json=args.catalog_json,
            model_pack=args.model_pack,
            top_k=args.top_k,
            ks=ks,
            include_history_sources=not args.no_history_sources,
            history_sources=history_sources,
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

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    report = {"ok": True, **report}
    (out / "candidate_eval_report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    (out / "candidate_eval_report.md").write_text(render_candidate_eval_markdown(report), encoding="utf-8")
    history = report.get("history_sources") or {}
    print(json.dumps({
        "ok": True,
        "examples_total": report["examples_total"],
        "coverage_rate": report["coverage"]["rate"],
        "pass_single_ability": report["pass_plan_shape"]["single_ability"],
        "selected_plan_recall_at_k": report["selected_plan_recall_at_k"],
        "history_sources_enabled": bool(history.get("enabled")),
        "history_selected_plan_recall_at_k": history.get("selected_plan_recall_at_k"),
        "history_multi_ability_recall_at_k": history.get("multi_ability_recall_at_k"),
        "history_embedding": history.get("embedding"),
    }, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
