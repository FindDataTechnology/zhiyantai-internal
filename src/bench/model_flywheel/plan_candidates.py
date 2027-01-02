"""Deterministic rule/catalog candidate recall for ``task_plan_event/1``.

This is the CPU-only Phase-1 candidate generator:

1. load Ability manifests (the catalog) and filter by task domain;
2. score single-ability plans with a small BM25 lexical matcher over task
   text and Ability metadata (id, name, description, contract, presentation);
3. return top-K candidates in the ``task_plan_event/1`` candidate shape.

It deliberately labels candidates ``generation_source="rule"``: no embedding
model is pretended to have run.  Qwen3-Embedding recall and historical
templates can be layered on later behind the same candidate contract.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections import Counter
from pathlib import Path
from typing import Any, Iterable, Sequence

TASK_PLAN_CANDIDATE_REPORT_SCHEMA = "task_plan_candidate_report/1"

_ASCII_TOKEN_RE = re.compile(r"[a-z0-9_]+")
_CJK_RUN_RE = re.compile(r"[\u4e00-\u9fff]+")
_WS_RE = re.compile(r"\s+")
_PLAN_ID_PREFIX = "p_"

DEFAULT_TOP_K = 20
MAX_TOP_K = 50


class PlanCandidateError(RuntimeError):
    def __init__(self, code: str, message: str, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details or {}

    def as_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, "details": self.details}


def _now_iso() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def task_tokens(text: str) -> list[str]:
    """Tokenize Chinese/English task text deterministically for lexical recall.

    ASCII words are kept whole; CJK runs become character bigrams (single
    characters for a one-character run).  This mirrors the lightweight token
    treatment used by the CPU shadow baseline and needs no tokenizer download.
    """
    normalized = _WS_RE.sub(" ", str(text or "").lower()).strip()
    tokens: list[str] = []
    tokens.extend("w:" + word for word in _ASCII_TOKEN_RE.findall(normalized))
    for run in _CJK_RUN_RE.findall(normalized):
        if len(run) == 1:
            tokens.append("c:" + run)
        else:
            tokens.extend("c:" + run[i : i + 2] for i in range(len(run) - 1))
    return tokens


def _version_key(version: str) -> tuple[Any, ...]:
    """Best-effort semver ordering; non-numeric suffixes sort after numbers."""
    parts: list[tuple[int, Any]] = []
    for piece in str(version or "").split("."):
        match = re.match(r"^(\d+)(.*)$", piece)
        if match:
            parts.append((0, int(match.group(1))))
            suffix = match.group(2)
            if suffix:
                parts.append((1, suffix))
        else:
            parts.append((1, piece))
    return tuple(parts)


def _manifest_files(paths: Sequence[str | Path]) -> list[Path]:
    files: list[Path] = []
    for raw in paths:
        path = Path(raw)
        if not path.exists():
            raise PlanCandidateError("CATALOG_PATH_MISSING", f"ability catalog path not found: {path}")
        if path.is_file():
            files.append(path)
            continue
        found = sorted(set(path.rglob("ability.json")) | set(path.rglob("*.ability.json")))
        if not found:
            raise PlanCandidateError("CATALOG_EMPTY", f"no ability manifests found under: {path}")
        files.extend(found)
    # De-duplicate identical paths while preserving deterministic order.
    unique: list[Path] = []
    seen: set[Path] = set()
    for file in files:
        resolved = file.resolve()
        if resolved not in seen:
            seen.add(resolved)
            unique.append(file)
    return unique


def _ability_summary(manifest: dict[str, Any], source_path: Path) -> dict[str, Any] | None:
    if not isinstance(manifest, dict):
        return None
    if manifest.get("schema") not in (None, "ability/1"):
        return None
    if manifest.get("deprecated") is True or manifest.get("status") == "deprecated":
        return None
    ability_id = manifest.get("id")
    version = manifest.get("version")
    if not isinstance(ability_id, str) or not ability_id.strip():
        return None
    if not isinstance(version, str) or not version.strip():
        return None
    return {
        "id": ability_id.strip(),
        "version": version.strip(),
        "name": str(manifest.get("name") or "").strip(),
        "description": str(manifest.get("description") or "").strip(),
        "domain": str(manifest.get("domain") or "").strip(),
        "manifest": manifest,
        "source_path": str(source_path),
    }


def load_abilities(paths: Sequence[str | Path]) -> list[dict[str, Any]]:
    """Load and de-duplicate Ability manifests from directories or files.

    When the same Ability id exists in more than one version, the highest
    version wins (the catalog's approved/stable pin is selected upstream;
    this local loader only needs one deterministic entry per id).
    """
    by_id: dict[str, dict[str, Any]] = {}
    errors: list[dict[str, str]] = []
    for file in _manifest_files(paths):
        try:
            manifest = json.loads(file.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            errors.append({"path": str(file), "error": str(exc)})
            continue
        summary = _ability_summary(manifest, file)
        if summary is None:
            continue
        current = by_id.get(summary["id"])
        if current is None or _version_key(summary["version"]) > _version_key(current["version"]):
            by_id[summary["id"]] = summary
    if not by_id:
        raise PlanCandidateError(
            "CATALOG_NO_VALID_ABILITIES",
            "no valid ability/1 manifests with id and version were loaded",
            {"errors": errors[:10]},
        )
    return [by_id[key] for key in sorted(by_id)]


def load_model_pack_scope(path: str | Path) -> dict[str, Any]:
    """Read ``domain_id`` and the ``abilities[].ability_id`` scope from a domain pack YAML.

    A small indentation-aware parser keeps this module stdlib-only; it accepts
    both ``- ability_id: x`` and ``ability_id: x`` list item spellings.
    """
    pack_path = Path(path)
    if not pack_path.exists():
        raise PlanCandidateError("MODEL_PACK_MISSING", f"model pack not found: {pack_path}")
    domain_id: str | None = None
    ability_ids: set[str] = set()
    in_abilities = False
    for raw_line in pack_path.read_text(encoding="utf-8").splitlines():
        if not raw_line.strip() or raw_line.lstrip().startswith("#"):
            continue
        top_level = re.match(r"^([A-Za-z_][\w-]*):", raw_line)
        if top_level:
            key = top_level.group(1)
            in_abilities = key == "abilities"
            if key == "domain_id":
                value = raw_line.split(":", 1)[1].strip().strip("\"'")
                if value:
                    domain_id = value
            continue
        if not in_abilities:
            continue
        item = re.match(r"^\s*(?:-\s*)?ability_id:\s*[\"']?([A-Za-z0-9_.-]+)", raw_line)
        if item:
            ability_ids.add(item.group(1))
    if not ability_ids:
        raise PlanCandidateError("MODEL_PACK_EMPTY", f"no ability_id entries found in model pack: {pack_path}")
    return {"domain_id": domain_id, "ability_ids": sorted(ability_ids), "path": str(pack_path)}


def load_catalog_json(path: str | Path) -> list[dict[str, Any]]:
    """Load Ability summaries from an API/catalog export (``{"abilities": [...]}``).

    Supports both full manifest payloads and live catalog rows carrying
    ``id/name/description/domain/latestVersion/stableVersion``.
    """
    catalog_path = Path(path)
    if not catalog_path.exists():
        raise PlanCandidateError("CATALOG_JSON_MISSING", f"catalog JSON not found: {catalog_path}")
    try:
        data = json.loads(catalog_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise PlanCandidateError("CATALOG_JSON_INVALID", f"catalog JSON invalid: {exc}") from exc
    items = data.get("abilities") if isinstance(data, dict) else data
    if not isinstance(items, list):
        raise PlanCandidateError("CATALOG_JSON_INVALID", "catalog JSON must be a list or {'abilities': [...]}")
    by_id: dict[str, dict[str, Any]] = {}
    for index, item in enumerate(items):
        if not isinstance(item, dict):
            continue
        if item.get("deprecated") is True or item.get("lifecycle") == "deprecated":
            continue
        manifest = item.get("manifest") if isinstance(item.get("manifest"), dict) else item
        ability_id = manifest.get("id") or item.get("id")
        if not isinstance(ability_id, str) or not ability_id.strip():
            continue
        version = (
            manifest.get("version")
            or item.get("stableVersion")
            or item.get("latestVersion")
            or item.get("version")
        )
        if not isinstance(version, str) or not version.strip():
            continue
        merged = dict(item)
        merged.update(manifest)
        summary = {
            "id": ability_id.strip(),
            "version": version.strip(),
            "name": str(manifest.get("name") or item.get("name") or "").strip(),
            "description": str(manifest.get("description") or item.get("description") or "").strip(),
            "domain": str(manifest.get("domain") or item.get("domain") or "").strip(),
            "manifest": merged,
            "source_path": f"{catalog_path}#abilities[{index}]",
        }
        current = by_id.get(summary["id"])
        if current is None or _version_key(summary["version"]) > _version_key(current["version"]):
            by_id[summary["id"]] = summary
    if not by_id:
        raise PlanCandidateError("CATALOG_JSON_EMPTY", f"no usable abilities found in catalog JSON: {catalog_path}")
    return [by_id[key] for key in sorted(by_id)]


def load_catalog_sources(
    catalog_paths: Sequence[str | Path] | None = None,
    catalog_json: str | Path | None = None,
) -> list[dict[str, Any]]:
    """Merge manifests from directories/files and an optional catalog JSON export."""
    by_id: dict[str, dict[str, Any]] = {}
    if catalog_paths:
        for ability in load_abilities(catalog_paths):
            by_id[ability["id"]] = ability
    if catalog_json:
        for ability in load_catalog_json(catalog_json):
            current = by_id.get(ability["id"])
            if current is None or _version_key(ability["version"]) > _version_key(current["version"]):
                by_id[ability["id"]] = ability
    if not by_id:
        raise PlanCandidateError("CATALOG_EMPTY", "no ability catalog source provided or loaded")
    return [by_id[key] for key in sorted(by_id)]


def _ability_token_weights(ability: dict[str, Any]) -> Counter[str]:
    manifest = ability.get("manifest") or {}
    counts: Counter[str] = Counter()

    def add(text: Any, weight: float) -> None:
        if not isinstance(text, str):
            return
        for token in task_tokens(text):
            counts[token] += weight

    # Identity fields carry the strongest signal; body fields add context.
    add(ability.get("id"), 2.5)
    add(ability.get("name"), 2.5)
    add(ability.get("description"), 1.0)
    contract = manifest.get("contract")
    if isinstance(contract, dict):
        for field in ("input", "output", "boundary", "verifier", "verifiers"):
            add(contract.get(field), 0.8)
    elif isinstance(contract, str):
        add(contract, 0.8)
    presentation = manifest.get("presentation")
    if isinstance(presentation, dict):
        for field in ("tagline", "title", "highlights", "scenarios"):
            value = presentation.get(field)
            if isinstance(value, list):
                for item in value[:8]:
                    add(str(item), 0.5)
            else:
                add(value, 0.5)
    return counts


def _exact_phrase_boost(ability: dict[str, Any], task_text: str) -> float:
    lowered = task_text.lower()
    boost = 0.0
    ability_id = ability["id"].lower()
    name = ability["name"].lower()
    candidates = {ability_id, ability_id.replace("-", " "), ability_id.replace("_", " ")}
    if name:
        candidates.add(name)
    for phrase in candidates:
        if phrase and phrase in lowered:
            boost += 6.0
            break
    return boost


def plan_hash_for(abilities: Sequence[str], edges: Sequence[dict[str, str]] | None = None) -> str:
    """Hash the canonical plan payload (abilities + normalized edges)."""
    normalized_edges = [
        {"from": str(edge.get("from")), "to": str(edge.get("to"))}
        for edge in (edges or [])
        if isinstance(edge, dict) and edge.get("from") and edge.get("to")
    ]
    normalized_edges.sort(key=lambda e: (e["from"], e["to"]))
    payload = {"abilities": [str(a) for a in abilities], "edges": normalized_edges}
    digest = hashlib.sha256(_canonical_json(payload).encode("utf-8")).hexdigest()
    return "sha256:" + digest


def make_candidate(
    abilities: Sequence[str],
    *,
    edges: Sequence[dict[str, str]] | None = None,
    generation_source: str = "rule",
    eligible: bool = True,
    ineligible_reason: str | None = None,
) -> dict[str, Any]:
    if not abilities:
        raise PlanCandidateError("EMPTY_ABILITIES", "a candidate plan needs at least one ability")
    if not eligible and not (ineligible_reason and str(ineligible_reason).strip()):
        raise PlanCandidateError("MISSING_INELIGIBLE_REASON", "ineligible candidate requires a reason")
    plan_hash = plan_hash_for(abilities, edges)
    plan_id = _PLAN_ID_PREFIX + plan_hash.split(":", 1)[1][:12]
    return {
        "plan_id": plan_id,
        "plan_hash": plan_hash,
        "abilities": list(abilities),
        "edges": list(edges or []),
        "generation_source": generation_source,
        "eligible": bool(eligible),
        "ineligible_reason": ineligible_reason,
    }


def _task_text(task: dict[str, Any]) -> str:
    goal = task.get("goal")
    if not isinstance(goal, str) or not goal.strip():
        raise PlanCandidateError("TASK_GOAL_MISSING", "task.goal must be a non-empty string")
    parts = [goal.strip()]
    acceptance = task.get("acceptance_ids")
    if isinstance(acceptance, list):
        parts.extend(str(item) for item in acceptance if isinstance(item, str) and item.strip())
    return " ".join(parts)


def generate_candidates(
    task: dict[str, Any],
    abilities: Sequence[dict[str, Any]],
    *,
    top_k: int = DEFAULT_TOP_K,
    domain: str | None = None,
    ability_ids: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Generate rule-based single-Ability candidates for a task.

    ``ability_ids`` (typically from a domain model pack) is the authoritative
    scope when supplied; otherwise ``domain`` filters on manifest.domain.  This
    matters because a model-pack domain (e.g. ``law-workbench``) spans Ability
    manifests whose own ``domain`` field is a catalog domain (e.g.
    ``serious-text``).

    Returns ``candidates`` (task_plan_event/1 candidate shape), ``ranked``
    diagnostics (scores and source paths), and ``empty_reason`` when no
    eligible candidate was found.
    """
    if not isinstance(task, dict):
        raise PlanCandidateError("TASK_INVALID", "task must be an object")
    if not isinstance(top_k, int) or isinstance(top_k, bool) or top_k <= 0:
        raise PlanCandidateError("TOP_K_INVALID", "top_k must be a positive integer")
    top_k = min(top_k, MAX_TOP_K)
    text = _task_text(task)
    query_counts = Counter(task_tokens(text))
    eligible_domain = domain if domain is not None else (task.get("domain") or None)
    eligible_domain = str(eligible_domain).strip() if eligible_domain else None
    scope_ids = {str(item) for item in ability_ids} if ability_ids is not None else None

    def _in_scope(ability: dict[str, Any]) -> bool:
        if scope_ids is not None:
            return ability.get("id") in scope_ids
        if eligible_domain and ability.get("domain") and ability.get("domain") != eligible_domain:
            return False
        return True

    filtered = [ability for ability in abilities if _in_scope(ability)]
    base = {
        "schema": TASK_PLAN_CANDIDATE_REPORT_SCHEMA,
        "created_at": _now_iso(),
        "task": task,
        "domain": eligible_domain,
        "top_k": top_k,
        "catalog": {
            "ability_count": len(abilities),
            "eligible_count": len(filtered),
            "domain_filter": eligible_domain,
            "scope": "model_pack" if scope_ids is not None else ("manifest_domain" if eligible_domain else "all"),
            "scope_ability_ids": len(scope_ids) if scope_ids is not None else None,
            "retrieval": "lexical_bm25",
            "embedding_used": False,
        },
    }
    if not abilities:
        return {**base, "candidates": [], "ranked": [], "empty_reason": "catalog_empty"}
    if not filtered:
        return {**base, "candidates": [], "ranked": [], "empty_reason": "no_abilities_in_domain"}
    if not query_counts:
        return {**base, "candidates": [], "ranked": [], "empty_reason": "task_has_no_searchable_tokens"}

    docs: list[tuple[dict[str, Any], Counter[str]]] = [
        (ability, _ability_token_weights(ability)) for ability in filtered
    ]
    doc_freq: Counter[str] = Counter()
    for _, counts in docs:
        for token in counts:
            doc_freq[token] += 1
    avg_len = sum(sum(counts.values()) for _, counts in docs) / max(1, len(docs))
    n_docs = len(docs)

    ranked_raw: list[tuple[float, dict[str, Any]]] = []
    for ability, counts in docs:
        dl = sum(counts.values()) or 1.0
        score = 0.0
        # BM25 with k1=1.5, b=0.75; weighted term counts stand in for tf.
        for term, query_tf in query_counts.items():
            tf = counts.get(term, 0.0)
            if not tf:
                continue
            df = doc_freq.get(term, 0)
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            denom = tf + 1.5 * (1.0 - 0.75 + 0.75 * dl / max(avg_len, 1e-9))
            score += query_tf * idf * (tf * 2.5) / denom
        score += _exact_phrase_boost(ability, text)
        if score > 0:
            ranked_raw.append((score, ability))

    if not ranked_raw:
        return {**base, "candidates": [], "ranked": [], "empty_reason": "no_lexical_match"}

    ranked_raw.sort(key=lambda pair: (-pair[0], pair[1]["id"], pair[1]["version"]))
    selected = ranked_raw[:top_k]

    candidates: list[dict[str, Any]] = []
    ranked: list[dict[str, Any]] = []
    for index, (score, ability) in enumerate(selected, start=1):
        pin = f"{ability['id']}@{ability['version']}"
        candidate = make_candidate([pin], generation_source="rule")
        candidates.append(candidate)
        ranked.append(
            {
                "rank": index,
                "ability_id": ability["id"],
                "version": ability["version"],
                "score": round(score, 6),
                "plan_id": candidate["plan_id"],
                "plan_hash": candidate["plan_hash"],
                "source_path": ability["source_path"],
            }
        )
    return {**base, "candidates": candidates, "ranked": ranked, "empty_reason": None}


def generate_candidate_report(
    task: dict[str, Any],
    catalog_paths: Sequence[str | Path] | None = None,
    *,
    catalog_json: str | Path | None = None,
    top_k: int = DEFAULT_TOP_K,
    domain: str | None = None,
    model_pack: str | Path | None = None,
) -> dict[str, Any]:
    abilities = load_catalog_sources(catalog_paths, catalog_json)
    scope = load_model_pack_scope(model_pack) if model_pack else None
    if scope and domain is None:
        domain = scope.get("domain_id")
    return generate_candidates(
        task,
        abilities,
        top_k=top_k,
        domain=domain,
        ability_ids=scope["ability_ids"] if scope else None,
    )


def _ability_id_set(abilities: Sequence[Any]) -> frozenset[str]:
    result: set[str] = set()
    for ability in abilities or []:
        if isinstance(ability, dict):
            raw = ability.get("id")
        else:
            raw = ability
        if isinstance(raw, str) and raw.strip():
            result.add(raw.split("@", 1)[0].strip())
    return frozenset(result)


def _read_examples(dataset_dir: str | Path) -> list[dict[str, Any]]:
    path = Path(dataset_dir) / "plan_examples.jsonl"
    if not path.exists():
        raise PlanCandidateError("EXAMPLES_MISSING", f"plan_examples.jsonl not found under {dataset_dir}")
    examples: list[dict[str, Any]] = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                row = json.loads(line)
                if isinstance(row, dict):
                    examples.append(row)
    return examples


def evaluate_candidate_generator(
    dataset_dir: str | Path,
    catalog_paths: Sequence[str | Path] | None = None,
    *,
    catalog_json: str | Path | None = None,
    model_pack: str | Path | None = None,
    top_k: int = DEFAULT_TOP_K,
    ks: Sequence[int] = (1, 3, 5, 10),
) -> dict[str, Any]:
    """Measure whether generated candidates recover the logged pass plan.

    This is an observed-selected-plan recall proxy, not oracle recall: only the
    logged plan has an observed outcome, so unselected good plans are unknown.
    Matching compares Ability-id sets and ignores version pins.
    """
    abilities = load_catalog_sources(catalog_paths, catalog_json)
    scope = load_model_pack_scope(model_pack) if model_pack else None
    scope_ids = scope["ability_ids"] if scope else None
    scope_domain = scope.get("domain_id") if scope else None
    examples = _read_examples(dataset_dir)
    ks_sorted = sorted({int(k) for k in ks if int(k) > 0} | {min(top_k, 10), top_k})

    total = 0
    skipped_other_domain = 0
    covered = 0
    empty_reasons: Counter[str] = Counter()
    generated_counts: list[int] = []
    pass_total = 0
    pass_single_ability = 0
    pass_multi_ability = 0
    fail_total = 0
    hits: Counter[int] = Counter()
    misses: list[dict[str, Any]] = []

    for example in examples:
        example_domain = example.get("domain")
        if scope_domain and example_domain and example_domain != scope_domain:
            skipped_other_domain += 1
            continue
        task = {
            "goal": example.get("goal") or "",
            "domain": example_domain or scope_domain,
        }
        if not str(task["goal"]).strip():
            continue
        total += 1
        report = generate_candidates(
            task,
            abilities,
            top_k=top_k,
            domain=task["domain"],
            ability_ids=scope_ids,
        )
        generated = report["candidates"]
        generated_counts.append(len(generated))
        if generated:
            covered += 1
        else:
            empty_reasons[str(report.get("empty_reason") or "unknown")] += 1

        label = example.get("label")
        if label == "pass":
            pass_total += 1
        elif label == "fail":
            fail_total += 1
        else:
            continue
        if label != "pass":
            continue
        selected = example.get("plan") if isinstance(example.get("plan"), dict) else {}
        selected_ids = _ability_id_set(selected.get("abilities") or [])
        if len(selected_ids) != 1:
            pass_multi_ability += 1
            continue
        pass_single_ability += 1
        hit_any = False
        for k in ks_sorted:
            if any(_ability_id_set(c.get("abilities") or []) == selected_ids for c in generated[:k]):
                hits[k] += 1
                hit_any = True
        if not hit_any and len(misses) < 20:
            misses.append(
                {
                    "event_id": example.get("event_id"),
                    "domain": example_domain,
                    "selected_abilities": sorted(selected_ids),
                    "generated_top": [
                        {"plan_id": c.get("plan_id"), "abilities": c.get("abilities")} for c in generated[:5]
                    ],
                    "empty_reason": report.get("empty_reason"),
                }
            )

    def recall(k: int) -> float | None:
        if pass_single_ability == 0:
            return None
        return round(hits.get(k, 0) / pass_single_ability, 6)

    return {
        "schema": "task_plan_candidate_eval/1",
        "created_at": _now_iso(),
        "dataset_dir": str(dataset_dir),
        "top_k": top_k,
        "scope": {
            "model_pack": str(model_pack) if model_pack else None,
            "domain": scope_domain,
            "ability_ids": len(scope_ids) if scope_ids is not None else None,
        },
        "examples_total": total,
        "skipped_other_domain": skipped_other_domain,
        "coverage": {
            "examples_with_candidates": covered,
            "rate": round(covered / total, 6) if total else None,
            "average_candidate_count": round(sum(generated_counts) / len(generated_counts), 3) if generated_counts else None,
            "empty_reason_counts": dict(sorted(empty_reasons.items())),
        },
        "labels": {"pass": pass_total, "fail": fail_total},
        "pass_plan_shape": {
            "single_ability": pass_single_ability,
            "multi_ability": pass_multi_ability,
            "multi_ability_note": "single-Ability rule generator cannot represent multi-Ability plans; excluded from recall denominator",
        },
        "selected_plan_recall_at_k": {str(k): recall(k) for k in ks_sorted},
        "misses_sample": misses,
        "caveat": "Observed selected-plan recall proxy, not oracle recall; version pins ignored; only the logged plan has an observed outcome.",
    }


def render_candidate_eval_markdown(report: dict[str, Any]) -> str:
    lines = [
        "# 候选生成器离线召回报告",
        "",
        f"- 数据集：`{report.get('dataset_dir')}`",
        f"- top_k：{report.get('top_k')}；样本数：{report.get('examples_total')}（跳过其它领域 {report.get('skipped_other_domain')}）",
        f"- 覆盖率：{report.get('coverage', {}).get('rate')}；平均候选数：{report.get('coverage', {}).get('average_candidate_count')}",
        f"- 空候选原因：{report.get('coverage', {}).get('empty_reason_counts')}",
        f"- pass 样本：{report.get('labels', {}).get('pass')}（单能力 {report.get('pass_plan_shape', {}).get('single_ability')} / 多能力 {report.get('pass_plan_shape', {}).get('multi_ability')}）",
        "",
        "| K | 已观测 pass 方案 recall@K（单能力分母） |",
        "|---:|---:|",
    ]
    for k, value in report.get("selected_plan_recall_at_k", {}).items():
        lines.append(f"| {k} | {value if value is not None else 'N/A'} |")
    lines += ["", f"> {report.get('caveat')}", ""]
    return "\n".join(lines)
