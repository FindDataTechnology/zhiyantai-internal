"""Deterministic multi-source candidate recall for ``task_plan_event/1``.

This is the CPU-only Phase-1 candidate generator:

1. load Ability manifests (the catalog) and filter by task domain;
2. score single-ability plans with a small BM25 lexical matcher over task
   text and Ability metadata (id, name, description, contract, presentation)
   -> ``generation_source="rule"``;
3. replay successful historical plan templates ranked by TF-IDF cosine over
   the template goal -> ``generation_source="template"`` (multi-Ability plans
   are preserved);
4. expand rule seeds through an Ability co-occurrence graph extracted from
   those successful templates -> ``generation_source="graph_search"``;
5. optional semantic recall through an injected/Qwen3-Embedding-compatible
   embedder -> ``generation_source="embedding"``.

No embedding model is pretended to have run: ``embedding_used`` is true only
when an embedder was supplied and returned a usable vector for every input;
otherwise the embedding source stays empty with an explicit reason.  Historical
sources need a pass-labelled plan_examples JSONL and are never fabricated when
no history is supplied.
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


def _ability_embedding_text(ability: dict[str, Any]) -> str:
    """Flatten one Ability record into the text sent to an embedding model."""
    manifest = ability.get("manifest") or {}
    parts: list[str] = []

    def add(value: Any) -> None:
        if isinstance(value, str) and value.strip():
            parts.append(value.strip())
        elif isinstance(value, list):
            for item in value[:12]:
                add(item if isinstance(item, str) else str(item))

    add(ability.get("id"))
    add(ability.get("name"))
    add(ability.get("description"))
    for key in ("tags", "triggers", "provides", "keywords"):
        add(manifest.get(key))
    contract = manifest.get("contract")
    if isinstance(contract, dict):
        for field in ("input", "output", "boundary", "verifier", "verifiers"):
            add(contract.get(field))
    elif isinstance(contract, str):
        add(contract)
    presentation = manifest.get("presentation")
    if isinstance(presentation, dict):
        for field in ("tagline", "title", "highlights", "scenarios"):
            add(presentation.get(field))
    return "\n".join(dict.fromkeys(parts))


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


SUPPORTED_SOURCES = ("rule", "template", "graph_search", "embedding")
DEFAULT_HISTORY_SOURCES = ("rule", "template", "graph_search")
DEFAULT_MIN_TEMPLATE_SCORE = 0.12
DEFAULT_MIN_EMBEDDING_SCORE = 0.25
DEFAULT_EMBEDDING_MODEL = "Qwen/Qwen3-Embedding-8B"
DEFAULT_GRAPH_SEEDS = 5


def _normalize_ability_ref(value: Any) -> str | None:
    raw = value.get("id") if isinstance(value, dict) else value
    if not isinstance(raw, str) or not raw.strip():
        return None
    return raw.strip().split("@", 1)[0].strip() or None


def load_plan_examples(path: str | Path) -> list[dict[str, Any]]:
    """Read a JSONL of ``task_plan_example/1`` rows (or CLI-compatible rows)."""
    examples_path = Path(path)
    if not examples_path.exists():
        raise PlanCandidateError("HISTORY_EXAMPLES_MISSING", f"history examples JSONL not found: {examples_path}")
    rows: list[dict[str, Any]] = []
    with open(examples_path, encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            row = json.loads(line)
            if isinstance(row, dict):
                rows.append(row)
    return rows


def extract_history_templates(examples: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Turn pass-labelled history rows into reusable plan templates.

    Only rows whose ``label`` is ``pass`` (or rows without a label, for direct
    template JSONL inputs) are used.  Ability versions are stripped from the
    template keys and re-pinned from the current catalog at generation time.
    """
    templates: list[dict[str, Any]] = []
    for row_index, row in enumerate(examples or []):
        if not isinstance(row, dict):
            continue
        label = row.get("label")
        if label is not None and label != "pass":
            continue
        task = row.get("task") if isinstance(row.get("task"), dict) else {}
        goal = row.get("goal") or task.get("goal")
        if not isinstance(goal, str) or not goal.strip():
            continue
        plan = row.get("plan") if isinstance(row.get("plan"), dict) else None
        if not plan:
            continue
        abilities: list[str] = []
        for item in plan.get("abilities") or []:
            base = _normalize_ability_ref(item)
            if base and base not in abilities:
                abilities.append(base)
        if not abilities:
            continue
        ability_set = set(abilities)
        edges: list[dict[str, str]] = []
        seen_edges: set[tuple[str, str]] = set()
        for edge in plan.get("edges") or []:
            if not isinstance(edge, dict):
                continue
            source = _normalize_ability_ref(edge.get("from"))
            target = _normalize_ability_ref(edge.get("to"))
            if not source or not target or source == target:
                continue
            if source not in ability_set or target not in ability_set:
                continue
            key = (source, target)
            if key not in seen_edges:
                seen_edges.add(key)
                edges.append({"from": source, "to": target})
        edges.sort(key=lambda item: (item["from"], item["to"]))
        templates.append(
            {
                "template_id": str(row.get("event_id") or f"tpl_{row_index:04d}"),
                "event_id": row.get("event_id"),
                "row_index": row_index,
                "domain": row.get("domain") or task.get("domain"),
                "goal": goal.strip(),
                "abilities": abilities,
                "edges": edges,
                "tokens": Counter(task_tokens(goal)),
            }
        )
    return templates


def build_cooccurrence_graph(templates: Sequence[dict[str, Any]]) -> dict[str, Any]:
    """Build an undirected Ability co-occurrence adjacency from pass templates."""
    pair_counts: Counter[tuple[str, str]] = Counter()
    for template in templates or []:
        ids = sorted(set(template.get("abilities") or []))
        for i in range(len(ids)):
            for j in range(i + 1, len(ids)):
                pair_counts[(ids[i], ids[j])] += 1
    adjacency: dict[str, dict[str, int]] = {}
    for (left, right), count in sorted(pair_counts.items()):
        adjacency.setdefault(left, {})[right] = count
        adjacency.setdefault(right, {})[left] = count
    return {
        "adjacency": adjacency,
        "pair_count": len(pair_counts),
        "ability_count": len(adjacency),
        "template_count": len(templates or []),
    }


def _normalize_sources(sources: Sequence[str] | None, *, default: Sequence[str] = ("rule",)) -> tuple[str, ...]:
    if sources is None:
        raw_sources: Sequence[str] = default
    elif isinstance(sources, str):
        raw_sources = [part.strip() for part in sources.split(",") if part.strip()]
    else:
        raw_sources = list(sources)
    normalized: list[str] = []
    for source in raw_sources:
        if source not in SUPPORTED_SOURCES:
            raise PlanCandidateError(
                "SOURCE_INVALID",
                f"unsupported candidate source: {source!r}; expected one of {list(SUPPORTED_SOURCES)}",
            )
        if source not in normalized:
            normalized.append(source)
    if not normalized:
        raise PlanCandidateError("SOURCES_EMPTY", "at least one candidate source is required")
    return tuple(normalized)


def _rule_candidates(
    text: str,
    filtered: Sequence[dict[str, Any]],
    query_counts: Counter[str],
    top_k: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], str | None]:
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
        return [], [], "no_lexical_match"

    ranked_raw.sort(key=lambda pair: (-pair[0], pair[1]["id"], pair[1]["version"]))
    selected = ranked_raw[:top_k]

    results: list[dict[str, Any]] = []
    for source_rank, (score, ability) in enumerate(selected, start=1):
        pin = f"{ability['id']}@{ability['version']}"
        candidate = make_candidate([pin], generation_source="rule")
        entry = {
            "source_rank": source_rank,
            "generation_source": "rule",
            "ability_id": ability["id"],
            "ability_ids": [ability["id"]],
            "version": ability["version"],
            "score": round(score, 6),
            "plan_id": candidate["plan_id"],
            "plan_hash": candidate["plan_hash"],
            "source_path": ability["source_path"],
        }
        results.append({"candidate": candidate, "ranked": entry})
    return [item["candidate"] for item in results], [item["ranked"] for item in results], None


def _embedding_candidates(
    text: str,
    filtered: Sequence[dict[str, Any]],
    embedder: Any,
    *,
    top_k: int,
    min_score: float,
    embedding_model: str | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], str | None, dict[str, Any]]:
    """Rank single-Ability plans by cosine similarity to an injected embedder.

    ``embedder`` is any callable ``list[str] -> list[list[float]]`` (an
    OpenAI-compatible/Qwen3-Embedding HTTP client is built in
    ``plan_embedding.py``).  Never invents vectors: missing/broken embedders
    yield an empty source with an explicit reason and ``embedding.used=false``.
    """
    meta: dict[str, Any] = {"enabled": True, "used": False, "model": embedding_model, "reason": None}
    if embedder is None:
        meta["reason"] = "embedding_unavailable"
        return [], [], "embedding_unavailable", meta
    docs = [_ability_embedding_text(ability) for ability in filtered]
    inputs = [text, *docs]
    try:
        raw = embedder(inputs)
    except Exception as exc:  # noqa: BLE001 - embedder may be any external client
        reason = f"embedding_failed:{type(exc).__name__}:{str(exc)[:160]}"
        meta["reason"] = reason
        return [], [], reason, meta
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)) or len(raw) != len(inputs):
        reason = "embedding_failed:invalid_response_count"
        meta["reason"] = reason
        return [], [], reason, meta
    try:
        vectors = [[float(component) for component in vector] for vector in raw]
    except (TypeError, ValueError):
        reason = "embedding_failed:non_numeric_vector"
        meta["reason"] = reason
        return [], [], reason, meta
    dims = len(vectors[0]) if vectors else 0
    if dims <= 0 or any(len(vector) != dims for vector in vectors):
        reason = "embedding_failed:dimension_mismatch"
        meta["reason"] = reason
        return [], [], reason, meta
    query = vectors[0]
    q_norm = math.sqrt(sum(component * component for component in query))
    if q_norm <= 0:
        reason = "embedding_failed:zero_query_vector"
        meta["reason"] = reason
        return [], [], reason, meta

    ranked_raw: list[tuple[float, dict[str, Any]]] = []
    for ability, vector in zip(filtered, vectors[1:]):
        v_norm = math.sqrt(sum(component * component for component in vector))
        if v_norm <= 0:
            continue
        score = sum(a * b for a, b in zip(query, vector)) / (q_norm * v_norm)
        if score >= min_score:
            ranked_raw.append((score, ability))
    if not ranked_raw:
        reason = "embedding_below_min_score"
        meta["reason"] = reason
        return [], [], reason, meta
    ranked_raw.sort(key=lambda pair: (-pair[0], pair[1]["id"], pair[1]["version"]))
    results: list[dict[str, Any]] = []
    for source_rank, (score, ability) in enumerate(ranked_raw[:top_k], start=1):
        pin = f"{ability['id']}@{ability['version']}"
        candidate = make_candidate([pin], generation_source="embedding")
        entry = {
            "source_rank": source_rank,
            "generation_source": "embedding",
            "ability_id": ability["id"],
            "ability_ids": [ability["id"]],
            "version": ability["version"],
            "score": round(score, 6),
            "embedding_model": embedding_model,
            "plan_id": candidate["plan_id"],
            "plan_hash": candidate["plan_hash"],
            "source_path": ability["source_path"],
        }
        results.append({"candidate": candidate, "ranked": entry})
    meta["used"] = True
    meta["dimensions"] = dims
    return [item["candidate"] for item in results], [item["ranked"] for item in results], None, meta


def _template_candidates(
    text: str,
    templates: Sequence[dict[str, Any]],
    filtered: Sequence[dict[str, Any]],
    catalog_by_id: dict[str, dict[str, Any]],
    *,
    eligible_domain: str | None,
    scope_ids: set[str] | None,
    top_k: int,
    min_score: float,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], str | None]:
    if not templates:
        return [], [], "no_templates"
    eligible_ids = {ability["id"] for ability in filtered}
    if not eligible_ids:
        return [], [], "no_templates_in_scope"

    usable: list[tuple[dict[str, Any], Counter[str]]] = []
    for template in templates:
        template_domain = template.get("domain")
        if (
            scope_ids is None
            and eligible_domain
            and template_domain
            and str(template_domain) != eligible_domain
        ):
            continue
        ability_ids = template.get("abilities") or []
        if not ability_ids or any(ability_id not in eligible_ids for ability_id in ability_ids):
            continue
        usable.append((template, template.get("tokens") or Counter()))
    if not usable:
        return [], [], "no_templates_in_scope"

    query_tokens = Counter(task_tokens(text))
    doc_freq: Counter[str] = Counter()
    for _, counts in usable:
        for token in counts:
            doc_freq[token] += 1
    n_docs = len(usable)
    idf = {token: math.log((n_docs + 1) / (df + 1)) + 1.0 for token, df in doc_freq.items()}

    def _norm(counts: Counter[str]) -> float:
        return math.sqrt(sum((value * idf.get(token, 0.0)) ** 2 for token, value in counts.items()))

    query_norm = _norm(query_tokens)
    if query_norm <= 0:
        return [], [], "task_has_no_searchable_tokens"

    scored: list[tuple[float, dict[str, Any]]] = []
    for template, counts in usable:
        doc_norm = _norm(counts)
        if doc_norm <= 0:
            continue
        dot = sum(
            query_tokens[token] * counts.get(token, 0) * (idf.get(token, 0.0) ** 2)
            for token in query_tokens
            if counts.get(token)
        )
        score = dot / (query_norm * doc_norm)
        if score >= min_score and score > 0:
            scored.append((score, template))
    if not scored:
        return [], [], "no_template_match"

    scored.sort(key=lambda pair: (-pair[0], pair[1]["template_id"], pair[1]["goal"]))
    results: list[dict[str, Any]] = []
    for source_rank, (score, template) in enumerate(scored[:top_k], start=1):
        pins = [f"{ability_id}@{catalog_by_id[ability_id]['version']}" for ability_id in template["abilities"]]
        candidate = make_candidate(pins, edges=template["edges"], generation_source="template")
        entry = {
            "source_rank": source_rank,
            "generation_source": "template",
            "ability_id": template["abilities"][0],
            "ability_ids": list(template["abilities"]),
            "score": round(score, 6),
            "plan_id": candidate["plan_id"],
            "plan_hash": candidate["plan_hash"],
            "template_event_id": template.get("event_id"),
            "source_path": f"history:{template.get('event_id') or template['template_id']}",
        }
        results.append({"candidate": candidate, "ranked": entry})
    return [item["candidate"] for item in results], [item["ranked"] for item in results], None


def _graph_candidates(
    rule_ranked: Sequence[dict[str, Any]],
    templates: Sequence[dict[str, Any]],
    filtered: Sequence[dict[str, Any]],
    catalog_by_id: dict[str, dict[str, Any]],
    *,
    top_k: int,
    graph_seeds: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], str | None]:
    if not templates:
        return [], [], "no_templates"
    graph = build_cooccurrence_graph(templates)
    if graph["pair_count"] == 0:
        return [], [], "no_cooccurring_templates"
    if not rule_ranked:
        return [], [], "no_rule_seeds"
    eligible_ids = {ability["id"] for ability in filtered}
    adjacency = graph["adjacency"]
    seed_entries = list(rule_ranked)[: max(1, graph_seeds)]
    seen_pairs: set[tuple[str, str]] = set()
    scored: list[tuple[float, int, int, dict[str, Any]]] = []
    for seed in seed_entries:
        seed_id = seed["ability_id"]
        seed_score = float(seed.get("score") or 0.0)
        for neighbor_id, cooccurrence in sorted(adjacency.get(seed_id, {}).items()):
            if neighbor_id not in eligible_ids or seed_id not in eligible_ids:
                continue
            pair_key = tuple(sorted((seed_id, neighbor_id)))
            if pair_key in seen_pairs:
                continue
            seen_pairs.add(pair_key)
            pins = [
                f"{seed_id}@{catalog_by_id[seed_id]['version']}",
                f"{neighbor_id}@{catalog_by_id[neighbor_id]['version']}",
            ]
            edges = [{"from": seed_id, "to": neighbor_id}]
            candidate = make_candidate(pins, edges=edges, generation_source="graph_search")
            score = max(seed_score, 1e-9) * math.log1p(cooccurrence)
            scored.append(
                (
                    score,
                    int(seed.get("source_rank") or 0),
                    -int(cooccurrence),
                    {
                        "candidate": candidate,
                        "seed_id": seed_id,
                        "neighbor_id": neighbor_id,
                        "cooccurrence": int(cooccurrence),
                        "seed_rule_rank": int(seed.get("source_rank") or 0),
                    },
                )
            )
    if not scored:
        return [], [], "no_cooccurrence_neighbors"
    scored.sort(key=lambda item: (-item[0], item[1], item[2], item[3]["candidate"]["plan_hash"]))
    results: list[dict[str, Any]] = []
    for source_rank, (score, _, _, item) in enumerate(scored[:top_k], start=1):
        candidate = item["candidate"]
        entry = {
            "source_rank": source_rank,
            "generation_source": "graph_search",
            "ability_id": item["seed_id"],
            "ability_ids": [item["seed_id"], item["neighbor_id"]],
            "score": round(score, 6),
            "cooccurrence": item["cooccurrence"],
            "seed_rule_rank": item["seed_rule_rank"],
            "plan_id": candidate["plan_id"],
            "plan_hash": candidate["plan_hash"],
            "source_path": "cooccurrence_graph",
        }
        results.append({"candidate": candidate, "ranked": entry})
    return [item["candidate"] for item in results], [item["ranked"] for item in results], None


def _merge_source_results(
    source_results: dict[str, list[dict[str, Any]]],
    source_order: Sequence[str],
    top_k: int,
) -> list[tuple[str, dict[str, Any], dict[str, Any]]]:
    """Round-robin merge sources so every source gets a seat in top-K."""
    positions = {source: 0 for source in source_order}
    seen_plan_hashes: set[str] = set()
    merged: list[tuple[str, dict[str, Any], dict[str, Any]]] = []
    while len(merged) < top_k:
        progressed = False
        for source in source_order:
            items = source_results.get(source) or []
            while positions[source] < len(items):
                item = items[positions[source]]
                positions[source] += 1
                candidate = item["candidate"]
                plan_hash = candidate["plan_hash"]
                if plan_hash in seen_plan_hashes:
                    continue
                seen_plan_hashes.add(plan_hash)
                merged.append((source, candidate, item["ranked"]))
                progressed = True
                break
        if not progressed:
            break
    return merged


def generate_candidates(
    task: dict[str, Any],
    abilities: Sequence[dict[str, Any]],
    *,
    top_k: int = DEFAULT_TOP_K,
    domain: str | None = None,
    ability_ids: Sequence[str] | None = None,
    templates: Sequence[dict[str, Any]] | None = None,
    sources: Sequence[str] | None = None,
    min_template_score: float = DEFAULT_MIN_TEMPLATE_SCORE,
    graph_seeds: int = DEFAULT_GRAPH_SEEDS,
    embedder: Any = None,
    embedding_model: str | None = None,
    min_embedding_score: float = DEFAULT_MIN_EMBEDDING_SCORE,
) -> dict[str, Any]:
    """Generate candidates for a task from one or more deterministic sources.

    ``rule`` returns top-K single-Ability candidates; ``template`` replays
    pass-labelled historical plans (including multi-Ability plans) matched by
    goal TF-IDF cosine; ``graph_search`` composes two Abilities that co-occur
    in historical pass plans, seeded by rule matches.  Source results are
    merged round-robin and de-duplicated by ``plan_hash``.

    ``ability_ids`` (typically from a domain model pack) is the authoritative
    scope when supplied; otherwise ``domain`` filters on manifest.domain.
    """
    if not isinstance(task, dict):
        raise PlanCandidateError("TASK_INVALID", "task must be an object")
    if not isinstance(top_k, int) or isinstance(top_k, bool) or top_k <= 0:
        raise PlanCandidateError("TOP_K_INVALID", "top_k must be a positive integer")
    if not isinstance(graph_seeds, int) or isinstance(graph_seeds, bool) or graph_seeds <= 0:
        raise PlanCandidateError("GRAPH_SEEDS_INVALID", "graph_seeds must be a positive integer")
    if not isinstance(min_template_score, (int, float)) or isinstance(min_template_score, bool) or min_template_score < 0:
        raise PlanCandidateError("MIN_TEMPLATE_SCORE_INVALID", "min_template_score must be a non-negative number")
    if not isinstance(min_embedding_score, (int, float)) or isinstance(min_embedding_score, bool):
        raise PlanCandidateError("MIN_EMBEDDING_SCORE_INVALID", "min_embedding_score must be a number")
    top_k = min(top_k, MAX_TOP_K)
    resolved_sources = _normalize_sources(sources)
    templates = list(templates or [])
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
    catalog_by_id = {ability["id"]: ability for ability in filtered}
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
            "retrieval": "lexical_bm25" if resolved_sources == ("rule",) else "multi_source",
            "sources": list(resolved_sources),
            "history_templates": len(templates),
            "embedding_used": False,
            "embedding_model": embedding_model if "embedding" in resolved_sources else None,
            "embedding": {
                "enabled": "embedding" in resolved_sources,
                "used": False,
                "model": embedding_model,
                "reason": None if "embedding" in resolved_sources else "source_disabled",
            },
        },
    }

    def _empty_response(reason: str) -> dict[str, Any]:
        return {
            **base,
            "candidates": [],
            "ranked": [],
            "empty_reason": reason,
            "source_counts": {source: 0 for source in resolved_sources},
            "source_generated_counts": {source: 0 for source in resolved_sources},
            "source_empty_reasons": {source: reason for source in resolved_sources},
        }

    if not abilities:
        return _empty_response("catalog_empty")
    if not filtered:
        return _empty_response("no_abilities_in_domain")
    if not query_counts:
        return _empty_response("task_has_no_searchable_tokens")

    source_results: dict[str, list[dict[str, Any]]] = {}
    source_empty_reasons: dict[str, str | None] = {}
    rule_candidates: list[dict[str, Any]] = []
    rule_ranked: list[dict[str, Any]] = []
    # Graph seeds always need rule scores, even when rule output is disabled.
    if "rule" in resolved_sources or "graph_search" in resolved_sources:
        rule_candidates, rule_ranked, rule_reason = _rule_candidates(text, filtered, query_counts, top_k)
    else:
        rule_reason = None
    if "rule" in resolved_sources:
        source_results["rule"] = [
            {"candidate": candidate, "ranked": ranked}
            for candidate, ranked in zip(rule_candidates, rule_ranked)
        ]
        source_empty_reasons["rule"] = rule_reason
    if "template" in resolved_sources:
        template_candidates, template_ranked, template_reason = _template_candidates(
            text,
            templates,
            filtered,
            catalog_by_id,
            eligible_domain=eligible_domain,
            scope_ids=scope_ids,
            top_k=top_k,
            min_score=float(min_template_score),
        )
        source_results["template"] = [
            {"candidate": candidate, "ranked": ranked}
            for candidate, ranked in zip(template_candidates, template_ranked)
        ]
        source_empty_reasons["template"] = template_reason
    if "graph_search" in resolved_sources:
        graph_candidates, graph_ranked, graph_reason = _graph_candidates(
            rule_ranked,
            templates,
            filtered,
            catalog_by_id,
            top_k=top_k,
            graph_seeds=graph_seeds,
        )
        source_results["graph_search"] = [
            {"candidate": candidate, "ranked": ranked}
            for candidate, ranked in zip(graph_candidates, graph_ranked)
        ]
        source_empty_reasons["graph_search"] = graph_reason
    if "embedding" in resolved_sources:
        embedding_meta = {
            "enabled": True,
            "used": False,
            "model": embedding_model,
            "reason": None,
        }
        embedding_candidates, embedding_ranked, embedding_reason, embedding_meta = _embedding_candidates(
            text,
            filtered,
            embedder,
            top_k=top_k,
            min_score=float(min_embedding_score),
            embedding_model=embedding_model,
        )
        source_results["embedding"] = [
            {"candidate": candidate, "ranked": ranked}
            for candidate, ranked in zip(embedding_candidates, embedding_ranked)
        ]
        source_empty_reasons["embedding"] = embedding_reason
        base["catalog"]["embedding_used"] = bool(embedding_meta.get("used"))
        base["catalog"]["embedding"] = embedding_meta

    merged = _merge_source_results(source_results, resolved_sources, top_k)
    candidates: list[dict[str, Any]] = []
    ranked: list[dict[str, Any]] = []
    source_counts: Counter[str] = Counter()
    for overall_rank, (source, candidate, entry) in enumerate(merged, start=1):
        candidates.append(candidate)
        source_counts[source] += 1
        ranked.append({"rank": overall_rank, **entry})
    source_generated_counts = {source: len(source_results.get(source) or []) for source in resolved_sources}
    empty_reason = None
    if not candidates:
        empty_reason = "no_lexical_match" if resolved_sources == ("rule",) else "no_candidates_from_enabled_sources"
    return {
        **base,
        "candidates": candidates,
        "ranked": ranked,
        "empty_reason": empty_reason,
        "source_counts": {source: source_counts.get(source, 0) for source in resolved_sources},
        "source_generated_counts": source_generated_counts,
        "source_empty_reasons": source_empty_reasons,
    }


def generate_candidate_report(
    task: dict[str, Any],
    catalog_paths: Sequence[str | Path] | None = None,
    *,
    catalog_json: str | Path | None = None,
    top_k: int = DEFAULT_TOP_K,
    domain: str | None = None,
    model_pack: str | Path | None = None,
    history_examples: str | Path | None = None,
    sources: Sequence[str] | None = None,
    min_template_score: float = DEFAULT_MIN_TEMPLATE_SCORE,
    graph_seeds: int = DEFAULT_GRAPH_SEEDS,
    embedder: Any = None,
    embedding_model: str | None = None,
    min_embedding_score: float = DEFAULT_MIN_EMBEDDING_SCORE,
) -> dict[str, Any]:
    abilities = load_catalog_sources(catalog_paths, catalog_json)
    scope = load_model_pack_scope(model_pack) if model_pack else None
    if scope and domain is None:
        domain = scope.get("domain_id")
    templates: list[dict[str, Any]] = []
    if history_examples:
        templates = extract_history_templates(load_plan_examples(history_examples))
    if sources is None:
        resolved_sources: tuple[str, ...] = (
            DEFAULT_HISTORY_SOURCES if history_examples else ("rule",)
        )
    else:
        resolved_sources = _normalize_sources(sources)
    report = generate_candidates(
        task,
        abilities,
        top_k=top_k,
        domain=domain,
        ability_ids=scope["ability_ids"] if scope else None,
        templates=templates,
        sources=resolved_sources,
        min_template_score=min_template_score,
        graph_seeds=graph_seeds,
        embedder=embedder,
        embedding_model=embedding_model,
        min_embedding_score=min_embedding_score,
    )
    report["catalog"]["history"] = {
        "history_examples": str(history_examples) if history_examples else None,
        "pass_templates": len(templates),
        "leave_one_out": False,
    }
    return report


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
    include_history_sources: bool = True,
    history_sources: Sequence[str] | None = None,
    min_template_score: float = DEFAULT_MIN_TEMPLATE_SCORE,
    graph_seeds: int = DEFAULT_GRAPH_SEEDS,
    embedder: Any = None,
    embedding_model: str | None = None,
    min_embedding_score: float = DEFAULT_MIN_EMBEDDING_SCORE,
) -> dict[str, Any]:
    """Measure whether generated candidates recover the logged pass plan.

    This is an observed-selected-plan recall proxy, not oracle recall: only the
    logged plan has an observed outcome, so unselected good plans are unknown.
    Matching compares Ability-id sets and ignores version pins.

    The original top-level metrics remain the rule-only baseline.  When
    ``include_history_sources`` is true, an additional ``history_sources``
    section replays rule + template + graph_search with leave-one-out history
    (each pass row's templates come from the other pass rows in the dataset),
    and covers multi-Ability pass plans that rule-only cannot represent.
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

    history_section: dict[str, Any]
    if not include_history_sources:
        history_section = {"enabled": False}
    else:
        resolved_history_sources = _normalize_sources(history_sources, default=DEFAULT_HISTORY_SOURCES)
        all_templates = extract_history_templates(examples)
        hybrid_total = 0
        hybrid_single = 0
        hybrid_multi = 0
        hybrid_hits: Counter[int] = Counter()
        hybrid_single_hits: Counter[int] = Counter()
        hybrid_multi_hits: Counter[int] = Counter()
        hybrid_source_hits: dict[str, Counter[int]] = {source: Counter() for source in resolved_history_sources}
        hybrid_empty_reasons: Counter[str] = Counter()
        hybrid_generated_counts: list[int] = []
        hybrid_misses: list[dict[str, Any]] = []
        hybrid_embedding_rows_used = 0
        for row_index, example in enumerate(examples):
            example_domain = example.get("domain")
            if scope_domain and example_domain and example_domain != scope_domain:
                continue
            task = {
                "goal": example.get("goal") or "",
                "domain": example_domain or scope_domain,
            }
            if not str(task["goal"]).strip() or example.get("label") != "pass":
                continue
            selected = example.get("plan") if isinstance(example.get("plan"), dict) else {}
            selected_ids = _ability_id_set(selected.get("abilities") or [])
            if not selected_ids:
                continue
            hybrid_total += 1
            is_single = len(selected_ids) == 1
            if is_single:
                hybrid_single += 1
            else:
                hybrid_multi += 1
            event_id = example.get("event_id")
            loo_templates = [
                template
                for template in all_templates
                if template.get("row_index") != row_index
                and not (event_id is not None and template.get("event_id") == event_id)
            ]
            report = generate_candidates(
                task,
                abilities,
                top_k=top_k,
                domain=task["domain"],
                ability_ids=scope_ids,
                templates=loo_templates,
                sources=resolved_history_sources,
                min_template_score=min_template_score,
                graph_seeds=graph_seeds,
                embedder=embedder,
                embedding_model=embedding_model,
                min_embedding_score=min_embedding_score,
            )
            generated = report["candidates"]
            hybrid_generated_counts.append(len(generated))
            if report.get("catalog", {}).get("embedding_used"):
                hybrid_embedding_rows_used += 1
            if not generated:
                hybrid_empty_reasons[str(report.get("empty_reason") or "unknown")] += 1
            hit_any = False
            for k in ks_sorted:
                matches = [
                    candidate
                    for candidate in generated[:k]
                    if _ability_id_set(candidate.get("abilities") or []) == selected_ids
                ]
                if matches:
                    hybrid_hits[k] += 1
                    hit_any = True
                    if is_single:
                        hybrid_single_hits[k] += 1
                    else:
                        hybrid_multi_hits[k] += 1
                for source in resolved_history_sources:
                    if any(candidate.get("generation_source") == source for candidate in matches):
                        hybrid_source_hits[source][k] += 1
            if not hit_any and len(hybrid_misses) < 20:
                hybrid_misses.append(
                    {
                        "event_id": event_id,
                        "domain": example_domain,
                        "selected_abilities": sorted(selected_ids),
                        "generated_top": [
                            {
                                "plan_id": c.get("plan_id"),
                                "abilities": c.get("abilities"),
                                "generation_source": c.get("generation_source"),
                            }
                            for c in generated[:5]
                        ],
                        "empty_reason": report.get("empty_reason"),
                        "source_empty_reasons": report.get("source_empty_reasons"),
                    }
                )

        def _ratio(numerator: Counter[int], denominator: int, k: int) -> float | None:
            if denominator == 0:
                return None
            return round(numerator.get(k, 0) / denominator, 6)

        history_section = {
            "enabled": True,
            "leave_one_out": True,
            "sources": list(resolved_history_sources),
            "embedding": {
                "rows_used": hybrid_embedding_rows_used,
                "model": embedding_model if "embedding" in resolved_history_sources else None,
            },
            "pass_templates": len(all_templates),
            "pass_plans_evaluated": hybrid_total,
            "pass_plan_shape": {"single_ability": hybrid_single, "multi_ability": hybrid_multi},
            "coverage": {
                "examples_with_candidates": sum(1 for count in hybrid_generated_counts if count > 0),
                "rate": (
                    round(sum(1 for count in hybrid_generated_counts if count > 0) / len(hybrid_generated_counts), 6)
                    if hybrid_generated_counts
                    else None
                ),
                "average_candidate_count": (
                    round(sum(hybrid_generated_counts) / len(hybrid_generated_counts), 3)
                    if hybrid_generated_counts
                    else None
                ),
                "empty_reason_counts": dict(sorted(hybrid_empty_reasons.items())),
            },
            "selected_plan_recall_at_k": {
                str(k): _ratio(hybrid_hits, hybrid_total, k) for k in ks_sorted
            },
            "single_ability_recall_at_k": {
                str(k): _ratio(hybrid_single_hits, hybrid_single, k) for k in ks_sorted
            },
            "multi_ability_recall_at_k": {
                str(k): _ratio(hybrid_multi_hits, hybrid_multi, k) for k in ks_sorted
            },
            "hit_by_source_at_k": {
                source: {str(k): hybrid_source_hits[source].get(k, 0) for k in ks_sorted}
                for source in resolved_history_sources
            },
            "misses_sample": hybrid_misses,
            "caveat": (
                "Leave-one-out replay on pass rows in this dataset: each example's templates come from the other "
                "pass rows, so this is in-distribution historical replay, not oracle recall or online evidence."
            ),
        }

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
            "multi_ability_note": "single-Ability rule generator cannot represent multi-Ability plans; excluded from rule recall denominator",
        },
        "selected_plan_recall_at_k": {str(k): recall(k) for k in ks_sorted},
        "history_sources": history_section,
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
    history = report.get("history_sources") or {}
    if history.get("enabled"):
        lines += [
            "",
            "## 含历史来源（leave-one-out 回放）",
            "",
            f"- 来源：{', '.join(history.get('sources') or [])}；pass 模板数：{history.get('pass_templates')}；评估 pass 方案：{history.get('pass_plans_evaluated')}（单能力 {history.get('pass_plan_shape', {}).get('single_ability')} / 多能力 {history.get('pass_plan_shape', {}).get('multi_ability')}）",
            f"- 覆盖率：{history.get('coverage', {}).get('rate')}；平均候选数：{history.get('coverage', {}).get('average_candidate_count')}",
            "",
            "| K | 全部 pass 方案 recall@K | 单能力 | 多能力 | 规则命中 | 模板命中 | 图搜索命中 |",
            "|---:|---:|---:|---:|---:|---:|---:|",
        ]
        source_hits = history.get("hit_by_source_at_k") or {}
        for k, value in (history.get("selected_plan_recall_at_k") or {}).items():
            single = (history.get("single_ability_recall_at_k") or {}).get(k)
            multi = (history.get("multi_ability_recall_at_k") or {}).get(k)
            rule_hit = (source_hits.get("rule") or {}).get(k, 0)
            template_hit = (source_hits.get("template") or {}).get(k, 0)
            graph_hit = (source_hits.get("graph_search") or {}).get(k, 0)
            lines.append(
                f"| {k} | {value if value is not None else 'N/A'} | {single if single is not None else 'N/A'} | "
                f"{multi if multi is not None else 'N/A'} | {rule_hit} | {template_hit} | {graph_hit} |"
            )
        lines += ["", f"> {history.get('caveat')}"]
    lines += ["", f"> {report.get('caveat')}", ""]
    return "\n".join(lines)
