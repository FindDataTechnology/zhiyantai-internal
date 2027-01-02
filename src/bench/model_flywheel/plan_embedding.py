"""HTTP embedder client for the semantic candidate source.

The candidate generator itself never imports an embedding library: callers
either inject a callable ``list[str] -> list[list[float]]`` or use
:func:`make_http_embedder`, which speaks the two wire shapes already in use:

* ``openai`` — ``POST <endpoint>`` with ``{"model", "input", ["dimensions"]}``
  and ``Authorization: Bearer <key>``; response ``data[].embedding``.  This is
  the gateway/OpenAI-compatible shape (Qwen3-Embedding-8B needs ``dimensions``
  pinned because it is MRL-trained).
* ``local`` — ``POST <endpoint>`` with ``{"input": [...]}``; response
  ``embeddings``.  This is the in-cluster ``embedding-svc`` shape.

The client is deliberately small and dependency-free (stdlib only); it never
fabricates a vector, raises :class:`EmbeddingClientError` on any malformed
response, and leaves ``embedding_used=false`` decisions to the caller.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Any, Callable, Sequence

EMBEDDING_PROTOCOLS = ("openai", "local")
DEFAULT_BATCH_SIZE = 64


class EmbeddingClientError(RuntimeError):
    """Raised when an embedding endpoint is unreachable or returns bad data."""


def _extract_vectors(payload: Any, expected: int, protocol: str) -> list[list[float]]:
    if not isinstance(payload, dict):
        raise EmbeddingClientError("embedding response must be a JSON object")
    vectors: list[Any]
    if protocol == "openai":
        data = payload.get("data")
        if not isinstance(data, list):
            raise EmbeddingClientError("openai embedding response missing data[]")
        if data and all(isinstance(item, dict) and isinstance(item.get("index"), int) for item in data):
            data = sorted(data, key=lambda item: item["index"])
        vectors = [item.get("embedding") if isinstance(item, dict) else None for item in data]
    else:
        vectors = payload.get("embeddings")
        if not isinstance(vectors, list):
            raise EmbeddingClientError("local embedding response missing embeddings[]")
    if len(vectors) != expected:
        raise EmbeddingClientError(f"embedding endpoint returned {len(vectors)} vectors for {expected} inputs")
    result: list[list[float]] = []
    dims: int | None = None
    for index, vector in enumerate(vectors):
        if not isinstance(vector, list) or not vector:
            raise EmbeddingClientError(f"embedding #{index} is not a non-empty numeric array")
        try:
            converted = [float(component) for component in vector]
        except (TypeError, ValueError) as exc:
            raise EmbeddingClientError(f"embedding #{index} contains a non-numeric component") from exc
        if dims is None:
            dims = len(converted)
        elif len(converted) != dims:
            raise EmbeddingClientError(f"embedding #{index} has {len(converted)} dims; expected {dims}")
        result.append(converted)
    return result


def make_http_embedder(
    endpoint: str,
    *,
    model: str | None = None,
    api_key: str | None = None,
    dimensions: int | None = None,
    protocol: str = "openai",
    timeout: float = 60.0,
    batch_size: int = DEFAULT_BATCH_SIZE,
    urlopen: Callable[..., Any] | None = None,
) -> Callable[[Sequence[str]], list[list[float]]]:
    """Build a batched embedder callable backed by an HTTP endpoint."""
    if protocol not in EMBEDDING_PROTOCOLS:
        raise EmbeddingClientError(f"unsupported embedding protocol: {protocol!r}")
    if not isinstance(endpoint, str) or not endpoint.strip():
        raise EmbeddingClientError("embedding endpoint must be a non-empty URL")
    if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size <= 0:
        raise EmbeddingClientError("batch_size must be a positive integer")
    if dimensions is not None and (not isinstance(dimensions, int) or isinstance(dimensions, bool) or dimensions <= 0):
        raise EmbeddingClientError("dimensions must be a positive integer when supplied")
    if protocol == "openai" and not (isinstance(model, str) and model.strip()):
        raise EmbeddingClientError("openai protocol requires --embedding-model")
    opener = urlopen or urllib.request.urlopen
    endpoint = endpoint.strip()

    def _call(texts: Sequence[str]) -> list[list[float]]:
        inputs = [str(text) for text in texts]
        if not inputs:
            return []
        out: list[list[float]] = []
        for start in range(0, len(inputs), batch_size):
            batch = inputs[start : start + batch_size]
            body: dict[str, Any] = {"input": batch}
            if protocol == "openai":
                body["model"] = model
                if dimensions is not None:
                    body["dimensions"] = dimensions
            headers = {"Content-Type": "application/json"}
            if api_key and protocol == "openai":
                headers["Authorization"] = f"Bearer {api_key}"
            request = urllib.request.Request(
                endpoint,
                data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
                headers=headers,
                method="POST",
            )
            try:
                with opener(request, timeout=timeout) as response:
                    raw = response.read()
            except urllib.error.HTTPError as exc:
                detail = ""
                try:
                    detail = exc.read().decode("utf-8", errors="replace")[:200]
                except Exception:  # noqa: BLE001 - best-effort error detail
                    pass
                raise EmbeddingClientError(f"embedding endpoint HTTP {exc.code}: {detail}") from exc
            except (urllib.error.URLError, OSError, TimeoutError) as exc:
                raise EmbeddingClientError(f"embedding endpoint unreachable: {exc}") from exc
            try:
                payload = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise EmbeddingClientError("embedding endpoint returned non-JSON body") from exc
            vectors = _extract_vectors(payload, len(batch), protocol)
            if dimensions is not None and any(len(vector) != dimensions for vector in vectors):
                got = len(vectors[0]) if vectors else 0
                raise EmbeddingClientError(f"embedding endpoint returned {got} dims; requested {dimensions}")
            out.extend(vectors)
        return out

    return _call
