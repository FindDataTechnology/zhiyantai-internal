"""Catalog release helpers for business-definition-as-data."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from . import store
from .contracts import digest_of, load_catalog_file, validate_catalog

SEED_CATALOG = Path(__file__).resolve().parent / "catalogs" / "tide-observation-v1.yaml"


def load_seed_catalog(path: str | Path | None = None) -> dict[str, Any]:
    return load_catalog_file(str(path or SEED_CATALOG))


def publish_seed_catalog(conn, *, path: str | Path | None = None, source: str = "seed") -> dict[str, Any]:
    payload = load_seed_catalog(path)
    return store.publish_catalog_release(conn, payload, source=source)


def release_summary(row: dict[str, Any]) -> dict[str, Any]:
    payload = row["payload"]
    return {
        "catalog_id": row["catalog_id"],
        "catalog_release_id": row["catalog_release_id"],
        "version": row["version"],
        "digest": row["digest"],
        "published_at": row["published_at"],
        "source": row.get("source", "seed"),
        "definition_count": len(payload.get("definitions", [])),
        "definitions": payload.get("definitions", []),
        "payload_digest": digest_of(payload),
    }


__all__ = ["SEED_CATALOG", "load_seed_catalog", "publish_seed_catalog", "release_summary", "validate_catalog"]